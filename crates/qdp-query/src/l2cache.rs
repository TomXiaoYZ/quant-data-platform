//! Local NVMe L2 aligned block cache: a transparent [`ObjectStore`] wrapper that keeps fixed-size,
//! CRC-checked blocks of immutable data objects (`.parquet` / `.ipc` / `.avro`) on local disk.
//!
//! Mutable objects (`*.metadata.json`, `version-hint.text`, ...) and conditional / versioned / HEAD
//! requests always go straight to the remote store. Admission and eviction use a segmented LRU:
//! new blocks enter a probation segment and only blocks hit again are promoted to the protected
//! segment, so one cold full-table scan cannot flush the hot working set. Reopening the same
//! directory rebuilds the index from block headers, so a restarted node serves hot blocks with
//! zero remote bytes.

use crate::provider::QueryMetrics;
use async_trait::async_trait;
use bytes::Bytes;
use chrono::{DateTime, Utc};
use futures::{StreamExt, stream::BoxStream};
use object_store::{self as os, ObjectStore, ObjectStoreExt, path::Path as P};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::ops::Range;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, Mutex, PoisonError};

type OsRes<T> = os::Result<T>;
type OsStream<T> = BoxStream<'static, OsRes<T>>;
type Key = (String, u64);
const MAGIC: &[u8; 8] = b"QDPL2v03";
const HDR: usize = 44;
/// Object-size entries kept per cacheable block (plus a floor), bounding the size index.
const SIZES_PER_BLOCK: u64 = 4;
/// Missing blocks fetched concurrently ahead of the reader; bounds a response's in-flight memory.
const PREFETCH: usize = 4;
const IMMUTABLE_SUFFIXES: [&str; 3] = [".parquet", ".ipc", ".avro"];
static TMP_SEQ: AtomicU64 = AtomicU64::new(0);

/// Cache directory, byte budget and block alignment of one [`NvmeBlockCacheStore`].
#[derive(Debug, Clone)]
pub struct L2CacheConfig {
    pub dir: PathBuf,
    pub max_bytes: u64,
    pub block_size: u64,
    /// Share of `max_bytes` the protected (re-referenced) segment may hold, in percent.
    pub protected_pct: u64,
}
impl L2CacheConfig {
    pub fn new(dir: impl Into<PathBuf>, max_bytes: u64) -> Self {
        Self {
            dir: dir.into(),
            max_bytes,
            block_size: 1 << 20,
            protected_pct: 80,
        }
    }
}

#[derive(Debug, Clone, Copy)]
struct Ent {
    seg: usize,
    tick: u64,
    len: u64,
    /// 64 sub-slot bitmap of the bytes already served from this block.
    seen: u64,
}
/// Segmented LRU index: segment 0 is probation, segment 1 protected; the lowest tick is the LRU.
/// Only a re-read of bytes already served promotes a block, so the sub-block reads of one
/// sequential scan (correlated references) never count as reuse.
#[derive(Debug, Default)]
struct Slru {
    ents: HashMap<Key, Ent>,
    segs: [BTreeMap<u64, Key>; 2],
    bytes: [u64; 2],
    tick: u64,
    sizes: HashMap<String, (u64, i64)>,
}
impl Slru {
    /// Records an object size, first dropping an arbitrary entry once `cap` is reached (a dropped
    /// size is re-fetched by HEAD and every block still checks it against its header).
    fn put_size(&mut self, h: String, s: (u64, i64), cap: u64) {
        if self.sizes.len() as u64 >= cap
            && let Some(old) = self.sizes.keys().next().cloned()
        {
            self.sizes.remove(&old);
        }
        self.sizes.insert(h, s);
    }
    fn place(&mut self, k: Key, seg: usize, len: u64, seen: u64) {
        self.tick += 1;
        self.segs[seg].insert(self.tick, k.clone());
        self.bytes[seg] += len;
        let tick = self.tick;
        self.ents.insert(
            k,
            Ent {
                seg,
                tick,
                len,
                seen,
            },
        );
    }
    fn remove(&mut self, k: &Key) -> Option<Ent> {
        let e = self.ents.remove(k)?;
        self.segs[e.seg].remove(&e.tick);
        self.bytes[e.seg] -= e.len;
        Some(e)
    }
    /// Promotes a re-referenced block to protected, demoting protected LRU blocks past its share.
    fn touch(&mut self, k: &Key, protected_cap: u64, mask: u64) {
        let Some(e) = self.remove(k) else { return };
        let seg = usize::from(e.seg == 1 || e.seen & mask != 0);
        self.place(k.clone(), seg, e.len, e.seen | mask);
        while self.bytes[1] > protected_cap {
            let Some((_, lru)) = self.segs[1].pop_first() else {
                break;
            };
            let (d, seen) = self.ents.remove(&lru).map_or((0, 0), |d| (d.len, d.seen));
            self.bytes[1] -= d;
            self.place(lru, 0, d, seen);
        }
    }
    /// Admits a new block into probation and returns the blocks evicted to stay within `max`.
    fn admit(&mut self, k: Key, len: u64, max: u64, seen: u64) -> Vec<Key> {
        if self.ents.contains_key(&k) {
            return Vec::new();
        }
        self.place(k.clone(), 0, len, seen);
        let mut out = Vec::new();
        while self.bytes[0] + self.bytes[1] > max {
            let seg = usize::from(self.segs[0].len() <= 1 && !self.segs[1].is_empty());
            let Some((_, v)) = self.segs[seg]
                .first_key_value()
                .map(|(t, v)| (*t, v.clone()))
            else {
                break;
            };
            self.remove(&v);
            out.push(v);
        }
        out
    }
}

/// Transparent local-disk aligned block cache over a remote [`ObjectStore`].
#[derive(Debug)]
pub struct NvmeBlockCacheStore(Arc<Shared>);
#[derive(Debug)]
struct Shared {
    inner: Arc<dyn ObjectStore>,
    /// Backing-store identity (its `Display`, e.g. bucket or root URL) mixed into every block key.
    ns: String,
    cfg: L2CacheConfig,
    idx: Mutex<Slru>,
    metrics: Arc<QueryMetrics>,
}
impl fmt::Display for NvmeBlockCacheStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "NvmeL2({})", self.0.inner)
    }
}
fn gen_err(e: impl std::error::Error + Send + Sync + 'static) -> os::Error {
    os::Error::Generic {
        store: "NvmeL2",
        source: Box::new(e),
    }
}
/// Whether `p` names an immutable data object whose bytes may be served from local blocks.
pub fn is_immutable_data_object(p: &str) -> bool {
    IMMUTABLE_SUFFIXES.iter().any(|s| p.ends_with(s))
}
/// Hex SHA-256 of store namespace + object path: the only path-derived part of a block file name.
fn path_hash(ns: &str, p: &P) -> String {
    format!("{:x}", Sha256::digest(format!("{ns}\0{p}").as_bytes()))
}
/// Parses `{64 hex}-{16 hex}.blk`; anything else in the cache directory is not a block.
fn parse_block_name(name: &str) -> Option<Key> {
    let (h, rest) = name.strip_suffix(".blk")?.split_once('-')?;
    let hex = |s: &str, n: usize| s.len() == n && s.bytes().all(|b| b.is_ascii_hexdigit());
    (hex(h, 64) && hex(rest, 16) && h == h.to_ascii_lowercase())
        .then(|| {
            u64::from_str_radix(rest, 16)
                .ok()
                .map(|i| (h.to_owned(), i))
        })
        .flatten()
}
/// Header: magic, block size (alignment), object size, mtime, payload len, CRC32 of the payload,
/// CRC32 of the preceding header bytes (the object size is trusted on reopen).
fn encode_block(bs: u64, size: u64, mtime_us: i64, data: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(HDR + data.len());
    out.extend_from_slice(MAGIC);
    out.extend_from_slice(&bs.to_le_bytes());
    out.extend_from_slice(&size.to_le_bytes());
    out.extend_from_slice(&mtime_us.to_le_bytes());
    out.extend_from_slice(&u32::try_from(data.len()).unwrap_or(u32::MAX).to_le_bytes());
    out.extend_from_slice(&crc32fast::hash(data).to_le_bytes());
    out.extend_from_slice(&crc32fast::hash(&out).to_le_bytes());
    out.extend_from_slice(data);
    out
}
/// Header fields `(object size, mtime, payload len, crc)` of a block written with block size `bs`;
/// blocks aligned to any other block size are rejected.
fn decode_header(b: &[u8], bs: u64) -> Option<(u64, i64, u64, u32)> {
    let le8 = |r: Range<usize>| b.get(r)?.try_into().ok();
    let le4 = |r: Range<usize>| b.get(r)?.try_into().ok();
    let hdr_ok = u32::from_le_bytes(le4(40..44)?) == crc32fast::hash(b.get(..40)?);
    (hdr_ok && b.get(..8)? == MAGIC && u64::from_le_bytes(le8(8..16)?) == bs).then_some(())?;
    Some((
        u64::from_le_bytes(le8(16..24)?),
        i64::from_le_bytes(le8(24..32)?),
        u64::from(u32::from_le_bytes(le4(32..36)?)),
        u32::from_le_bytes(le4(36..40)?),
    ))
}
impl NvmeBlockCacheStore {
    /// Opens (or creates) the cache directory and rebuilds the block index from block headers,
    /// discarding torn temp files and unrecognised entries.
    pub fn open(
        cfg: L2CacheConfig,
        inner: Arc<dyn ObjectStore>,
        metrics: Arc<QueryMetrics>,
    ) -> std::io::Result<Self> {
        use std::io::Read;
        std::fs::create_dir_all(&cfg.dir)?;
        let mut found = Vec::new();
        for de in std::fs::read_dir(&cfg.dir)? {
            let de = de?;
            let name = de.file_name().to_string_lossy().into_owned();
            let Some(k) = parse_block_name(&name) else {
                std::fs::remove_file(de.path())?;
                continue;
            };
            let mut hdr = [0u8; HDR];
            let ok = std::fs::File::open(de.path()).and_then(|mut f| f.read_exact(&mut hdr));
            match ok.ok().and_then(|()| decode_header(&hdr, cfg.block_size)) {
                Some((size, mt, len, _)) => {
                    let m = de.metadata()?.modified()?;
                    found.push((m, k, size, mt, len));
                }
                None => std::fs::remove_file(de.path())?,
            }
        }
        found.sort_by_key(|f| f.0);
        let me = Shared {
            ns: inner.to_string(),
            inner,
            cfg,
            idx: Mutex::new(Slru::default()),
            metrics,
        };
        let mut evict = Vec::new();
        {
            let mut g = me.lock();
            for (_, k, size, mt, len) in found {
                g.put_size(k.0.clone(), (size, mt), me.size_cap());
                evict.extend(g.admit(k, len, me.cfg.max_bytes, 0));
            }
        }
        for k in evict {
            let _ = std::fs::remove_file(me.block_path(&k));
        }
        Ok(Self(Arc::new(me)))
    }
    pub fn metrics(&self) -> &Arc<QueryMetrics> {
        &self.0.metrics
    }
    /// Total bytes of blocks currently indexed on disk.
    pub fn cached_bytes(&self) -> u64 {
        let g = self.0.lock();
        g.bytes[0] + g.bytes[1]
    }
    pub fn block_path_for(&self, location: &P, block: u64) -> PathBuf {
        self.0.block_path(&(path_hash(&self.0.ns, location), block))
    }
}
impl Shared {
    fn lock(&self) -> std::sync::MutexGuard<'_, Slru> {
        self.idx.lock().unwrap_or_else(PoisonError::into_inner)
    }
    fn block_path(&self, k: &Key) -> PathBuf {
        self.cfg.dir.join(format!("{}-{:016x}.blk", k.0, k.1))
    }
    /// Reads and verifies one cached block; a torn or corrupt block is deleted and reported as a miss.
    async fn read_block(&self, k: &Key, size: u64, want: u64, mask: u64) -> Option<Bytes> {
        if !self.lock().ents.contains_key(k) {
            return None;
        }
        let path = self.block_path(k);
        let raw = tokio::fs::read(&path).await.ok();
        let valid = raw
            .as_deref()
            .and_then(|r| decode_header(r, self.cfg.block_size))
            .is_some_and(|(s, _, l, c)| {
                let body = raw
                    .as_deref()
                    .and_then(|r| r.get(HDR..))
                    .unwrap_or_default();
                s == size && l == want && body.len() as u64 == want && crc32fast::hash(body) == c
            });
        if valid {
            let cap = Self::protected_cap(&self.cfg);
            self.lock().touch(k, cap, mask);
            return raw.map(|r| Bytes::from(r).slice(HDR..));
        }
        if self.lock().remove(k).is_some() && raw.is_some() {
            self.metrics.l2_corrupt_blocks.fetch_add(1, Relaxed);
        }
        let _ = tokio::fs::remove_file(&path).await;
        None
    }
    fn size_cap(&self) -> u64 {
        (self.cfg.max_bytes / self.cfg.block_size.max(1)).saturating_mul(SIZES_PER_BLOCK) + 1024
    }
    fn protected_cap(cfg: &L2CacheConfig) -> u64 {
        cfg.max_bytes / 100 * cfg.protected_pct
    }
    /// Writes a block via temp file + atomic rename, then admits it and deletes evicted blocks.
    async fn store_block(&self, k: Key, meta: (u64, i64), data: &[u8], mask: u64) -> OsRes<()> {
        let len = data.len() as u64;
        if len > self.cfg.max_bytes {
            return Ok(());
        }
        let path = self.block_path(&k);
        let seq = TMP_SEQ.fetch_add(1, Relaxed);
        let tmp = path.with_extension(format!("{}-{seq}.tmp", std::process::id()));
        let blk = encode_block(self.cfg.block_size, meta.0, meta.1, data);
        let w = match tokio::fs::write(&tmp, blk).await {
            Ok(()) => tokio::fs::rename(&tmp, &path).await,
            e => e,
        };
        if let Err(e) = w {
            let _ = tokio::fs::remove_file(&tmp).await;
            return Err(gen_err(e));
        }
        let evicted = self.lock().admit(k, len, self.cfg.max_bytes, mask);
        self.metrics
            .l2_evictions
            .fetch_add(evicted.len() as u64, Relaxed);
        for e in evicted {
            let _ = tokio::fs::remove_file(self.block_path(&e)).await;
        }
        Ok(())
    }
    async fn object_size(&self, loc: &P, h: &str) -> OsRes<(u64, i64)> {
        if let Some(s) = self.lock().sizes.get(h).copied() {
            return Ok(s);
        }
        let m = self.inner.head(loc).await?;
        let s = (m.size, m.last_modified.timestamp_micros());
        let cap = self.size_cap();
        self.lock().put_size(h.to_owned(), s, cap);
        Ok(s)
    }
    /// Serves `r` of `loc` as a lazy stream of aligned blocks, at most [`PREFETCH`] in flight.
    async fn cached_get(self: &Arc<Self>, loc: &P, o: os::GetOptions) -> OsRes<os::GetResult> {
        let h = path_hash(&self.ns, loc);
        let (size, mtime) = self.object_size(loc, &h).await?;
        let r = match &o.range {
            None => 0..size,
            Some(g) => g.as_range(size).map_err(gen_err)?,
        };
        let bs = self.cfg.block_size;
        let blocks = if r.is_empty() {
            0..0
        } else {
            r.start / bs..(r.end - 1) / bs + 1
        };
        let (me, l, rr) = (Arc::clone(self), loc.clone(), r.clone());
        let body = futures::stream::iter(blocks)
            .map(move |b| {
                let (me, l, h, r) = (Arc::clone(&me), l.clone(), h.clone(), rr.clone());
                async move {
                    let p = me.block(&l, (h, b), (size, mtime), &r).await?;
                    let s = usize::try_from(r.start.saturating_sub(b * bs)).map_err(gen_err)?;
                    let e =
                        usize::try_from((r.end - b * bs).min(p.len() as u64)).map_err(gen_err)?;
                    Ok(p.slice(s..e))
                }
            })
            .buffered(PREFETCH);
        let last_modified = DateTime::<Utc>::from_timestamp_micros(mtime).unwrap_or_default();
        Ok(os::GetResult {
            payload: os::GetResultPayload::Stream(Box::pin(body)),
            meta: os::ObjectMeta {
                location: loc.clone(),
                last_modified,
                size,
                e_tag: None,
                version: None,
            },
            range: r,
            attributes: os::Attributes::default(),
        })
    }
    /// One aligned block `k` of an object with `meta = (size, mtime)`: local if valid, else fetched
    /// from the remote store and admitted. `r` is the request range, used for the access bitmap.
    async fn block(&self, loc: &P, k: Key, meta: (u64, i64), r: &Range<u64>) -> OsRes<Bytes> {
        let (bs, b) = (self.cfg.block_size, k.1);
        let (start, blen) = (b * bs, (meta.0 - b * bs).min(bs));
        // Bitmap of the 64 equal sub-slots of the block that this request touches.
        let slot = bs.div_ceil(64).max(1);
        let (s, e) = (r.start.max(start) - start, r.end.min(start + blen) - start);
        let (lo, hi) = (s / slot, (e.max(s + 1) - 1) / slot);
        let mask = (lo..=hi.min(63)).fold(0u64, |m, i| m | (1 << i));
        let got = self.read_block(&k, meta.0, blen, mask).await;
        let (n, by) = if got.is_some() {
            (&self.metrics.l2_hits, &self.metrics.l2_hit_bytes)
        } else {
            (&self.metrics.l2_misses, &self.metrics.l2_miss_bytes)
        };
        n.fetch_add(1, Relaxed);
        by.fetch_add(blen, Relaxed);
        if let Some(d) = got {
            return Ok(d);
        }
        let d = self.inner.get_range(loc, start..start + blen).await?;
        // Admission is best effort: a full or read-only cache disk degrades to an uncached read.
        let _ = self.store_block(k, meta, &d, mask).await;
        Ok(d)
    }
}
#[async_trait]
impl ObjectStore for NvmeBlockCacheStore {
    async fn put_opts(&self, l: &P, p: os::PutPayload, o: os::PutOptions) -> OsRes<os::PutResult> {
        self.0.inner.put_opts(l, p, o).await
    }
    async fn put_multipart_opts(
        &self,
        l: &P,
        o: os::PutMultipartOptions,
    ) -> OsRes<Box<dyn os::MultipartUpload>> {
        self.0.inner.put_multipart_opts(l, o).await
    }
    async fn get_opts(&self, l: &P, o: os::GetOptions) -> OsRes<os::GetResult> {
        let conditional = o.if_match.is_some()
            || o.if_none_match.is_some()
            || o.if_modified_since.is_some()
            || o.if_unmodified_since.is_some()
            || o.version.is_some();
        if o.head || conditional || !is_immutable_data_object(l.as_ref()) {
            self.0.metrics.l2_bypass.fetch_add(1, Relaxed);
            return self.0.inner.get_opts(l, o).await;
        }
        self.0.cached_get(l, o).await
    }
    fn delete_stream(&self, l: OsStream<P>) -> OsStream<P> {
        self.0.inner.delete_stream(l)
    }
    fn list(&self, p: Option<&P>) -> OsStream<os::ObjectMeta> {
        self.0.inner.list(p)
    }
    async fn list_with_delimiter(&self, p: Option<&P>) -> OsRes<os::ListResult> {
        self.0.inner.list_with_delimiter(p).await
    }
    async fn copy_opts(&self, a: &P, b: &P, o: os::CopyOptions) -> OsRes<()> {
        self.0.inner.copy_opts(a, b, o).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn block_names_reject_traversal_and_foreign_files() {
        let h = path_hash("s3", &P::from("a/../b.parquet"));
        assert!(parse_block_name(&format!("{h}-{:016x}.blk", 7)).is_some());
        for bad in [
            "../x.blk",
            "a-b.blk",
            &format!("{h}-1.blk"),
            &format!("{h}-0.tmp"),
        ] {
            assert!(parse_block_name(bad).is_none(), "{bad}");
        }
    }
    #[test]
    fn slru_keeps_protected_blocks_through_a_cold_scan() {
        let mut s = Slru::default();
        let k = |i: u64| ("h".to_owned(), i);
        s.admit(k(0), 10, 40, 0b1);
        s.touch(&k(0), 32, 0b10);
        assert_eq!(
            s.ents[&k(0)].seg,
            0,
            "disjoint sub-block read is a correlated reference"
        );
        s.touch(&k(0), 32, 0b1);
        assert_eq!(s.ents[&k(0)].seg, 1);
        for i in 1..20 {
            s.admit(k(i), 10, 40, 0b1);
            s.touch(&k(i), 32, 0b10);
        }
        assert!(s.ents.contains_key(&k(0)));
        assert!(s.bytes[0] + s.bytes[1] <= 40);
    }
}
