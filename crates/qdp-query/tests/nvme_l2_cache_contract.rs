//! Contract: local NVMe L2 aligned block cache over local-FS and (when configured) MinIO S3.

use async_trait::async_trait;
use futures::stream::BoxStream;
use object_store::aws::AmazonS3Builder;
use object_store::local::LocalFileSystem;
use object_store::{self as os, ObjectStore, ObjectStoreExt, path::Path as P};
use qdp_query::provider::QueryMetrics;
use qdp_query::{L2CacheConfig, NvmeBlockCacheStore};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::time::Duration;
use tempfile::TempDir;

const MIB: u64 = 1 << 20;
const OBJ: usize = 3 * (1 << 20) + 4_321;
const CHUNK: u64 = 256 << 10;

/// Remote-store stand-in that injects latency and counts non-HEAD GETs and payload bytes.
#[derive(Debug)]
struct Counting {
    inner: Arc<dyn ObjectStore>,
    gets: AtomicU64,
    bytes: AtomicU64,
}
impl std::fmt::Display for Counting {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Counting({})", self.inner)
    }
}
#[async_trait]
impl ObjectStore for Counting {
    async fn put_opts(
        &self,
        l: &P,
        p: os::PutPayload,
        o: os::PutOptions,
    ) -> os::Result<os::PutResult> {
        self.inner.put_opts(l, p, o).await
    }
    async fn put_multipart_opts(
        &self,
        l: &P,
        o: os::PutMultipartOptions,
    ) -> os::Result<Box<dyn os::MultipartUpload>> {
        self.inner.put_multipart_opts(l, o).await
    }
    async fn get_opts(&self, l: &P, o: os::GetOptions) -> os::Result<os::GetResult> {
        tokio::time::sleep(Duration::from_millis(1)).await;
        let head = o.head;
        let r = self.inner.get_opts(l, o).await?;
        if !head {
            self.gets.fetch_add(1, Relaxed);
            self.bytes.fetch_add(r.range.end - r.range.start, Relaxed);
        }
        Ok(r)
    }
    fn delete_stream(
        &self,
        l: BoxStream<'static, os::Result<P>>,
    ) -> BoxStream<'static, os::Result<P>> {
        self.inner.delete_stream(l)
    }
    fn list(&self, p: Option<&P>) -> BoxStream<'static, os::Result<os::ObjectMeta>> {
        self.inner.list(p)
    }
    async fn list_with_delimiter(&self, p: Option<&P>) -> os::Result<os::ListResult> {
        self.inner.list_with_delimiter(p).await
    }
    async fn copy_opts(&self, a: &P, b: &P, o: os::CopyOptions) -> os::Result<()> {
        self.inner.copy_opts(a, b, o).await
    }
}

fn content(seed: u8) -> Vec<u8> {
    (0..OBJ)
        .map(|i| {
            (i as u64)
                .wrapping_mul(2_654_435_761)
                .wrapping_add(u64::from(seed)) as u8
        })
        .collect()
}

/// Parquet-like access: footer probe then sequential 256 KiB ranged reads; verifies every byte.
async fn scan(store: &dyn ObjectStore, objs: &[(P, Vec<u8>)]) {
    for (p, want) in objs {
        let n = want.len() as u64;
        let tail = store.get_range(p, n - 8..n).await.expect("footer");
        assert_eq!(&tail[..], &want[want.len() - 8..]);
        let mut off = 0;
        while off < n {
            let end = (off + CHUNK).min(n);
            let got = store.get_range(p, off..end).await.expect("range");
            assert_eq!(&got[..], &want[off as usize..end as usize], "{p} @ {off}");
            off = end;
        }
    }
}

struct Pass {
    hit_ratio: f64,
    remote_bytes: u64,
}
async fn pass(c: &NvmeBlockCacheStore, remote: &Counting, objs: &[(P, Vec<u8>)]) -> Pass {
    let (m0, b0) = (c.metrics().snapshot(), remote.bytes.load(Relaxed));
    scan(c, objs).await;
    let d = c.metrics().snapshot().delta_since(&m0);
    Pass {
        hit_ratio: d.l2_hit_ratio(),
        remote_bytes: remote.bytes.load(Relaxed) - b0,
    }
}

async fn put_objs(
    store: &dyn ObjectStore,
    pfx: &str,
    kind: &str,
    n: u8,
    seed: u8,
) -> Vec<(P, Vec<u8>)> {
    let mut out = Vec::new();
    for i in 0..n {
        let p = P::from(format!("{pfx}/data/{kind}-{i:02}.parquet"));
        let body = content(seed.wrapping_add(i));
        store.put(&p, body.clone().into()).await.expect("put");
        out.push((p, body));
    }
    out
}

async fn exercise(remote: Arc<dyn ObjectStore>, pfx: &str) {
    let cache_dir = TempDir::new().expect("cache dir");
    let max = 24 * MIB;
    let open = |r: Arc<Counting>| {
        let cfg = L2CacheConfig::new(cache_dir.path(), max);
        NvmeBlockCacheStore::open(cfg, r, Arc::new(QueryMetrics::default())).expect("open l2")
    };
    let hot = put_objs(&*remote, pfx, "hot", 4, 1).await;
    let cold = put_objs(&*remote, pfx, "cold", 12, 101).await;
    let r1 = Arc::new(Counting {
        inner: Arc::clone(&remote),
        gets: AtomicU64::new(0),
        bytes: AtomicU64::new(0),
    });
    let c = open(Arc::clone(&r1));

    // First scan is cold (all misses), second scan of the same hot set is served locally.
    let first = pass(&c, &r1, &hot).await;
    // Aligned blocks: each remote byte is fetched exactly once even across 4 sub-block reads.
    assert_eq!(first.remote_bytes, (4 * OBJ) as u64);
    assert!(first.hit_ratio < 0.95);
    let second = pass(&c, &r1, &hot).await;
    assert!(
        second.hit_ratio >= 0.95,
        "second-scan hit ratio {}",
        second.hit_ratio
    );
    assert_eq!(second.remote_bytes, 0);

    // A one-off cold scan larger than capacity stays within budget and cannot flush the hot set.
    scan(&c, &cold).await;
    assert!(
        c.cached_bytes() <= max,
        "cached {} > {max}",
        c.cached_bytes()
    );
    assert!(c.metrics().snapshot().l2_evictions > 0);
    let after_cold = pass(&c, &r1, &hot).await;
    assert!(
        after_cold.hit_ratio >= 0.95,
        "hot set lost to scan: {}",
        after_cold.hit_ratio
    );

    // Restart on the same directory: the index is rebuilt and the hot scan costs ~0 remote bytes.
    drop(c);
    let r2 = Arc::new(Counting {
        inner: Arc::clone(&remote),
        gets: AtomicU64::new(0),
        bytes: AtomicU64::new(0),
    });
    let c = open(Arc::clone(&r2));
    let restarted = pass(&c, &r2, &hot).await;
    assert!(
        restarted.hit_ratio >= 0.95,
        "post-restart hit ratio {}",
        restarted.hit_ratio
    );
    assert_eq!(
        restarted.remote_bytes, 0,
        "restart must not refetch hot blocks"
    );
    assert_eq!(r2.gets.load(Relaxed), 0);

    // A corrupted block fails its CRC, is dropped and transparently refetched.
    let blk = c.block_path_for(&hot[0].0, 1);
    let mut raw = std::fs::read(&blk).expect("block file");
    let last = raw.len() - 1;
    raw[last] ^= 0xFF;
    std::fs::write(&blk, raw).expect("corrupt");
    let corrupt0 = c.metrics().snapshot().l2_corrupt_blocks;
    scan(&c, &hot[..1]).await;
    assert_eq!(c.metrics().snapshot().l2_corrupt_blocks - corrupt0, 1);
    assert!(r2.bytes.load(Relaxed) >= MIB && r2.bytes.load(Relaxed) < 2 * MIB);

    // Mutable Iceberg metadata always bypasses the cache and observes overwrites.
    let mp = P::from(format!("{pfx}/metadata/v1.metadata.json"));
    remote
        .put(&mp, b"{\"v\":1}".to_vec().into())
        .await
        .expect("meta");
    let b0 = c.metrics().snapshot().l2_bypass;
    assert_eq!(
        &c.get(&mp).await.expect("g").bytes().await.expect("b")[..],
        b"{\"v\":1}"
    );
    remote
        .put(&mp, b"{\"v\":22}".to_vec().into())
        .await
        .expect("meta2");
    assert_eq!(
        &c.get(&mp).await.expect("g").bytes().await.expect("b")[..],
        b"{\"v\":22}"
    );
    let hint = P::from(format!("{pfx}/metadata/version-hint.text"));
    remote.put(&hint, b"2".to_vec().into()).await.expect("hint");
    assert_eq!(
        &c.get(&hint).await.expect("g").bytes().await.expect("b")[..],
        b"2"
    );
    assert_eq!(c.metrics().snapshot().l2_bypass - b0, 3);
    assert!(!c.block_path_for(&mp, 0).exists() && !c.block_path_for(&hint, 0).exists());

    // Whole-object GET goes through the same blocks.
    let full = c
        .get(&hot[2].0)
        .await
        .expect("full")
        .bytes()
        .await
        .expect("b");
    assert_eq!(&full[..], &hot[2].1[..]);
    // No path-derived names or temp files leak into the cache directory.
    for e in std::fs::read_dir(cache_dir.path()).expect("ls") {
        let n = e.expect("e").file_name().into_string().expect("utf8");
        assert!(
            n.ends_with(".blk") && n.len() == 64 + 1 + 16 + 4 && !n.contains("hot"),
            "{n}"
        );
    }

    // Reopening with another block alignment discards stale blocks instead of misreading them.
    drop(c);
    let mut cfg = L2CacheConfig::new(cache_dir.path(), max);
    cfg.block_size = 2 * MIB;
    let c = NvmeBlockCacheStore::open(cfg, r2, Arc::new(QueryMetrics::default())).expect("reopen");
    assert_eq!(
        c.cached_bytes(),
        0,
        "blocks of a different alignment survived reopen"
    );
    scan(&c, &hot).await;

    // A read-only (or full) cache disk degrades to uncached reads instead of failing the query.
    use std::os::unix::fs::PermissionsExt;
    let perm = |m| std::fs::set_permissions(cache_dir.path(), std::fs::Permissions::from_mode(m));
    perm(0o555).expect("chmod ro");
    scan(&c, &cold[..2]).await;
    perm(0o755).expect("chmod rw");
    let names = std::fs::read_dir(cache_dir.path()).expect("ls").flatten();
    let tmps = names.filter(|e| e.path().extension() == Some("tmp".as_ref()));
    assert_eq!(tmps.count(), 0, "temp files left behind");

    // Header fields are checksummed, and blocks are bound to the backing store's namespace.
    let blk = c.block_path_for(&hot[0].0, 0);
    drop(c);
    let mut raw = std::fs::read(&blk).expect("block");
    raw[16..24].copy_from_slice(&0u64.to_le_bytes());
    std::fs::write(&blk, raw).expect("corrupt header");
    let other = TempDir::new().expect("other");
    let lfs = Arc::new(LocalFileSystem::new_with_prefix(other.path()).expect("lfs"));
    let mut cfg = L2CacheConfig::new(cache_dir.path(), max);
    cfg.block_size = 2 * MIB;
    let c = NvmeBlockCacheStore::open(cfg, lfs, Arc::new(QueryMetrics::default())).expect("o");
    assert!(!blk.exists(), "corrupt header survived reopen");
    assert!(c.get(&hot[1].0).await.is_err(), "foreign blocks served");
}

#[tokio::test]
async fn aligned_block_cache_achieves_95pct_hit_rate_survives_restart_and_bypasses_mutable_metadata()
 {
    let remote_dir = TempDir::new().expect("remote");
    let local: Arc<dyn ObjectStore> =
        Arc::new(LocalFileSystem::new_with_prefix(remote_dir.path()).expect("lfs"));
    exercise(local, "wh/l2").await;

    let Ok(ep) = std::env::var("QDP_TEST_S3_ENDPOINT") else {
        assert!(
            std::env::var_os("CI").is_none(),
            "QDP_TEST_S3_ENDPOINT must be set in CI"
        );
        eprintln!("QDP_TEST_S3_ENDPOINT unset: MinIO leg skipped");
        return;
    };
    let bkt = std::env::var("QDP_TEST_S3_BUCKET").expect("QDP_TEST_S3_BUCKET");
    let s3 = AmazonS3Builder::from_env()
        .with_endpoint(ep)
        .with_bucket_name(bkt)
        .with_allow_http(true)
        .build()
        .expect("s3");
    let pfx = format!("l2-it-{}", std::process::id());
    exercise(Arc::new(s3), &pfx).await;
}
