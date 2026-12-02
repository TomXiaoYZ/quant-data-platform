//! Bounded immutable-path L1 cache, query metrics, and metered `ObjectStore`.

use std::any::Any;
use std::collections::{HashMap, VecDeque};
use std::fmt::{self, Display};
use std::ops::Range;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, Mutex, PoisonError};

use async_trait::async_trait;
use bytes::Bytes;
use datafusion::common::Result as DfResult;
use datafusion::datasource::listing::PartitionedFile;
use datafusion::datasource::physical_plan::ParquetFileReaderFactory;
use datafusion::physical_plan::metrics::ExecutionPlanMetricsSet;
use futures::{FutureExt, future::BoxFuture, stream::BoxStream};
use object_store::{self as os, ObjectStore, path::Path as P};
use parquet::arrow::arrow_reader::ArrowReaderOptions;
use parquet::arrow::async_reader::{AsyncFileReader, ParquetObjectReader};
use parquet::file::metadata::{PageIndexPolicy, ParquetMetaData};

type AnyArc = Arc<dyn Any + Send + Sync>;
type LruState = (HashMap<String, (AnyArc, usize)>, VecDeque<String>, usize);
type OsRes<T> = os::Result<T>;
type OsStream<T> = BoxStream<'static, OsRes<T>>;
type PqFut<'a, T> = BoxFuture<'a, parquet::errors::Result<T>>;

pub(crate) fn inc(a: &AtomicU64, n: u64) {
    a.fetch_add(n, Relaxed);
}

#[derive(Debug, Clone)]
pub struct CacheConfig {
    pub max_entries: usize,
    pub max_bytes: usize,
}
impl Default for CacheConfig {
    fn default() -> Self {
        Self {
            max_entries: 4_096,
            max_bytes: 128 << 20,
        }
    }
}

macro_rules! define_metrics {
    ($($f:ident),+) => {
        #[derive(Debug, Default)]
        pub struct QueryMetrics { $(pub $f: AtomicU64,)+ }
        #[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
        pub struct QueryMetricsSnapshot { $(pub $f: u64,)+ }
        impl QueryMetrics {
            pub fn snapshot(&self) -> QueryMetricsSnapshot {
                QueryMetricsSnapshot { $($f: self.$f.load(Relaxed),)+ }
            }
        }
        impl QueryMetricsSnapshot {
            pub fn delta_since(&self, b: &Self) -> Self {
                Self { $($f: self.$f.saturating_sub(b.$f),)+ }
            }
            pub fn l1_hit_ratio(&self) -> f64 {
                let t = self.l1_hits + self.l1_misses;
                if t == 0 { 0.0 } else { self.l1_hits as f64 / t as f64 }
            }
        }
    };
}
define_metrics!(
    l1_hits,
    l1_misses,
    manifests_pruned,
    manifests_kept,
    data_files_pruned,
    data_files_kept,
    pruned_bytes,
    kept_bytes,
    object_store_bytes_read,
    object_store_reads
);

/// Bounded LRU L1 cache keyed exclusively by immutable object URIs.
pub struct MetadataCache {
    cfg: CacheConfig,
    lru: Mutex<LruState>,
    metrics: Arc<QueryMetrics>,
}
impl fmt::Debug for MetadataCache {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "MetadataCache(n={})", self.entry_count())
    }
}
impl MetadataCache {
    pub fn new(cfg: CacheConfig, metrics: Arc<QueryMetrics>) -> Self {
        Self {
            cfg,
            lru: Mutex::new(Default::default()),
            metrics,
        }
    }
    pub fn metrics(&self) -> &Arc<QueryMetrics> {
        &self.metrics
    }
    pub fn entry_count(&self) -> usize {
        self.lru
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .0
            .len()
    }
    pub fn get<T: Send + Sync + 'static>(&self, key: &str) -> Option<Arc<T>> {
        let mut g = self.lru.lock().unwrap_or_else(PoisonError::into_inner);
        let Some((v, _)) = g.0.get(key).cloned() else {
            inc(&self.metrics.l1_misses, 1);
            return None;
        };
        g.1.retain(|k| k != key);
        g.1.push_back(key.to_owned());
        inc(&self.metrics.l1_hits, 1);
        v.downcast::<T>().ok()
    }
    pub fn put<T: Send + Sync + 'static>(&self, key: impl Into<String>, val: Arc<T>, bytes: usize) {
        let sz = bytes.max(1);
        if self.cfg.max_entries == 0 || sz > self.cfg.max_bytes {
            return;
        }
        let key = key.into();
        let mut g = self.lru.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some((_, old)) = g.0.remove(&key) {
            g.2 = g.2.saturating_sub(old);
            g.1.retain(|k| k != &key);
        }
        while g.0.len() >= self.cfg.max_entries || g.2 + sz > self.cfg.max_bytes {
            let Some(k) = g.1.pop_front() else { break };
            if let Some((_, ev)) = g.0.remove(&k) {
                g.2 = g.2.saturating_sub(ev);
            }
        }
        g.2 += sz;
        g.1.push_back(key.clone());
        g.0.insert(key, (val, sz));
    }
}

/// Transparent `ObjectStore` wrapper metering actual underlying bytes read.
#[derive(Debug)]
pub struct MeteredObjectStore(pub Arc<dyn ObjectStore>, pub Arc<QueryMetrics>);
impl Display for MeteredObjectStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Metered({})", self.0)
    }
}
#[async_trait]
impl ObjectStore for MeteredObjectStore {
    async fn put_opts(&self, l: &P, p: os::PutPayload, o: os::PutOptions) -> OsRes<os::PutResult> {
        self.0.put_opts(l, p, o).await
    }
    async fn put_multipart_opts(
        &self,
        l: &P,
        o: os::PutMultipartOptions,
    ) -> OsRes<Box<dyn os::MultipartUpload>> {
        self.0.put_multipart_opts(l, o).await
    }
    async fn get_opts(&self, l: &P, o: os::GetOptions) -> OsRes<os::GetResult> {
        let r = self.0.get_opts(l, o).await?;
        let n = r.range.end.saturating_sub(r.range.start);
        inc(&self.1.object_store_reads, 1);
        inc(&self.1.object_store_bytes_read, n);
        Ok(r)
    }
    fn delete_stream(&self, l: OsStream<P>) -> OsStream<P> {
        self.0.delete_stream(l)
    }
    fn list(&self, p: Option<&P>) -> OsStream<os::ObjectMeta> {
        self.0.list(p)
    }
    async fn list_with_delimiter(&self, p: Option<&P>) -> OsRes<os::ListResult> {
        self.0.list_with_delimiter(p).await
    }
    async fn copy_opts(&self, a: &P, b: &P, o: os::CopyOptions) -> OsRes<()> {
        self.0.copy_opts(a, b, o).await
    }
}

/// `ParquetFileReaderFactory` serving cached `ParquetMetaData` (with PageIndex) from L1.
#[derive(Debug)]
pub struct CachedParquetReaderFactory(
    pub(crate) Arc<dyn ObjectStore>,
    pub(crate) Arc<MetadataCache>,
    pub(crate) String,
);
impl ParquetFileReaderFactory for CachedParquetReaderFactory {
    fn create_reader(
        &self,
        _: usize,
        pf: PartitionedFile,
        hint: Option<usize>,
        _: &ExecutionPlanMetricsSet,
    ) -> DfResult<Box<dyn AsyncFileReader + Send>> {
        let loc = pf.object_meta.location;
        let mut r = ParquetObjectReader::new(Arc::clone(&self.0), loc.clone());
        r = r.with_file_size(pf.object_meta.size);
        if let Some(h) = hint {
            r = r.with_footer_size_hint(h);
        }
        let key = format!("pq:{}/{loc}", self.2.trim_end_matches('/'));
        Ok(Box::new(CachedReader(r, Arc::clone(&self.1), key)))
    }
}

struct CachedReader(ParquetObjectReader, Arc<MetadataCache>, String);
impl AsyncFileReader for CachedReader {
    fn get_bytes(&mut self, r: Range<u64>) -> PqFut<'_, Bytes> {
        self.0.get_bytes(r)
    }
    fn get_byte_ranges(&mut self, rs: Vec<Range<u64>>) -> PqFut<'_, Vec<Bytes>>
    where
        Self: Send,
    {
        self.0.get_byte_ranges(rs)
    }
    fn get_metadata<'a>(
        &'a mut self,
        _: Option<&'a ArrowReaderOptions>,
    ) -> PqFut<'a, Arc<ParquetMetaData>> {
        async move {
            if let Some(m) = self.1.get::<ParquetMetaData>(&self.2) {
                return Ok(m);
            }
            let o = ArrowReaderOptions::new().with_page_index_policy(PageIndexPolicy::Optional);
            let m = self.0.get_metadata(Some(&o)).await?;
            self.1.put(&self.2, Arc::clone(&m), m.memory_size());
            Ok(m)
        }
        .boxed()
    }
}
