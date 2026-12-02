//! Snapshot-pinned Iceberg `TableProvider`, `PARQUET:field_id` evolution, `ScanTask` & `EmbeddedBackend`.

use std::any::Any;
use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::fmt::{self, Display};
use std::ops::Range;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, Mutex, PoisonError};

use arrow::datatypes::{Field, SchemaRef};
use async_trait::async_trait;
use bytes::Bytes;
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode};
use datafusion::common::{DFSchema, DataFusionError, Result as DfResult, ScalarValue};
use datafusion::datasource::physical_plan::{
    FileGroup, FileScanConfigBuilder, ParquetFileReaderFactory, ParquetSource,
};
use datafusion::datasource::{TableType, listing::PartitionedFile, source::DataSourceExec};
use datafusion::execution::{
    SendableRecordBatchStream as BatchStream, TaskContext, object_store::ObjectStoreUrl,
};
use datafusion::logical_expr::{Expr, TableProviderFilterPushDown, and};
use datafusion::physical_expr::expressions::{self, CastExpr, Column};
use datafusion::physical_expr_adapter::{PhysicalExprAdapter, PhysicalExprAdapterFactory};
use datafusion::physical_plan::metrics::ExecutionPlanMetricsSet;
use datafusion::physical_plan::{
    ExecutionPlan, PhysicalExpr, empty::EmptyExec, execute_stream,
    stream::RecordBatchStreamAdapter, union::UnionExec,
};
use futures::{FutureExt, StreamExt, TryStreamExt, future::BoxFuture, stream::BoxStream};
use iceberg::arrow::schema_to_arrow_schema;
use iceberg::spec::{
    DataFile, FormatVersion, Manifest, ManifestContentType, ManifestList, Schema as IceSchema,
    SchemaRef as IceSchemaRef, SnapshotRef, TableMetadata,
};
use object_store::{self as os, ObjectMeta, ObjectStore, ObjectStoreExt, path::Path as P};
use parquet::arrow::arrow_reader::ArrowReaderOptions;
use parquet::arrow::async_reader::{AsyncFileReader, ParquetObjectReader};
use parquet::file::metadata::{PageIndexPolicy, ParquetMetaData};
use qdp_catalog::ObjectStoreResolver;
use serde::{Deserialize, Serialize};
use url::Url;

use crate::QueryError;
use crate::pruning::{data_file_may_match, manifest_may_match};

type Plan = Arc<dyn ExecutionPlan>;
type PExpr = Arc<dyn PhysicalExpr>;
type Res<T> = Result<T, QueryError>;
type LruState = (
    HashMap<String, (Arc<dyn Any + Send + Sync>, usize)>,
    VecDeque<String>,
    usize,
);
type OsRes<T> = os::Result<T>;
type OsStream<T> = BoxStream<'static, OsRes<T>>;
type PqFut<'a, T> = BoxFuture<'a, parquet::errors::Result<T>>;

fn inc(a: &AtomicU64, n: u64) {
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
    ($($f:ident)+) => {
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
define_metrics!(l1_hits l1_misses manifests_pruned manifests_kept data_files_pruned data_files_kept pruned_bytes kept_bytes object_store_bytes_read object_store_reads);

/// Bounded LRU L1 cache keyed exclusively by immutable object URIs.
pub struct MetadataCache(CacheConfig, Mutex<LruState>, Arc<QueryMetrics>);
impl fmt::Debug for MetadataCache {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "MetadataCache(n={})", self.entry_count())
    }
}
impl MetadataCache {
    pub fn new(cfg: CacheConfig, metrics: Arc<QueryMetrics>) -> Self {
        Self(cfg, Mutex::new(Default::default()), metrics)
    }
    pub fn metrics(&self) -> &Arc<QueryMetrics> {
        &self.2
    }
    pub fn entry_count(&self) -> usize {
        self.lock().0.len()
    }
    fn lock(&self) -> std::sync::MutexGuard<'_, LruState> {
        self.1.lock().unwrap_or_else(PoisonError::into_inner)
    }
    pub fn get<T: Send + Sync + 'static>(&self, key: &str) -> Option<Arc<T>> {
        let mut g = self.lock();
        let Some((v, _)) = g.0.get(key).cloned() else {
            inc(&self.2.l1_misses, 1);
            return None;
        };
        g.1.retain(|k| k != key);
        g.1.push_back(key.to_owned());
        inc(&self.2.l1_hits, 1);
        v.downcast::<T>().ok()
    }
    pub fn put<T: Send + Sync + 'static>(&self, key: impl Into<String>, val: Arc<T>, bytes: usize) {
        let sz = bytes.max(1);
        if self.0.max_entries == 0 || sz > self.0.max_bytes {
            return;
        }
        let key = key.into();
        let mut g = self.lock();
        if let Some((_, old)) = g.0.remove(&key) {
            g.2 = g.2.saturating_sub(old);
            g.1.retain(|k| k != &key);
        }
        while g.0.len() >= self.0.max_entries || g.2 + sz > self.0.max_bytes {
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

#[derive(Debug)]
struct CachedParquetReaderFactory(Arc<dyn ObjectStore>, Arc<MetadataCache>, String);
impl ParquetFileReaderFactory for CachedParquetReaderFactory {
    fn create_reader(
        &self,
        _: usize,
        pf: PartitionedFile,
        hint: Option<usize>,
        _: &ExecutionPlanMetricsSet,
    ) -> DfResult<Box<dyn AsyncFileReader + Send>> {
        let loc = pf.object_meta.location;
        let mut r = ParquetObjectReader::new(Arc::clone(&self.0), loc.clone())
            .with_file_size(pf.object_meta.size);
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

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SnapshotSelector {
    Main,
    SnapshotId(i64),
    Branch(String),
    Tag(String),
}
/// Maps logical table columns to physical Parquet columns by Iceberg `PARQUET:field_id`.
#[derive(Debug, Clone, Default)]
pub struct FieldIdExprAdapterFactory;
impl PhysicalExprAdapterFactory for FieldIdExprAdapterFactory {
    fn create(&self, l: SchemaRef, p: SchemaRef) -> DfResult<Arc<dyn PhysicalExprAdapter>> {
        let mut m = HashMap::new();
        for (i, f) in p.fields().iter().enumerate() {
            if let Some(id) = fid(f) {
                m.insert(id, i);
            }
        }
        Ok(Arc::new(FieldIdAdapter(l, p, m)))
    }
}
#[derive(Debug)]
struct FieldIdAdapter(SchemaRef, SchemaRef, HashMap<i32, usize>);
impl PhysicalExprAdapter for FieldIdAdapter {
    fn rewrite(&self, expr: PExpr) -> DfResult<PExpr> {
        expr.transform(|node| {
            let Some(li) = node
                .downcast_ref::<Column>()
                .and_then(|c| self.0.index_of(c.name()).ok())
            else {
                return Ok(Transformed::no(node));
            };
            let lf = self.0.field(li);
            let pi = match (fid(lf), self.2.is_empty()) {
                (Some(id), false) => self.2.get(&id).copied(),
                _ => self.1.index_of(lf.name()).ok(),
            };
            let Some(pi) = pi else {
                let lit = expressions::lit(ScalarValue::try_from(lf.data_type())?);
                return Ok(Transformed::yes(lit));
            };
            let pf = self.1.field(pi);
            let pc: PExpr = Arc::new(Column::new(pf.name(), pi));
            let dt = lf.data_type();
            let out = if pf.data_type() == dt {
                pc
            } else {
                Arc::new(CastExpr::new(pc, dt.clone(), None))
            };
            Ok(Transformed::yes(out))
        })
        .data()
    }
}

fn fid(f: &Field) -> Option<i32> {
    f.metadata().get("PARQUET:field_id")?.parse().ok()
}

/// Snapshot-pinned DataFusion [`TableProvider`] over an Apache Iceberg v2 table.
#[derive(Debug, Clone)]
pub struct IcebergTableProvider {
    fqn: String,
    meta_loc: String,
    meta: Arc<TableMetadata>,
    snap: Option<SnapshotRef>,
    ischema: IceSchemaRef,
    arrow: SchemaRef,
    res: ObjectStoreResolver,
    cache: Arc<MetadataCache>,
}
impl IcebergTableProvider {
    pub fn try_new(
        fqn: impl Into<String>,
        meta_loc: impl Into<String>,
        meta: Arc<TableMetadata>,
        sel: &SnapshotSelector,
        res: ObjectStoreResolver,
        cache: Arc<MetadataCache>,
    ) -> Res<Self> {
        let miss = || QueryError::SnapshotNotFound(format!("{sel:?}"));
        let snap = match sel {
            SnapshotSelector::Main => meta.current_snapshot().cloned(),
            SnapshotSelector::SnapshotId(id) => {
                Some(meta.snapshot_by_id(*id).cloned().ok_or_else(miss)?)
            }
            SnapshotSelector::Branch(n) | SnapshotSelector::Tag(n) => {
                Some(meta.snapshot_for_ref(n).cloned().ok_or_else(miss)?)
            }
        };
        let sid = snap
            .as_ref()
            .and_then(|s| s.schema_id())
            .and_then(|i| meta.schema_by_id(i));
        let ischema = sid.unwrap_or_else(|| meta.current_schema()).clone();
        let arrow = Arc::new(schema_to_arrow_schema(&ischema)?);
        let (fqn, meta_loc) = (fqn.into(), meta_loc.into());
        Ok(Self {
            fqn,
            meta_loc,
            meta,
            snap,
            ischema,
            arrow,
            res,
            cache,
        })
    }
    pub fn snapshot_id(&self) -> Option<i64> {
        self.snap.as_ref().map(|s| s.snapshot_id())
    }
    /// Level 1 (Manifest-List `field 507`) & Level 2 (Manifest Entry + `DataFile` bounds) pruning.
    pub async fn prune_data_files(&self, filters: &[Expr]) -> Res<Vec<DataFile>> {
        let Some(snap) = &self.snap else {
            return Ok(Vec::new());
        };
        let p = |b: &[u8]| Ok(ManifestList::parse_with_version(b, FormatVersion::V2)?);
        let ml = load_cached(&self.res, &self.cache, "ml", snap.manifest_list(), p).await?;
        let (met, isc, mut kept) = (self.cache.metrics(), &self.ischema, Vec::new());
        for mf in ml
            .entries()
            .iter()
            .filter(|m| m.content == ManifestContentType::Data)
        {
            let spec = self.meta.partition_spec_by_id(mf.partition_spec_id);
            if spec.is_some_and(|s| !manifest_may_match(mf, s, isc, filters)) {
                inc(&met.manifests_pruned, 1);
                continue;
            }
            inc(&met.manifests_kept, 1);
            let mp = |b: &[u8]| Ok(Manifest::parse_avro(b)?);
            let m = load_cached(&self.res, &self.cache, "mf", &mf.manifest_path, mp).await?;
            for e in m.entries() {
                if !e.is_alive() {
                    continue;
                }
                let df = e.data_file();
                let sz = df.file_size_in_bytes();
                if data_file_may_match(df, spec.map(Arc::as_ref), isc, filters) {
                    inc(&met.data_files_kept, 1);
                    inc(&met.kept_bytes, sz);
                    kept.push(df.clone());
                } else {
                    inc(&met.data_files_pruned, 1);
                    inc(&met.pruned_bytes, sz);
                }
            }
        }
        Ok(kept)
    }
    /// Splits a pruned scan into deterministic, self-contained [`ScanTask`] shards.
    pub async fn plan_scan_tasks(&self, proj: Option<&[usize]>, fs: &[Expr]) -> Res<Vec<ScanTask>> {
        let Some(sid) = self.snapshot_id() else {
            return Ok(Vec::new());
        };
        let files = self.prune_data_files(fs).await?;
        let sjson = serde_json::to_string(self.ischema.as_ref())?;
        let mut fids = Vec::new();
        if let Some(idx) = proj {
            for &i in idx {
                let err = || QueryError::InvalidScanTask(format!("col {i}"));
                fids.push(fid(self.arrow.field(i)).ok_or_else(err)?);
            }
        } else {
            fids.extend(self.ischema.as_struct().fields().iter().map(|f| f.id));
        }
        Ok(files
            .into_iter()
            .enumerate()
            .map(|(i, df)| ScanTask {
                task_id: format!("{}:{sid}:{i}", self.fqn),
                table_fqn: self.fqn.clone(),
                metadata_location: self.meta_loc.clone(),
                snapshot_id: sid,
                file_path: df.file_path().to_owned(),
                file_size_bytes: df.file_size_in_bytes(),
                record_count: df.record_count(),
                projection_field_ids: fids.clone(),
                iceberg_schema_json: sjson.clone(),
                row_groups: None,
            })
            .collect())
    }
}

pub(crate) async fn load_cached<T: Send + Sync + 'static>(
    res: &ObjectStoreResolver,
    cache: &Arc<MetadataCache>,
    pfx: &str,
    uri: &str,
    parse: impl FnOnce(&[u8]) -> Res<T>,
) -> Res<Arc<T>> {
    let key = format!("{pfx}:{uri}");
    if let Some(c) = cache.get::<T>(&key) {
        return Ok(c);
    }
    let (store, path) = res.resolve(uri)?;
    let ms = MeteredObjectStore(store, Arc::clone(cache.metrics()));
    let se = |e: object_store::Error| QueryError::Storage(e.to_string());
    let bytes = ms.get(&path).await.map_err(se)?.bytes().await.map_err(se)?;
    let val = Arc::new(parse(&bytes)?);
    cache.put(key, Arc::clone(&val), bytes.len());
    Ok(val)
}

#[async_trait]
impl TableProvider for IcebergTableProvider {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.arrow)
    }
    fn table_type(&self) -> TableType {
        TableType::Base
    }
    fn supports_filters_pushdown(
        &self,
        fs: &[&Expr],
    ) -> DfResult<Vec<TableProviderFilterPushDown>> {
        Ok(vec![TableProviderFilterPushDown::Inexact; fs.len()])
    }
    async fn scan(
        &self,
        st: &dyn Session,
        proj: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> DfResult<Plan> {
        let files = self
            .prune_data_files(filters)
            .await
            .map_err(DataFusionError::from)?;
        if files.is_empty() {
            let s = match proj {
                Some(i) => Arc::new(self.arrow.project(i)?),
                None => Arc::clone(&self.arrow),
            };
            return Ok(Arc::new(EmptyExec::new(s)));
        }
        let dfs = DFSchema::try_from(Arc::clone(&self.arrow))?;
        let pred = filters
            .iter()
            .cloned()
            .reduce(and)
            .map(|e| st.create_physical_expr(e, &dfs))
            .transpose()?;
        let fs: Vec<_> = files
            .iter()
            .map(|d| (d.file_path(), d.file_size_in_bytes()))
            .collect();
        let a = Arc::clone(&self.arrow);
        build_scan(&fs, a, proj.cloned(), pred, limit, (&self.res, &self.cache)).map_err(Into::into)
    }
}

fn build_scan(
    files: &[(&str, u64)],
    schema: SchemaRef,
    proj: Option<Vec<usize>>,
    pred: Option<PExpr>,
    limit: Option<usize>,
    (res, cache): (&ObjectStoreResolver, &Arc<MetadataCache>),
) -> Res<Plan> {
    let mut by_auth: BTreeMap<String, Vec<(&str, u64)>> = BTreeMap::new();
    for &(u, sz) in files {
        let parsed = Url::parse(u).map_err(|e| QueryError::Storage(e.to_string()))?;
        let pfx = format!("{}://{}", parsed.scheme(), parsed.authority());
        by_auth.entry(pfx).or_default().push((u, sz));
    }
    let mut plans = Vec::with_capacity(by_auth.len());
    for (pfx, grp) in by_auth {
        let st: Arc<dyn ObjectStore> = Arc::new(MeteredObjectStore(
            res.resolve(grp[0].0)?.0,
            Arc::clone(cache.metrics()),
        ));
        let fac = Arc::new(CachedParquetReaderFactory(
            st,
            Arc::clone(cache),
            pfx.clone(),
        ));
        let mut src = ParquetSource::new(Arc::clone(&schema))
            .with_pushdown_filters(true)
            .with_reorder_filters(true)
            .with_enable_page_index(true)
            .with_bloom_filter_on_read(true)
            .with_parquet_file_reader_factory(fac);
        if let Some(p) = &pred {
            src = src.with_predicate(Arc::clone(p));
        }
        let mut parts = Vec::with_capacity(grp.len());
        for (u, size) in grp {
            let (_, location) = res.resolve(u)?;
            let last_modified = chrono::DateTime::UNIX_EPOCH;
            let m = ObjectMeta {
                location,
                last_modified,
                size,
                e_tag: None,
                version: None,
            };
            parts.push(PartitionedFile::from(m));
        }
        let url = if pfx.starts_with("file://") {
            ObjectStoreUrl::local_filesystem()
        } else {
            ObjectStoreUrl::parse(&pfx)?
        };
        let cfg = FileScanConfigBuilder::new(url, Arc::new(src))
            .with_file_group(FileGroup::new(parts))
            .with_projection_indices(proj.clone())?
            .with_limit(limit)
            .with_expr_adapter(Some(Arc::new(FieldIdExprAdapterFactory)))
            .build();
        plans.push(DataSourceExec::from_data_source(cfg) as Plan);
    }
    match plans.len() {
        1 => Ok(plans.swap_remove(0)),
        _ => Ok(UnionExec::try_new(plans)?),
    }
}

/// Self-contained, serializable table-scan shard (also serves as Flight SQL `DoGet` ticket body).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ScanTask {
    pub task_id: String,
    pub table_fqn: String,
    pub metadata_location: String,
    pub snapshot_id: i64,
    pub file_path: String,
    pub file_size_bytes: u64,
    pub record_count: u64,
    pub projection_field_ids: Vec<i32>,
    pub iceberg_schema_json: String,
    pub row_groups: Option<Vec<usize>>,
}
impl ScanTask {
    pub fn to_json_bytes(&self) -> Res<Vec<u8>> {
        Ok(serde_json::to_vec(self)?)
    }
    pub fn from_json_bytes(bytes: &[u8]) -> Res<Self> {
        let task: Self = serde_json::from_slice(bytes)?;
        task.validate()?;
        Ok(task)
    }
    /// External deserialization boundary: rejects `..` traversal, bad `snapshot_id`, and invalid projections.
    pub fn validate(&self) -> Res<(SchemaRef, Vec<usize>)> {
        let bad = QueryError::InvalidScanTask;
        if self.snapshot_id <= 0
            || self.projection_field_ids.is_empty()
            || self.row_groups.is_some()
        {
            return Err(bad("invalid snapshot_id, projection, or row_groups".into()));
        }
        for u in [&self.file_path, &self.metadata_location] {
            let raw = u.split(['?', '#']).next().unwrap_or(u);
            let low = raw.to_ascii_lowercase();
            let bad_seg = u.trim().is_empty()
                || raw.split(['/', '\\']).any(|s| s == "..")
                || ["%2e%2e", ".%2e", "%2e."].iter().any(|p| low.contains(p));
            let parsed = Url::parse(u).ok();
            let ok = !bad_seg
                && parsed
                    .is_some_and(|x| !x.path_segments().is_some_and(|mut s| s.any(|p| p == "..")));
            if !ok {
                return Err(bad("invalid uri".into()));
            }
        }
        let isc: IceSchema =
            serde_json::from_str(&self.iceberg_schema_json).map_err(|e| bad(e.to_string()))?;
        let arrow = Arc::new(schema_to_arrow_schema(&isc)?);
        let (mut seen, mut proj) = (HashSet::new(), Vec::new());
        for &id in &self.projection_field_ids {
            if !seen.insert(id) {
                return Err(bad(format!("dup field_id {id}")));
            }
            let pos = arrow.fields().iter().position(|f| fid(f) == Some(id));
            proj.push(pos.ok_or_else(|| bad(format!("unknown field_id {id}")))?);
        }
        Ok((arrow, proj))
    }
}

#[async_trait]
pub trait ExecutionBackend: Send + Sync {
    async fn execute_tasks(&self, tasks: Vec<ScanTask>) -> Res<BatchStream>;
}

#[derive(Debug, Clone)]
pub struct EmbeddedBackend(
    pub(crate) Arc<TaskContext>,
    pub(crate) ObjectStoreResolver,
    pub(crate) Arc<MetadataCache>,
    pub(crate) usize,
);

#[async_trait]
impl ExecutionBackend for EmbeddedBackend {
    async fn execute_tasks(&self, tasks: Vec<ScanTask>) -> Res<BatchStream> {
        if tasks.is_empty() {
            return Err(QueryError::InvalidScanTask("empty task list".into()));
        }
        let mut val = Vec::with_capacity(tasks.len());
        for t in tasks {
            let (s, p) = t.validate()?;
            val.push((t, s, p));
        }
        let out_schema = Arc::new(val[0].1.project(&val[0].2)?);
        let (ctx, res, cache) = (Arc::clone(&self.0), self.1.clone(), Arc::clone(&self.2));
        let st = futures::stream::iter(val)
            .map(move |(t, s, p)| -> DfResult<BatchStream> {
                let f = [(t.file_path.as_str(), t.file_size_bytes)];
                let plan = build_scan(&f, s, Some(p), None, None, (&res, &cache))?;
                execute_stream(plan, Arc::clone(&ctx))
            })
            .try_flatten_unordered(Some(self.3));
        Ok(Box::pin(RecordBatchStreamAdapter::new(out_schema, st)))
    }
}
