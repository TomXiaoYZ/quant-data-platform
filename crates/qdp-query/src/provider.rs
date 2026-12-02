//! Snapshot-pinned Iceberg `TableProvider`, `PARQUET:field_id` evolution, `ScanTask` & `EmbeddedBackend`.

use crate::QueryError;
use arrow::datatypes::{Field, SchemaRef};
use async_trait::async_trait;
use bytes::Bytes;
use chrono::{Datelike, NaiveDate};
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode};
use datafusion::common::{DFSchema, DataFusionError, Result as DfResult, ScalarValue as SV};
use datafusion::datasource::physical_plan::{
    FileGroup, FileScanConfigBuilder, ParquetFileReaderFactory, ParquetSource,
};
use datafusion::datasource::{TableType, listing::PartitionedFile, source::DataSourceExec};
use datafusion::execution::{
    SendableRecordBatchStream as BatchStream, TaskContext, object_store::ObjectStoreUrl,
};
use datafusion::logical_expr::{
    Cast, Expr, Operator as Op, TableProviderFilterPushDown, TryCast, and,
};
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
    DataFile, Datum, FormatVersion, Literal, Manifest, ManifestContentType, ManifestFile,
    ManifestList, PartitionSpec, PrimitiveLiteral as PL, PrimitiveType as PT, Schema as IceSchema,
    SchemaRef as IceSchemaRef, SnapshotRef, TableMetadata, Transform as Tr, Type,
};
use object_store::{self as os, ObjectStore, ObjectStoreExt, path::Path as P};
use parquet::arrow::arrow_reader::ArrowReaderOptions;
use parquet::arrow::async_reader::{AsyncFileReader, ParquetObjectReader};
use parquet::file::metadata::{PageIndexPolicy, ParquetMetaData};
use qdp_catalog::ObjectStoreResolver;
use serde::{Deserialize, Serialize};
use std::any::Any;
use std::cmp::Ordering;
use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::fmt::{self, Display};
use std::ops::Range;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, Mutex, PoisonError};
use url::Url;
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
                let lit = expressions::lit(SV::try_from(lf.data_type())?);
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
pub struct IcebergTableProvider(
    String,
    String,
    Arc<TableMetadata>,
    Option<SnapshotRef>,
    IceSchemaRef,
    SchemaRef,
    ObjectStoreResolver,
    Arc<MetadataCache>,
);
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
        let ischema = match sel {
            SnapshotSelector::Main => meta.current_schema().clone(),
            _ => snap
                .as_ref()
                .and_then(|s| s.schema_id())
                .and_then(|i| meta.schema_by_id(i))
                .unwrap_or_else(|| meta.current_schema())
                .clone(),
        };
        let arrow = Arc::new(schema_to_arrow_schema(&ischema)?);
        Ok(Self(
            fqn.into(),
            meta_loc.into(),
            meta,
            snap,
            ischema,
            arrow,
            res,
            cache,
        ))
    }
    pub fn snapshot_id(&self) -> Option<i64> {
        self.3.as_ref().map(|s| s.snapshot_id())
    }
    /// Level 1 (Manifest-List `field 507`) & Level 2 (Manifest Entry + `DataFile` bounds) pruning.
    pub async fn prune_data_files(&self, filters: &[Expr]) -> Res<Vec<DataFile>> {
        let Some(snap) = &self.3 else {
            return Ok(Vec::new());
        };
        let p = |b: &[u8]| {
            let ml = ManifestList::parse_with_version(b, FormatVersion::V2)?;
            let sz = (b.len() * 4).max(ml.entries().len() * 512);
            Ok((ml, sz))
        };
        let ml = load_cached(&self.6, &self.7, "ml", snap.manifest_list(), p).await?;
        let (met, isc, mut kept) = (self.7.metrics(), &self.4, Vec::new());
        for mf in ml
            .entries()
            .iter()
            .filter(|m| m.content == ManifestContentType::Data)
        {
            let spec = self.2.partition_spec_by_id(mf.partition_spec_id);
            if spec.is_some_and(|s| !manifest_may_match(mf, s, isc, filters)) {
                inc(&met.manifests_pruned, 1);
                continue;
            }
            inc(&met.manifests_kept, 1);
            let mp = |b: &[u8]| {
                let m = Manifest::parse_avro(b)?;
                let est: usize = m
                    .entries()
                    .iter()
                    .map(|e| {
                        let d = e.data_file();
                        let n = d.lower_bounds().len()
                            + d.upper_bounds().len()
                            + d.value_counts().len()
                            + d.null_value_counts().len()
                            + d.nan_value_counts().len();
                        512 + d.file_path().len() + n * 48
                    })
                    .sum();
                Ok((m, est.max(b.len() * 4)))
            };
            let m = load_cached(&self.6, &self.7, "mf", &mf.manifest_path, mp).await?;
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
        if !fs.is_empty() {
            return Err(QueryError::InvalidScanTask(
                "filtered scan tasks unsupported".into(),
            ));
        }
        let Some(sid) = self.snapshot_id() else {
            return Ok(Vec::new());
        };
        let files = self.prune_data_files(fs).await?;
        let sjson = serde_json::to_string(self.4.as_ref())?;
        let mut fids = Vec::new();
        if let Some(idx) = proj {
            for &i in idx {
                let err = || QueryError::InvalidScanTask(format!("col {i}"));
                fids.push(fid(self.5.field(i)).ok_or_else(err)?);
            }
        } else {
            fids.extend(self.4.as_struct().fields().iter().map(|f| f.id));
        }
        let out = files.into_iter().enumerate().map(|(i, df)| ScanTask {
            task_id: format!("{}:{sid}:{i}", self.0),
            table_fqn: self.0.clone(),
            metadata_location: self.1.clone(),
            snapshot_id: sid,
            file_path: df.file_path().to_owned(),
            file_size_bytes: df.file_size_in_bytes(),
            record_count: df.record_count(),
            projection_field_ids: fids.clone(),
            iceberg_schema_json: sjson.clone(),
            row_groups: None,
        });
        Ok(out.collect())
    }
}
pub(crate) async fn load_cached<T: Send + Sync + 'static>(
    res: &ObjectStoreResolver,
    cache: &Arc<MetadataCache>,
    pfx: &str,
    uri: &str,
    parse: impl FnOnce(&[u8]) -> Res<(T, usize)>,
) -> Res<Arc<T>> {
    let key = format!("{pfx}:{uri}");
    if let Some(c) = cache.get::<T>(&key) {
        return Ok(c);
    }
    let (store, path) = res.resolve(uri)?;
    let ms = MeteredObjectStore(store, Arc::clone(cache.metrics()));
    let se = |e: object_store::Error| QueryError::Storage(e.to_string());
    let bytes = ms.get(&path).await.map_err(se)?.bytes().await.map_err(se)?;
    let (val, est_bytes) = parse(&bytes)?;
    let val = Arc::new(val);
    cache.put(key, Arc::clone(&val), est_bytes);
    Ok(val)
}
#[async_trait]
impl TableProvider for IcebergTableProvider {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.5)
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
                Some(i) => Arc::new(self.5.project(i)?),
                None => Arc::clone(&self.5),
            };
            return Ok(Arc::new(EmptyExec::new(s)));
        }
        let dfs = DFSchema::try_from(Arc::clone(&self.5))?;
        let pred = filters
            .iter()
            .cloned()
            .reduce(and)
            .map(|e| st.create_physical_expr(e, &dfs));
        let pred = pred.transpose()?;
        let fs: Vec<_> = files
            .iter()
            .map(|d| (d.file_path(), d.file_size_in_bytes()))
            .collect();
        let a = Arc::clone(&self.5);
        build_scan(&fs, a, proj.cloned(), pred, limit, (&self.6, &self.7)).map_err(Into::into)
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
        let p = Url::parse(u).map_err(|e| QueryError::Storage(e.to_string()))?;
        let pfx = format!("{}://{}", p.scheme(), p.authority());
        by_auth.entry(pfx).or_default().push((u, sz));
    }
    let mut plans = Vec::with_capacity(by_auth.len());
    for (pfx, grp) in by_auth {
        let raw = res.resolve(grp[0].0)?.0;
        let st: Arc<dyn ObjectStore> =
            Arc::new(MeteredObjectStore(raw, Arc::clone(cache.metrics())));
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
            parts.push(PartitionedFile::new(res.resolve(u)?.1, size));
        }
        let url = match pfx.starts_with("file://") {
            true => ObjectStoreUrl::local_filesystem(),
            false => ObjectStoreUrl::parse(&pfx)?,
        };
        let cfg = FileScanConfigBuilder::new(url, Arc::new(src))
            .with_file_group(FileGroup::new(parts))
            .with_projection_indices(proj.clone())?
            .with_limit(limit)
            .with_expr_adapter(Some(Arc::new(FieldIdExprAdapterFactory)))
            .build();
        plans.push(DataSourceExec::from_data_source(cfg) as Plan);
    }
    if plans.len() == 1 {
        Ok(plans.swap_remove(0))
    } else {
        Ok(UnionExec::try_new(plans)?)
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
        let (fids, no_id) = (&self.projection_field_ids, self.snapshot_id <= 0);
        if no_id || fids.is_empty() || self.row_groups.is_some() {
            return Err(bad("invalid snapshot_id, projection, or row_groups".into()));
        }
        for u in [&self.file_path, &self.metadata_location] {
            let raw = u.split(['?', '#']).next().unwrap_or(u);
            let low = raw.to_ascii_lowercase();
            let bad_seg = u.trim().is_empty()
                || raw.split(['/', '\\']).any(|s| s == "..")
                || ["%2e%2e", ".%2e", "%2e."].iter().any(|p| low.contains(p));
            let has_dot = |x: Url| x.path_segments().is_some_and(|mut s| s.any(|p| p == ".."));
            if bad_seg || Url::parse(u).ok().is_none_or(has_dot) {
                return Err(bad("invalid uri".into()));
            }
        }
        let isc: IceSchema =
            serde_json::from_str(&self.iceberg_schema_json).map_err(|e| bad(e.to_string()))?;
        let arrow = Arc::new(schema_to_arrow_schema(&isc)?);
        let (mut seen, mut proj) = (HashSet::new(), Vec::new());
        for &id in fids {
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
        let val: Vec<_> = tasks
            .into_iter()
            .map(|t| t.validate().map(|(s, p)| (t, s, p)))
            .collect::<Res<_>>()?;
        let out_schema = Arc::new(val[0].1.project(&val[0].2)?);
        if val[1..]
            .iter()
            .any(|(_, s, p)| s.project(p).ok().as_ref() != Some(&*out_schema))
        {
            return Err(QueryError::InvalidScanTask("mismatched task schema".into()));
        }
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
type BMap = HashMap<String, Bounds>;
struct Bounds(Option<SV>, Option<SV>, bool, bool, bool, Tr);
/// Decodes Iceberg v2 Appendix D binary single-value serialization into a [`SV`].
pub fn decode_single_value(bytes: &[u8], ty: &PT) -> Option<SV> {
    let d = Datum::try_from_bytes(bytes, ty.clone()).ok()?;
    prim_to_sv(Some(d.data_type()), d.literal())
}
fn prim_to_sv(ty: Option<&PT>, lit: &PL) -> Option<SV> {
    Some(match (ty, lit) {
        (_, PL::Boolean(b)) => SV::Boolean(Some(*b)),
        (Some(PT::Date), PL::Int(v)) => SV::Date32(Some(*v)),
        (_, PL::Int(v)) => SV::Int32(Some(*v)),
        (Some(PT::Timestamp), PL::Long(v)) => SV::TimestampMicrosecond(Some(*v), None),
        (Some(PT::Timestamptz), PL::Long(v)) => {
            SV::TimestampMicrosecond(Some(*v), Some("+00:00".into()))
        }
        (_, PL::Long(v)) => SV::Int64(Some(*v)),
        (_, PL::Float(v)) => SV::Float32(Some(v.0)),
        (_, PL::Double(v)) => SV::Float64(Some(v.0)),
        (_, PL::String(s)) => SV::Utf8(Some(s.clone())),
        (Some(PT::Decimal { precision, scale }), PL::Int128(v)) => SV::Decimal128(
            Some(*v),
            u8::try_from(*precision).ok()?,
            i8::try_from(*scale).ok()?,
        ),
        (_, PL::Int128(v)) => SV::Decimal128(Some(*v), 38, 0),
        _ => return None,
    })
}
/// Level 1 pruning against Manifest-List `field 507` partition summaries.
pub fn manifest_may_match(
    mf: &ManifestFile,
    spec: &PartitionSpec,
    s: &IceSchema,
    fs: &[Expr],
) -> bool {
    let Some(sums) = &mf.partitions else {
        return true;
    };
    if fs.is_empty() || sums.len() != spec.fields().len() {
        return true;
    }
    let mut map = HashMap::new();
    for (pf, sum) in spec.fields().iter().zip(sums) {
        if matches!(pf.transform, Tr::Void) {
            continue;
        }
        let Some(src) = s.field_by_id(pf.source_id) else {
            continue;
        };
        let Ok(Type::Primitive(pt)) = pf.transform.result_type(&src.field_type) else {
            continue;
        };
        let d = |o: Option<&Vec<u8>>| o.and_then(|b| decode_single_value(b, &pt));
        let (lo, hi) = (d(sum.lower_bound.as_deref()), d(sum.upper_bound.as_deref()));
        let no_b = sum.lower_bound.is_none() && sum.upper_bound.is_none();
        let all_n = sum.contains_null && no_b && sum.contains_nan != Some(true);
        let nan = matches!(pt, PT::Float | PT::Double) && sum.contains_nan != Some(false);
        let b = Bounds(lo, hi, sum.contains_null, all_n, nan, pf.transform);
        map.insert(src.name.clone(), b);
    }
    fs.iter().all(|f| eval_expr(f, &map))
}
/// Level 2 pruning against Manifest Entry partition values and `DataFile` column statistics.
pub fn data_file_may_match(
    df: &DataFile,
    spec: Option<&PartitionSpec>,
    s: &IceSchema,
    fs: &[Expr],
) -> bool {
    if fs.is_empty() {
        return true;
    }
    let mut map = HashMap::new();
    let stat = |m: &HashMap<i32, Datum>, id| {
        m.get(&id)
            .and_then(|d| prim_to_sv(Some(d.data_type()), d.literal()))
    };
    for f in s.as_struct().fields() {
        let (lo, hi) = (stat(df.lower_bounds(), f.id), stat(df.upper_bounds(), f.id));
        let (ns, vcs) = (
            df.null_value_counts().get(&f.id).copied(),
            df.value_counts(),
        );
        let vs = vcs.get(&f.id).copied().unwrap_or(df.record_count());
        let all_n = ns.is_some_and(|n| vs > 0 && n >= vs);
        let fp = matches!(*f.field_type, Type::Primitive(PT::Float | PT::Double));
        let nan = fp && df.nan_value_counts().get(&f.id).is_none_or(|&n| n > 0);
        if lo.is_some() || hi.is_some() || ns.is_some() {
            let b = Bounds(lo, hi, ns.is_none_or(|n| n > 0), all_n, nan, Tr::Identity);
            map.insert(f.name.clone(), b);
        }
    }
    let parts = spec
        .into_iter()
        .flat_map(|sp| sp.fields().iter().zip(df.partition().fields()));
    for (pf, pv) in parts {
        let Some(src) = (!matches!(pf.transform, Tr::Void))
            .then(|| s.field_by_id(pf.source_id))
            .flatten()
        else {
            continue;
        };
        let pt = match pf.transform.result_type(&src.field_type).ok() {
            Some(Type::Primitive(p)) => Some(p),
            _ => None,
        };
        let v = pv.as_ref().and_then(|l| match l {
            Literal::Primitive(p) => prim_to_sv(pt.as_ref(), p),
            _ => None,
        });
        let nan = v.as_ref().is_some_and(is_nan_sv);
        if matches!(pf.transform, Tr::Identity) || !map.contains_key(&src.name) {
            let b = Bounds(v.clone(), v, pv.is_none(), pv.is_none(), nan, pf.transform);
            map.insert(src.name.clone(), b);
        }
    }
    fs.iter().all(|f| eval_expr(f, &map))
}
fn col_of(e: &Expr) -> Option<&str> {
    if let Expr::Column(c) = e {
        Some(c.name())
    } else {
        None
    }
}
fn lit_of(e: &Expr) -> Option<SV> {
    match e {
        Expr::Literal(v, _) => Some(v.clone()),
        Expr::Cast(Cast { expr, field }) | Expr::TryCast(TryCast { expr, field }) => {
            lit_of(expr)?.cast_to(field.data_type()).ok()
        }
        _ => None,
    }
}
fn eval_expr(e: &Expr, m: &BMap) -> bool {
    match e {
        Expr::BinaryExpr(b) if b.op == Op::And => eval_expr(&b.left, m) && eval_expr(&b.right, m),
        Expr::BinaryExpr(b) if b.op == Op::Or => eval_expr(&b.left, m) || eval_expr(&b.right, m),
        Expr::BinaryExpr(b) => {
            if let (Some(c), Some(l)) = (col_of(&b.left), lit_of(&b.right)) {
                eval_cmp(c, b.op, &l, m)
            } else if let (Some(l), Some(c)) = (lit_of(&b.left), col_of(&b.right)) {
                let r = match b.op {
                    Op::Lt => Op::Gt,
                    Op::LtEq => Op::GtEq,
                    Op::Gt => Op::Lt,
                    Op::GtEq => Op::LtEq,
                    o => o,
                };
                eval_cmp(c, r, &l, m)
            } else {
                true
            }
        }
        Expr::Between(b) if !b.negated => {
            let (Some(c), Some(lo), Some(hi)) = (col_of(&b.expr), lit_of(&b.low), lit_of(&b.high))
            else {
                return true;
            };
            eval_cmp(c, Op::GtEq, &lo, m) && eval_cmp(c, Op::LtEq, &hi, m)
        }
        Expr::InList(i) if !i.negated && !i.list.is_empty() => col_of(&i.expr).is_none_or(|c| {
            i.list
                .iter()
                .any(|x| lit_of(x).is_none_or(|l| eval_cmp(c, Op::Eq, &l, m)))
        }),
        Expr::IsNull(x) => col_of(x).and_then(|c| m.get(c)).is_none_or(|b| b.2),
        Expr::IsNotNull(x) => col_of(x).and_then(|c| m.get(c)).is_none_or(|b| !b.3),
        _ => true,
    }
}
fn is_nan_sv(v: &SV) -> bool {
    matches!(v, SV::Float32(Some(x)) if x.is_nan())
        || matches!(v, SV::Float64(Some(x)) if x.is_nan())
}
fn eval_cmp(col: &str, op: Op, raw: &SV, map: &BMap) -> bool {
    if !matches!(
        op,
        Op::Eq | Op::NotEq | Op::Lt | Op::LtEq | Op::Gt | Op::GtEq
    ) {
        return true;
    }
    let Some(b) = map.get(col) else { return true };
    if raw.is_null() || b.3 {
        return false;
    }
    if is_nan_sv(raw) {
        return op != Op::Eq || b.4;
    }
    let Some(lit) = project_lit(raw, b.5) else {
        return true;
    };
    let (op, rel) = match b.5 {
        Tr::Identity => (op, false),
        Tr::Year | Tr::Month | Tr::Day | Tr::Truncate(_) => match op {
            Op::Lt => (Op::LtEq, true),
            Op::Gt => (Op::GtEq, true),
            Op::NotEq => return true,
            o => (o, false),
        },
        _ => return true,
    };
    let clo = b.0.as_ref().and_then(|lo| cmp_sv(&lit, lo));
    let chi = b.1.as_ref().and_then(|hi| cmp_sv(&lit, hi));
    match op {
        Op::Eq => clo != Some(Ordering::Less) && chi != Some(Ordering::Greater),
        Op::NotEq if !rel => {
            clo != Some(Ordering::Equal) || chi != Some(Ordering::Equal) || b.2 || b.4
        }
        Op::Lt => clo.is_none_or(|c| c == Ordering::Greater),
        Op::LtEq => clo != Some(Ordering::Less),
        Op::Gt => b.4 || chi.is_none_or(|c| c == Ordering::Less),
        Op::GtEq => b.4 || chi != Some(Ordering::Greater),
        _ => true,
    }
}
fn project_lit(lit: &SV, t: Tr) -> Option<SV> {
    let days = || match lit {
        SV::Date32(Some(d)) => Some(*d),
        SV::TimestampMicrosecond(Some(u), _) => Some(u.div_euclid(86_400_000_000) as i32),
        _ => None,
    };
    let date = || NaiveDate::from_num_days_from_ce_opt(days()? + 719_163);
    match t {
        Tr::Identity => Some(lit.clone()),
        Tr::Day => days().map(|d| SV::Date32(Some(d))),
        Tr::Year => date().map(|d| SV::Int32(Some(d.year() - 1970))),
        Tr::Month => date().map(|d| SV::Int32(Some((d.year() - 1970) * 12 + d.month0() as i32))),
        Tr::Truncate(w) => match lit {
            SV::Utf8(Some(s)) | SV::Utf8View(Some(s)) => {
                Some(SV::Utf8(Some(s.chars().take(w as usize).collect())))
            }
            _ => None,
        },
        _ => None,
    }
}
fn cmp_sv(a: &SV, b: &SV) -> Option<Ordering> {
    let norm = |v: &SV| match v {
        SV::Int32(Some(x)) => SV::Int64(Some(i64::from(*x))),
        SV::Float32(Some(x)) => SV::Float64(Some(f64::from(*x))),
        SV::Utf8View(Some(s)) | SV::LargeUtf8(Some(s)) => SV::Utf8(Some(s.clone())),
        o => o.clone(),
    };
    match (norm(a), norm(b)) {
        (SV::TimestampMicrosecond(Some(x), t1), SV::TimestampMicrosecond(Some(y), t2)) => {
            (t1 == t2).then(|| x.cmp(&y))
        }
        (SV::Decimal128(Some(x), _, sx), SV::Decimal128(Some(y), _, sy)) => {
            let sc = |v: i128, d: i8| v.checked_mul(10i128.checked_pow(d as u32)?);
            match sx.cmp(&sy) {
                Ordering::Equal => Some(x.cmp(&y)),
                Ordering::Less => Some(sc(x, sy - sx)?.cmp(&y)),
                Ordering::Greater => Some(x.cmp(&sc(y, sx - sy)?)),
            }
        }
        (na, nb) if na.data_type() == nb.data_type() => na.partial_cmp(&nb),
        _ => None,
    }
}
