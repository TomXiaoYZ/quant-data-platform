//! Snapshot-pinned Iceberg `TableProvider`, `PARQUET:field_id` evolution, `ScanTask` & `EmbeddedBackend`.

use crate::QueryError;
use arrow::array::{
    Array, ArrayRef, GenericListArray, MapArray, OffsetSizeTrait, RecordBatch, StructArray,
    new_null_array,
};
use arrow::datatypes::{DataType as DT, Field, FieldRef, Schema, SchemaRef};
use async_trait::async_trait;
use bytes::Bytes;
use chrono::{Datelike, NaiveDate};
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode};
use datafusion::common::{
    DFSchema, DataFusionError as DfErr, Result as DfResult, ScalarValue as SV,
};
use datafusion::datasource::physical_plan::{
    FileGroup, FileScanConfigBuilder, ParquetFileReaderFactory, ParquetSource,
};
use datafusion::datasource::{TableType, listing::PartitionedFile, source::DataSourceExec};
use datafusion::execution::{
    SendableRecordBatchStream as BatchStream, TaskContext, object_store::ObjectStoreUrl,
};
use datafusion::logical_expr::{
    Cast, ColumnarValue, Expr, Operator as Op, TableProviderFilterPushDown, TryCast, and,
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
    ManifestList, PartitionField, PartitionSpec, PrimitiveLiteral as PL, PrimitiveType as PT,
    Schema as IceSchema, SchemaRef as IceSchemaRef, SnapshotRef, TableMetadata, Transform as Tr,
    Type,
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
use std::hash::{Hash, Hasher};
use std::ops::Range;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, Mutex, PoisonError};
use url::Url;
type Plan = Arc<dyn ExecutionPlan>;
type PExpr = Arc<dyn PhysicalExpr>;
type Res<T> = Result<T, QueryError>;
type Val = (Arc<dyn Any + Send + Sync>, usize);
type LruState = (HashMap<String, Val>, VecDeque<String>, usize);
type Cache = Arc<MetadataCache>;
type Resv = ObjectStoreResolver;
type TC = Arc<TaskContext>;
type PSpec = PartitionSpec;
type OsRes<T> = os::Result<T>;
type OsStream<T> = BoxStream<'static, OsRes<T>>;
type PqFut<'a, T> = BoxFuture<'a, parquet::errors::Result<T>>;
type Mp = Box<dyn os::MultipartUpload>;
type PM = ExecutionPlanMetricsSet;
type DynPq = Box<dyn AsyncFileReader + Send>;
type PFile = PartitionedFile;
type Files<'a> = &'a [(&'a str, u64)];
type OptAr<'a> = Option<&'a ArrowReaderOptions>;
fn inc(a: &AtomicU64, n: u64) {
    a.fetch_add(n, Relaxed);
}
fn inc2(a: &AtomicU64, b: &AtomicU64, n: u64) {
    inc(a, 1);
    inc(b, n);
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
            pub fn l2_hit_ratio(&self) -> f64 {
                let t = self.l2_hits + self.l2_misses;
                if t == 0 { 0.0 } else { self.l2_hits as f64 / t as f64 }
            }
        }
    };
}
define_metrics!(l1_hits l1_misses manifests_pruned manifests_kept data_files_pruned data_files_kept pruned_bytes kept_bytes object_store_bytes_read object_store_reads l2_hits l2_misses l2_hit_bytes l2_miss_bytes l2_evictions l2_corrupt_blocks l2_bypass);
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
        let (key, mut g) = (key.into(), self.lock());
        if let Some((_, old)) = g.0.remove(&key) {
            g.2 = g.2.saturating_sub(old);
            g.1.retain(|k| k != &key);
        }
        while g.0.len() >= self.0.max_entries || g.2.saturating_add(sz) > self.0.max_bytes {
            let Some(k) = g.1.pop_front() else { break };
            g.2 = g.2.saturating_sub(g.0.remove(&k).map_or(0, |(_, ev)| ev));
        }
        g.2 = g.2.saturating_add(sz);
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
    async fn put_multipart_opts(&self, l: &P, o: os::PutMultipartOptions) -> OsRes<Mp> {
        self.0.put_multipart_opts(l, o).await
    }
    async fn get_opts(&self, l: &P, o: os::GetOptions) -> OsRes<os::GetResult> {
        let r = self.0.get_opts(l, o).await?;
        let n = r.range.end.saturating_sub(r.range.start);
        inc2(
            &self.1.object_store_reads,
            &self.1.object_store_bytes_read,
            n,
        );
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
struct CachedPqFactory(Arc<dyn ObjectStore>, Cache, String);
impl ParquetFileReaderFactory for CachedPqFactory {
    fn create_reader(&self, _: usize, pf: PFile, h: Option<usize>, _: &PM) -> DfResult<DynPq> {
        let (loc, sz) = (pf.object_meta.location, pf.object_meta.size);
        let mut r = ParquetObjectReader::new(Arc::clone(&self.0), loc.clone()).with_file_size(sz);
        if let Some(x) = h {
            r = r.with_footer_size_hint(x);
        }
        let key = format!("pq:{}/{loc}:{sz}", self.2.trim_end_matches('/'));
        Ok(Box::new(CachedReader(r, Arc::clone(&self.1), key)))
    }
}
struct CachedReader(ParquetObjectReader, Cache, String);
impl AsyncFileReader for CachedReader {
    fn get_bytes(&mut self, r: Range<u64>) -> PqFut<'_, Bytes> {
        self.0.get_bytes(r)
    }
    fn get_byte_ranges(&mut self, rs: Vec<Range<u64>>) -> PqFut<'_, Vec<Bytes>> {
        self.0.get_byte_ranges(rs)
    }
    fn get_metadata<'a>(&'a mut self, _: OptAr<'a>) -> PqFut<'a, Arc<ParquetMetaData>> {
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
        let it = p.fields().iter().enumerate();
        let m = it.filter_map(|(i, f)| fid(f).map(|id| (id, i))).collect();
        Ok(Arc::new(FieldIdAdapter(l, p, m)))
    }
}
#[derive(Debug)]
struct FieldIdAdapter(SchemaRef, SchemaRef, HashMap<i32, usize>);
impl PhysicalExprAdapter for FieldIdAdapter {
    fn rewrite(&self, expr: PExpr) -> DfResult<PExpr> {
        expr.transform(|node| {
            let c = node.downcast_ref::<Column>();
            let Some(li) = c.and_then(|c| self.0.index_of(c.name()).ok()) else {
                return Ok(Transformed::no(node));
            };
            let lf = self.0.field(li);
            let pi = match (fid(lf), self.2.is_empty()) {
                (Some(id), false) => self.2.get(&id).copied(),
                _ => self.1.index_of(lf.name()).ok(),
            };
            let Some(pi) = pi else {
                return Ok(Transformed::yes(expressions::lit(SV::try_from(
                    lf.data_type(),
                )?)));
            };
            let (pf, dt) = (self.1.field(pi), lf.data_type());
            let pc: PExpr = Arc::new(Column::new(pf.name(), pi));
            let nested = matches!(
                dt,
                DT::Struct(_) | DT::List(_) | DT::LargeList(_) | DT::Map(..)
            );
            let out: PExpr = if pf.data_type() == dt {
                pc
            } else if nested {
                Arc::new(ReconcileExpr(pc, Arc::new(lf.clone())))
            } else {
                Arc::new(CastExpr::new(pc, dt.clone(), None))
            };
            Ok(Transformed::yes(out))
        })
        .data()
    }
}
#[derive(Debug, Clone, Eq)]
struct ReconcileExpr(PExpr, FieldRef);
impl PartialEq for ReconcileExpr {
    fn eq(&self, o: &Self) -> bool {
        self.0.eq(&o.0) && self.1 == o.1
    }
}
impl Hash for ReconcileExpr {
    fn hash<H: Hasher>(&self, s: &mut H) {
        self.0.hash(s);
        self.1.hash(s);
    }
}
impl Display for ReconcileExpr {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "reconcile({})", self.0)
    }
}
impl PhysicalExpr for ReconcileExpr {
    fn return_field(&self, _: &Schema) -> DfResult<FieldRef> {
        Ok(Arc::clone(&self.1))
    }
    fn evaluate(&self, batch: &RecordBatch) -> DfResult<ColumnarValue> {
        let dt = self.1.data_type();
        match self.0.evaluate(batch)? {
            ColumnarValue::Array(a) => Ok(ColumnarValue::Array(reconcile_array(&a, dt)?)),
            ColumnarValue::Scalar(v) => {
                let a = reconcile_array(&v.to_array_of_size(1)?, dt)?;
                Ok(ColumnarValue::Scalar(SV::try_from_array(&a, 0)?))
            }
        }
    }
    fn children(&self) -> Vec<&PExpr> {
        vec![&self.0]
    }
    fn with_new_children(self: Arc<Self>, ch: Vec<PExpr>) -> DfResult<PExpr> {
        let [c]: [PExpr; 1] = ch
            .try_into()
            .map_err(|_| DfErr::Internal("bad child".into()))?;
        Ok(Arc::new(Self(c, Arc::clone(&self.1))))
    }
    fn fmt_sql(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        Display::fmt(self, f)
    }
}
fn dn<T: 'static>(a: &ArrayRef) -> DfResult<&T> {
    let e = || DfErr::Internal("array type mismatch".into());
    a.as_any().downcast_ref().ok_or_else(e)
}
fn rec_list<O: OffsetSizeTrait>(a: &ArrayRef, df: &FieldRef) -> DfResult<ArrayRef> {
    let la = dn::<GenericListArray<O>>(a)?;
    let v = reconcile_array(la.values(), df.data_type())?;
    let (o, n) = (la.offsets().clone(), la.nulls().cloned());
    let out = GenericListArray::<O>::try_new(df.clone(), o, v, n)?;
    Ok(Arc::new(out))
}
fn reconcile_array(arr: &ArrayRef, target: &DT) -> DfResult<ArrayRef> {
    match (target, arr.data_type()) {
        (t, s) if t == s => Ok(Arc::clone(arr)),
        (DT::Struct(df), DT::Struct(sf)) => {
            let sa = dn::<StructArray>(arr)?;
            let by_id: HashMap<_, _> = sf
                .iter()
                .enumerate()
                .filter_map(|(i, f)| Some((fid(f)?, i)))
                .collect();
            let mut kids = Vec::with_capacity(df.len());
            for d in df {
                let idx = match (fid(d), by_id.is_empty()) {
                    (Some(id), false) => by_id.get(&id).copied(),
                    _ => sf.iter().position(|f| f.name() == d.name()),
                };
                kids.push(match idx {
                    Some(i) => reconcile_array(&sa.columns()[i], d.data_type())?,
                    None if d.is_nullable() => new_null_array(d.data_type(), arr.len()),
                    None => return Err(DfErr::Plan(format!("missing `{}`", d.name()))),
                });
            }
            let out = StructArray::try_new(df.clone(), kids, sa.nulls().cloned())?;
            Ok(Arc::new(out))
        }
        (DT::List(df), DT::List(_)) => rec_list::<i32>(arr, df),
        (DT::LargeList(df), DT::LargeList(_)) => rec_list::<i64>(arr, df),
        (DT::Map(df, sorted), DT::Map(_, _)) => {
            let ma = dn::<MapArray>(arr)?;
            let e: ArrayRef = Arc::new(ma.entries().clone());
            let sa = dn::<StructArray>(&reconcile_array(&e, df.data_type())?)?.clone();
            let (o, n) = (ma.offsets().clone(), ma.nulls().cloned());
            Ok(Arc::new(MapArray::try_new(df.clone(), o, sa, n, *sorted)?))
        }
        _ => Ok(arrow::compute::cast(arr, target)?),
    }
}
fn fid(f: &Field) -> Option<i32> {
    f.metadata().get("PARQUET:field_id")?.parse().ok()
}
type Meta = Arc<TableMetadata>;
type Snap = Option<SnapshotRef>;
/// Snapshot-pinned DataFusion [`TableProvider`] over an Apache Iceberg v2 table.
#[derive(Debug, Clone)]
pub struct IcebergTableProvider(
    String,
    String,
    Meta,
    Snap,
    IceSchemaRef,
    SchemaRef,
    Resv,
    Cache,
);
impl IcebergTableProvider {
    pub fn try_new(
        fqn: impl Into<String>,
        loc: impl Into<String>,
        meta: Arc<TableMetadata>,
        sel: &SnapshotSelector,
        res: Resv,
        cache: Cache,
    ) -> Res<Self> {
        use SnapshotSelector as S;
        let miss = || QueryError::SnapshotNotFound(format!("{sel:?}"));
        let snap = match sel {
            S::Main => meta.current_snapshot().cloned(),
            S::SnapshotId(id) => Some(meta.snapshot_by_id(*id).cloned().ok_or_else(miss)?),
            S::Branch(n) | S::Tag(n) => Some(meta.snapshot_for_ref(n).cloned().ok_or_else(miss)?),
        };
        let sid = snap.as_ref().and_then(|s| s.schema_id());
        let isc = match (sel, sid.and_then(|i| meta.schema_by_id(i))) {
            (S::Main, _) | (_, None) => meta.current_schema(),
            (_, Some(s)) => s,
        }
        .clone();
        let ar = Arc::new(schema_to_arrow_schema(&isc)?);
        let (f, l) = (fqn.into(), loc.into());
        Ok(Self(f, l, meta, snap, isc, ar, res, cache))
    }
    pub fn snapshot_id(&self) -> Option<i64> {
        self.3.as_ref().map(|s| s.snapshot_id())
    }
    pub fn snapshot(&self) -> Option<&SnapshotRef> {
        self.3.as_ref()
    }
    pub fn metadata(&self) -> &Arc<TableMetadata> {
        &self.2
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
        let ml = load_cached((&self.6, &self.7), ("ml", snap.manifest_list()), p).await?;
        let (met, isc, mut kept) = (self.7.metrics(), &self.4, Vec::new());
        for mf in ml.entries() {
            if mf.content != ManifestContentType::Data {
                return Err(QueryError::Iceberg(iceberg::Error::new(
                    iceberg::ErrorKind::FeatureUnsupported,
                    format!("delete manifest unsupported: {}", mf.manifest_path),
                )));
            }
            let spec = self.2.partition_spec_by_id(mf.partition_spec_id);
            if spec.is_some_and(|s| !manifest_may_match(mf, s, isc, filters)) {
                inc(&met.manifests_pruned, 1);
                continue;
            }
            inc(&met.manifests_kept, 1);
            let mp = |b: &[u8]| {
                let m = Manifest::parse_avro(b)?;
                let mut est = 0usize;
                for e in m.entries() {
                    let d = e.data_file();
                    let n =
                        d.lower_bounds().len() + d.upper_bounds().len() + d.value_counts().len();
                    let m2 = d.null_value_counts().len() + d.nan_value_counts().len();
                    est += 512 + d.file_path().len() + (n + m2) * 48;
                }
                Ok((m, est.max(b.len() * 4)))
            };
            let m = load_cached((&self.6, &self.7), ("mf", &mf.manifest_path), mp).await?;
            for e in m.entries().iter().filter(|e| e.is_alive()) {
                let (df, sz) = (e.data_file(), e.data_file().file_size_in_bytes());
                if data_file_may_match(df, spec.map(Arc::as_ref), isc, filters) {
                    inc2(&met.data_files_kept, &met.kept_bytes, sz);
                    kept.push(df.clone());
                } else {
                    inc2(&met.data_files_pruned, &met.pruned_bytes, sz);
                }
            }
        }
        Ok(kept)
    }
    /// Splits a pruned scan into deterministic, self-contained [`ScanTask`] shards.
    pub async fn plan_scan_tasks(&self, proj: Option<&[usize]>, fs: &[Expr]) -> Res<Vec<ScanTask>> {
        let bad = QueryError::InvalidScanTask;
        if !fs.is_empty() {
            return Err(bad("filtered scan tasks unsupported".into()));
        }
        let Some(sid) = self.snapshot_id() else {
            return Ok(Vec::new());
        };
        let files = self.prune_data_files(fs).await?;
        let sjson = serde_json::to_string(self.4.as_ref())?;
        let mut fids = Vec::new();
        match proj {
            Some(idx) => {
                for &i in idx {
                    fids.push(fid(self.5.field(i)).ok_or_else(|| bad(format!("col {i}")))?);
                }
            }
            None => fids.extend(self.4.as_struct().fields().iter().map(|f| f.id)),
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
    (res, cache): (&Resv, &Cache),
    (pfx, uri): (&str, &str),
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
    let (v, est) = parse(&bytes)?;
    let val = Arc::new(v);
    cache.put(key, Arc::clone(&val), est);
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
    fn supports_filters_pushdown(&self, f: &[&Expr]) -> DfResult<Vec<TableProviderFilterPushDown>> {
        Ok(vec![TableProviderFilterPushDown::Inexact; f.len()])
    }
    async fn scan(
        &self,
        st: &dyn Session,
        proj: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> DfResult<Plan> {
        let files = self.prune_data_files(filters).await.map_err(DfErr::from)?;
        if files.is_empty() {
            let s = match proj {
                Some(i) => Arc::new(self.5.project(i)?),
                None => Arc::clone(&self.5),
            };
            return Ok(Arc::new(EmptyExec::new(s)));
        }
        let dfs = DFSchema::try_from(Arc::clone(&self.5))?;
        let f = filters.iter().cloned().reduce(and);
        let pred = f.map(|e| st.create_physical_expr(e, &dfs)).transpose()?;
        let fs: Vec<_> = files
            .iter()
            .map(|d| (d.file_path(), d.file_size_in_bytes()))
            .collect();
        // DataFusion resolves every non-local scan URL through the runtime registry before the
        // reader factory runs; pin the resolver's client for each `s3://` / `gs://` authority.
        for (u, _) in fs.iter().filter(|(u, _)| !u.starts_with("file://")) {
            let p = Url::parse(u).map_err(|e| QueryError::Storage(e.to_string()))?;
            let base = Url::parse(&format!("{}://{}", p.scheme(), p.authority()))
                .map_err(|e| QueryError::Storage(e.to_string()))?;
            let store = self.6.resolve(u).map_err(QueryError::from)?.0;
            st.runtime_env().register_object_store(&base, store);
        }
        let opt = (proj.cloned(), pred, limit);
        build_scan(&fs, Arc::clone(&self.5), opt, (&self.6, &self.7)).map_err(Into::into)
    }
}
type ScanOpt = (Option<Vec<usize>>, Option<PExpr>, Option<usize>);
fn build_scan(files: Files<'_>, s: SchemaRef, opt: ScanOpt, rc: (&Resv, &Cache)) -> Res<Plan> {
    let ((proj, pred, limit), (res, cache)) = (opt, rc);
    let mut by_auth: BTreeMap<String, Vec<(&str, u64)>> = BTreeMap::new();
    for &(u, sz) in files {
        let p = Url::parse(u).map_err(|e| QueryError::Storage(e.to_string()))?;
        let k = format!("{}://{}", p.scheme(), p.authority());
        by_auth.entry(k).or_default().push((u, sz));
    }
    let mut plans = Vec::with_capacity(by_auth.len());
    for (pfx, grp) in by_auth {
        let (raw, m) = (res.resolve(grp[0].0)?.0, Arc::clone(cache.metrics()));
        let st: Arc<dyn ObjectStore> = Arc::new(MeteredObjectStore(raw, m));
        let fac = Arc::new(CachedPqFactory(st, Arc::clone(cache), pfx.clone()));
        let mut src = ParquetSource::new(Arc::clone(&s))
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
    pub(crate) TC,
    pub(crate) Resv,
    pub(crate) Cache,
    pub(crate) usize,
);
#[async_trait]
impl ExecutionBackend for EmbeddedBackend {
    async fn execute_tasks(&self, tasks: Vec<ScanTask>) -> Res<BatchStream> {
        let bad = |m: &str| QueryError::InvalidScanTask(m.into());
        if tasks.is_empty() {
            return Err(bad("empty task list"));
        }
        let mut val = Vec::with_capacity(tasks.len());
        for t in tasks {
            let (s, p) = t.validate()?;
            val.push((t, s, p));
        }
        let out_s = Arc::new(val[0].1.project(&val[0].2)?);
        if val[1..]
            .iter()
            .any(|(_, s, p)| s.project(p).ok().as_ref() != Some(&*out_s))
        {
            return Err(bad("mismatched task schema"));
        }
        let (ctx, res, cache) = (Arc::clone(&self.0), self.1.clone(), Arc::clone(&self.2));
        let st = futures::stream::iter(val)
            .map(move |(t, s, p)| -> DfResult<BatchStream> {
                let f = [(t.file_path.as_str(), t.file_size_bytes)];
                let plan = build_scan(&f, s, (Some(p), None, None), (&res, &cache))?;
                execute_stream(plan, Arc::clone(&ctx))
            })
            .try_flatten_unordered(Some(self.3));
        Ok(Box::pin(RecordBatchStreamAdapter::new(out_s, st)))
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
        (
            Some(PT::Decimal {
                precision: p,
                scale: s,
            }),
            PL::Int128(v),
        ) => SV::Decimal128(Some(*v), u8::try_from(*p).ok()?, i8::try_from(*s).ok()?),
        (_, PL::Int128(v)) => SV::Decimal128(Some(*v), 38, 0),
        _ => return None,
    })
}
fn part_src<'a>(pf: &PartitionField, s: &'a IceSchema) -> Option<(&'a str, PT)> {
    let f = (!matches!(pf.transform, Tr::Void))
        .then(|| s.as_struct().fields().iter().find(|f| f.id == pf.source_id))??;
    match pf.transform.result_type(&f.field_type).ok()? {
        Type::Primitive(pt) => Some((&f.name, pt)),
        _ => None,
    }
}
/// Level 1 pruning against Manifest-List `field 507` partition summaries.
pub fn manifest_may_match(mf: &ManifestFile, sp: &PSpec, s: &IceSchema, fs: &[Expr]) -> bool {
    let Some(sums) = &mf.partitions else {
        return true;
    };
    if fs.is_empty() || sums.len() != sp.fields().len() {
        return true;
    }
    let mut map = HashMap::new();
    for (pf, sum) in sp.fields().iter().zip(sums) {
        let Some((name, pt)) = part_src(pf, s) else {
            continue;
        };
        let d = |o: Option<&Vec<u8>>| o.and_then(|b| decode_single_value(b, &pt));
        let (lo, hi) = (d(sum.lower_bound.as_deref()), d(sum.upper_bound.as_deref()));
        let no_b = sum.lower_bound.is_none() && sum.upper_bound.is_none();
        let is_fp = matches!(pt, PT::Float | PT::Double);
        let all_n = sum.contains_null && no_b && (!is_fp || sum.contains_nan == Some(false));
        let nan = is_fp && sum.contains_nan != Some(false);
        let b = Bounds(lo, hi, sum.contains_null, all_n, nan, pf.transform);
        map.insert(name.to_owned(), b);
    }
    fs.iter().all(|f| eval_expr(f, &map))
}
/// Level 2 pruning against Manifest Entry partition values and `DataFile` column statistics.
pub fn data_file_may_match(df: &DataFile, sp: Option<&PSpec>, s: &IceSchema, fs: &[Expr]) -> bool {
    if fs.is_empty() {
        return true;
    }
    let mut map = HashMap::new();
    let st = |m: &HashMap<i32, Datum>, id| {
        m.get(&id)
            .and_then(|d| prim_to_sv(Some(d.data_type()), d.literal()))
    };
    let (vcs, ncs) = (df.value_counts(), df.null_value_counts());
    for f in s.as_struct().fields() {
        let (lo, hi) = (st(df.lower_bounds(), f.id), st(df.upper_bounds(), f.id));
        let (ns, vs) = (
            ncs.get(&f.id).copied(),
            vcs.get(&f.id).copied().unwrap_or(df.record_count()),
        );
        let all_n = ns.is_some_and(|n| vs > 0 && n >= vs);
        let fp = matches!(*f.field_type, Type::Primitive(PT::Float | PT::Double));
        let nan = fp && df.nan_value_counts().get(&f.id).is_none_or(|&n| n > 0);
        if lo.is_some() || hi.is_some() || ns.is_some() {
            let b = Bounds(lo, hi, ns.is_none_or(|n| n > 0), all_n, nan, Tr::Identity);
            map.insert(f.name.clone(), b);
        }
    }
    let parts = sp
        .into_iter()
        .flat_map(|p| p.fields().iter().zip(df.partition().fields()));
    for (pf, pv) in parts {
        let Some((name, pt)) = part_src(pf, s) else {
            continue;
        };
        let v = pv.as_ref().and_then(|l| match l {
            Literal::Primitive(p) => prim_to_sv(Some(&pt), p),
            _ => None,
        });
        let nan = v.as_ref().is_some_and(is_nan_sv);
        if matches!(pf.transform, Tr::Identity) || !map.contains_key(name) {
            let b = Bounds(v.clone(), v, pv.is_none(), pv.is_none(), nan, pf.transform);
            map.insert(name.to_owned(), b);
        }
    }
    fs.iter().all(|f| eval_expr(f, &map))
}
fn col_of(e: &Expr) -> Option<&str> {
    match e {
        Expr::Column(c) => Some(c.name()),
        _ => None,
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
    use Op::{Eq, Gt, GtEq, Lt, LtEq, NotEq};
    use Ordering as O;
    if !matches!(op, Eq | NotEq | Lt | LtEq | Gt | GtEq) {
        return true;
    }
    let Some(b) = map.get(col) else { return true };
    if raw.is_null() || b.3 {
        return false;
    }
    if is_nan_sv(raw) {
        return op != Eq || b.4;
    }
    let Some(lit) = project_lit(raw, b.5) else {
        return true;
    };
    let (op, rel) = match b.5 {
        Tr::Identity => (op, false),
        Tr::Year | Tr::Month | Tr::Day | Tr::Truncate(_) => match op {
            Lt => (LtEq, true),
            Gt => (GtEq, true),
            NotEq => return true,
            o => (o, false),
        },
        _ => return true,
    };
    let clo = b.0.as_ref().and_then(|lo| cmp_sv(&lit, lo));
    let chi = b.1.as_ref().and_then(|hi| cmp_sv(&lit, hi));
    match op {
        Eq => clo != Some(O::Less) && chi != Some(O::Greater),
        NotEq if !rel => clo != Some(O::Equal) || chi != Some(O::Equal) || b.2 || b.4,
        Lt => clo.is_none_or(|c| c == O::Greater),
        LtEq => clo != Some(O::Less),
        Gt => b.4 || chi.is_none_or(|c| c == O::Less),
        GtEq => b.4 || chi != Some(O::Greater),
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
        (SV::Float64(Some(x)), SV::Float64(Some(y))) => {
            if x.is_nan() || y.is_nan() {
                None
            } else {
                x.partial_cmp(&y)
            }
        }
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
/// Stateless [`StreamTailProvider`]: exactly-once union of a pinned Iceberg snapshot and the WAL
/// segments not yet folded into it, with cross-boundary bitemporal revision dedup.
///
/// Visibility: for the pinned snapshot `S` with watermark `H(S)` (snapshot summary `qdp.wal-hw`),
/// the provider reads exactly the segments `H(S) < seq <= upto` from `stream_wal_segments`. The
/// metadata location must be read before the segment index, so a fold committing `S'` concurrently
/// either is invisible (segments still read hot) or visible together with its watermark (segments
/// skipped) — never both, never neither. Object access is point `GET` only, never `LIST`.
mod stream_tail {
    use crate::{IcebergTableProvider, QueryEngine, QueryError, SnapshotSelector};
    use arrow::datatypes::SchemaRef;
    use arrow::datatypes::{DataType as DT, TimeUnit};
    use async_trait::async_trait;
    use datafusion::catalog::streaming::StreamingTable;
    use datafusion::catalog::{Session, TableProvider};
    use datafusion::common::DataFusionError;
    use datafusion::common::{Column, Result as DfResult, ScalarValue as SV};
    use datafusion::datasource::TableType;
    use datafusion::execution::session_state::SessionState;
    use datafusion::execution::{SendableRecordBatchStream, TaskContext};
    use datafusion::functions_window::expr_fn::row_number;
    use datafusion::logical_expr::utils::split_conjunction_owned;
    use datafusion::logical_expr::{
        BinaryExpr, Cast, Expr, ExprFunctionExt, Operator as Op, TableProviderFilterPushDown,
        TryCast, and,
    };
    use datafusion::physical_plan::ExecutionPlan;
    use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
    use datafusion::physical_plan::streaming::PartitionStream;
    use datafusion::prelude::{SessionContext, ident, lit};
    use futures::{StreamExt, TryStreamExt};
    use qdp_catalog::{
        CatalogStore, StreamTableSpec, WalSegment, check_contiguous, read_wal_segment,
        wal_high_watermark,
    };
    use std::sync::Arc;
    type Res<T> = Result<T, QueryError>;
    const RN: &str = "__qdp_stream_rn";

    /// Cold snapshot plus hot WAL tail of one stream table, pinned at construction.
    #[derive(Debug, Clone)]
    pub struct StreamTailProvider {
        cold: Arc<IcebergTableProvider>,
        spec: StreamTableSpec,
        hw: i64,
        segs: Vec<WalSegment>,
        res: qdp_catalog::ObjectStoreResolver,
    }

    impl StreamTailProvider {
        /// Pins `(snapshot of metadata_location, WAL segments H < seq <= upto)`; `upto = None` takes every
        /// registered segment. `wal_fqn` is the lake table name used by `stream_wal_segments`. Fails
        /// closed on a non-stream table, a gap in the segment sequence, or segments missing below `upto`.
        pub async fn open(
            eng: &QueryEngine,
            store: &CatalogStore,
            wal_fqn: &str,
            metadata_location: &str,
            upto: Option<i64>,
        ) -> Res<Self> {
            let sel = SnapshotSelector::Main;
            let cold = eng
                .iceberg_table_provider(wal_fqn, metadata_location, &sel)
                .await?;
            let spec = StreamTableSpec::from_properties(cold.metadata().properties()).ok_or_else(
                || QueryError::SnapshotNotFound(format!("{wal_fqn} is not a stream table")),
            )?;
            let hw = wal_high_watermark(cold.snapshot().map(AsRef::as_ref));
            let segs = store.wal_segments_after(wal_fqn, hw, upto).await?;
            check_contiguous(hw, &segs)?;
            let top = segs.last().map_or(hw, |s| s.seq);
            if upto.is_some_and(|u| u > hw && u != top) {
                let msg = format!("{wal_fqn}: pinned WAL upto {upto:?} but only {top} is readable");
                return Err(QueryError::Storage(msg));
            }
            let res = eng.2.clone();
            Ok(Self {
                cold,
                spec,
                hw,
                segs,
                res,
            })
        }
        pub fn snapshot_id(&self) -> Option<i64> {
            self.cold.snapshot_id()
        }
        /// Watermark of the pinned snapshot.
        pub fn snapshot_wal_hw(&self) -> i64 {
            self.hw
        }
        /// Highest WAL `seq` this view reads (the snapshot watermark when the tail is empty).
        pub fn wal_upto(&self) -> i64 {
            self.segs.last().map_or(self.hw, |s| s.seq)
        }
        pub fn wal_segments(&self) -> &[WalSegment] {
            &self.segs
        }
        /// Exactly the cold Parquet files and hot WAL segments a `scan` with `filters` reads, as
        /// `(uri, bytes)` in that order.
        pub async fn scan_files(&self, filters: &[Expr]) -> Res<Vec<(String, u64)>> {
            let safe = self.safe_filters(filters);
            let cold = self.cold.prune_data_files(&safe).await?;
            let mut out: Vec<_> = (cold.iter())
                .map(|d| (d.file_path().to_owned(), d.file_size_in_bytes()))
                .collect();
            out.extend(self.hot(&safe).map(|s| (s.uri.clone(), s.byte_size as u64)));
            Ok(out)
        }
        /// Conjuncts that may run before dedup without changing its result: as-of upper bounds on
        /// the availability column (rewritten canonically, see [`Self::pit_filters`]) and primary-key
        /// predicates built only from columns, literals, comparisons, `IN`, `BETWEEN`, `IS [NOT]
        /// NULL`, `AND` and `OR` (no arithmetic, casts or function calls that could fail per row).
        fn safe_filters(&self, filters: &[Expr]) -> Vec<Expr> {
            let pk = &self.spec.primary_key;
            let parts = filters.iter().cloned().flat_map(split_conjunction_owned);
            parts
                .filter_map(|e| {
                    let refs = e.column_refs();
                    let pure_pk =
                        !refs.is_empty() && refs.iter().all(|c| pk.contains(&c.name)) && pure(&e);
                    self.pit_bound(&e).or(pure_pk.then_some(e))
                })
                .collect()
        }
        /// The availability upper bounds among `filters`, rewritten as `available_at <= literal`:
        /// `col < | <= lit`, the mirrored `lit > | >= col`, monotone `CAST` / `TRY_CAST` between
        /// timestamps and `BIGINT` on either side, plus `col IS NOT NULL`. Nothing else is returned,
        /// so a gateway can run exactly these below its clip barrier.
        pub fn pit_filters(&self, filters: &[Expr]) -> Vec<Expr> {
            let parts = filters
                .iter()
                .flat_map(|f| split_conjunction_owned(f.clone()));
            parts.filter_map(|e| self.pit_bound(&e)).collect()
        }
        fn pit_bound(&self, e: &Expr) -> Option<Expr> {
            let av = &self.spec.available_at_col;
            let column = Expr::Column(Column::from_name(av));
            if let Expr::IsNotNull(x) = e
                && matches!(unwrap_col(x), Some((c, _)) if &c.name == av)
            {
                return Some(column.is_not_null());
            }
            let (op, x) = match e {
                Expr::Between(b) if !b.negated => {
                    let (c, scale) = unwrap_col(&b.expr)?;
                    if &c.name != av {
                        return None;
                    }
                    norm_cmp(scale, Op::LtEq, super::lit_of(&b.high)?)?
                }
                _ => match col_cmp(e)? {
                    (c, op @ (Op::LtEq | Op::Lt), x) if c == av => (op, x),
                    _ => return None,
                },
            };
            let ty = self.schema().field_with_name(av).ok()?.data_type().clone();
            let v = match ty {
                DT::Timestamp(TimeUnit::Microsecond, tz) => SV::TimestampMicrosecond(Some(x), tz),
                DT::Int64 => SV::Int64(Some(x)),
                _ => return None,
            };
            Some(if op == Op::Lt {
                column.lt(lit(v))
            } else {
                column.lt_eq(lit(v))
            })
        }
        /// Segments whose recorded event-time / availability bounds may satisfy `safe`.
        fn hot<'a>(&'a self, safe: &'a [Expr]) -> impl Iterator<Item = &'a WalSegment> + 'a {
            self.segs
                .iter()
                .filter(move |s| safe.iter().all(|e| self.seg_may_match(s, e)))
        }
        fn seg_may_match(&self, s: &WalSegment, e: &Expr) -> bool {
            let Some((c, op, x)) = col_cmp(e) else {
                return true;
            };
            let (lo, hi) = if c == self.spec.event_time_col {
                s.event_time_us
            } else if c == self.spec.available_at_col {
                s.available_at_us
            } else {
                return true;
            };
            match op {
                Op::Eq => lo <= x && x <= hi,
                Op::Lt => lo < x,
                Op::LtEq => lo <= x,
                Op::Gt => hi > x,
                Op::GtEq => hi >= x,
                _ => true,
            }
        }
    }

    /// Comparison trees over columns and literals only: they cannot raise per-row errors.
    fn pure(e: &Expr) -> bool {
        match e {
            Expr::Column(_) | Expr::Literal(..) => true,
            Expr::BinaryExpr(BinaryExpr { left, op, right }) => {
                use Op::*;
                matches!(op, Eq | NotEq | Lt | LtEq | Gt | GtEq | And | Or)
                    && pure(left)
                    && pure(right)
            }
            Expr::InList(i) => pure(&i.expr) && i.list.iter().all(pure),
            Expr::Between(b) => pure(&b.expr) && pure(&b.low) && pure(&b.high),
            Expr::IsNull(x) | Expr::IsNotNull(x) => pure(x),
            _ => false,
        }
    }
    #[derive(Clone, Copy, PartialEq, Eq)]
    enum Scale {
        Us,
        Ns,
    }
    /// Strips order-preserving casts on a microsecond column (`BIGINT`, `Timestamp(us|ns)`),
    /// rejecting lossy narrowing (`ns -> us` or `Int32`).
    fn unwrap_col(e: &Expr) -> Option<(&Column, Scale)> {
        match e {
            Expr::Column(c) => Some((c, Scale::Us)),
            Expr::Cast(Cast { expr, field }) | Expr::TryCast(TryCast { expr, field }) => {
                let (c, s) = unwrap_col(expr)?;
                match field.data_type() {
                    DT::Int64 => Some((c, s)),
                    DT::Timestamp(TimeUnit::Microsecond, _) if s == Scale::Us => {
                        Some((c, Scale::Us))
                    }
                    DT::Timestamp(TimeUnit::Nanosecond, _) => Some((c, Scale::Ns)),
                    _ => None,
                }
            }
            _ => None,
        }
    }
    /// Converts `c * 1_000 <op> ns` (where `c` is in microseconds) into an exact microsecond test.
    fn ns_cmp(op: Op, ns: i64) -> Option<(Op, i64)> {
        match op {
            Op::LtEq => Some((Op::LtEq, ns.div_euclid(1_000))),
            Op::Lt => Some((Op::LtEq, ns.checked_sub(1)?.div_euclid(1_000))),
            Op::Gt => Some((Op::Gt, ns.div_euclid(1_000))),
            Op::GtEq => Some((Op::Gt, ns.checked_sub(1)?.div_euclid(1_000))),
            Op::Eq if ns.rem_euclid(1_000) == 0 => Some((Op::Eq, ns.div_euclid(1_000))),
            _ => None,
        }
    }
    fn norm_cmp(scale: Scale, op: Op, v: SV) -> Option<(Op, i64)> {
        match (scale, v) {
            (Scale::Ns, SV::TimestampNanosecond(Some(ns), _) | SV::Int64(Some(ns))) => {
                ns_cmp(op, ns)
            }
            (Scale::Us, SV::TimestampNanosecond(Some(ns), _)) => ns_cmp(op, ns),
            (Scale::Us, SV::TimestampMicrosecond(Some(x), _) | SV::Int64(Some(x))) => Some((op, x)),
            (Scale::Us, SV::TimestampMillisecond(Some(x), _)) => Some((op, x.checked_mul(1_000)?)),
            (Scale::Us, SV::TimestampSecond(Some(x), _)) => Some((op, x.checked_mul(1_000_000)?)),
            _ => None,
        }
    }
    /// `column op x` with `x` in microseconds; `literal op column` is mirrored.
    fn col_cmp(e: &Expr) -> Option<(&str, Op, i64)> {
        let Expr::BinaryExpr(BinaryExpr { left, op, right }) = e else {
            return None;
        };
        let ((c, scale), v, op) =
            if let (Some(col), Some(v)) = (unwrap_col(left), super::lit_of(right)) {
                (col, v, *op)
            } else if let (Some(v), Some(col)) = (super::lit_of(left), unwrap_col(right)) {
                (col, v, op.swap()?)
            } else {
                return None;
            };
        let (op, x) = norm_cmp(scale, op, v)?;
        Some((c.name.as_str(), op, x))
    }

    #[async_trait]
    impl TableProvider for StreamTailProvider {
        fn schema(&self) -> SchemaRef {
            self.cold.schema()
        }
        fn table_type(&self) -> TableType {
            TableType::Base
        }
        fn supports_filters_pushdown(
            &self,
            f: &[&Expr],
        ) -> DfResult<Vec<TableProviderFilterPushDown>> {
            Ok(vec![TableProviderFilterPushDown::Inexact; f.len()])
        }
        /// Cold ∪ hot → safe (as-of) filters → keep the newest `(revision, available_at)` row per primary
        /// key → projection; every other predicate is re-applied by DataFusion above this plan.
        async fn scan(
            &self,
            st: &dyn Session,
            proj: Option<&Vec<usize>>,
            filters: &[Expr],
            limit: Option<usize>,
        ) -> DfResult<Arc<dyn ExecutionPlan>> {
            let safe = self.safe_filters(filters);
            let state = (st.as_any().downcast_ref::<SessionState>()).ok_or_else(|| {
                QueryError::InvalidScanTask("stream scan needs a SessionState".into())
            })?;
            let ctx = SessionContext::new_with_state(state.clone());
            let schema = self.schema();
            let hot: Vec<WalSegment> = self.hot(&safe).cloned().collect();
            let mut df = ctx.read_table(Arc::clone(&self.cold) as _)?;
            if !hot.is_empty() {
                let tail = WalTail(Arc::clone(&schema), hot, self.res.clone());
                let t = StreamingTable::try_new(Arc::clone(&schema), vec![Arc::new(tail)])?;
                df = df.union(ctx.read_table(Arc::new(t))?)?;
            }
            if let Some(f) = safe.into_iter().reduce(and) {
                df = df.filter(f)?;
            }
            let sp = &self.spec;
            let order =
                [&sp.revision_col, &sp.available_at_col].map(|c| ident(c).sort(false, false));
            let rn = row_number()
                .partition_by(sp.primary_key.iter().map(ident).collect())
                .order_by(order.to_vec())
                .build()?
                .alias(RN);
            df = df.window(vec![rn])?.filter(ident(RN).eq(lit(1_u64)))?;
            let all: Vec<usize> = (0..schema.fields().len()).collect();
            let cols = (proj.unwrap_or(&all).iter())
                .map(|&i| Expr::Column(Column::from_name(schema.field(i).name())));
            df = df.select(cols.collect::<Vec<_>>())?;
            if limit.is_some() {
                df = df.limit(0, limit)?;
            }
            df.create_physical_plan().await
        }
    }

    /// Hot WAL segments decoded lazily one at a time during execution, so only one segment is
    /// resident while the memory-accounted (spillable) dedup operators consume the tail.
    #[derive(Debug)]
    struct WalTail(SchemaRef, Vec<WalSegment>, qdp_catalog::ObjectStoreResolver);
    impl PartitionStream for WalTail {
        fn schema(&self) -> &SchemaRef {
            &self.0
        }
        fn execute(&self, _: Arc<TaskContext>) -> SendableRecordBatchStream {
            let (schema, res) = (Arc::clone(&self.0), self.2.clone());
            let st = futures::stream::iter(self.1.clone())
                .then(move |seg| {
                    let (schema, res) = (Arc::clone(&schema), res.clone());
                    async move {
                        let (os, path) = res.resolve(&seg.uri).map_err(QueryError::from)?;
                        let b = read_wal_segment(os.as_ref(), &path, &seg, &schema).await;
                        let b = b.map_err(QueryError::from)?;
                        Ok::<_, DataFusionError>(futures::stream::iter(b.into_iter().map(Ok)))
                    }
                })
                .try_flatten();
            Box::pin(RecordBatchStreamAdapter::new(Arc::clone(&self.0), st))
        }
    }
}
pub use stream_tail::StreamTailProvider;
