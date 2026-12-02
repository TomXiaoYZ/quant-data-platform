//! Snapshot-pinned Iceberg `TableProvider`, `PARQUET:field_id` evolution, `ScanTask` & `EmbeddedBackend`.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use arrow::datatypes::{Field, SchemaRef};
use async_trait::async_trait;
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode};
use datafusion::common::{DFSchema, DataFusionError, Result as DfResult, ScalarValue};
use datafusion::datasource::physical_plan::{FileGroup, FileScanConfigBuilder, ParquetSource};
use datafusion::datasource::{TableType, listing::PartitionedFile, source::DataSourceExec};
use datafusion::execution::{
    SendableRecordBatchStream as BatchStream, TaskContext, object_store::ObjectStoreUrl,
};
use datafusion::logical_expr::{Expr, TableProviderFilterPushDown, and};
use datafusion::physical_expr::expressions::{self, CastExpr, Column};
use datafusion::physical_expr_adapter::{PhysicalExprAdapter, PhysicalExprAdapterFactory};
use datafusion::physical_plan::{
    ExecutionPlan, PhysicalExpr, empty::EmptyExec, stream::RecordBatchStreamAdapter,
};
use futures::{StreamExt, TryStreamExt};
use iceberg::arrow::schema_to_arrow_schema;
use iceberg::spec::{
    DataFile, FormatVersion, Manifest, ManifestContentType, ManifestList, Schema as IceSchema,
    SchemaRef as IceSchemaRef, SnapshotRef, TableMetadata,
};
use object_store::{ObjectMeta, ObjectStore, ObjectStoreExt};
use qdp_catalog::ObjectStoreResolver;
use serde::{Deserialize, Serialize};
use url::Url;

use crate::QueryError;
use crate::cache::{CachedParquetReaderFactory, MetadataCache, MeteredObjectStore, inc};
use crate::pruning::{data_file_may_match, manifest_may_match};

type Plan = Arc<dyn ExecutionPlan>;
type PExpr = Arc<dyn PhysicalExpr>;
type Res<T> = Result<T, QueryError>;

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
        let m = p
            .fields()
            .iter()
            .enumerate()
            .filter_map(|(i, f)| fid(f).map(|id| (id, i)))
            .collect();
        Ok(Arc::new(FieldIdAdapter(l, p, m)))
    }
}

#[derive(Debug)]
struct FieldIdAdapter(SchemaRef, SchemaRef, HashMap<i32, usize>);
impl PhysicalExprAdapter for FieldIdAdapter {
    fn rewrite(&self, expr: PExpr) -> DfResult<PExpr> {
        expr.transform(|node| {
            let Some(c) = node.downcast_ref::<Column>() else {
                return Ok(Transformed::no(node));
            };
            let Ok(li) = self.0.index_of(c.name()) else {
                return Ok(Transformed::no(node));
            };
            let lf = self.0.field(li);
            let pi = fid(lf).and_then(|id| self.2.get(&id).copied());
            let Some(pi) = pi.or_else(|| self.1.index_of(lf.name()).ok()) else {
                return Ok(Transformed::yes(expressions::lit(ScalarValue::try_from(
                    lf.data_type(),
                )?)));
            };
            let pf = self.1.field(pi);
            let pc: PExpr = Arc::new(Column::new(pf.name(), pi));
            if pf.data_type() == lf.data_type() {
                Ok(Transformed::yes(pc))
            } else {
                Ok(Transformed::yes(Arc::new(CastExpr::new(
                    pc,
                    lf.data_type().clone(),
                    None,
                ))))
            }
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
    snap: SnapshotRef,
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
        let snap = match sel {
            SnapshotSelector::Main => meta.current_snapshot(),
            SnapshotSelector::SnapshotId(id) => meta.snapshot_by_id(*id),
            SnapshotSelector::Branch(n) | SnapshotSelector::Tag(n) => meta.snapshot_for_ref(n),
        }
        .cloned()
        .ok_or_else(|| QueryError::SnapshotNotFound(format!("{sel:?}")))?;
        let sid = snap.schema_id().and_then(|i| meta.schema_by_id(i));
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
    pub fn snapshot_id(&self) -> i64 {
        self.snap.snapshot_id()
    }
    /// Level 1 (Manifest-List `field 507`) & Level 2 (Manifest Entry + `DataFile` bounds) pruning.
    pub async fn prune_data_files(&self, filters: &[Expr]) -> Res<Vec<DataFile>> {
        let p = |b: &[u8]| Ok(ManifestList::parse_with_version(b, FormatVersion::V2)?);
        let ml = load_cached(&self.res, &self.cache, "ml", self.snap.manifest_list(), p).await?;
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
        let files = self.prune_data_files(fs).await?;
        let sjson = serde_json::to_string(self.ischema.as_ref())?;
        let mut fids = Vec::new();
        if let Some(idx) = proj {
            for &i in idx {
                fids.push(
                    fid(self.arrow.field(i))
                        .ok_or_else(|| QueryError::InvalidScanTask(format!("col {i}")))?,
                );
            }
        } else {
            fids.extend(self.ischema.as_struct().fields().iter().map(|f| f.id));
        }
        let sid = self.snapshot_id();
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
    let first = Url::parse(files[0].0).map_err(|e| QueryError::Storage(e.to_string()))?;
    let pfx = format!("{}://{}", first.scheme(), first.authority());
    let st: Arc<dyn ObjectStore> = Arc::new(MeteredObjectStore(
        res.resolve(files[0].0)?.0,
        Arc::clone(cache.metrics()),
    ));
    let fac = Arc::new(CachedParquetReaderFactory(
        st,
        Arc::clone(cache),
        pfx.clone(),
    ));
    let mut src = ParquetSource::new(schema)
        .with_pushdown_filters(true)
        .with_reorder_filters(true)
        .with_enable_page_index(true)
        .with_bloom_filter_on_read(true)
        .with_parquet_file_reader_factory(fac);
    if let Some(p) = pred {
        src = src.with_predicate(p);
    }
    let mut parts = Vec::with_capacity(files.len());
    for &(u, size) in files {
        let (_, location) = res.resolve(u)?;
        let m = ObjectMeta {
            location,
            last_modified: chrono::DateTime::UNIX_EPOCH,
            size,
            e_tag: None,
            version: None,
        };
        parts.push(PartitionedFile::from(m));
    }
    let url = match first.scheme() {
        "file" => ObjectStoreUrl::local_filesystem(),
        _ => ObjectStoreUrl::parse(&pfx)?,
    };
    let cfg = FileScanConfigBuilder::new(url, Arc::new(src))
        .with_file_group(FileGroup::new(parts))
        .with_projection_indices(proj)?
        .with_limit(limit)
        .with_expr_adapter(Some(Arc::new(FieldIdExprAdapterFactory)))
        .build();
    Ok(DataSourceExec::from_data_source(cfg))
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
        if self.snapshot_id <= 0 || self.projection_field_ids.is_empty() {
            return Err(bad("bad snapshot_id or empty projection".into()));
        }
        for u in [&self.file_path, &self.metadata_location] {
            let raw = u.split(['?', '#']).next().unwrap_or(u);
            let low = raw.to_ascii_lowercase();
            let bad_seg = u.trim().is_empty()
                || raw.split(['/', '\\']).any(|s| s == "..")
                || ["%2e%2e", ".%2e", "%2e."].iter().any(|p| low.contains(p));
            let ok = !bad_seg
                && Url::parse(u)
                    .ok()
                    .is_some_and(|x| !x.path_segments().is_some_and(|mut s| s.any(|p| p == "..")));
            if !ok {
                return Err(bad("invalid uri".into()));
            }
        }
        let isc: IceSchema =
            serde_json::from_str(&self.iceberg_schema_json).map_err(|e| bad(e.to_string()))?;
        let arrow = Arc::new(schema_to_arrow_schema(&isc)?);
        let (mut seen, mut proj) = (
            HashSet::new(),
            Vec::with_capacity(self.projection_field_ids.len()),
        );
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
            .map(move |(t, s, p)| {
                let (c, r, ca) = (Arc::clone(&ctx), res.clone(), Arc::clone(&cache));
                async move {
                    let f = [(t.file_path.as_str(), t.file_size_bytes)];
                    let plan = build_scan(&f, s, Some(p), None, None, (&r, &ca))?;
                    let bs = datafusion::physical_plan::collect(plan, c).await?;
                    Ok::<_, DataFusionError>(futures::stream::iter(bs.into_iter().map(Ok)))
                }
            })
            .buffer_unordered(self.3)
            .try_flatten();
        Ok(Box::pin(RecordBatchStreamAdapter::new(out_schema, st)))
    }
}
