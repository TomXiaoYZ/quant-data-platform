//! Pure-Rust Apache DataFusion query engine for the QDP Apache Iceberg v2 lakehouse.

pub mod asof;
pub mod l2cache;
pub mod provider;
pub mod udf;
use crate::provider::load_cached;
pub use asof::{AsofJoinConfig, AsofSortMergeExec};
use datafusion::error::DataFusionError;
use datafusion::execution::disk_manager::{DiskManagerBuilder, DiskManagerMode};
use datafusion::execution::memory_pool::FairSpillPool;
use datafusion::execution::runtime_env::{RuntimeEnv, RuntimeEnvBuilder};
use datafusion::execution::{SendableRecordBatchStream, session_state::SessionStateBuilder};
use datafusion::physical_plan::{ExecutionPlan, execute_stream, stream::RecordBatchStreamAdapter};
use datafusion::prelude::{SessionConfig, SessionContext};
use futures::TryStreamExt;
use iceberg::spec::TableMetadata;
pub use l2cache::{L2CacheConfig, NvmeBlockCacheStore, is_immutable_data_object};
pub use provider::{
    CacheConfig, EmbeddedBackend, ExecutionBackend, FieldIdExprAdapterFactory,
    IcebergTableProvider, MetadataCache, MeteredObjectStore, QueryMetrics, QueryMetricsSnapshot,
    ScanTask, SnapshotSelector, data_file_may_match, decode_single_value, manifest_may_match,
};
use qdp_catalog::ObjectStoreResolver;
pub use sql_guard::validate_read_only_sql;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
use thiserror::Error;
use tokio::time::{Instant, sleep_until, timeout};
use tokio_util::sync::CancellationToken;
use tracing::instrument;
pub use udf::{
    cast_decimal_half_up, ny_trading_day, qdp_cast_decimal_half_up_udf, qdp_ny_trading_day_udf,
};
#[derive(Debug, Error)]
pub enum QueryError {
    #[error("read-only SQL violation: {0}")]
    ReadOnlyViolation(String),
    #[error("invalid SQL syntax: {0}")]
    InvalidSql(String),
    #[error("snapshot not found: {0}")]
    SnapshotNotFound(String),
    #[error("invalid scan task: {0}")]
    InvalidScanTask(String),
    #[error("invalid decimal: {0}")]
    InvalidDecimal(String),
    #[error("query timed out")]
    Timeout,
    #[error("query cancelled")]
    Cancelled,
    #[error("catalog: {0}")]
    Catalog(#[from] qdp_catalog::CatalogError),
    #[error("iceberg: {0}")]
    Iceberg(#[from] iceberg::Error),
    #[error("arrow: {0}")]
    Arrow(#[from] arrow::error::ArrowError),
    #[error("datafusion: {0}")]
    DataFusion(#[from] DataFusionError),
    #[error("storage: {0}")]
    Storage(String),
    #[error("serde: {0}")]
    Serde(#[from] serde_json::Error),
}
impl From<QueryError> for DataFusionError {
    fn from(err: QueryError) -> Self {
        match err {
            QueryError::DataFusion(e) => e,
            other => DataFusionError::External(Box::new(other)),
        }
    }
}
#[derive(Debug, Clone)]
pub struct QueryEngineConfig {
    pub memory_limit_bytes: usize,
    pub spill_dir: PathBuf,
    pub query_timeout: Duration,
    pub batch_size: usize,
    pub target_partitions: usize,
    pub cache: CacheConfig,
}
impl QueryEngineConfig {
    pub fn with_spill_dir(spill_dir: impl Into<PathBuf>) -> Self {
        Self {
            memory_limit_bytes: 1_342_177_280,
            spill_dir: spill_dir.into(),
            query_timeout: Duration::from_secs(60),
            batch_size: 8_192,
            target_partitions: 4,
            cache: CacheConfig::default(),
        }
    }
}
type Res<T> = Result<T, QueryError>;
type Plan = Arc<dyn ExecutionPlan>;
type BatchStream = SendableRecordBatchStream;
type Cache = Arc<MetadataCache>;
type Resv = ObjectStoreResolver;
type Ctx = SessionContext;
type Tok = Option<CancellationToken>;
/// Long-lived process query engine sharing `FairSpillPool`, disk manager, and L1 metadata cache.
#[derive(Debug, Clone)]
pub struct QueryEngine(QueryEngineConfig, Arc<RuntimeEnv>, Resv, Cache);
impl QueryEngine {
    pub fn try_new(cfg: QueryEngineConfig, res: ObjectStoreResolver) -> Res<Self> {
        let dirs = DiskManagerMode::Directories(vec![cfg.spill_dir.clone()]);
        let dm = DiskManagerBuilder::default().with_mode(dirs);
        let pool = Arc::new(FairSpillPool::new(cfg.memory_limit_bytes));
        let rt = RuntimeEnvBuilder::new()
            .with_memory_pool(pool)
            .with_disk_manager_builder(dm)
            .build_arc()?;
        let cache = Arc::new(MetadataCache::new(cfg.cache.clone(), Arc::default()));
        Ok(Self(cfg, rt, res, cache))
    }
    pub fn metrics(&self) -> &Arc<QueryMetrics> {
        self.3.metrics()
    }
    pub fn metrics_snapshot(&self) -> QueryMetricsSnapshot {
        self.3.metrics().snapshot()
    }
    pub fn new_session(&self) -> SessionContext {
        let (mem, p) = (self.0.memory_limit_bytes, self.0.target_partitions.max(1));
        let cap = if mem <= 128 << 20 { 1_024 } else { usize::MAX };
        let bs = self.0.batch_size.min(cap);
        let mut cfg = SessionConfig::new()
            .with_batch_size(bs)
            .with_target_partitions(p);
        let ex = &mut cfg.options_mut().execution;
        ex.sort_spill_reservation_bytes = (mem / (p * 32)).clamp(256 << 10, 10 << 20);
        let pq = &mut ex.parquet;
        (pq.pushdown_filters, pq.reorder_filters) = (true, true);
        (pq.enable_page_index, pq.pruning, pq.bloom_filter_on_read) = (true, true, true);
        let st = SessionStateBuilder::new()
            .with_default_features()
            .with_config(cfg)
            .with_runtime_env(Arc::clone(&self.1))
            .build();
        let ctx = SessionContext::new_with_state(st);
        ctx.register_udf(qdp_cast_decimal_half_up_udf());
        ctx.register_udf(qdp_ny_trading_day_udf());
        ctx
    }
    pub async fn iceberg_table_provider(
        &self,
        fqn: impl Into<String>,
        loc: &str,
        sel: &SnapshotSelector,
    ) -> Res<Arc<IcebergTableProvider>> {
        let p = |b: &[u8]| {
            let m: TableMetadata = serde_json::from_slice(b)?;
            let sz = (b.len() * 2).max(m.snapshots().len() * 512);
            Ok((m, sz))
        };
        let meta = load_cached((&self.2, &self.3), ("tm", loc), p).await?;
        let (r, c) = (self.2.clone(), Arc::clone(&self.3));
        let tp = IcebergTableProvider::try_new(fqn, loc, meta, sel, r, c)?;
        Ok(Arc::new(tp))
    }
    pub fn embedded_backend(&self) -> EmbeddedBackend {
        let t = self.new_session().task_ctx();
        let n = self.0.target_partitions.max(1);
        EmbeddedBackend(t, self.2.clone(), Arc::clone(&self.3), n)
    }
    pub fn optimize_physical_plan(&self, ctx: &Ctx, mut plan: Plan) -> Res<Plan> {
        let st = ctx.state();
        for rule in st.physical_optimizers() {
            plan = rule.optimize(plan, st.config_options())?;
        }
        Ok(plan)
    }
    #[instrument(name = "qdp.query.execute", skip(self, ctx, cancel))]
    pub async fn execute_sql(&self, ctx: &Ctx, sql: &str, cancel: Tok) -> Res<BatchStream> {
        validate_read_only_sql(sql)?;
        let tok = cancel.unwrap_or_default();
        let fut = async { ctx.sql(sql).await?.create_physical_plan().await };
        let plan = tokio::select! {
            biased;
            () = tok.cancelled() => return Err(QueryError::Cancelled),
            res = timeout(self.0.query_timeout, fut) => res.map_err(|_| QueryError::Timeout)??,
        };
        self.execute_plan(ctx, plan, Some(tok))
    }
    pub fn execute_plan(&self, ctx: &Ctx, plan: Plan, cancel: Tok) -> Res<BatchStream> {
        let inner = execute_stream(plan, ctx.task_ctx())?;
        let (schema, deadline) = (inner.schema(), Instant::now() + self.0.query_timeout);
        let tok = cancel.unwrap_or_default();
        let guarded = futures::stream::try_unfold((inner, tok), move |(mut st, tok)| async move {
            let item = tokio::select! {
                biased;
                () = tok.cancelled() => Err(DataFusionError::from(QueryError::Cancelled)),
                () = sleep_until(deadline) => Err(DataFusionError::from(QueryError::Timeout)),
                res = st.try_next() => res,
            }?;
            Ok(item.map(|b| (b, (st, tok))))
        });
        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, guarded)))
    }
}
/// AST-level read-only SQL gate (`sql_guard`).
pub mod sql_guard {
    use crate::QueryError::{self, InvalidSql, ReadOnlyViolation as Ro};
    use datafusion::sql::parser::{DFParser, Statement as DFStmt};
    use datafusion::sql::sqlparser::ast::{Query, SetExpr, Statement as SqlStmt};
    /// External SQL boundary: admits one read-only `SELECT`/`WITH ... SELECT` (or `EXPLAIN`).
    pub fn validate_read_only_sql(sql: &str) -> Result<(), QueryError> {
        let s = sql.trim();
        let stmts = (!s.is_empty())
            .then(|| DFParser::parse_sql(s).map_err(|e| InvalidSql(e.to_string())))
            .ok_or_else(|| Ro("empty SQL".into()))??;
        let [mut cur] = stmts.iter().collect::<Vec<_>>()[..] else {
            return Err(Ro(format!("got {} statements", stmts.len())));
        };
        while let DFStmt::Explain(ex) = cur {
            cur = &ex.statement;
        }
        let DFStmt::Statement(st) = cur else {
            return Err(Ro(format!("disallowed: {cur}")));
        };
        let mut st = st.as_ref();
        while let SqlStmt::Explain { statement, .. } = st {
            st = statement.as_ref();
        }
        match st {
            SqlStmt::Query(q) => check_q(q),
            o => Err(Ro(format!("disallowed SQL: {o}"))),
        }
    }
    fn check_q(q: &Query) -> Result<(), QueryError> {
        q.with
            .iter()
            .flat_map(|w| &w.cte_tables)
            .try_for_each(|c| check_q(&c.query))?;
        check_set(&q.body)
    }
    fn check_set(body: &SetExpr) -> Result<(), QueryError> {
        match body {
            SetExpr::Select(s) if s.into.is_some() => Err(Ro("SELECT INTO forbidden".into())),
            SetExpr::Select(_) | SetExpr::Values(_) | SetExpr::Table(_) => Ok(()),
            SetExpr::Query(sub) => check_q(sub),
            SetExpr::SetOperation { left, right, .. } => check_set(left).and(check_set(right)),
            o => Err(Ro(format!("disallowed body: {o}"))),
        }
    }
}
