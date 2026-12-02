//! Pure-Rust Apache DataFusion query engine for the QDP Apache Iceberg v2 lakehouse.

pub mod asof;
pub mod cache;
pub mod provider;
pub mod pruning;
pub mod udf;

pub use asof::{AsofJoinConfig, AsofSortMergeExec};
pub use cache::{
    CacheConfig, MetadataCache, MeteredObjectStore, QueryMetrics, QueryMetricsSnapshot,
};
pub use provider::{
    EmbeddedBackend, ExecutionBackend, FieldIdExprAdapterFactory, IcebergTableProvider, ScanTask,
    SnapshotSelector,
};
pub use pruning::{data_file_may_match, decode_single_value, manifest_may_match};
pub use sql_guard::validate_read_only_sql;
pub use udf::{
    cast_decimal_half_up, ny_trading_day, qdp_cast_decimal_half_up_udf, qdp_ny_trading_day_udf,
};

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use datafusion::error::DataFusionError;
use datafusion::execution::disk_manager::{DiskManagerBuilder, DiskManagerMode};
use datafusion::execution::memory_pool::FairSpillPool;
use datafusion::execution::runtime_env::{RuntimeEnv, RuntimeEnvBuilder};
use datafusion::execution::{SendableRecordBatchStream, session_state::SessionStateBuilder};
use datafusion::physical_plan::{ExecutionPlan, execute_stream, stream::RecordBatchStreamAdapter};
use datafusion::prelude::{SessionConfig, SessionContext};
use futures::TryStreamExt;
use iceberg::spec::TableMetadata;
use qdp_catalog::ObjectStoreResolver;
use thiserror::Error;
use tokio::time::{Instant, sleep_until, timeout};
use tokio_util::sync::CancellationToken;
use tracing::instrument;

use crate::provider::load_cached;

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

/// Long-lived process query engine sharing `FairSpillPool`, disk manager, and L1 metadata cache.
#[derive(Debug, Clone)]
pub struct QueryEngine {
    cfg: QueryEngineConfig,
    runtime: Arc<RuntimeEnv>,
    resolver: ObjectStoreResolver,
    cache: Arc<MetadataCache>,
}

impl QueryEngine {
    pub fn try_new(
        cfg: QueryEngineConfig,
        resolver: ObjectStoreResolver,
    ) -> Result<Self, QueryError> {
        let mode = DiskManagerMode::Directories(vec![cfg.spill_dir.clone()]);
        let dm = DiskManagerBuilder::default().with_mode(mode);
        let pool = Arc::new(FairSpillPool::new(cfg.memory_limit_bytes));
        let runtime = RuntimeEnvBuilder::new()
            .with_memory_pool(pool)
            .with_disk_manager_builder(dm)
            .build_arc()?;
        let cache = Arc::new(MetadataCache::new(cfg.cache.clone(), Arc::default()));
        Ok(Self {
            cfg,
            runtime,
            resolver,
            cache,
        })
    }
    pub fn metrics(&self) -> &Arc<QueryMetrics> {
        self.cache.metrics()
    }
    pub fn metrics_snapshot(&self) -> QueryMetricsSnapshot {
        self.cache.metrics().snapshot()
    }
    pub fn new_session(&self) -> SessionContext {
        let (mem, parts) = (
            self.cfg.memory_limit_bytes,
            self.cfg.target_partitions.max(1),
        );
        let bs = if mem <= (128 << 20) {
            self.cfg.batch_size.min(1_024)
        } else {
            self.cfg.batch_size
        };
        let mut cfg = SessionConfig::new()
            .with_batch_size(bs)
            .with_target_partitions(parts);
        let ex = &mut cfg.options_mut().execution;
        ex.sort_spill_reservation_bytes = (mem / (parts * 32)).clamp(256 << 10, 10 << 20);
        ex.parquet.pushdown_filters = true;
        ex.parquet.reorder_filters = true;
        ex.parquet.enable_page_index = true;
        ex.parquet.pruning = true;
        ex.parquet.bloom_filter_on_read = true;
        let state = SessionStateBuilder::new()
            .with_default_features()
            .with_config(cfg)
            .with_runtime_env(Arc::clone(&self.runtime))
            .build();
        let ctx = SessionContext::new_with_state(state);
        ctx.register_udf(qdp_cast_decimal_half_up_udf());
        ctx.register_udf(qdp_ny_trading_day_udf());
        ctx
    }
    pub async fn iceberg_table_provider(
        &self,
        fqn: impl Into<String>,
        loc: &str,
        sel: &SnapshotSelector,
    ) -> Result<Arc<IcebergTableProvider>, QueryError> {
        let p = |b: &[u8]| Ok(serde_json::from_slice::<TableMetadata>(b)?);
        let meta = load_cached(&self.resolver, &self.cache, "tm", loc, p).await?;
        let (r, c) = (self.resolver.clone(), Arc::clone(&self.cache));
        Ok(Arc::new(IcebergTableProvider::try_new(
            fqn, loc, meta, sel, r, c,
        )?))
    }
    pub fn embedded_backend(&self) -> EmbeddedBackend {
        EmbeddedBackend(
            self.new_session().task_ctx(),
            self.resolver.clone(),
            Arc::clone(&self.cache),
            self.cfg.target_partitions.max(1),
        )
    }
    pub fn optimize_physical_plan(
        &self,
        ctx: &SessionContext,
        mut plan: Arc<dyn ExecutionPlan>,
    ) -> Result<Arc<dyn ExecutionPlan>, QueryError> {
        let st = ctx.state();
        for rule in st.physical_optimizers() {
            plan = rule.optimize(plan, st.config_options())?;
        }
        Ok(plan)
    }
    #[instrument(name = "qdp.query.execute", skip(self, ctx, cancel))]
    pub async fn execute_sql(
        &self,
        ctx: &SessionContext,
        sql: &str,
        cancel: Option<CancellationToken>,
    ) -> Result<SendableRecordBatchStream, QueryError> {
        validate_read_only_sql(sql)?;
        let t = self.cfg.query_timeout;
        let plan = timeout(t, async {
            ctx.sql(sql).await?.create_physical_plan().await
        })
        .await
        .map_err(|_| QueryError::Timeout)??;
        self.execute_plan(ctx, plan, cancel)
    }
    pub fn execute_plan(
        &self,
        ctx: &SessionContext,
        plan: Arc<dyn ExecutionPlan>,
        cancel: Option<CancellationToken>,
    ) -> Result<SendableRecordBatchStream, QueryError> {
        let inner = execute_stream(plan, ctx.task_ctx())?;
        let schema = inner.schema();
        let deadline = Instant::now() + self.cfg.query_timeout;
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
    use datafusion::sql::parser::{DFParser, Statement as DFStmt};
    use datafusion::sql::sqlparser::ast::{Query, SetExpr, Statement as SqlStmt};

    use crate::QueryError::{self, InvalidSql, ReadOnlyViolation as Ro};

    /// External SQL boundary: admits one read-only `SELECT`/`WITH ... SELECT` (or `EXPLAIN`).
    pub fn validate_read_only_sql(sql: &str) -> Result<(), QueryError> {
        let s = sql.trim();
        if s.is_empty() {
            return Err(Ro("empty SQL".into()));
        }
        let stmts = DFParser::parse_sql(s).map_err(|e| InvalidSql(e.to_string()))?;
        if stmts.len() != 1 {
            return Err(Ro(format!("got {} statements", stmts.len())));
        }
        let mut cur = &stmts[0];
        while let DFStmt::Explain(ex) = cur {
            cur = &ex.statement;
        }
        match cur {
            DFStmt::Statement(st) => check_sql(st),
            o => Err(Ro(format!("disallowed: {o}"))),
        }
    }
    fn check_sql(stmt: &SqlStmt) -> Result<(), QueryError> {
        match stmt {
            SqlStmt::Query(q) => check_q(q),
            SqlStmt::Explain { statement, .. } => check_sql(statement),
            o => Err(Ro(format!("disallowed SQL: {o}"))),
        }
    }
    fn check_q(q: &Query) -> Result<(), QueryError> {
        for cte in q.with.iter().flat_map(|w| &w.cte_tables) {
            check_q(&cte.query)?;
        }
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
