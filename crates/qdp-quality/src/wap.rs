//! 跨进程 Write-Audit-Publish：多 Worker 向 `audit/{run_id}` 分支提交已过快速门的文件，
//! 协调器对分支头做 DataFusion SQL 终审；任一阻断失败或查询出错即丢弃分支（fail closed），
//! 全部通过才以 `FastForwardBranch` 元数据指针零拷贝发布到 `main`。

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use arrow::array::{Array, Int64Array, RecordBatch};
use chrono::NaiveDate;
use datafusion::prelude::SessionContext;
use futures::TryStreamExt;
use qdp_catalog::{CatalogStore, LineageEdge, LineageNode};
use qdp_lake::{
    CommitOp, LakeCommitter, LakeError, ParquetWriteOptions, SqlLakeCommitter, WriterRole,
};
use qdp_query::{QueryEngine, QueryError, SnapshotSelector};
use serde::Serialize;
use serde_json::json;
use uuid::Uuid;

use crate::consts::{FAST_FORWARD_BUDGET, STAGE_RETRIES};
use crate::gate::{AuditedBatch, Blocking, RuleResult, Severity, Table};
use crate::{QualityError, QualityMetrics};

/// 质量门结论在 `lineage_edges` 中的关系名（`snapshot -> table`）。
pub const QUALITY_GATE_RELATION: &str = "quality_gate";

/// 外部边界 ②：`run_id` 只允许 1-64 位 `[A-Za-z0-9_-]` 且首字符为字母数字。
pub fn validate_run_id(run_id: &str) -> Result<(), QualityError> {
    let ok = (1..=64).contains(&run_id.len())
        && run_id.starts_with(|c: char| c.is_ascii_alphanumeric())
        && run_id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-');
    ok.then_some(())
        .ok_or_else(|| QualityError::InvalidRunId(run_id.to_owned()))
}

/// 一次审计运行；只能由 [`BranchWapCoordinator::begin`] 创建。
#[derive(Debug, Clone)]
pub struct AuditRun {
    run_id: String,
    branch: String,
}

impl AuditRun {
    pub fn branch(&self) -> &str {
        &self.branch
    }
    fn sealed(&self) -> String {
        format!("{}/sealed", self.branch)
    }
}

/// 一条终审断言：对注册为 `audit` 的分支头执行，返回违例行数（`0` 即通过）。
#[derive(Debug, Clone)]
pub struct AuditAssertion {
    name: String,
    sql: String,
}

fn ident(c: &str) -> String {
    format!("\"{}\"", c.replace('"', "\"\""))
}

impl AuditAssertion {
    /// 跨全部分区的主键唯一。
    pub fn primary_key_unique(cols: &[&str]) -> Self {
        let k = cols.iter().map(|c| ident(c)).collect::<Vec<_>>().join(", ");
        Self::custom(
            "audit_primary_key_unique",
            format!(
                "SELECT COUNT(*) FROM (SELECT {k} FROM audit GROUP BY {k} HAVING COUNT(*) > 1) d"
            ),
        )
    }
    /// 双时态因果序：两列均非空且 `available` 不早于 `event`。
    pub fn causal_order(event: &str, available: &str) -> Self {
        let (e, a) = (ident(event), ident(available));
        Self::custom(
            "audit_causal_order",
            format!("SELECT COUNT(*) FROM audit WHERE {a} IS NULL OR {e} IS NULL OR {a} < {e}"),
        )
    }
    /// 交易日覆盖：`sessions` 中每个交易日都至少有一行。
    pub fn calendar_coverage(col: &str, sessions: &[NaiveDate]) -> Self {
        let days: BTreeSet<String> = sessions
            .iter()
            .map(|d| format!("DATE '{}'", d.format("%Y-%m-%d")))
            .collect();
        let sql = if days.is_empty() {
            "SELECT 0".to_owned()
        } else {
            let c = ident(col);
            format!(
                "SELECT {} - COUNT(DISTINCT {c}) FROM audit WHERE {c} IN ({})",
                days.len(),
                Vec::from_iter(days).join(", ")
            )
        };
        Self::custom("audit_calendar_coverage", sql)
    }
    /// 自定义只读断言；首行首列为违例数。
    pub fn custom(name: impl Into<String>, sql: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            sql: sql.into(),
        }
    }
}

#[derive(Debug, Clone)]
pub struct WapConfig {
    pub workspace_id: Uuid,
    pub catalog_name: String,
    pub role: WriterRole,
    pub table_fqn: String,
}

/// 终审诊断回执；同时写入 `lineage_edges.metadata_json`。
#[derive(Debug, Clone, Serialize)]
pub struct WapReport {
    pub verdict: &'static str,
    pub table_fqn: String,
    pub run_id: String,
    pub branch: String,
    /// 被审计的分支头快照。
    pub snapshot_id: Option<i64>,
    pub fast_forward_us: Option<u64>,
    pub results: Vec<RuleResult>,
}

#[derive(Debug, Clone)]
pub enum WapOutcome {
    Published {
        snapshot_id: i64,
        fast_forward: Duration,
        report: WapReport,
    },
    Rejected(WapReport),
}

#[derive(Clone)]
pub struct BranchWapCoordinator {
    lake: SqlLakeCommitter,
    engine: QueryEngine,
    store: CatalogStore,
    cfg: WapConfig,
}

fn blocking_result(rule: &str, status: &str, details: serde_json::Value) -> RuleResult {
    let (rule_name, status, severity) = (rule.into(), status.into(), Blocking::NAME.into());
    RuleResult {
        rule_name,
        status,
        severity,
        details,
    }
}

/// 首个非空批次的首行首列：DataFusion 可能先吐 0 行批次再吐结果。
fn first_count(batches: &[RecordBatch]) -> Result<i64, QualityError> {
    let first = batches
        .iter()
        .find(|b| b.num_rows() > 0 && b.num_columns() > 0);
    let b = first.ok_or_else(|| QualityError::InvalidBatch("empty assertion result".into()))?;
    let col = arrow::compute::cast(b.column(0), &arrow::datatypes::DataType::Int64)?;
    match col.as_any().downcast_ref::<Int64Array>() {
        Some(a) if !a.is_null(0) => Ok(a.value(0)),
        _ => Err(QualityError::InvalidBatch("assertion returned null".into())),
    }
}

#[test]
fn leading_empty_batch_is_skipped() {
    let one =
        RecordBatch::try_from_iter([("n", std::sync::Arc::new(Int64Array::from(vec![3])) as _)]);
    let one = one.expect("batch");
    assert_eq!(first_count(&[one.slice(0, 0), one.clone()]).ok(), Some(3));
    assert!(first_count(&[one.slice(0, 0)]).is_err());
}

fn error_result(rule: &str, e: &dyn std::fmt::Display) -> RuleResult {
    blocking_result(rule, "error", json!({ "error": e.to_string() }))
}

impl BranchWapCoordinator {
    pub fn new(lake: SqlLakeCommitter, engine: QueryEngine, cfg: WapConfig) -> Self {
        let store = CatalogStore::from_pool(lake.pool().clone());
        Self {
            lake,
            engine,
            store,
            cfg,
        }
    }
    async fn commit(&self, op: CommitOp) -> Result<qdp_lake::CommittedSnapshot, LakeError> {
        self.lake
            .commit(self.cfg.role, &self.cfg.table_fqn, op)
            .await
    }
    /// 从 `main` 头建本代独占的 `audit/{run_id}-{uuid}`（重试不复用）；空表由首次 `stage` 建无父分支。
    pub async fn begin(&self, run_id: &str) -> Result<AuditRun, QualityError> {
        validate_run_id(run_id)?;
        let branch = format!("audit/{run_id}-{}", Uuid::new_v4().simple());
        let (_, meta) = self.lake.load_table(&self.cfg.table_fqn).await?;
        let base_main = meta.snapshot_for_ref("main").map(|s| s.snapshot_id());
        if let Some(snapshot_id) = base_main {
            self.commit(CommitOp::CreateBranch {
                branch: branch.clone(),
                snapshot_id,
            })
            .await?;
        }
        Ok(AuditRun {
            run_id: run_id.to_owned(),
            branch,
        })
    }
    /// Worker 入口：只接受 [`AuditedBatch`]，写一次 Parquet 后向审计分支追加；并发 CAS 落败时重试提交。
    pub async fn stage<T: Table>(
        &self,
        run: &AuditRun,
        batch: &AuditedBatch<T>,
        opts: &ParquetWriteOptions,
    ) -> Result<i64, QualityError> {
        let (_, meta) = self.lake.load_table(&self.cfg.table_fqn).await?;
        let file = qdp_lake::write_data_file(&meta, batch.batch(), opts).await?;
        let mut attempt = 0;
        loop {
            let op = CommitOp::FastAppend {
                branch: run.branch.clone(),
                added_files: vec![file.clone()],
                properties_patch: BTreeMap::new(),
            };
            match self.commit(op).await {
                Ok(c) => return Ok(c.snapshot_id.unwrap_or_default()),
                Err(LakeError::CommitConflict(_)) if attempt < STAGE_RETRIES => {
                    attempt += 1;
                    tokio::time::sleep(Duration::from_millis(2 * u64::from(attempt))).await;
                }
                Err(e) => return Err(e.into()),
            }
        }
    }
    async fn violations(&self, ctx: &SessionContext, sql: &str) -> Result<i64, QualityError> {
        let stream = self.engine.execute_sql(ctx, sql, None).await?;
        let batches: Vec<RecordBatch> = stream.try_collect().await.map_err(QueryError::from)?;
        first_count(&batches)
    }
    async fn audit(
        &self,
        run: &AuditRun,
        assertions: &[AuditAssertion],
    ) -> Result<(Vec<RuleResult>, i64), QualityError> {
        let (loc, meta) = self.lake.load_table(&self.cfg.table_fqn).await?;
        let head = meta
            .snapshot_for_ref(&run.branch)
            .map(|s| s.snapshot_id())
            .ok_or_else(|| LakeError::RefNotFound(run.branch.clone()))?;
        // 封存：审计与快进都钉在 `head`，审计期间迟到的 stage 只落在原分支，随分支丢弃。
        let (branch, snapshot_id) = (run.sealed(), head);
        self.commit(CommitOp::CreateBranch {
            branch,
            snapshot_id,
        })
        .await?;
        let ctx = self.engine.new_session();
        let sel = SnapshotSelector::SnapshotId(head);
        let provider = self
            .engine
            .iceberg_table_provider(&self.cfg.table_fqn, &loc, &sel)
            .await?;
        ctx.register_table("audit", provider)
            .map_err(QueryError::from)?;
        let mut results = Vec::with_capacity(assertions.len());
        for a in assertions {
            results.push(match self.violations(&ctx, &a.sql).await {
                Ok(0) => blocking_result(&a.name, "passed", json!({ "violations": 0 })),
                Ok(n) => {
                    blocking_result(&a.name, Blocking::FAILED_STATUS, json!({ "violations": n }))
                }
                Err(e) => error_result(&a.name, &e),
            });
        }
        Ok((results, head))
    }
    async fn drop_branches(&self, run: &AuditRun) -> Result<(), QualityError> {
        for branch in [run.sealed(), run.branch.clone()] {
            match self.commit(CommitOp::DropBranch { branch }).await {
                Ok(_) | Err(LakeError::RefNotFound(_)) => {}
                Err(e) => return Err(e.into()),
            }
        }
        Ok(())
    }
    /// 终审 + 发布。阻断失败、断言出错或快进失败都丢弃分支，`main` 不变。
    pub async fn publish(
        &self,
        run: AuditRun,
        assertions: &[AuditAssertion],
    ) -> Result<WapOutcome, QualityError> {
        let (mut results, head) = match self.audit(&run, assertions).await {
            Ok((r, h)) => (r, Some(h)),
            Err(e) => (vec![error_result("audit_setup", &e)], None),
        };
        let mut published = None;
        if head.is_some() && !results.iter().any(RuleResult::blocks) {
            let started = Instant::now();
            let ff = CommitOp::FastForwardBranch {
                target: "main".to_owned(),
                source: run.sealed(),
            };
            match self.commit(ff).await {
                Ok(c) => published = c.snapshot_id.or(head).map(|s| (s, started.elapsed())),
                Err(e) => results.push(error_result("fast_forward_publish", &e)),
            }
        }
        self.drop_branches(&run).await?;
        let report = WapReport {
            verdict: published.map_or("rejected", |_| "published"),
            table_fqn: self.cfg.table_fqn.clone(),
            run_id: run.run_id.clone(),
            branch: run.branch.clone(),
            snapshot_id: head,
            fast_forward_us: published
                .map(|(_, d)| u64::try_from(d.as_micros()).unwrap_or(u64::MAX)),
            results,
        };
        self.record(&report).await?;
        let m = QualityMetrics::global();
        Ok(match published {
            Some((snapshot_id, fast_forward)) => {
                m.wap_published.fetch_add(1, Ordering::Relaxed);
                let us = report.fast_forward_us.unwrap_or_default();
                m.last_ff_us.store(us, Ordering::Relaxed);
                if fast_forward > FAST_FORWARD_BUDGET {
                    tracing::warn!(target: "qdp.quality", ?fast_forward, "fast-forward exceeded budget");
                }
                WapOutcome::Published {
                    snapshot_id,
                    fast_forward,
                    report,
                }
            }
            None => {
                m.wap_rejected.fetch_add(1, Ordering::Relaxed);
                tracing::warn!(target: "qdp.quality", table = %report.table_fqn, run_id = %report.run_id,
                    "WAP audit rejected; branch dropped");
                WapOutcome::Rejected(report)
            }
        })
    }
    async fn record(&self, report: &WapReport) -> Result<(), QualityError> {
        let table = format!("{}.{}", self.cfg.catalog_name, report.table_fqn);
        // 每次执行独立身份：复用 run_id 的重试不会撞唯一键而丢报告。
        let src = format!("{table}@{}#{}", report.branch, Uuid::new_v4());
        let edge = LineageEdge {
            workspace_id: self.cfg.workspace_id,
            src: LineageNode::new("snapshot", &src),
            dst: LineageNode::new("table", &table),
            relation: QUALITY_GATE_RELATION.to_owned(),
            run_id: Some(report.run_id.clone()),
            metadata_json: serde_json::to_value(report).unwrap_or_default(),
        };
        self.store.record_lineage_edge(&edge).await?;
        Ok(())
    }
}
