//! 双层数据质量门：进程内 Typestate 快速门 + Iceberg `audit/{run_id}` 分支零拷贝 WAP SQL 终审，
//! 以及基于 `table_commit_events` 与 Manifest 统计的表级健康监控。

/// 质量门阈值常量（单位写在注释里），与存量 Python 质量门逐值对齐。
pub mod consts {
    use std::time::Duration;
    /// 复权因子绝对容差（无量纲）。
    pub const ADJ_FACTOR_ABS_TOL: f64 = 5e-13;
    /// 复权因子 / 重组比例相对容差（无量纲）。
    pub const REORG_TOL: f64 = 1e-9;
    /// 缺口超过该交易日数才算“休眠后复牌”（交易日）。
    pub const DORMANT_GAP_SESSIONS: u32 = 20;
    /// 孤立缺口阻断阈值下限（只）与占当日行数比例（无量纲）。
    pub const ISOLATED_GAP_MIN: usize = 5;
    pub const ISOLATED_GAP_SHARE: f64 = 0.001;
    /// 收盘价相对上一收盘的跳变告警阈值（无量纲，0.6 = 60%）。
    pub const PRICE_JUMP: f64 = 0.6;
    /// 单条规则在 `details` 中最多保留的样本数（条）。
    pub const MAX_SAMPLES: usize = 20;
    /// 公司行动日期相对分区日的最大前瞻（日）。
    pub const ACTION_DATE_MAX_AHEAD_DAYS: i32 = 730;
    /// `FastForwardBranch` 元数据指针发布的延迟预算。
    pub const FAST_FORWARD_BUDGET: Duration = Duration::from_millis(100);
    /// 并发写 `audit/{run_id}` 时，提交器内部 CAS 重试耗尽后的外层重试次数（次）。
    pub const STAGE_RETRIES: u32 = 16;
}
pub mod gate;
pub mod monitor;
pub mod rules;
pub mod wap;

use std::sync::atomic::{AtomicU64, Ordering};

pub use gate::{
    AuditedBatch, Blocking, ColumnKind, GapReason, Gate, GateContext, GateFailed, Rule, RuleResult,
    Table, Thresholds, UnverifiedBatch, Verdict, Warning,
};
pub use monitor::{HealthAlert, HealthMonitor, HealthPolicy};
pub use wap::{
    AuditAssertion, AuditRun, BranchWapCoordinator, QUALITY_GATE_RELATION, WapConfig, WapOutcome,
    WapReport, validate_run_id,
};

#[derive(Debug, thiserror::Error)]
pub enum QualityError {
    #[error("invalid batch: {0}")]
    InvalidBatch(String),
    #[error("invalid threshold: {0}")]
    InvalidThreshold(String),
    #[error("invalid run id `{0}` (1-64 chars of [A-Za-z0-9_-], alphanumeric first)")]
    InvalidRunId(String),
    #[error(transparent)]
    Lake(#[from] qdp_lake::LakeError),
    #[error(transparent)]
    Query(#[from] qdp_query::QueryError),
    #[error(transparent)]
    Catalog(#[from] qdp_catalog::CatalogError),
    #[error(transparent)]
    Sql(#[from] sqlx::Error),
    #[error(transparent)]
    Arrow(#[from] arrow::error::ArrowError),
}

/// 进程级质量计数器；同名告警同时以 `tracing` 事件（`target = "qdp.quality"`）桥接到 OTel。
#[derive(Debug, Default)]
pub struct QualityMetrics {
    pub wap_published: AtomicU64,
    pub wap_rejected: AtomicU64,
    pub freshness: AtomicU64,
    pub volume: AtomicU64,
    pub drift: AtomicU64,
    /// 最近一次 `FastForwardBranch` 耗时（微秒）。
    pub last_ff_us: AtomicU64,
}

impl QualityMetrics {
    pub fn global() -> &'static Self {
        static METRICS: std::sync::OnceLock<QualityMetrics> = std::sync::OnceLock::new();
        METRICS.get_or_init(Self::default)
    }
    /// `(指标名, 值)` 快照，供 Web/OTel 导出。
    pub fn snapshot(&self) -> [(&'static str, u64); 6] {
        let g = |a: &AtomicU64| a.load(Ordering::Relaxed);
        [
            ("qdp_quality_wap_published_total", g(&self.wap_published)),
            ("qdp_quality_wap_rejected_total", g(&self.wap_rejected)),
            ("qdp_quality_freshness_breach_total", g(&self.freshness)),
            ("qdp_quality_volume_anomaly_total", g(&self.volume)),
            ("qdp_quality_drift_alert_total", g(&self.drift)),
            ("qdp_quality_last_fast_forward_us", g(&self.last_ff_us)),
        ]
    }
}
