//! 进程内快速门：严重度是类型、阻断结果 `#[must_use]`、`UnverifiedBatch -> AuditedBatch` 只能经 [`Gate::enforce`]。

use std::collections::{BTreeMap, BTreeSet};
use std::marker::PhantomData;

use arrow::array::RecordBatch;
use arrow::datatypes::{DataType, TimeUnit};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::QualityError;
use crate::consts::{
    ADJ_FACTOR_ABS_TOL, DORMANT_GAP_SESSIONS, ISOLATED_GAP_MIN, ISOLATED_GAP_SHARE, PRICE_JUMP,
    REORG_TOL,
};
use crate::rules::PrimaryKeyUnique;

/// 阻断级：失败即拒绝整批写入。
#[derive(Debug, Clone, Copy)]
pub struct Blocking;
/// 告警级：失败只记录、放行。
#[derive(Debug, Clone, Copy)]
pub struct Warning;

pub trait Severity: Send + Sync + 'static {
    const NAME: &'static str;
    /// 未通过时写入结果目录的 `status`。
    const FAILED_STATUS: &'static str;
}
impl Severity for Blocking {
    const NAME: &'static str = "blocking";
    const FAILED_STATUS: &'static str = "failed";
}
impl Severity for Warning {
    const NAME: &'static str = "warning";
    const FAILED_STATUS: &'static str = "warn";
}

/// 单条规则的判定；严重度由类型参数携带，不能在运行期改写。
#[must_use = "阻断门结果必须交给 Gate::enforce"]
#[derive(Debug, Clone)]
pub struct Verdict<S: Severity> {
    rule: &'static str,
    passed: bool,
    details: Value,
    _s: PhantomData<S>,
}

impl<S: Severity> Verdict<S> {
    pub fn new(rule: &'static str, passed: bool, details: Value) -> Self {
        Self {
            rule,
            passed,
            details,
            _s: PhantomData,
        }
    }
    pub fn into_result(self) -> RuleResult {
        let status = if self.passed {
            "passed"
        } else {
            S::FAILED_STATUS
        };
        RuleResult {
            rule_name: self.rule.to_owned(),
            status: status.to_owned(),
            severity: S::NAME.to_owned(),
            details: self.details,
        }
    }
}

/// 与存量 `quality_results` 目录一致的结果形状：`rule_name/status/severity/details`。
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RuleResult {
    pub rule_name: String,
    /// `passed | failed | warn | error`
    pub status: String,
    pub severity: String,
    pub details: Value,
}

impl RuleResult {
    pub fn blocks(&self) -> bool {
        self.severity == Blocking::NAME && self.status != "passed"
    }
}

/// 批次列的逻辑类型；时间戳一律微秒。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ColumnKind {
    Int64,
    Float64,
    Utf8,
    Date32,
    TimestampUs,
}

impl ColumnKind {
    fn matches(self, dt: &DataType) -> bool {
        match self {
            Self::Int64 => dt == &DataType::Int64,
            Self::Float64 => dt == &DataType::Float64,
            Self::Utf8 => matches!(dt, DataType::Utf8 | DataType::LargeUtf8),
            Self::Date32 => dt == &DataType::Date32,
            Self::TimestampUs => matches!(dt, DataType::Timestamp(TimeUnit::Microsecond, _)),
        }
    }
}

/// 表的标记类型：主键与列契约在编译期绑定，规则适用范围靠下列标记 trait 约束。
pub trait Table: Send + Sync + 'static {
    const NAME: &'static str;
    const PRIMARY_KEY: &'static [&'static str];
    const COLUMNS: &'static [(&'static str, ColumnKind)];
}
/// 含 `instrument_id: Int64`、`trade_date: Date32`、`close: Float64` 的行情表。
pub trait BarTable: Table {}
/// 含 `available_time: TimestampUs` 的双时态表。
pub trait HasAvailableTime: Table {}
/// 含 `adj_factor: Float64` 的复权表。
pub trait AdjustedTable: Table {}
/// 含 `bid`、`ask: Float64`（可空）的期权报价表。
pub trait OptionQuoteTable: Table {}
/// 含 `instrument_id: Int64`、`ex_date: Date32` 的公司行动表。
pub trait CorporateActionTable: Table {}

/// 未经检查的批次。外部边界 ①：构造时校验列契约与主键非空。
#[derive(Debug, Clone)]
pub struct UnverifiedBatch<T: Table> {
    batch: RecordBatch,
    _t: PhantomData<T>,
}

impl<T: Table> UnverifiedBatch<T> {
    pub fn new(batch: RecordBatch) -> Result<Self, QualityError> {
        let bad = |m: String| Err(QualityError::InvalidBatch(format!("{}: {m}", T::NAME)));
        for (name, kind) in T::COLUMNS {
            match batch.schema().field_with_name(name) {
                Ok(f) if kind.matches(f.data_type()) => {}
                Ok(f) => return bad(format!("column `{name}` is {}", f.data_type())),
                Err(_) => return bad(format!("missing column `{name}`")),
            }
        }
        for pk in T::PRIMARY_KEY {
            match batch.column_by_name(pk) {
                Some(c) if c.null_count() == 0 => {}
                Some(c) => return bad(format!("primary key `{pk}` has {} nulls", c.null_count())),
                None => return bad(format!("primary key `{pk}` not in schema")),
            }
        }
        Ok(Self {
            batch,
            _t: PhantomData,
        })
    }
}

/// 已过快速门的批次：字段私有、无公开构造器，只能由 [`Gate::enforce`] 产出。
#[derive(Debug, Clone)]
pub struct AuditedBatch<T: Table> {
    batch: RecordBatch,
    results: Vec<RuleResult>,
    _t: PhantomData<T>,
}

impl<T: Table> AuditedBatch<T> {
    pub fn batch(&self) -> &RecordBatch {
        &self.batch
    }
    /// 未通过的告警规则（阻断规则此时均为 `passed`）。
    pub fn warnings(&self) -> impl Iterator<Item = &RuleResult> {
        self.results.iter().filter(|r| r.status == "warn")
    }
}

/// 规则阈值；外部边界 ①：经 [`GateContext::with_thresholds`] 校验后才生效。
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Thresholds {
    pub adj_abs_tol: f64,
    pub adj_rel_tol: f64,
    pub dormant_gap_sessions: u32,
    pub isolated_gap_min: usize,
    pub isolated_gap_share: f64,
    pub price_jump: f64,
}

impl Default for Thresholds {
    fn default() -> Self {
        Self {
            adj_abs_tol: ADJ_FACTOR_ABS_TOL,
            adj_rel_tol: REORG_TOL,
            dormant_gap_sessions: DORMANT_GAP_SESSIONS,
            isolated_gap_min: ISOLATED_GAP_MIN,
            isolated_gap_share: ISOLATED_GAP_SHARE,
            price_jump: PRICE_JUMP,
        }
    }
}

/// 缺口原因（优先级 halted > corporate_action > dormant）。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GapReason {
    ZeroVolumeHalt,
    CorporateAction,
    /// 距上一根 bar 的交易日数。
    Dormant(u32),
}

/// 规则求值所需的外部事实；由调用方在写出前装配。
#[derive(Debug, Clone, Default)]
pub struct GateContext {
    thresholds: Thresholds,
    /// 交易日（Date32 天数）→ 当日收盘 UTC 微秒。
    pub sessions: BTreeMap<i32, i64>,
    /// 分区日（Date32 天数），用于公司行动日期护栏。
    pub partition_date: Option<i32>,
    pub verifiable_instruments: BTreeSet<i64>,
    /// 上一交易日有 bar 的证券；`None` 表示没有上一交易日可比（规则跳过）。
    pub previous_session_instruments: Option<BTreeSet<i64>>,
    pub gap_reasons: BTreeMap<i64, GapReason>,
    pub previous_close: BTreeMap<i64, f64>,
    /// 当日存在非对价类行动（拆股、送股、分红等）的证券。
    pub non_consideration_actions: BTreeSet<i64>,
    /// 以独立实现重算的复权因子：`(instrument_id, trade_date)` → 因子。
    pub expected_adj_factors: BTreeMap<(i64, i32), f64>,
    /// 当日有 bar 的证券（含改名 / 拆股后的新代码）。
    pub instruments_with_bars: BTreeSet<i64>,
}

impl GateContext {
    pub fn with_thresholds(mut self, t: Thresholds) -> Result<Self, QualityError> {
        let unit = |v: f64| v.is_finite() && v > 0.0 && v < 1.0;
        let ok = unit(t.adj_abs_tol)
            && unit(t.adj_rel_tol)
            && unit(t.isolated_gap_share)
            && t.price_jump.is_finite()
            && t.price_jump > 0.0
            && t.dormant_gap_sessions > 0;
        ok.then_some(())
            .ok_or_else(|| QualityError::InvalidThreshold(format!("{t:?}")))?;
        self.thresholds = t;
        Ok(self)
    }
    pub fn thresholds(&self) -> &Thresholds {
        &self.thresholds
    }
}

/// 一条类型化规则；`Sev` 决定它只能进入对应严重度的规则槽。
pub trait Rule<T: Table>: Send + Sync {
    type Sev: Severity;
    fn eval(&self, batch: &RecordBatch, ctx: &GateContext) -> Verdict<Self::Sev>;
}

/// 快速门被阻断：携带全部结果作为诊断回执。
#[derive(Debug, thiserror::Error)]
#[error("quality gate `{table}` blocked by {failed:?}")]
pub struct GateFailed {
    pub table: &'static str,
    pub failed: Vec<String>,
    pub results: Vec<RuleResult>,
}

type BlockingRule<T> = Box<dyn Rule<T, Sev = Blocking>>;
type WarningRule<T> = Box<dyn Rule<T, Sev = Warning>>;

/// 某张表的规则集；`primary_key_unique` 默认在册。
pub struct Gate<T: Table> {
    blocking: Vec<BlockingRule<T>>,
    warning: Vec<WarningRule<T>>,
}

impl<T: Table> Default for Gate<T> {
    fn default() -> Self {
        Self {
            blocking: vec![Box::new(PrimaryKeyUnique)],
            warning: Vec::new(),
        }
    }
}

impl<T: Table> Gate<T> {
    pub fn new() -> Self {
        Self::default()
    }
    pub fn block(mut self, rule: impl Rule<T, Sev = Blocking> + 'static) -> Self {
        self.blocking.push(Box::new(rule));
        self
    }
    pub fn warn(mut self, rule: impl Rule<T, Sev = Warning> + 'static) -> Self {
        self.warning.push(Box::new(rule));
        self
    }
    /// 唯一把 `UnverifiedBatch` 升级为 `AuditedBatch` 的入口；任一阻断规则失败即整批拒绝。
    pub fn enforce(
        &self,
        input: UnverifiedBatch<T>,
        ctx: &GateContext,
    ) -> Result<AuditedBatch<T>, GateFailed> {
        let b = &input.batch;
        let mut results: Vec<RuleResult> = self
            .blocking
            .iter()
            .map(|r| r.eval(b, ctx).into_result())
            .collect();
        results.extend(self.warning.iter().map(|r| r.eval(b, ctx).into_result()));
        let failed: Vec<String> = results
            .iter()
            .filter(|r| r.blocks())
            .map(|r| r.rule_name.clone())
            .collect();
        if failed.is_empty() {
            Ok(AuditedBatch {
                batch: input.batch,
                results,
                _t: PhantomData,
            })
        } else {
            tracing::warn!(target: "qdp.quality", table = T::NAME, ?failed, "fast gate blocked batch");
            Err(GateFailed {
                table: T::NAME,
                failed,
                results,
            })
        }
    }
}
