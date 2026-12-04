//! 类型化规则库：规则适用的表由标记 trait 约束，严重度由关联类型固定。
//! 列缺失或类型不符时规则判失败（fail closed）。

use std::collections::{BTreeSet, HashSet};

use arrow::array::{
    Array, ArrayRef, ArrowPrimitiveType, Date32Array, Float64Array, Int64Array, PrimitiveArray,
    RecordBatch, TimestampMicrosecondArray,
};
use arrow::row::{RowConverter, SortField};
use arrow::util::display::array_value_to_string;
use serde_json::{Value, json};

use crate::consts::{ACTION_DATE_MAX_AHEAD_DAYS, MAX_SAMPLES};
use crate::gate::{
    AdjustedTable, BarTable, Blocking, CorporateActionTable, GapReason, GateContext,
    HasAvailableTime, OptionQuoteTable, Rule, Severity, Table, Verdict, Warning,
};

fn col<'a, A: Array + 'static>(b: &'a RecordBatch, name: &str) -> Option<&'a A> {
    b.column_by_name(name)?.as_any().downcast_ref::<A>()
}

/// 取出类型化列；缺失即返回失败判定。
macro_rules! need {
    ($b:expr, $rule:expr, $($v:ident: $ty:ty = $c:literal),+ $(,)?) => {
        $(let Some($v) = col::<$ty>($b, $c) else {
            return Verdict::new($rule, false, json!({ "error": concat!("column `", $c, "` missing or mistyped") }));
        };)+
    };
}

/// 空槽取 `None`（样本里即 JSON `null`），绝不读被有效位遮蔽的底层值。
fn val<T: ArrowPrimitiveType>(a: &PrimitiveArray<T>, i: usize) -> Option<T::Native> {
    a.is_valid(i).then(|| a.value(i))
}

fn report<S: Severity>(rule: &'static str, mut samples: Vec<Value>) -> Verdict<S> {
    let n = samples.len();
    samples.truncate(MAX_SAMPLES);
    Verdict::new(rule, n == 0, json!({ "violations": n, "samples": samples }))
}

fn instruments(ids: &Int64Array) -> BTreeSet<i64> {
    ids.iter().flatten().collect()
}

/// 主键唯一（每张表默认在册）。
pub struct PrimaryKeyUnique;
impl<T: Table> Rule<T> for PrimaryKeyUnique {
    type Sev = Blocking;
    fn eval(&self, b: &RecordBatch, _: &GateContext) -> Verdict<Blocking> {
        const R: &str = "primary_key_unique";
        let cols: Option<Vec<ArrayRef>> = T::PRIMARY_KEY
            .iter()
            .map(|c| b.column_by_name(c).cloned())
            .collect();
        let Some(cols) = cols else {
            return Verdict::new(R, false, json!({ "error": "primary key column missing" }));
        };
        let fields = cols.iter().map(|c| SortField::new(c.data_type().clone()));
        let rows = match RowConverter::new(fields.collect()).and_then(|c| c.convert_columns(&cols))
        {
            Ok(rows) => rows,
            Err(e) => return Verdict::new(R, false, json!({ "error": e.to_string() })),
        };
        let mut seen = HashSet::with_capacity(rows.num_rows());
        let dups = (0..rows.num_rows())
            .filter(|&i| !seen.insert(rows.row(i)))
            .map(|i| {
                let key: Vec<String> = cols
                    .iter()
                    .map(|c| array_value_to_string(c, i).unwrap_or_default())
                    .collect();
                json!(key)
            })
            .collect();
        report(R, dups)
    }
}

/// 每个 `trade_date` 必须是交易日历中的交易日；空值无法确认，判违规。
pub struct TradingCalendarAlignment;
impl<T: BarTable> Rule<T> for TradingCalendarAlignment {
    type Sev = Blocking;
    fn eval(&self, b: &RecordBatch, ctx: &GateContext) -> Verdict<Blocking> {
        const R: &str = "trading_calendar_alignment";
        need!(b, R, d: Date32Array = "trade_date");
        let bad: BTreeSet<Option<i32>> = d
            .iter()
            .filter(|x| x.is_none_or(|x| !ctx.sessions.contains_key(&x)))
            .collect();
        report(R, bad.into_iter().map(|x| json!(x)).collect())
    }
}

/// 可核验证券全部到齐。
pub struct InstrumentCoverage;
impl<T: BarTable> Rule<T> for InstrumentCoverage {
    type Sev = Blocking;
    fn eval(&self, b: &RecordBatch, ctx: &GateContext) -> Verdict<Blocking> {
        const R: &str = "instrument_coverage";
        need!(b, R, ids: Int64Array = "instrument_id");
        let present = instruments(ids);
        let missing = ctx.verifiable_instruments.difference(&present);
        report(R, missing.map(|x| json!(x)).collect())
    }
}

/// 今日出现但上一交易日缺席、且无停牌/公司行动/长期休眠解释的证券。
fn unexplained_gaps(ids: &Int64Array, ctx: &GateContext) -> Option<Vec<i64>> {
    let prev = ctx.previous_session_instruments.as_ref()?;
    let dormant = ctx.thresholds().dormant_gap_sessions;
    Some(
        instruments(ids)
            .difference(prev)
            .filter(|id| match ctx.gap_reasons.get(id) {
                Some(GapReason::ZeroVolumeHalt | GapReason::CorporateAction) => false,
                Some(GapReason::Dormant(n)) => *n <= dormant,
                None => true,
            })
            .copied()
            .collect(),
    )
}

/// 孤立缺口超过 `max(下限, ceil(行数 × 比例))` 即阻断；无上一交易日可比时跳过。
pub struct PreviousSessionContiguous;
impl<T: BarTable> Rule<T> for PreviousSessionContiguous {
    type Sev = Blocking;
    fn eval(&self, b: &RecordBatch, ctx: &GateContext) -> Verdict<Blocking> {
        const R: &str = "previous_session_contiguous";
        need!(b, R, ids: Int64Array = "instrument_id");
        let Some(gaps) = unexplained_gaps(ids, ctx) else {
            return Verdict::new(R, true, json!({ "skipped": "no previous session" }));
        };
        let t = ctx.thresholds();
        let limit = t
            .isolated_gap_min
            .max((b.num_rows() as f64 * t.isolated_gap_share).ceil() as usize);
        let mut samples: Vec<Value> = gaps.iter().map(|x| json!(x)).collect();
        let n = samples.len();
        samples.truncate(MAX_SAMPLES);
        Verdict::new(
            R,
            n <= limit,
            json!({ "violations": n, "limit": limit, "samples": samples }),
        )
    }
}

/// `available_time` 不得早于该交易日收盘（双时态因果序）；任一列为空判违规。
pub struct AvailableTimeAfterClose;
impl<T: BarTable + HasAvailableTime> Rule<T> for AvailableTimeAfterClose {
    type Sev = Blocking;
    fn eval(&self, b: &RecordBatch, ctx: &GateContext) -> Verdict<Blocking> {
        const R: &str = "available_time_after_close";
        need!(b, R, ids: Int64Array = "instrument_id", d: Date32Array = "trade_date",
            at: TimestampMicrosecondArray = "available_time");
        let bad = (0..b.num_rows())
            .filter(
                |&i| match (val(d, i).and_then(|d| ctx.sessions.get(&d)), val(at, i)) {
                    (Some(close), Some(t)) => t < *close,
                    _ => true,
                },
            )
            .map(|i| json!([val(ids, i), val(d, i), val(at, i)]))
            .collect();
        report(R, bad)
    }
}

/// 复权因子须与按已公告行动独立重算的因子一致：`|a-e| <= max(rel·max(|a|,|e|), abs)`。
pub struct AdjustmentAfterAnnouncement;
impl<T: BarTable + AdjustedTable> Rule<T> for AdjustmentAfterAnnouncement {
    type Sev = Blocking;
    fn eval(&self, b: &RecordBatch, ctx: &GateContext) -> Verdict<Blocking> {
        const R: &str = "adjustment_after_announcement";
        need!(b, R, ids: Int64Array = "instrument_id", d: Date32Array = "trade_date",
            f: Float64Array = "adj_factor");
        let t = ctx.thresholds();
        let bad = (0..b.num_rows())
            .filter_map(|i| {
                let actual = (!f.is_null(i)).then(|| f.value(i));
                let key = val(ids, i).zip(val(d, i));
                let expected = key.and_then(|k| ctx.expected_adj_factors.get(&k).copied());
                let ok = match (actual, expected) {
                    (Some(a), Some(e)) if a.is_finite() && e.is_finite() => {
                        (a - e).abs() <= (t.adj_rel_tol * a.abs().max(e.abs())).max(t.adj_abs_tol)
                    }
                    _ => false,
                };
                (!ok).then(|| {
                    json!({ "instrument_id": val(ids, i), "trade_date": val(d, i),
                    "actual": actual, "expected": expected })
                })
            })
            .collect();
        report(R, bad)
    }
}

/// 期权 `bid <= ask` 且两侧有限；任一侧为空（单边报价）跳过，NaN/±inf 判违规。
pub struct OptionBidAsk;
impl<T: OptionQuoteTable> Rule<T> for OptionBidAsk {
    type Sev = Blocking;
    fn eval(&self, b: &RecordBatch, _: &GateContext) -> Verdict<Blocking> {
        const R: &str = "option_bid_ask";
        need!(b, R, bid: Float64Array = "bid", ask: Float64Array = "ask");
        let bad = (0..b.num_rows())
            .filter(|&i| match (val(bid, i), val(ask, i)) {
                (Some(b), Some(a)) => !(b.is_finite() && a.is_finite() && b <= a),
                _ => false,
            })
            .map(|i| json!({ "row": i, "bid": bid.value(i), "ask": ask.value(i) }))
            .collect();
        report(R, bad)
    }
}

/// 非法行动日期：为空、早于纪元或超出分区日 730 天；按该证券当日是否有 bar 分级，
/// 证券为空无法确认无 bar，归入阻断级。
fn invalid_action_dates(
    b: &RecordBatch,
    ctx: &GateContext,
    with_bars: bool,
) -> Result<Vec<Value>, &'static str> {
    let ids = col::<Int64Array>(b, "instrument_id")
        .ok_or("column `instrument_id` missing or mistyped")?;
    let ex = col::<Date32Array>(b, "ex_date").ok_or("column `ex_date` missing or mistyped")?;
    let part = ctx.partition_date.ok_or("partition_date not provided")?;
    let max = part.saturating_add(ACTION_DATE_MAX_AHEAD_DAYS);
    Ok((0..b.num_rows())
        .filter(|&i| {
            let bad = val(ex, i).is_none_or(|x| x < 0 || x > max);
            let bars = val(ids, i).is_none_or(|id| ctx.instruments_with_bars.contains(&id));
            bad && bars == with_bars
        })
        .map(|i| json!({ "instrument_id": val(ids, i), "ex_date": val(ex, i) }))
        .collect())
}

fn action_dates<S: Severity>(
    rule: &'static str,
    b: &RecordBatch,
    ctx: &GateContext,
    with_bars: bool,
) -> Verdict<S> {
    match invalid_action_dates(b, ctx, with_bars) {
        Ok(samples) => report(rule, samples),
        Err(e) => Verdict::new(rule, false, json!({ "error": e })),
    }
}

pub struct InvalidActionDatesWithBars;
impl<T: CorporateActionTable> Rule<T> for InvalidActionDatesWithBars {
    type Sev = Blocking;
    fn eval(&self, b: &RecordBatch, ctx: &GateContext) -> Verdict<Blocking> {
        action_dates("invalid_action_dates_with_bars", b, ctx, true)
    }
}

pub struct InvalidActionDatesNoBars;
impl<T: CorporateActionTable> Rule<T> for InvalidActionDatesNoBars {
    type Sev = Warning;
    fn eval(&self, b: &RecordBatch, ctx: &GateContext) -> Verdict<Warning> {
        action_dates("invalid_action_dates_no_bars", b, ctx, false)
    }
}

/// 收盘价相对上一收盘跳变超过阈值且当日无非对价行动解释：只告警。
pub struct PriceJumpExplained;
impl<T: BarTable> Rule<T> for PriceJumpExplained {
    type Sev = Warning;
    fn eval(&self, b: &RecordBatch, ctx: &GateContext) -> Verdict<Warning> {
        const R: &str = "price_jump_explained";
        need!(b, R, ids: Int64Array = "instrument_id", close: Float64Array = "close");
        let limit = ctx.thresholds().price_jump;
        let bad = (0..b.num_rows())
            .filter_map(|i| {
                let (id, c) = (val(ids, i)?, val(close, i)?);
                let prev = *ctx.previous_close.get(&id)?;
                let jump = (c / prev - 1.0).abs();
                (prev > 0.0 && jump > limit && !ctx.non_consideration_actions.contains(&id))
                    .then(|| json!({ "instrument_id": id, "previous_close": prev, "close": c }))
            })
            .collect();
        report(R, bad)
    }
}
