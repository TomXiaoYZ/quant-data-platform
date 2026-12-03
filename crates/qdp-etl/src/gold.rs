//! `gold.equity_daily_adj`: visibility-gated cumulative adjustment factors
//! `exp(Σ ln(s · (c == 0 ? 1 : P / (P − c·s))))` in double precision (Trino operation order),
//! `ret_1d` that is NULL across halts, 20-session `adv_20`, and `HALF_UP` Decimal128 casts.

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow::array::{ArrayRef, Date32Array, Decimal128Array, Float64Array, Int64Array};
use arrow::array::{RecordBatch, StringArray};
use arrow::datatypes::{DataType as DT, Field, Schema};
use chrono::NaiveDate;
use qdp_core::{InstrumentId, TimestampUs, TradingCalendar, XnysCalendar};

use crate::actions::{ActionClass, CorporateAction};
use crate::decimal::trino_double_to_decimal;
use crate::{EtlError, scd2};

#[derive(Debug, Clone, PartialEq)]
pub struct DailyBar {
    pub instrument_id: InstrumentId,
    pub symbol: String,
    pub trade_date: NaiveDate,
    pub open: f64,
    pub high: f64,
    pub low: f64,
    pub close: f64,
    pub volume: i64,
}

/// One gold row; decimals are unscaled (`ohlc`/`close_adj` scale 6, `adj_factor` scale 12).
#[derive(Debug, Clone, PartialEq)]
pub struct GoldRow {
    pub instrument_id: InstrumentId,
    pub symbol: String,
    pub trade_date: NaiveDate,
    pub ohlc: [i128; 4],
    pub volume: i64,
    pub adj_factor: i128,
    pub close_adj: i128,
    pub ret_1d: Option<f64>,
    pub adv_20: Option<f64>,
    /// Double factor before the cast, for the `adjustment_after_announcement` oracle.
    pub adj_factor_f64: f64,
}

/// Cumulative factor plus today's aggregated `(split, cash)` over actions visible on `day`:
/// `action_date <= day` and `announced_at <= session_close(day)`.
pub fn adjustment_factor(
    actions: &[&CorporateAction],
    day: NaiveDate,
    session_close: TimestampUs,
) -> Result<(f64, f64, f64), EtlError> {
    let mut by_date: BTreeMap<NaiveDate, (f64, f64, f64)> = BTreeMap::new();
    for a in actions {
        if a.action_date > day || a.announced_at > session_close {
            continue;
        }
        let g = by_date.entry(a.action_date).or_insert((0.0, 0.0, f64::NAN));
        match a.class() {
            ActionClass::Split => g.0 += a.ratio.ln(),
            ActionClass::Dividend => {
                g.1 += a.cash;
                g.2 = a.prev_close.unwrap_or(f64::NAN);
            }
            ActionClass::Reorganization if a.ratio != 1.0 || a.cash != 0.0 => {
                return Err(EtlError::InvalidReorganization(a.action_id.clone()));
            }
            _ => {}
        }
    }
    let mut ln_sum = 0.0;
    let (mut split_today, mut cash_today) = (1.0, 0.0);
    for (date, (ln_s, c, p)) in by_date {
        let s = ln_s.exp();
        let div = if c == 0.0 { 1.0 } else { p / (p - c * s) };
        ln_sum += (s * div).ln();
        if date == day {
            (split_today, cash_today) = (s, c);
        }
    }
    Ok((ln_sum.exp(), split_today, cash_today))
}

/// Builds the gold partition for `day` from bars covering at least `[first_of_twenty, day]` and
/// actions attributed to instruments by dated identity (`scd2::resolve_action_instruments`).
/// A missing calendar session is an error, never a silent factor of 1.
pub fn build_equity_daily_adj(
    day: NaiveDate,
    bars: &[DailyBar],
    actions: &[(InstrumentId, CorporateAction)],
    cal: &XnysCalendar,
) -> Result<Vec<GoldRow>, EtlError> {
    let (_, close, _) = cal
        .session_bounds(day)
        .ok_or(EtlError::MissingSession(day))?;
    let prior = cal.prev_sessions(day, 19);
    let (first_of_twenty, previous_day) = (prior[0], prior[18]);
    let mut by_id: BTreeMap<InstrumentId, Vec<&DailyBar>> = BTreeMap::new();
    for b in bars.iter().filter(|b| b.trade_date <= day) {
        by_id.entry(b.instrument_id).or_default().push(b);
    }
    let mut out = Vec::new();
    for (id, mut hist) in by_id {
        hist.sort_by_key(|b| b.trade_date);
        let Some(today) = hist.last().filter(|b| b.trade_date == day) else {
            continue;
        };
        if scd2::synthetic_instrument_id(&today.symbol) == id {
            continue;
        }
        let mine: Vec<&CorporateAction> = actions
            .iter()
            .filter(|(i, _)| *i == id)
            .map(|(_, a)| a)
            .collect();
        let (factor, split_today, cash_today) = adjustment_factor(&mine, day, close)?;
        let prev = hist.iter().rev().nth(1);
        let ret_1d = prev
            .filter(|p| p.trade_date == previous_day && p.close > 0.0)
            .map(|p| (today.close + cash_today) * split_today / p.close - 1.0);
        let window: Vec<&&DailyBar> = hist
            .iter()
            .filter(|b| b.trade_date >= first_of_twenty)
            .collect();
        let adv_20 = (window.len() == 20 && window[0].trade_date == first_of_twenty).then(|| {
            window
                .iter()
                .map(|b| b.close * b.volume as f64)
                .sum::<f64>()
                / 20.0
        });
        let d6 = |v: f64| trino_double_to_decimal(v, 18, 6);
        let [o, h, l, c] = [today.open, today.high, today.low, today.close].map(d6);
        out.push(GoldRow {
            instrument_id: id,
            symbol: today.symbol.clone(),
            trade_date: day,
            ohlc: [o?, h?, l?, c?],
            volume: today.volume,
            adj_factor: trino_double_to_decimal(factor, 24, 12)?,
            close_adj: d6(today.close * factor)?,
            ret_1d,
            adv_20,
            adj_factor_f64: factor,
        });
    }
    Ok(out)
}

pub fn gold_rows_to_record_batch(rows: &[GoldRow]) -> Result<RecordBatch, EtlError> {
    let dec = |p: u8, s: i8| DT::Decimal128(p, s);
    let schema = Schema::new(vec![
        Field::new("instrument_id", DT::Int64, false),
        Field::new("symbol", DT::Utf8, false),
        Field::new("trade_date", DT::Date32, false),
        Field::new("open", dec(18, 6), false),
        Field::new("high", dec(18, 6), false),
        Field::new("low", dec(18, 6), false),
        Field::new("close", dec(18, 6), false),
        Field::new("volume", DT::Int64, false),
        Field::new("adj_factor", dec(24, 12), false),
        Field::new("close_adj", dec(18, 6), false),
        Field::new("ret_1d", DT::Float64, true),
        Field::new("adv_20", DT::Float64, true),
    ]);
    let decs = |f: &dyn Fn(&GoldRow) -> i128, p: u8, s: i8| -> Result<ArrayRef, EtlError> {
        let a = Decimal128Array::from_iter_values(rows.iter().map(f));
        Ok(Arc::new(a.with_precision_and_scale(p, s)?))
    };
    let days = rows
        .iter()
        .map(|r| (r.trade_date - NaiveDate::default()).num_days() as i32);
    let cols: Vec<ArrayRef> = vec![
        Arc::new(Int64Array::from_iter_values(
            rows.iter().map(|r| r.instrument_id.0),
        )),
        Arc::new(StringArray::from_iter_values(
            rows.iter().map(|r| &r.symbol),
        )),
        Arc::new(Date32Array::from_iter_values(days)),
        decs(&|r| r.ohlc[0], 18, 6)?,
        decs(&|r| r.ohlc[1], 18, 6)?,
        decs(&|r| r.ohlc[2], 18, 6)?,
        decs(&|r| r.ohlc[3], 18, 6)?,
        Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.volume))),
        decs(&|r| r.adj_factor, 24, 12)?,
        decs(&|r| r.close_adj, 18, 6)?,
        Arc::new(Float64Array::from_iter(rows.iter().map(|r| r.ret_1d))),
        Arc::new(Float64Array::from_iter(rows.iter().map(|r| r.adv_20))),
    ];
    Ok(RecordBatch::try_new(Arc::new(schema), cols)?)
}
