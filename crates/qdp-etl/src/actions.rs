//! The 18 provider corporate-action types with fail-closed type mapping, strict date guards,
//! REAX reorganization ratio checks, and previous-close cash-dividend guards. Guards that need
//! the whole batch run only after every page has been collected.

use std::collections::BTreeMap;
use std::str::FromStr;

use chrono::{DateTime, Duration, NaiveDate, TimeZone};
use chrono_tz::America::New_York;
use qdp_core::{TimestampUs, TradingCalendar, XnysCalendar};
use serde::Deserialize;

use crate::{EtlError, parse_strict_date};

macro_rules! action_types {
    ($($variant:ident => $name:literal => $class:ident),* $(,)?) => {
        /// Provider action types (`PROVIDER_ACTION_TYPES`); anything else is rejected.
        #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
        pub enum ActionType { $($variant),* }
        impl ActionType {
            pub const ALL: [ActionType; 18] = [$(ActionType::$variant),*];
            pub const fn as_str(self) -> &'static str { match self { $(Self::$variant => $name),* } }
            pub const fn class(self) -> ActionClass { match self { $(Self::$variant => ActionClass::$class),* } }
        }
    };
}

action_types! {
    ForwardSplits => "forward_splits" => Split,
    ReverseSplits => "reverse_splits" => Split,
    StockDividends => "stock_dividends" => Split,
    CashDividends => "cash_dividends" => Dividend,
    CapitalGainsDistributions => "capital_gains_distributions" => Dividend,
    Delistings => "delistings" => Delisting,
    NameChanges => "name_changes" => SymbolChange,
    SymbolChanges => "symbol_changes" => SymbolChange,
    WorthlessRemovals => "worthless_removals" => WorthlessRemoval,
    UnitSplits => "unit_splits" => UnitSplit,
    Reorganizations => "reorganizations" => Reorganization,
    CashMergers => "cash_mergers" => Consideration,
    StockMergers => "stock_mergers" => Consideration,
    StockAndCashMergers => "stock_and_cash_mergers" => Consideration,
    SpinOffs => "spin_offs" => Consideration,
    RightsDistributions => "rights_distributions" => Consideration,
    PartialCalls => "partial_calls" => Consideration,
    Redemptions => "redemptions" => Consideration,
}

impl FromStr for ActionType {
    type Err = EtlError;
    fn from_str(s: &str) -> Result<Self, EtlError> {
        Self::ALL
            .into_iter()
            .find(|t| t.as_str() == s)
            .ok_or_else(|| EtlError::UnknownActionType(s.to_owned()))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ActionClass {
    Split,
    Dividend,
    Delisting,
    SymbolChange,
    WorthlessRemoval,
    UnitSplit,
    Reorganization,
    /// Cash/stock mergers, spin-offs, rights, partial calls, redemptions: multiplier is always 1
    /// and they never explain a price jump.
    Consideration,
}

impl ActionClass {
    /// `adjustment_multiplier` is written only for split, dividend and delisting rows.
    pub const fn writes_multiplier(self) -> bool {
        matches!(self, Self::Split | Self::Dividend | Self::Delisting)
    }
}

/// One provider row as collected from every page of a batch.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default)]
pub struct RawAction {
    pub action_id: String,
    pub action_type: String,
    pub symbol: Option<String>,
    pub old_symbol: Option<String>,
    pub acquiree_symbol: Option<String>,
    pub source_symbol: Option<String>,
    pub new_symbol: Option<String>,
    pub ex_date: Option<String>,
    pub effective_date: Option<String>,
    pub process_date: Option<String>,
    pub record_date: Option<String>,
    pub payable_date: Option<String>,
    pub announced_at: Option<String>,
    pub old_rate: Option<f64>,
    pub new_rate: Option<f64>,
    pub source_rate: Option<f64>,
    pub rate: Option<f64>,
    pub cash_amount: Option<f64>,
    pub short_term: Option<f64>,
    pub long_term: Option<f64>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct CorporateAction {
    pub action_id: String,
    pub kind: ActionType,
    pub symbol: String,
    pub new_symbol: Option<String>,
    /// `ex_date > effective_date > process_date`.
    pub action_date: NaiveDate,
    pub announced_at: TimestampUs,
    /// Split ratio `s` (1 for every non-split class).
    pub ratio: f64,
    /// Cash per pre-split share `c` (0 for every non-dividend class).
    pub cash: f64,
    /// Close of the last bar before `action_date`; set for dividend-class rows.
    pub prev_close: Option<f64>,
}

impl CorporateAction {
    pub const fn class(&self) -> ActionClass {
        self.kind.class()
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExcludedAction {
    pub action_id: String,
    pub reason: &'static str,
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct NormalizedActions {
    pub actions: Vec<CorporateAction>,
    pub excluded: Vec<ExcludedAction>,
}

/// Announcement time: a bare date is known at 23:59:59 New York time; a full timestamp must
/// carry an offset; a missing value assumes the prior session close.
fn announced_at(
    raw: Option<&str>,
    action_date: NaiveDate,
    cal: &XnysCalendar,
) -> Option<TimestampUs> {
    let ts = |t: i64| Some(TimestampUs(t));
    match raw {
        Some(s) if s.len() == 10 => {
            let local = parse_strict_date(s).ok()?.and_hms_opt(23, 59, 59)?;
            ts(New_York
                .from_local_datetime(&local)
                .single()?
                .timestamp_micros())
        }
        Some(s) => ts(DateTime::parse_from_rfc3339(s).ok()?.timestamp_micros()),
        None => {
            let prior = *cal.prev_sessions(action_date, 1).first()?;
            Some(cal.session_bounds(prior)?.1)
        }
    }
}

fn dates(r: &RawAction, partition: NaiveDate) -> Option<NaiveDate> {
    let fields = [&r.ex_date, &r.effective_date, &r.process_date];
    let others = [&r.record_date, &r.payable_date];
    let (lo, hi) = (
        NaiveDate::from_ymd_opt(1970, 1, 1)?,
        partition + Duration::days(730),
    );
    let mut action_date = None;
    for f in fields.into_iter().flatten() {
        let d = parse_strict_date(f)
            .ok()
            .filter(|d| (lo..=hi).contains(d))?;
        action_date = action_date.or(Some(d));
    }
    for f in others.into_iter().flatten() {
        parse_strict_date(f).ok()?;
    }
    action_date
}

/// `short_term + long_term`, else `rate`, else `cash_amount`.
fn capital_gain(r: &RawAction) -> f64 {
    let split = r.short_term.is_some() || r.long_term.is_some();
    let total = r.short_term.unwrap_or(0.0) + r.long_term.unwrap_or(0.0);
    if split {
        total
    } else {
        r.rate.or(r.cash_amount).unwrap_or(f64::NAN)
    }
}

/// Normalizes every row of a fully collected batch. Unknown types fail the whole batch;
/// invalid dates and cash-guard violations exclude rows; REAX mismatches fail closed.
pub fn normalize_actions(
    raw: &[RawAction],
    partition: NaiveDate,
    cal: &XnysCalendar,
    prev_close: &dyn Fn(&str, NaiveDate) -> Option<f64>,
) -> Result<NormalizedActions, EtlError> {
    let mut excluded: BTreeMap<String, &'static str> = BTreeMap::new();
    let mut rows = Vec::with_capacity(raw.len());
    for r in raw {
        let kind: ActionType = r.action_type.parse()?;
        let symbols = [
            &r.symbol,
            &r.old_symbol,
            &r.acquiree_symbol,
            &r.source_symbol,
        ];
        let symbol = symbols.into_iter().find_map(Clone::clone);
        let date = dates(r, partition);
        let announced = date.and_then(|d| announced_at(r.announced_at.as_deref(), d, cal));
        let (Some(symbol), Some(action_date), Some(announced_at)) = (symbol, date, announced)
        else {
            excluded.insert(r.action_id.clone(), "invalid_dates");
            continue;
        };
        let nan = f64::NAN;
        let (ratio, cash) = match kind {
            ActionType::ForwardSplits | ActionType::ReverseSplits => {
                (r.new_rate.unwrap_or(nan) / r.old_rate.unwrap_or(nan), 0.0)
            }
            ActionType::StockDividends => (r.cash_amount.unwrap_or(nan), 0.0),
            ActionType::CashDividends => (1.0, r.cash_amount.unwrap_or(nan)),
            ActionType::CapitalGainsDistributions if capital_gain(r) == 0.0 => continue,
            ActionType::CapitalGainsDistributions => (1.0, capital_gain(r)),
            _ => (1.0, 0.0),
        };
        if !(ratio.is_finite() && ratio > 0.0) {
            excluded.insert(r.action_id.clone(), "invalid_ratio");
            continue;
        }
        let (action_id, new_symbol) = (r.action_id.clone(), r.new_symbol.clone());
        rows.push((
            r,
            CorporateAction {
                action_id,
                kind,
                symbol,
                new_symbol,
                action_date,
                announced_at,
                ratio,
                cash,
                prev_close: None,
            },
        ));
    }

    // Same-symbol, same-day split ratios (REAX and cash guards need the full batch).
    let mut splits: BTreeMap<(String, NaiveDate), Vec<f64>> = BTreeMap::new();
    for (_, a) in rows.iter().filter(|(_, a)| a.class() == ActionClass::Split) {
        splits
            .entry((a.symbol.clone(), a.action_date))
            .or_default()
            .push(a.ratio);
    }
    let same_day = |a: &CorporateAction| splits.get(&(a.symbol.clone(), a.action_date));
    for (r, a) in &rows {
        let same_symbol = a.new_symbol.as_ref().is_none_or(|n| *n == a.symbol);
        let (Some(new), Some(src)) = (r.new_rate, r.source_rate) else {
            continue;
        };
        if a.kind != ActionType::Reorganizations || !same_symbol {
            continue;
        }
        if !(new.is_finite() && src.is_finite() && new > 0.0 && src > 0.0) {
            return Err(EtlError::InvalidReorganization(a.action_id.clone()));
        }
        let ratio = new / src;
        let near = |s: &f64| (ratio - s).abs() <= 1e-9 * s.abs().max(1.0);
        if new != src && !same_day(a).is_some_and(|v| v.iter().any(near)) {
            let action_id = a.action_id.clone();
            return Err(EtlError::ReorgRatioMismatch { action_id, ratio });
        }
    }

    // Cash guards: `0 <= c < P/s` per row, and the same-day total must stay below `P/s`.
    let mut groups: BTreeMap<(String, NaiveDate), (f64, f64, Vec<String>)> = BTreeMap::new();
    for (_, a) in rows
        .iter_mut()
        .filter(|(_, a)| a.class() == ActionClass::Dividend)
    {
        let Some(p) = prev_close(&a.symbol, a.action_date) else {
            excluded.insert(a.action_id.clone(), "missing_previous_close");
            continue;
        };
        let s: f64 = same_day(a)
            .map_or(0.0, |v| v.iter().map(|s| s.ln()).sum::<f64>())
            .exp();
        let limit = p / s;
        if !(a.cash >= 0.0 && a.cash < limit) {
            excluded.insert(a.action_id.clone(), "cash_not_below_previous_close");
            continue;
        }
        a.prev_close = Some(p);
        let g = groups
            .entry((a.symbol.clone(), a.action_date))
            .or_insert((0.0, limit, vec![]));
        g.0 += a.cash;
        g.2.push(a.action_id.clone());
    }
    for (_, _, ids) in groups
        .into_values()
        .filter(|(total, limit, _)| total >= limit)
    {
        excluded.extend(
            ids.into_iter()
                .map(|id| (id, "same_day_cash_not_below_previous_close")),
        );
    }
    let actions = rows
        .into_iter()
        .map(|(_, a)| a)
        .filter(|a| !excluded.contains_key(&a.action_id));
    let actions = actions.collect();
    let excluded = excluded
        .into_iter()
        .map(|(action_id, reason)| ExcludedAction { action_id, reason });
    Ok(NormalizedActions {
        actions,
        excluded: excluded.collect(),
    })
}
