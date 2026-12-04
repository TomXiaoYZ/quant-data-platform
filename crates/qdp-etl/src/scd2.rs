//! Streaming per-partition SCD2 builder for `silver.instrument`: deterministic
//! `instrument_id = be(sha256(provider_id)[..8]) & i64::MAX`, alias continuity through
//! rename / symbol-change / split-with-`new_symbol` actions, carry-forward of open stock/ETF
//! versions, and closing of superseded versions at `new_effective_from - 1 day`.

use std::collections::{BTreeMap, HashMap, HashSet};

use chrono::{Duration, NaiveDate};
use qdp_core::InstrumentId;
use uuid::Uuid;

use crate::EtlError;
use crate::actions::{ActionClass, CorporateAction};
use crate::normalize_cik;

/// Synthetic fixture identity `uuid5(NAMESPACE_URL, "quant.synthetic/" + symbol)`; such
/// instruments never reach gold (real vendor IDs such as SIX's are kept).
pub fn synthetic_instrument_id(symbol: &str) -> InstrumentId {
    let u = Uuid::new_v5(
        &Uuid::NAMESPACE_URL,
        format!("quant.synthetic/{symbol}").as_bytes(),
    );
    InstrumentId::from_canonical_key(&u.to_string())
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AssetSnapshot {
    pub provider_id: String,
    pub symbol: String,
    pub name: String,
    /// `us_equity` or `us_option`.
    pub asset_class: String,
    pub asset_type: Option<String>,
    pub status: String,
    pub cik: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum InstrumentKind {
    Stock,
    Etf,
    Option,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InstrumentVersion {
    pub instrument_id: InstrumentId,
    pub provider_id: String,
    pub symbol: String,
    pub name: String,
    pub kind: InstrumentKind,
    pub cik: Option<String>,
    pub active: bool,
    pub effective_from: NaiveDate,
    pub effective_to: Option<NaiveDate>,
}

impl InstrumentVersion {
    fn same_attrs(&self, o: &Self) -> bool {
        (&self.symbol, &self.name, self.kind, &self.cik, self.active)
            == (&o.symbol, &o.name, o.kind, &o.cik, o.active)
    }
}

/// `SYMBOL_CONTINUITY_ACTIONS` edge `old_symbol -> new_symbol`, effective from `effective`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SymbolContinuity {
    pub old_symbol: String,
    pub new_symbol: String,
    pub effective: NaiveDate,
}

impl SymbolContinuity {
    pub fn from_actions(actions: &[CorporateAction]) -> Vec<Self> {
        actions
            .iter()
            .filter(|a| matches!(a.class(), ActionClass::SymbolChange | ActionClass::Split))
            .filter_map(|a| {
                Some(Self {
                    old_symbol: a.symbol.clone(),
                    new_symbol: a.new_symbol.clone().filter(|n| *n != a.symbol)?,
                    effective: a.action_date,
                })
            })
            .collect()
    }
}

/// Dated identity for actions: the instrument whose version carried `symbol` on `action_date`,
/// unless a different instrument held it the day before and the action moves that holder out
/// (symbol change, delisting, split with `new_symbol`), or the ticker retired on `action_date`
/// (rename `OLD -> NEW`). Adjustments thus survive renames and never leak across a ticker reuse.
/// Actions without a covering version are not attributed.
pub fn resolve_action_instruments(
    actions: &[CorporateAction],
    versions: &[InstrumentVersion],
) -> Vec<(InstrumentId, CorporateAction)> {
    let covers = |v: &&InstrumentVersion, d: NaiveDate| {
        v.effective_from <= d && v.effective_to.is_none_or(|t| d <= t)
    };
    let resolve = |a: &CorporateAction| {
        let mine = || versions.iter().filter(|v| v.symbol == a.symbol);
        let prior = a.action_date - Duration::days(1);
        let prev = mine().find(|v| covers(v, prior));
        let curr = mine().find(|v| covers(v, a.action_date));
        let outgoing = matches!(
            a.class(),
            ActionClass::SymbolChange | ActionClass::Delisting
        ) || a.new_symbol.as_ref().is_some_and(|n| *n != a.symbol);
        let v = match (prev, curr) {
            (Some(p), Some(c)) if p.instrument_id != c.instrument_id && !outgoing => c,
            (p, c) => p.or(c)?,
        };
        Some((v.instrument_id, a.clone()))
    };
    actions.iter().filter_map(resolve).collect()
}

#[derive(Debug, Default)]
pub struct Scd2Builder {
    open: BTreeMap<InstrumentId, InstrumentVersion>,
    provider_ids: HashMap<String, InstrumentId>,
}

impl Scd2Builder {
    /// Applies one daily asset snapshot (partitions must arrive in ascending `day` order) and
    /// returns the versions closed by it. `ingested_on` drives the snapshot rename guard: a
    /// snapshot taken 0–5 days after `day` may take over a symbol held by another instrument.
    pub fn push_day(
        &mut self,
        day: NaiveDate,
        ingested_on: NaiveDate,
        snapshot: &[AssetSnapshot],
        continuity: &[SymbolContinuity],
    ) -> Result<Vec<InstrumentVersion>, EtlError> {
        let near_day = (day..=day + Duration::days(5)).contains(&ingested_on);
        let present: HashSet<&str> = snapshot.iter().map(|a| a.provider_id.as_str()).collect();
        // Pre-partition ownership: alias resolution must not depend on snapshot order.
        let held: HashMap<String, InstrumentVersion> = self
            .open
            .values()
            .map(|v| (v.symbol.clone(), v.clone()))
            .collect();
        let owner = |s: &str| held.get(s).map(|v| v.instrument_id);
        let mut touched = HashSet::new();
        let mut closed = Vec::new();
        for a in snapshot {
            let id = match self.provider_ids.get(&a.provider_id) {
                Some(id) => *id,
                None => continuity
                    .iter()
                    .filter(|c| c.new_symbol == a.symbol && c.effective <= day)
                    .find_map(|c| {
                        // Only the holder of `old_symbol` before the edge took effect inherits.
                        let old = held.get(&c.old_symbol)?;
                        let vacated = !present.contains(old.provider_id.as_str());
                        (vacated && old.effective_from < c.effective).then_some(old.instrument_id)
                    })
                    .unwrap_or_else(|| InstrumentId::from_canonical_key(&a.provider_id)),
            };
            let displaced = owner(&a.symbol).filter(|o| *o != id);
            if displaced.is_some() && !near_day {
                continue;
            }
            self.provider_ids.insert(a.provider_id.clone(), id);
            touched.insert(id);
            let has_etf = |s: &str| s.contains("ETF");
            let kind = if a.asset_class.contains("option") {
                InstrumentKind::Option
            } else if a.asset_type.as_deref().is_some_and(has_etf) || has_etf(&a.name) {
                InstrumentKind::Etf
            } else {
                InstrumentKind::Stock
            };
            let next = InstrumentVersion {
                instrument_id: id,
                provider_id: a.provider_id.clone(),
                symbol: a.symbol.clone(),
                name: a.name.clone(),
                kind,
                cik: a.cik.as_deref().map(normalize_cik).transpose()?,
                active: a.status == "active",
                effective_from: day,
                effective_to: None,
            };
            // A timely snapshot hands the symbol over: the previous holder's version closes.
            let still_held =
                |o: &InstrumentId| self.open.get(o).is_some_and(|v| v.symbol == a.symbol);
            if let Some(o) = displaced.filter(still_held) {
                closed.extend(self.close(o, day));
            }
            if !self.open.get(&id).is_some_and(|cur| cur.same_attrs(&next)) {
                closed.extend(self.close(id, day));
                self.open.insert(id, next);
            }
        }
        let gone: Vec<InstrumentId> = self
            .open
            .values()
            .filter(|v| !touched.contains(&v.instrument_id) && v.kind == InstrumentKind::Option)
            .map(|v| v.instrument_id)
            .collect();
        for id in gone {
            closed.extend(self.close(id, day));
        }
        Ok(closed)
    }

    fn close(&mut self, id: InstrumentId, day: NaiveDate) -> Option<InstrumentVersion> {
        let mut v = self.open.remove(&id)?;
        v.effective_to = Some(day - Duration::days(1));
        Some(v)
    }

    pub fn open_versions(&self) -> impl Iterator<Item = &InstrumentVersion> {
        self.open.values()
    }
}
