//! Causal decision context (`DecisionCtx`) with construction-time temporal truncation.

use std::collections::BTreeMap;

use qdp_core::{ClosedBar, ClosedBarInput, InstrumentId, TimestampUs};
use qdp_indicators::{FieldValue, IndicatorOutput};
use serde::{Deserialize, Serialize};

use crate::{StrategyError as SE, canonical_finite_f64 as cf64};

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PortfolioSnapshot {
    pub as_of: TimestampUs,
    pub cash: f64,
    pub total_equity: f64,
    pub unit_nav: f64,
    pub positions: BTreeMap<InstrumentId, f64>,
}

impl PortfolioSnapshot {
    pub fn empty(as_of: TimestampUs, cash: f64) -> Result<Self, SE> {
        let c = cf64(cash, "portfolio.cash")?;
        Ok(Self {
            as_of,
            cash: c,
            total_equity: c,
            unit_nav: 1.0,
            positions: BTreeMap::new(),
        })
    }
    pub fn position_qty(&self, inst: InstrumentId) -> f64 {
        self.positions.get(&inst).copied().unwrap_or(0.0)
    }
    pub fn canonicalize(&self) -> Result<Self, SE> {
        let positions = self
            .positions
            .iter()
            .map(|(&id, &q)| Ok((id, cf64(q, "position.quantity")?)))
            .collect::<Result<BTreeMap<_, _>, SE>>()?;
        Ok(Self {
            as_of: self.as_of,
            cash: cf64(self.cash, "portfolio.cash")?,
            total_equity: cf64(self.total_equity, "portfolio.total_equity")?,
            unit_nav: cf64(self.unit_nav, "portfolio.unit_nav")?,
            positions,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TimedIndicatorOutput {
    pub instrument_id: InstrumentId,
    pub spec_hash: String,
    pub as_of_time: TimestampUs,
    pub available_at: TimestampUs,
    pub output: IndicatorOutput,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct DegradedSignal {
    pub instrument_id: InstrumentId,
    pub observed_at: TimestampUs,
    pub degraded: bool,
}

pub trait DecisionCtx: Send + Sync {
    fn decision_time(&self) -> TimestampUs;
    fn indicator(&self, inst: InstrumentId, spec_hash: &str, field: &str) -> Option<&FieldValue>;
    fn last_bar(&self, inst: InstrumentId) -> Option<&ClosedBar>;
    fn portfolio(&self) -> &PortfolioSnapshot;
    fn is_degraded(&self, inst: InstrumentId) -> bool;
}

/// Construction-time guarded [`DecisionCtx`] physically dropping all future bars/indicators/flags.
#[derive(Debug, Clone, PartialEq)]
pub struct GuardedDecisionCtx {
    dt: TimestampUs,
    pf: PortfolioSnapshot,
    bars: BTreeMap<InstrumentId, ClosedBar>,
    inds: BTreeMap<(InstrumentId, String), IndicatorOutput>,
    degs: BTreeMap<InstrumentId, bool>,
    dropped: [usize; 3],
}

fn nz(v: f64) -> f64 {
    if v == 0.0 { 0.0 } else { v }
}

impl GuardedDecisionCtx {
    pub fn new(
        dt: TimestampUs,
        pf: PortfolioSnapshot,
        bars_in: &[ClosedBar],
        inds_in: &[TimedIndicatorOutput],
        degs_in: &[DegradedSignal],
    ) -> Result<Self, SE> {
        if pf.as_of > dt {
            return Err(SE::FuturePortfolioSnapshot {
                as_of: pf.as_of.as_micros(),
                decision_time: dt.as_micros(),
            });
        }
        let pf = pf.canonicalize()?;
        let (mut bars, mut inds, mut degs, mut dropped) = (
            BTreeMap::<InstrumentId, ClosedBar>::new(),
            BTreeMap::new(),
            BTreeMap::new(),
            [0; 3],
        );
        for b in bars_in {
            if b.close_time > dt || b.available_at > dt {
                dropped[0] += 1;
            } else if bars
                .get(&b.instrument_id)
                .is_none_or(|c| (b.close_time, b.available_at) >= (c.close_time, c.available_at))
            {
                let inp = ClosedBarInput {
                    open: nz(b.open),
                    high: nz(b.high),
                    low: nz(b.low),
                    close: nz(b.close),
                    volume: nz(b.volume),
                    turnover: b.turnover.map(nz),
                    mark_close: b.mark_close.map(nz),
                    funding_rate: b.funding_rate.map(nz),
                    ..**b
                };
                let n = ClosedBar::try_new_with_domain(inp, b.price_domain()).map_err(|_| {
                    SE::NonFiniteValue {
                        field: "closed_bar",
                    }
                })?;
                bars.insert(n.instrument_id, n);
            }
        }
        let mut its = BTreeMap::new();
        for x in inds_in {
            if x.as_of_time > dt || x.available_at > dt {
                dropped[1] += 1;
            } else {
                let (k, st) = (
                    (x.instrument_id, x.spec_hash.clone()),
                    (x.as_of_time, x.available_at),
                );
                if its.get(&k).is_none_or(|c| st >= *c) {
                    its.insert(k.clone(), st);
                    let fields = x
                        .output
                        .fields
                        .iter()
                        .map(|(fk, fv)| {
                            let v = match fv {
                                FieldValue::F64(n) => FieldValue::f64_or_null(*n),
                                o => o.clone(),
                            };
                            (fk.clone(), v)
                        })
                        .collect();
                    inds.insert(k, IndicatorOutput { fields });
                }
            }
        }
        let mut dts = BTreeMap::new();
        for s in degs_in {
            if s.observed_at > dt {
                dropped[2] += 1;
            } else if dts
                .get(&s.instrument_id)
                .is_none_or(|c| s.observed_at >= *c)
            {
                dts.insert(s.instrument_id, s.observed_at);
                degs.insert(s.instrument_id, s.degraded);
            }
        }
        Ok(Self {
            dt,
            pf,
            bars,
            inds,
            degs,
            dropped,
        })
    }
    pub fn dropped_future_bars(&self) -> usize {
        self.dropped[0]
    }
    pub fn dropped_future_indicators(&self) -> usize {
        self.dropped[1]
    }
    pub fn dropped_future_degraded(&self) -> usize {
        self.dropped[2]
    }
}

impl DecisionCtx for GuardedDecisionCtx {
    fn decision_time(&self) -> TimestampUs {
        self.dt
    }
    fn indicator(&self, i: InstrumentId, h: &str, f: &str) -> Option<&FieldValue> {
        let key = (i, h.to_owned());
        self.inds.get(&key).and_then(|o| o.get(f))
    }
    fn last_bar(&self, i: InstrumentId) -> Option<&ClosedBar> {
        self.bars.get(&i)
    }
    fn portfolio(&self) -> &PortfolioSnapshot {
        &self.pf
    }
    fn is_degraded(&self, i: InstrumentId) -> bool {
        self.degs.get(&i).copied().unwrap_or(false)
    }
}
