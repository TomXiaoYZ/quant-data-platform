//! Single-stream multi-candidate `Paper-Sim` arena, cashflow-immune `UnitNavPoint` tracking,
//! `L1..L4` telescoping `DriftBreakdown` linked to `qdp-trial-judge`, and daily ledger commits.

use std::collections::BTreeMap;
use std::sync::Arc;

use qdp_bt::{
    AccountingStepper, InstrumentSpec, ProtectiveStop, StepSnapshot, StrategyBarFrame,
    YieldCollateral, build_frame_ctx, target_portfolio_to_bt_inputs,
};
use qdp_core::{InstrumentId, TimestampUs};
use qdp_strategy::{DynStrategy, DynStrategyState, TargetPortfolio};
use qdp_trial_judge::watchdog::{
    EValueDriftMonitor, TelescopeAttribution, TelescopeSnapshot, evaluate_telescope,
};
use rayon::prelude::*;
use serde::{Deserialize, Serialize};
use serde_json::json;
use uuid::Uuid;

use crate::{ShadowForwardLedger, ShadowLedgerEntry, ShadowLedgerWrite, SimError, norm_finite};

const QTY_EPS: f64 = 1e-12;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct UnitNavPoint {
    #[serde(flatten)]
    pub step: StepSnapshot,
    pub intraday_mark_price: Option<f64>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DriftBreakdown {
    pub timestamp_us: i64,
    #[serde(flatten)]
    pub attr: TelescopeAttribution,
    pub e_value: f64,
    pub e_value_triggered: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct IntradayQuote {
    pub instrument_id: InstrumentId,
    pub observed_at: TimestampUs,
    pub mark_price: f64,
    pub bid_price: Option<f64>,
    pub ask_price: Option<f64>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SignalDriftSummary {
    pub bars_compared: usize,
    pub digest_mismatches: usize,
    pub max_abs_qty_diff: f64,
    pub l1_zero: bool,
}

pub fn compare_target_signals(
    exp: &[TargetPortfolio],
    act: &[TargetPortfolio],
    inst: InstrumentId,
    marks: &[f64],
    cs: f64,
    eqs: &[f64],
) -> Result<SignalDriftSummary, SimError> {
    if exp.len() != act.len() || exp.len() != marks.len() || exp.len() != eqs.len() {
        return Err(SimError::InvalidInput("signal length mismatch".into()));
    }
    let (mut mis, mut max_d) = (0usize, 0.0_f64);
    for i in 0..exp.len() {
        if exp[i].canonical_sha256()? != act[i].canonical_sha256()? {
            mis += 1;
        }
        let q0 = exp[i].net_quantity(inst, marks[i], cs, eqs[i])?;
        let q1 = act[i].net_quantity(inst, marks[i], cs, eqs[i])?;
        max_d = max_d.max((q1 - q0).abs());
    }
    let max_abs_qty_diff = norm_finite(max_d, "max_abs_qty_diff")?;
    Ok(SignalDriftSummary {
        bars_compared: exp.len(),
        digest_mismatches: mis,
        max_abs_qty_diff,
        l1_zero: mis == 0 && max_abs_qty_diff == 0.0,
    })
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CandidateSummary {
    pub candidate_id: String,
    pub strategy_spec_hash: String,
    pub bars_processed: usize,
    pub final_unit_nav: f64,
    pub final_equity: f64,
    pub intraday_unit_nav: Option<f64>,
    pub max_abs_l1_drift: f64,
    pub e_value: f64,
    pub e_value_triggered: bool,
    pub bankrupt: bool,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CandidateSimReport {
    pub workspace_id: Uuid,
    pub arena_id: String,
    #[serde(flatten)]
    pub summary: CandidateSummary,
    pub unit_nav_series: Vec<UnitNavPoint>,
    pub drift_series: Vec<DriftBreakdown>,
    pub target_digests: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PaperSimConfig {
    pub workspace_id: Uuid,
    pub arena_id: String,
    pub instrument_id: InstrumentId,
    pub instrument: InstrumentSpec,
    pub initial_cash: f64,
    pub collateral: Option<YieldCollateral>,
}

struct Slot {
    id: String,
    strat: Arc<dyn DynStrategy>,
    st: DynStrategyState,
    stp: AccountingStepper,
    stop: Option<ProtectiveStop>,
    targets: Vec<TargetPortfolio>,
    digests: Vec<String>,
    navs: Vec<UnitNavPoint>,
    drifts: Vec<DriftBreakdown>,
    mon: EValueDriftMonitor,
    intraday: Option<(f64, f64, f64)>,
    last_dt: Option<TimestampUs>,
}

impl Slot {
    fn summary(&self) -> CandidateSummary {
        CandidateSummary {
            candidate_id: self.id.clone(),
            strategy_spec_hash: self.strat.spec().spec_hash().into(),
            bars_processed: self.navs.len(),
            final_unit_nav: self.stp.unit_nav(),
            final_equity: self.stp.total_equity(),
            intraday_unit_nav: self.intraday.map(|x| x.2),
            max_abs_l1_drift: self
                .drifts
                .iter()
                .fold(0.0_f64, |m, d| m.max(d.attr.l1_signal_logic.abs())),
            e_value: self.mon.e_value(),
            e_value_triggered: self.mon.is_triggered(),
            bankrupt: self.stp.is_bankrupt(),
        }
    }
}

pub struct PaperSimEngine {
    cfg: PaperSimConfig,
    slots: Vec<Slot>,
}

impl PaperSimEngine {
    pub fn new(cfg: PaperSimConfig) -> Result<Self, SimError> {
        if cfg.arena_id.trim().is_empty() {
            return Err(SimError::InvalidInput("empty arena_id".into()));
        }
        let _ = AccountingStepper::try_new(
            cfg.instrument.clone(),
            cfg.initial_cash,
            cfg.collateral.clone(),
        )?;
        Ok(Self {
            cfg,
            slots: Vec::new(),
        })
    }
    pub fn candidate_count(&self) -> usize {
        self.slots.len()
    }
    pub fn register_candidate(
        &mut self,
        id: impl Into<String>,
        strat: Arc<dyn DynStrategy>,
    ) -> Result<(), SimError> {
        let id = id.into();
        if id.trim().is_empty() || self.slots.iter().any(|c| c.id == id) {
            return Err(SimError::InvalidInput(format!("invalid/duplicate `{id}`")));
        }
        let st = strat.init_state();
        let stp = AccountingStepper::try_new(
            self.cfg.instrument.clone(),
            self.cfg.initial_cash,
            self.cfg.collateral.clone(),
        )?;
        let mon = EValueDriftMonitor::new(-1.0, 0.02, 0.05)?;
        self.slots.push(Slot {
            id,
            strat,
            st,
            stp,
            stop: None,
            targets: Vec::new(),
            digests: Vec::new(),
            navs: Vec::new(),
            drifts: Vec::new(),
            mon,
            intraday: None,
            last_dt: None,
        });
        self.slots.sort_by(|a, b| a.id.cmp(&b.id));
        Ok(())
    }
    pub fn on_intraday_quote(&mut self, q: IntradayQuote) -> Result<(), SimError> {
        if q.instrument_id != self.cfg.instrument_id {
            return Err(SimError::InvalidInput(
                "intraday instrument_id mismatch".into(),
            ));
        }
        let m = norm_finite(q.mark_price, "mark_price")?;
        if let Some(b) = q.bid_price {
            let _ = norm_finite(b, "bid_price")?;
        }
        if let Some(a) = q.ask_price {
            let _ = norm_finite(a, "ask_price")?;
        }
        for s in &mut self.slots {
            let (eq, nav) = s.stp.intraday_nav_preview(m)?;
            s.intraday = Some((m, eq, nav));
        }
        Ok(())
    }
    pub fn on_closed_bar(
        &mut self,
        f: &StrategyBarFrame,
        cf: f64,
        teles: Option<&BTreeMap<String, TelescopeSnapshot>>,
    ) -> Result<(), SimError> {
        if f.bar.instrument_id != self.cfg.instrument_id {
            return Err(SimError::InvalidInput(
                "frame instrument_id mismatch".into(),
            ));
        }
        let (inst, cs) = (self.cfg.instrument_id, self.cfg.instrument.contract_size);
        self.slots
            .par_iter_mut()
            .try_for_each(|s| -> Result<(), SimError> {
                let open = s.stp.begin_bar(&f.tick, s.stop, cf)?;
                let pf = s
                    .stp
                    .portfolio_snapshot(inst, f.bar.close_time, f.tick.mark_price)?;
                let ctx = build_frame_ctx(inst, pf, f)?;
                let tgt = s.strat.on_bar(&mut s.st, &ctx)?;
                let dig = tgt.canonical_sha256()?;
                let (slvs, nstop) = target_portfolio_to_bt_inputs(
                    &tgt,
                    inst,
                    f.tick.mark_price,
                    cs,
                    s.stp.total_equity(),
                )?;
                let step = s.stp.finish_bar(&f.tick, open, &slvs)?;
                s.stop = if step.position_qty.abs() > QTY_EPS && !step.bankrupt {
                    nstop
                } else {
                    None
                };
                let tele = teles
                    .and_then(|m| m.get(&s.id))
                    .copied()
                    .unwrap_or(TelescopeSnapshot {
                        r_l0: step.unit_return,
                        r_obs_bt: step.unit_return,
                        r_live_wt_theo: step.unit_return,
                        r_real_fill_theo_carry: step.unit_return,
                        r_live: step.unit_return,
                    });
                let attr = evaluate_telescope(tele)?;
                let trig = s.mon.observe(attr.total_drift)?;
                s.navs.push(UnitNavPoint {
                    intraday_mark_price: s.intraday.map(|x| x.0),
                    step,
                });
                s.drifts.push(DriftBreakdown {
                    timestamp_us: f.tick.timestamp_us,
                    attr,
                    e_value: s.mon.e_value(),
                    e_value_triggered: trig,
                });
                s.targets.push(tgt);
                s.digests.push(dig);
                s.last_dt = Some(f.bar.close_time);
                s.intraday = None;
                Ok(())
            })
    }
    pub async fn commit_ledger_snapshot(
        &self,
        ledger: &ShadowForwardLedger,
        at: Option<TimestampUs>,
    ) -> Result<Vec<ShadowLedgerEntry>, SimError> {
        let mut out = Vec::with_capacity(self.slots.len());
        for s in &self.slots {
            let (Some(n), Some(d), Some(ts)) = (s.navs.last(), s.drifts.last(), s.digests.last())
            else {
                continue;
            };
            let dt = s.last_dt.unwrap_or(TimestampUs(n.step.timestamp_us));
            let day = dt
                .to_datetime_utc()
                .map_or_else(|| "1970-01-01".into(), |x| x.format("%Y-%m-%d").to_string());
            let w = ShadowLedgerWrite {
                workspace_id: self.cfg.workspace_id,
                arena_id: self.cfg.arena_id.clone(),
                candidate_id: s.id.clone(),
                strategy_spec_hash: s.strat.spec().spec_hash().into(),
                trading_day: day,
                decision_time: dt,
                target_sha256: ts.clone(),
                unit_nav: n.step.unit_nav,
                total_equity: n.step.total_equity,
                l1_drift: d.attr.l1_signal_logic,
                l2_drift: d.attr.l2_execution_slippage,
                l3_drift: d.attr.l3_funding_and_carry,
                l4_drift: d.attr.l4_data_revision,
                payload: json!({"unit_nav_point": n, "drift_breakdown": d}),
            };
            out.push(ledger.append(w, at).await?);
        }
        Ok(out)
    }
    pub fn candidate_targets(&self, id: &str) -> Result<&[TargetPortfolio], SimError> {
        self.slot(id).map(|s| s.targets.as_slice())
    }
    pub fn candidate_target_digests(&self, id: &str) -> Result<&[String], SimError> {
        self.slot(id).map(|s| s.digests.as_slice())
    }
    pub fn query_candidate_report(&self, id: &str) -> Result<CandidateSimReport, SimError> {
        let s = self.slot(id)?;
        Ok(CandidateSimReport {
            workspace_id: self.cfg.workspace_id,
            arena_id: self.cfg.arena_id.clone(),
            summary: s.summary(),
            unit_nav_series: s.navs.clone(),
            drift_series: s.drifts.clone(),
            target_digests: s.digests.clone(),
        })
    }
    pub fn leaderboard(&self) -> Vec<CandidateSummary> {
        let mut xs: Vec<_> = self.slots.iter().map(Slot::summary).collect();
        xs.sort_by(|a, b| {
            b.final_unit_nav
                .total_cmp(&a.final_unit_nav)
                .then_with(|| a.candidate_id.cmp(&b.candidate_id))
        });
        xs
    }
    fn slot(&self, id: &str) -> Result<&Slot, SimError> {
        self.slots
            .iter()
            .find(|c| c.id == id)
            .ok_or_else(|| SimError::InvalidInput(format!("unknown `{id}`")))
    }
}
