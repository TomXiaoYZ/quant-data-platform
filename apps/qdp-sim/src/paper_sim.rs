//! Single-stream multi-candidate `Paper-Sim` arena, cashflow-immune `UnitNavPoint` tracking,
//! `L1..L4` telescoping `DriftBreakdown` linked to `qdp-trial-judge`, and daily ledger commits.

use std::collections::{BTreeMap, VecDeque};
use std::sync::Arc;

use ed25519_dalek::VerifyingKey;
use qdp_access::{PendingLedgerWrite, TrialLedger, attested_bars_sha256};
use qdp_bt::{
    AccountingStepper, AssetMode, BacktestError, Clock, InstrumentSpec, ProtectiveStop,
    ReceiptEnvelope, StepSnapshot, StrategyBarFrame, SystemClock, YieldCollateral, build_frame_ctx,
    frame_decision_time, target_portfolio_to_bt_inputs, verify_receipt_guard,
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
const US_PER_HOUR: i64 = 3_600_000_000;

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
    pub family_id: String,
    pub arena_id: String,
    pub instrument_id: InstrumentId,
    pub instrument: InstrumentSpec,
    pub initial_cash: f64,
    pub collateral: Option<YieldCollateral>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SimAttemptCommitment {
    pub attempt_entry_sha256: String,
    pub receipt_public_sha256: String,
    pub bars_sha256: String,
    pub frames_authorized: usize,
}

#[derive(Debug, Clone)]
struct AuthorizedFrame {
    timestamp_us: i64,
    bar_sha256: String,
    attempt_sha256: String,
}

fn validate_frame_step(
    cfg: &PaperSimConfig,
    prev_ts: Option<i64>,
    f: &StrategyBarFrame,
) -> Result<(), SimError> {
    if f.bar.instrument_id != cfg.instrument_id {
        return Err(SimError::InvalidInput(
            "frame instrument_id mismatch".into(),
        ));
    }
    if f.bar.close_time.as_micros() != f.tick.timestamp_us {
        return Err(SimError::InvalidInput(
            "frame bar.close_time != tick.timestamp_us".into(),
        ));
    }
    if let Some(p) = prev_ts {
        if f.tick.timestamp_us <= p {
            return Err(SimError::InvalidInput(format!(
                "non-monotonic frame timestamp {} <= {p}",
                f.tick.timestamp_us
            )));
        }
        let fs = i64::from(cfg.instrument.funding_interval_h) * US_PER_HOUR;
        if cfg.instrument.mode == AssetMode::LinearPerp
            && fs > 0
            && (f.tick.timestamp_us - 1).div_euclid(fs) > p.div_euclid(fs)
        {
            return Err(SimError::InvalidInput(format!(
                "skipped funding boundary between {p} and {}",
                f.tick.timestamp_us
            )));
        }
    }
    Ok(())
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
    gate_vk: VerifyingKey,
    clock: Arc<dyn Clock>,
    slots: Vec<Slot>,
    authorized: VecDeque<AuthorizedFrame>,
    last_authorized_ts: Option<i64>,
    last_tick_ts: Option<i64>,
    last_attempt_sha256: Option<String>,
}

impl PaperSimEngine {
    pub fn new(cfg: PaperSimConfig, gate_vk: VerifyingKey) -> Result<Self, SimError> {
        Self::with_clock(cfg, gate_vk, Arc::new(SystemClock))
    }
    pub fn with_clock(
        cfg: PaperSimConfig,
        gate_vk: VerifyingKey,
        clock: Arc<dyn Clock>,
    ) -> Result<Self, SimError> {
        if cfg.arena_id.trim().is_empty() || cfg.family_id.trim().is_empty() {
            return Err(SimError::InvalidInput("empty arena_id or family_id".into()));
        }
        let _ = AccountingStepper::try_new(
            cfg.instrument.clone(),
            cfg.initial_cash,
            cfg.collateral.clone(),
        )?;
        Ok(Self {
            cfg,
            gate_vk,
            clock,
            slots: Vec::new(),
            authorized: VecDeque::new(),
            last_authorized_ts: None,
            last_tick_ts: None,
            last_attempt_sha256: None,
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
        if self.last_authorized_ts.is_some() || self.last_tick_ts.is_some() {
            return Err(SimError::InvalidInput(
                "cannot register candidate after evaluation batch authorization".into(),
            ));
        }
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
    /// Verify `ReadReceiptV2` provenance and record an immutable pre-execution `paper_sim_attempt`
    /// entry in `TrialLedger` before advancing any candidates via `on_closed_bar`.
    pub async fn authorize_batch(
        &mut self,
        frames: &[StrategyBarFrame],
        receipt: &ReceiptEnvelope,
        trial_ledger: &TrialLedger,
        at: Option<TimestampUs>,
    ) -> Result<SimAttemptCommitment, SimError> {
        if self.slots.is_empty() || frames.is_empty() {
            return Err(SimError::InvalidInput(
                "authorize_batch requires >= 1 candidate and >= 1 frame".into(),
            ));
        }
        let (mut prev, mut ticks) = (self.last_authorized_ts, Vec::with_capacity(frames.len()));
        for f in frames {
            validate_frame_step(&self.cfg, prev, f)?;
            prev = Some(f.tick.timestamp_us);
            ticks.push(f.tick.clone());
        }
        let now = self.clock.now_us();
        let (r_pub, b_sha) = verify_receipt_guard(
            receipt,
            &self.gate_vk,
            self.cfg.workspace_id,
            &self.cfg.family_id,
            (&self.cfg.instrument.symbol, self.cfg.instrument.mode),
            &ticks,
            now,
        )
        .map_err(|e| match e {
            BacktestError::ReceiptGuard(m) => SimError::ReceiptGuard(m),
            other => SimError::Backtest(other),
        })?;
        let r_sha = receipt
            .receipt
            .ledger_entry_sha256
            .clone()
            .ok_or_else(|| SimError::ReceiptGuard("missing ledger_entry_sha256".into()))?;
        let (r_seq, pc_sha) = (
            receipt.receipt.seq,
            receipt.receipt.claim.public_claim_sha256()?,
        );
        let cands: BTreeMap<String, String> = self
            .slots
            .iter()
            .map(|s| (s.id.clone(), s.strat.spec().spec_hash().to_owned()))
            .collect();
        let w = PendingLedgerWrite {
            kind: "evaluation".into(),
            candidate_id: None,
            verdict: None,
            payload: json!({
                "source": "qdp-sim",
                "phase": "paper_sim_attempt",
                "arena_id": self.cfg.arena_id,
                "instrument_symbol": self.cfg.instrument.symbol,
                "candidates": cands,
                "receipt_entry_sha256": r_sha,
                "receipt_public_sha256": r_pub,
                "bars_sha256": b_sha,
                "frame_count": frames.len(),
                "holdout_rows_exposed": receipt.receipt.claim.holdout_rows_exposed,
            }),
            receipt_digests: vec![r_pub.clone(), r_sha.clone()],
        };
        let (ins, ()) = trial_ledger
            .append_checked::<_, (), SimError>(
                self.cfg.workspace_id,
                &self.cfg.family_id,
                at,
                |ch| {
                    let on = ch.iter().any(|e| {
                        e.kind == "read_receipt"
                            && e.seq == r_seq
                            && e.entry_sha256 == r_sha
                            && e.receipt_digests.contains(&pc_sha)
                    });
                    if !on {
                        return Err(SimError::ReceiptGuard("receipt not on chain".into()));
                    }
                    Ok((Some(w), ()))
                },
            )
            .await?;
        let attempt_entry_sha256 = ins
            .ok_or_else(|| SimError::ReceiptGuard("missing paper_sim_attempt entry".into()))?
            .entry_sha256;
        let sym = self.cfg.instrument.symbol.as_str();
        for f in frames {
            let bar_sha256 = attested_bars_sha256(&[f.tick.to_attested_bar(sym)]);
            self.authorized.push_back(AuthorizedFrame {
                timestamp_us: f.tick.timestamp_us,
                bar_sha256,
                attempt_sha256: attempt_entry_sha256.clone(),
            });
        }
        self.last_authorized_ts = prev;
        Ok(SimAttemptCommitment {
            attempt_entry_sha256,
            receipt_public_sha256: r_pub,
            bars_sha256: b_sha,
            frames_authorized: frames.len(),
        })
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
        validate_frame_step(&self.cfg, self.last_tick_ts, f)?;
        let auth = self.authorized.front().ok_or_else(|| {
            SimError::ReceiptGuard(
                "frame not authorized via ReadReceiptV2 and TrialLedger commitment".into(),
            )
        })?;
        let sym = self.cfg.instrument.symbol.as_str();
        let bar_sha = attested_bars_sha256(&[f.tick.to_attested_bar(sym)]);
        if f.tick.timestamp_us != auth.timestamp_us || bar_sha != auth.bar_sha256 {
            return Err(SimError::ReceiptGuard(
                "frame does not match authorized ReadReceiptV2 batch".into(),
            ));
        }
        let (inst, cs, dt) = (
            self.cfg.instrument_id,
            self.cfg.instrument.contract_size,
            frame_decision_time(f),
        );
        self.slots
            .par_iter_mut()
            .try_for_each(|s| -> Result<(), SimError> {
                let open = s.stp.begin_bar(&f.tick, s.stop, cf)?;
                let pf = s.stp.portfolio_snapshot(inst, dt, f.tick.mark_price)?;
                let ctx = build_frame_ctx(inst, pf, f)?;
                let tgt = s.strat.on_bar(&mut s.st, &ctx)?;
                let dig = tgt.canonical_sha256()?;
                let has_target = tgt
                    .targets
                    .get(&inst)
                    .is_some_and(|e| !e.sleeves.is_empty());
                let (slvs, nstop) = target_portfolio_to_bt_inputs(
                    &tgt,
                    inst,
                    f.tick.mark_price,
                    cs,
                    s.stp.total_equity(),
                )?;
                let step = s.stp.finish_bar(&f.tick, open, &slvs)?;
                s.stop = if step.position_qty.abs() > QTY_EPS && !step.bankrupt {
                    if has_target || nstop.is_some() {
                        nstop
                    } else {
                        s.stop
                    }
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
                s.last_dt = Some(dt);
                s.intraday = None;
                Ok(())
            })?;
        if let Some(done) = self.authorized.pop_front() {
            self.last_attempt_sha256 = Some(done.attempt_sha256);
        }
        self.last_tick_ts = Some(f.tick.timestamp_us);
        Ok(())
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
                payload: json!({
                    "unit_nav_point": n,
                    "drift_breakdown": d,
                    "trial_attempt_sha256": self.last_attempt_sha256,
                }),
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
