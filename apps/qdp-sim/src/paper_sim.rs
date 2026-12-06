//! Single-stream multi-candidate `Paper-Sim` arena, cashflow-immune `UnitNavPoint` tracking,
//! `L1..L4` telescoping `DriftBreakdown` linked to `qdp-trial-judge`, and daily ledger commits.

use std::collections::{BTreeMap, VecDeque};
use std::sync::Arc;

use ed25519_dalek::VerifyingKey;
use qdp_access::{
    PendingLedgerWrite, TrialLedger, attested_bars_sha256, canonical_json_string, sha256_hex,
};
use qdp_bt::{
    AccountingStepper, AssetMode, BacktestError, CashFlowEvent, Clock, InstrumentSpec,
    ProtectiveStop, ReceiptEnvelope, StepSnapshot, StrategyBarFrame, SystemClock, YieldCollateral,
    build_frame_ctx, frame_bar_matches_tick, frame_decision_time, target_portfolio_to_bt_inputs,
    verify_receipt_guard,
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
    pub candidate_attempt_sha256s: BTreeMap<String, String>,
    pub receipt_public_sha256: String,
    pub bars_sha256: String,
    pub frames_inputs_sha256: String,
    pub cash_flows_sha256: String,
    pub frames_authorized: usize,
}

#[derive(Debug, Clone)]
struct AuthorizedFrame {
    timestamp_us: i64,
    bar_sha256: String,
    frame_sha256: String,
    authorized_cf: f64,
    candidate_attempts: BTreeMap<String, String>,
}

fn frame_inputs_sha256(f: &StrategyBarFrame) -> Result<String, SimError> {
    let val = serde_json::to_value(f)?;
    Ok(sha256_hex(canonical_json_string(&val)?.as_bytes()))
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
    if !frame_bar_matches_tick(f, cfg.instrument.mode) {
        return Err(SimError::InvalidInput(
            "frame bar fields diverge from attested tick".into(),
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
    last_attempt_sha256: Option<String>,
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
    batch_seq: u64,
    last_batch_digest: Option<String>,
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
            batch_seq: 0,
            last_batch_digest: None,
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
            last_attempt_sha256: None,
        });
        self.slots.sort_by(|a, b| a.id.cmp(&b.id));
        Ok(())
    }
    /// Verify `ReadReceiptV2` provenance and record judge-compatible per-candidate pre-execution
    /// `bt_attempt` entries in `TrialLedger` before advancing any candidates via `on_closed_bar`.
    pub async fn authorize_batch(
        &mut self,
        frames: &[StrategyBarFrame],
        cash_flows: &[CashFlowEvent],
        receipt: &ReceiptEnvelope,
        trial_ledger: &TrialLedger,
        at: Option<TimestampUs>,
    ) -> Result<SimAttemptCommitment, SimError> {
        if self.slots.is_empty() || frames.is_empty() {
            return Err(SimError::InvalidInput(
                "authorize_batch requires >= 1 candidate and >= 1 frame".into(),
            ));
        }
        let (mut prev, mut ticks, mut frame_shas) = (
            self.last_authorized_ts,
            Vec::with_capacity(frames.len()),
            Vec::with_capacity(frames.len()),
        );
        for f in frames {
            validate_frame_step(&self.cfg, prev, f)?;
            frame_shas.push(frame_inputs_sha256(f)?);
            prev = Some(f.tick.timestamp_us);
            ticks.push(f.tick.clone());
        }
        let mut cf_by_ts: BTreeMap<i64, f64> = BTreeMap::new();
        for cf in cash_flows {
            let amt = norm_finite(cf.amount, "cash_flow")?;
            if ticks
                .binary_search_by_key(&cf.timestamp_us, |t| t.timestamp_us)
                .is_err()
            {
                return Err(SimError::InvalidInput(format!(
                    "cash_flow timestamp {} not in authorized batch",
                    cf.timestamp_us
                )));
            }
            let e = cf_by_ts.entry(cf.timestamp_us).or_insert(0.0);
            *e = norm_finite(*e + amt, "cash_flow")?;
        }
        let per_bar_cfs: Vec<(i64, f64)> = frames
            .iter()
            .map(|f| {
                let ts = f.tick.timestamp_us;
                (ts, cf_by_ts.get(&ts).copied().unwrap_or(0.0))
            })
            .collect();
        let cf_bits: Vec<(i64, String)> = per_bar_cfs
            .iter()
            .map(|&(ts, v)| (ts, format!("0x{:016x}", v.to_bits())))
            .collect();
        let cash_flows_sha256 = sha256_hex(canonical_json_string(&json!(cf_bits))?.as_bytes());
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
        let frames_inputs_sha256 =
            sha256_hex(canonical_json_string(&json!(frame_shas))?.as_bytes());
        let config_sha256 =
            sha256_hex(canonical_json_string(&serde_json::to_value(&self.cfg)?)?.as_bytes());
        let prev_batch_digest = self.last_batch_digest.clone();
        let next_batch = self.batch_seq + 1;
        let batch_digest = sha256_hex(
            canonical_json_string(&json!([
                prev_batch_digest,
                next_batch,
                config_sha256,
                r_sha,
                frames_inputs_sha256,
                cash_flows_sha256,
            ]))?
            .as_bytes(),
        );
        let mut candidate_attempt_sha256s = BTreeMap::new();
        for s in &self.slots {
            let tid_key = json!([
                self.cfg.workspace_id,
                self.cfg.family_id,
                self.cfg.arena_id,
                prev_batch_digest,
                batch_digest,
                config_sha256,
                s.id,
                s.strat.spec().spec_hash(),
                next_batch,
                r_sha,
                frames_inputs_sha256,
                cash_flows_sha256,
            ]);
            let tid = format!(
                "psim:{}",
                sha256_hex(canonical_json_string(&tid_key)?.as_bytes())
            );
            let w = PendingLedgerWrite {
                kind: "evaluation".into(),
                candidate_id: Some(s.id.clone()),
                verdict: None,
                payload: json!({
                    "source": "qdp-sim",
                    "phase": "bt_attempt",
                    "trial_id": tid,
                    "candidate_id": s.id,
                    "strategy_spec_hash": s.strat.spec().spec_hash(),
                    "arena_id": self.cfg.arena_id,
                    "config_sha256": config_sha256,
                    "prev_batch_digest": prev_batch_digest,
                    "batch_digest": batch_digest,
                    "instrument_symbol": self.cfg.instrument.symbol,
                    "receipt_entry_sha256": r_sha,
                    "receipt_public_sha256": r_pub,
                    "bars_sha256": b_sha,
                    "frames_inputs_sha256": frames_inputs_sha256,
                    "cash_flows_sha256": cash_flows_sha256,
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
            let entry_sha = ins
                .ok_or_else(|| SimError::ReceiptGuard("missing bt_attempt entry".into()))?
                .entry_sha256;
            candidate_attempt_sha256s.insert(s.id.clone(), entry_sha);
        }
        let sym = self.cfg.instrument.symbol.as_str();
        for ((f, f_sha), (_, authorized_cf)) in frames.iter().zip(frame_shas).zip(per_bar_cfs) {
            let bar_sha256 = attested_bars_sha256(&[f.tick.to_attested_bar(sym)]);
            self.authorized.push_back(AuthorizedFrame {
                timestamp_us: f.tick.timestamp_us,
                bar_sha256,
                frame_sha256: f_sha,
                authorized_cf,
                candidate_attempts: candidate_attempt_sha256s.clone(),
            });
        }
        self.batch_seq = next_batch;
        self.last_batch_digest = Some(batch_digest);
        self.last_authorized_ts = prev;
        Ok(SimAttemptCommitment {
            candidate_attempt_sha256s,
            receipt_public_sha256: r_pub,
            bars_sha256: b_sha,
            frames_inputs_sha256,
            cash_flows_sha256,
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
        let cf = norm_finite(cf, "cash_flow")?;
        validate_frame_step(&self.cfg, self.last_tick_ts, f)?;
        if let Some(tmap) = teles {
            for snap in tmap.values() {
                let _ = evaluate_telescope(*snap)?;
            }
        }
        let auth = self.authorized.front().ok_or_else(|| {
            SimError::ReceiptGuard(
                "frame not authorized via ReadReceiptV2 and TrialLedger commitment".into(),
            )
        })?;
        let sym = self.cfg.instrument.symbol.as_str();
        let bar_sha = attested_bars_sha256(&[f.tick.to_attested_bar(sym)]);
        let f_sha = frame_inputs_sha256(f)?;
        if f.tick.timestamp_us != auth.timestamp_us
            || bar_sha != auth.bar_sha256
            || f_sha != auth.frame_sha256
            || cf.to_bits() != auth.authorized_cf.to_bits()
        {
            return Err(SimError::ReceiptGuard(
                "frame or cash_flow does not match authorized ReadReceiptV2 batch".into(),
            ));
        }
        let (inst, cs, dt) = (
            self.cfg.instrument_id,
            self.cfg.instrument.contract_size,
            frame_decision_time(f),
        );
        // Compute all candidate transitions on O(1) cloned mutable heads (without copying
        // accumulated history vectors) so any failure is atomic and O(C * N) over N bars.
        let staged = self
            .slots
            .par_iter()
            .map(|s| -> Result<_, SimError> {
                let mut st = s.strat.load_state(&s.strat.dump_state(&s.st)?)?;
                let mut stp = s.stp.clone_head_without_history();
                let mut mon = s.mon.clone();
                let open = stp.begin_bar(&f.tick, s.stop, cf)?;
                let pf = stp.portfolio_snapshot(inst, dt, f.tick.mark_price)?;
                let ctx = build_frame_ctx(inst, pf, f)?;
                let tgt = s.strat.on_bar(&mut st, &ctx)?;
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
                    stp.total_equity(),
                )?;
                let step = stp.finish_bar(&f.tick, open, &slvs)?;
                let next_stop = if step.position_qty.abs() > QTY_EPS && !step.bankrupt {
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
                let trig = mon.observe(attr.total_drift)?;
                let nav_pt = UnitNavPoint {
                    intraday_mark_price: s.intraday.map(|x| x.0),
                    step,
                };
                let drift_pt = DriftBreakdown {
                    timestamp_us: f.tick.timestamp_us,
                    attr,
                    e_value: mon.e_value(),
                    e_value_triggered: trig,
                };
                Ok((st, stp, mon, next_stop, nav_pt, drift_pt, tgt, dig))
            })
            .collect::<Result<Vec<_>, _>>()?;
        let done = self.authorized.pop_front();
        for (s, (st, stp, mon, next_stop, nav_pt, drift_pt, tgt, dig)) in
            self.slots.iter_mut().zip(staged)
        {
            s.st = st;
            s.stp.apply_head_from(stp);
            s.mon = mon;
            s.stop = next_stop;
            s.navs.push(nav_pt);
            s.drifts.push(drift_pt);
            s.targets.push(tgt);
            s.digests.push(dig);
            s.last_dt = Some(dt);
            s.intraday = None;
            if let Some(ref d) = done {
                s.last_attempt_sha256 = d.candidate_attempts.get(&s.id).cloned();
            }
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
                    "trial_attempt_sha256": s.last_attempt_sha256,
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
