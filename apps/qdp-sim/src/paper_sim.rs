//! Single-stream multi-candidate `Paper-Sim` arena with metered cleanroom accounting,
//! monotonic multi-instrument [`CausalFrameScheduler`], cashflow-immune `UnitNavPoint`,
//! real 4-track counterfactual `L1..L4` drift attribution (plus explicit `Unbound` state),
//! and per-candidate idempotent ledger commits.

use std::collections::{BTreeMap, VecDeque};
use std::sync::Arc;

use ed25519_dalek::VerifyingKey;
use qdp_access::{
    AccessGateway, AccessRequestContext, AttestedBboQuote, TrialLedger, attested_bars_sha256,
    attested_bbo_quotes_sha256, canonical_json_string, sha256_hex,
};
use qdp_bt::engine::{accounting_config_digest_sha256, verify_slice_receipt};
use qdp_bt::{
    AccountingStepper, AssetMode, BacktestEngine, BacktestError, CashFlowEvent,
    CausalFrameScheduler, Clock, FrozenBacktestBaseline, InstrumentSpec, MarketTick,
    ProtectiveStop, ReceiptEnvelope, SleeveTarget, StepSnapshot, StrategyBarFrame,
    StrategyInputReceipts, SystemClock, YieldCollateral, frame_bar_matches_tick,
    target_portfolio_to_bt_inputs, validate_instrument_and_cash, verify_strategy_input_receipts,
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

use crate::{
    ShadowForwardLedger, ShadowLedgerEntry, ShadowLedgerWrite, SimError, norm_finite,
    round_down_lot_size,
};

const QTY_EPS: f64 = 1e-12;
const US_PER_HOUR: i64 = 3_600_000_000;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct UnitNavPoint {
    #[serde(flatten)]
    pub step: StepSnapshot,
    pub intraday_mark_price: Option<f64>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DriftReturnSources {
    pub baseline_sha256: String,
    pub decision_time: TimestampUs,
    pub execution_timestamp_us: i64,
    pub bbo_observed_at: Option<TimestampUs>,
    pub r_l0_ideal_baseline: f64,
    pub r_obs_bt_delay_degraded: f64,
    pub r_live_wt_theo_signal: f64,
    pub r_real_fill_theo_carry_bbo: f64,
    pub r_live_actual: f64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum DriftAttribution {
    Bound {
        #[serde(flatten)]
        attr: TelescopeAttribution,
        sources: DriftReturnSources,
    },
    Unbound {
        reason: String,
    },
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DriftBreakdown {
    pub timestamp_us: i64,
    pub attribution: DriftAttribution,
    pub e_value: Option<f64>,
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
    pub max_abs_l1_drift: Option<f64>,
    pub e_value: Option<f64>,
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
    #[serde(default)]
    pub lot_size: Option<f64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SimAttemptCommitment {
    pub candidate_attempt_sha256s: BTreeMap<String, String>,
    pub receipt_public_sha256: String,
    pub bars_sha256: String,
    pub frames_inputs_sha256: String,
    pub cash_flows_sha256: String,
    pub quotes_sha256: String,
    pub frames_authorized: usize,
}

#[derive(Debug, Clone)]
struct AuthorizedFrame {
    timestamp_us: i64,
    bar_sha256: String,
    frame_sha256: String,
    authorized_cf: f64,
    authorized_bbo: Option<(f64, f64, TimestampUs)>,
    candidate_attempts: BTreeMap<String, String>,
}

fn frame_inputs_sha256(f: &StrategyBarFrame) -> Result<String, SimError> {
    Ok(sha256_hex(
        canonical_json_string(&serde_json::to_value(f)?)?.as_bytes(),
    ))
}

fn validate_frame_step(
    cfg: &PaperSimConfig,
    prev_ts: Option<i64>,
    f: &StrategyBarFrame,
) -> Result<(), SimError> {
    if f.bar.instrument_id != cfg.instrument_id || !frame_bar_matches_tick(f, cfg.instrument.mode) {
        return Err(SimError::InvalidInput(
            "frame instrument_id or tick mismatch".into(),
        ));
    }
    if let Some(p) = prev_ts {
        let fs = i64::from(cfg.instrument.funding_interval_h) * US_PER_HOUR;
        let gap_bad = cfg.instrument.mode == AssetMode::LinearPerp
            && fs > 0
            && (f.tick.timestamp_us - 1).div_euclid(fs) > p.div_euclid(fs);
        if f.tick.timestamp_us <= p || gap_bad {
            return Err(SimError::InvalidInput(
                "non-monotonic frame or skipped funding boundary".into(),
            ));
        }
    }
    Ok(())
}

fn quantize_sleeves(
    sleeves: &[SleeveTarget],
    lot_size: Option<f64>,
) -> Result<Vec<SleeveTarget>, SimError> {
    let Some(lot) = lot_size else {
        return Ok(sleeves.to_vec());
    };
    if sleeves.is_empty() {
        return Ok(Vec::new());
    }
    let net: f64 = sleeves.iter().map(|s| s.target_qty).sum();
    let is_maker = sleeves.iter().all(|s| s.is_maker);
    Ok(vec![SleeveTarget {
        sleeve_id: "net_quantized".into(),
        target_qty: round_down_lot_size(net, lot)?,
        is_maker,
    }])
}

pub fn canonical_bbo_digest(sym: &str, qs: &[(i64, IntradayQuote)]) -> Result<String, SimError> {
    let mut rows = Vec::with_capacity(qs.len());
    for &(ts, q) in qs {
        let (Some(b), Some(a)) = (q.bid_price, q.ask_price) else {
            return Err(SimError::InvalidInput("missing BBO".into()));
        };
        let (mk, bd, ak) = (
            norm_finite(q.mark_price, "m")?,
            norm_finite(b, "b")?,
            norm_finite(a, "a")?,
        );
        let (symbol, bar_ts_us, observed_at_us) = (sym.to_owned(), ts, q.observed_at.as_micros());
        rows.push(AttestedBboQuote {
            symbol,
            bar_ts_us,
            observed_at_us,
            mark_price: mk,
            bid_price: bd,
            ask_price: ak,
        });
    }
    Ok(attested_bbo_quotes_sha256(sym, &rows)?)
}
type BboRows = Vec<(i64, IntradayQuote)>;
#[derive(Debug, Clone)]
pub struct GuardedBboBatch(String, InstrumentId, BboRows, ReceiptEnvelope, String);
impl GuardedBboBatch {
    pub async fn export_from_gateway(
        gw: &AccessGateway,
        req: &AccessRequestContext,
        sql: &str,
        symbol: impl Into<String>,
        inst: InstrumentId,
        range: Option<(i64, i64)>,
        ho: bool,
    ) -> Result<Self, SimError> {
        let sym = symbol.into();
        let (r, rows) = gw.export_market_bbo_quotes(req, sql, &sym, range).await?;
        let mk_q = |q: AttestedBboQuote| {
            let iq = IntradayQuote {
                instrument_id: inst,
                observed_at: TimestampUs(q.observed_at_us),
                mark_price: q.mark_price,
                bid_price: Some(q.bid_price),
                ask_price: Some(q.ask_price),
            };
            (q.bar_ts_us, iq)
        };
        let qs: BboRows = rows.into_iter().map(mk_q).collect();
        let dig = canonical_bbo_digest(&sym, &qs)?;
        Ok(Self(
            sym,
            inst,
            qs,
            ReceiptEnvelope {
                receipt: r,
                allow_holdout_ceremony: ho,
            },
            dig,
        ))
    }
    pub fn quotes(&self) -> &[(i64, IntradayQuote)] {
        &self.2
    }
    pub fn digest_sha256(&self) -> &str {
        &self.4
    }
}
fn next_stop(
    snap: &StepSnapshot,
    has_tgt: bool,
    ns: Option<ProtectiveStop>,
    prev: Option<ProtectiveStop>,
) -> Option<ProtectiveStop> {
    if snap.position_qty.abs() > QTY_EPS && !snap.bankrupt {
        if has_tgt || ns.is_some() { ns } else { prev }
    } else {
        None
    }
}

struct CfCtx<'a> {
    tick: &'a MarketTick,
    cf: f64,
    inst: InstrumentId,
    cs: f64,
    primary: &'a AccountingStepper,
}

fn target_to_sleeves(
    tgt: Option<&TargetPortfolio>,
    inst: InstrumentId,
    mark: f64,
    cs: f64,
    eq: f64,
) -> Result<(Vec<SleeveTarget>, bool, Option<ProtectiveStop>), SimError> {
    let Some(t) = tgt else {
        return Ok((Vec::new(), false, None));
    };
    let ht = t.targets.get(&inst).is_some_and(|e| !e.sleeves.is_empty());
    let (sv, ns) = target_portfolio_to_bt_inputs(t, inst, mark, cs, eq)?;
    Ok((sv, ht, ns))
}

#[allow(clippy::type_complexity)]
fn step_strat_cf(
    tr: &mut (AccountingStepper, Option<ProtectiveStop>),
    c: &CfCtx<'_>,
    st: &mut DynStrategyState,
    (strat, sched, pre_as_of, due): (
        &dyn DynStrategy,
        &CausalFrameScheduler,
        TimestampUs,
        &[TimestampUs],
    ),
    (lot, bbo, bf): (Option<f64>, Option<(f64, f64)>, Option<f64>),
) -> Result<StepSnapshot, SimError> {
    tr.0.arm_cf(c.primary, c.tick)?;
    let (m, pre) = (
        c.tick.mark_price,
        tr.0.portfolio_snapshot(c.inst, pre_as_of, c.tick.mark_price)?,
    );
    let open = tr.0.begin_bar(c.tick, tr.1, c.cf)?;
    let mut tgt = None;
    for &dt in due {
        let mut pf = pre.clone();
        if dt.as_micros() >= c.tick.timestamp_us {
            pf = tr.0.portfolio_snapshot(c.inst, dt, m)?;
        }
        tgt = Some(strat.on_bar(st, &sched.build_ctx(dt, pf)?)?);
    }
    let (sv, ht, ns) = target_to_sleeves(tgt.as_ref(), c.inst, m, c.cs, tr.0.total_equity())?;
    let slvs = quantize_sleeves(&sv, lot)?;
    let snap =
        tr.0.finish_bar_counterfactual(c.tick, open, &slvs, bbo, bf)?;
    tr.1 = next_stop(&snap, ht, ns, tr.1);
    Ok(snap)
}

struct CounterfactualTracks([(AccountingStepper, Option<ProtectiveStop>); 3]);

impl CounterfactualTracks {
    fn fork(stp: &AccountingStepper, bl: &FrozenBacktestBaseline) -> Result<Self, SimError> {
        let (spec, fund) = (
            bl.instrument(),
            (bl.initial_cash(), bl.collateral().cloned()),
        );
        let mut fill_spec = spec.clone();
        fill_spec.half_spread_bps = stp.spec().half_spread_bps;
        fill_spec.slippage_bps = stp.spec().slippage_bps;
        Ok(Self([
            (
                stp.fork_counterfactual_with_collateral(spec.clone(), fund.clone())?,
                None,
            ),
            (
                stp.fork_counterfactual_with_collateral(spec.clone(), fund.clone())?,
                None,
            ),
            (
                stp.fork_counterfactual_with_collateral(fill_spec, fund)?,
                None,
            ),
        ]))
    }
    fn clone_heads(&self) -> Result<Self, SimError> {
        Ok(Self([
            (self.0[0].0.clone_cf_head()?, self.0[0].1),
            (self.0[1].0.clone_cf_head()?, self.0[1].1),
            (self.0[2].0.clone_cf_head()?, self.0[2].1),
        ]))
    }
}

struct Slot {
    id: String,
    strat: Arc<dyn DynStrategy>,
    bl_strat: Option<Arc<dyn DynStrategy>>,
    st: DynStrategyState,
    obs_st: Option<DynStrategyState>,
    theo_st: DynStrategyState,
    fill_st: DynStrategyState,
    stp: Option<AccountingStepper>,
    stop: Option<ProtectiveStop>,
    baseline: Option<FrozenBacktestBaseline>,
    cf_tracks: Option<CounterfactualTracks>,
    targets: Vec<TargetPortfolio>,
    digests: Vec<String>,
    navs: Vec<UnitNavPoint>,
    drifts: Vec<DriftBreakdown>,
    mon: EValueDriftMonitor,
    intraday: Option<(IntradayQuote, f64, f64)>,
    last_dt: Option<TimestampUs>,
    last_attempt_sha256: Option<String>,
}

impl Slot {
    fn summary(&self) -> CandidateSummary {
        let (mut bound, mut max_l1) = (false, 0.0_f64);
        for d in &self.drifts {
            if let DriftAttribution::Bound { attr, .. } = &d.attribution {
                (bound, max_l1) = (true, max_l1.max(attr.l1_signal_logic.abs()));
            }
        }
        let stp = self.stp.as_ref();
        CandidateSummary {
            candidate_id: self.id.clone(),
            strategy_spec_hash: self.strat.spec().spec_hash().into(),
            bars_processed: self.navs.len(),
            final_unit_nav: stp.map_or(1.0, AccountingStepper::unit_nav),
            final_equity: stp.map_or(0.0, AccountingStepper::total_equity),
            intraday_unit_nav: self.intraday.map(|x| x.2),
            max_abs_l1_drift: bound.then_some(max_l1),
            e_value: bound.then(|| self.mon.e_value()),
            e_value_triggered: bound && self.mon.is_triggered(),
            bankrupt: stp.is_some_and(AccountingStepper::is_bankrupt),
        }
    }
}

pub struct PaperSimEngine {
    cfg: PaperSimConfig,
    gate_vk: VerifyingKey,
    clock: Arc<dyn Clock>,
    sched: CausalFrameScheduler,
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
        if cfg.arena_id.trim().is_empty()
            || cfg.family_id.trim().is_empty()
            || cfg.lot_size.is_some_and(|l| !l.is_finite() || l <= 0.0)
        {
            return Err(SimError::InvalidInput("invalid PaperSimConfig".into()));
        }
        validate_instrument_and_cash(&cfg.instrument, cfg.initial_cash, cfg.collateral.as_ref())?;
        Ok(Self {
            cfg,
            gate_vk,
            clock,
            sched: CausalFrameScheduler::new(),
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
        let id = id.into();
        if self.last_authorized_ts.is_some()
            || self.last_tick_ts.is_some()
            || id.trim().is_empty()
            || self.slots.iter().any(|c| c.id == id)
        {
            return Err(SimError::InvalidInput(format!("cannot register `{id}`")));
        }
        self.slots.push(Slot {
            id,
            st: strat.init_state(),
            obs_st: None,
            theo_st: strat.init_state(),
            fill_st: strat.init_state(),
            strat,
            bl_strat: None,
            stp: None,
            stop: None,
            baseline: None,
            cf_tracks: None,
            targets: Vec::new(),
            digests: Vec::new(),
            navs: Vec::new(),
            drifts: Vec::new(),
            mon: EValueDriftMonitor::new(-1.0, 0.02, 0.05)?,
            intraday: None,
            last_dt: None,
            last_attempt_sha256: None,
        });
        self.slots.sort_by(|a, b| a.id.cmp(&b.id));
        Ok(())
    }
    pub async fn bind_candidate_baseline(
        &mut self,
        candidate_id: &str,
        baseline: FrozenBacktestBaseline,
        trial_ledger: &TrialLedger,
    ) -> Result<(), SimError> {
        self.bind_candidate_baseline_with_strategy(candidate_id, baseline, None, trial_ledger)
            .await
    }
    pub async fn bind_candidate_baseline_with_strategy(
        &mut self,
        candidate_id: &str,
        baseline: FrozenBacktestBaseline,
        baseline_strategy: Option<Arc<dyn DynStrategy>>,
        trial_ledger: &TrialLedger,
    ) -> Result<(), SimError> {
        if self.last_tick_ts.is_some()
            || baseline.workspace_id() != self.cfg.workspace_id
            || baseline.family_id() != self.cfg.family_id
            || baseline.instrument_id() != self.cfg.instrument_id
            || baseline.instrument().symbol != self.cfg.instrument.symbol
        {
            return Err(SimError::InvalidInput("invalid baseline binding".into()));
        }
        if let Some(ref bs) = baseline_strategy
            && bs.spec().spec_hash() != baseline.strategy_spec_hash()
        {
            return Err(SimError::InvalidInput(
                "baseline strategy spec_hash mismatch".into(),
            ));
        }
        baseline.verify_against_ledger(trial_ledger).await?;
        if let Some(a_sha) = self
            .authorized
            .front()
            .and_then(|f| f.candidate_attempts.get(candidate_id))
        {
            let ch = trial_ledger
                .verify_ledger_chain(self.cfg.workspace_id, &self.cfg.family_id)
                .await?;
            if !ch.iter().any(|e| e.entry_sha256 == *a_sha) {
                return Err(SimError::ReceiptGuard("baseline ledger mismatch".into()));
            }
        }
        let slot = self
            .slots
            .iter_mut()
            .find(|c| c.id == candidate_id)
            .ok_or_else(|| SimError::InvalidInput(format!("unknown `{candidate_id}`")))?;
        if let Some(ref stp) = slot.stp {
            slot.cf_tracks = Some(CounterfactualTracks::fork(stp, &baseline)?);
        }
        let same = slot.strat.spec().spec_hash() == baseline.strategy_spec_hash();
        let obs = baseline_strategy
            .as_deref()
            .or(same.then_some(slot.strat.as_ref()));
        slot.obs_st = obs.map(|s| s.init_state());
        slot.bl_strat = baseline_strategy;
        slot.baseline = Some(baseline);
        Ok(())
    }
    pub async fn authorize_batch(
        &mut self,
        frames: &[StrategyBarFrame],
        cash_flows: &[CashFlowEvent],
        receipt: &ReceiptEnvelope,
        trial_ledger: &TrialLedger,
        at: Option<TimestampUs>,
    ) -> Result<SimAttemptCommitment, SimError> {
        self.authorize_batch_with_quotes(frames, cash_flows, None, receipt, trial_ledger, at)
            .await
    }
    pub async fn authorize_batch_with_quotes(
        &mut self,
        frames: &[StrategyBarFrame],
        cash_flows: &[CashFlowEvent],
        bbo: Option<&GuardedBboBatch>,
        receipt: &ReceiptEnvelope,
        trial_ledger: &TrialLedger,
        at: Option<TimestampUs>,
    ) -> Result<SimAttemptCommitment, SimError> {
        let z = StrategyInputReceipts::default();
        self.authorize_batch_with_inputs(frames, cash_flows, bbo, &z, receipt, trial_ledger, at)
            .await
    }
    #[allow(clippy::too_many_arguments)]
    pub async fn authorize_batch_with_inputs(
        &mut self,
        frames: &[StrategyBarFrame],
        cash_flows: &[CashFlowEvent],
        bbo: Option<&GuardedBboBatch>,
        inputs: &StrategyInputReceipts,
        receipt: &ReceiptEnvelope,
        trial_ledger: &TrialLedger,
        at: Option<TimestampUs>,
    ) -> Result<SimAttemptCommitment, SimError> {
        if self.slots.is_empty() || frames.is_empty() {
            return Err(SimError::InvalidInput(
                "authorize_batch requires >= 1 candidate and frame".into(),
            ));
        }
        let (mut prev, mut ticks, mut frame_shas) =
            (self.last_authorized_ts, Vec::new(), Vec::new());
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
                return Err(SimError::InvalidInput(
                    "cash_flow timestamp not in batch".into(),
                ));
            }
            let e = cf_by_ts.entry(cf.timestamp_us).or_insert(0.0);
            *e = norm_finite(*e + amt, "cash_flow")?;
        }
        let execution_quotes = bbo.map_or(&[][..], |b| b.2.as_slice());
        let (mut bbo_by_ts, mut lo, mut hi) = (BTreeMap::new(), i64::MAX, i64::MIN);
        for &(bar_ts, q) in execution_quotes {
            (lo, hi) = (lo.min(bar_ts), hi.max(bar_ts));
            if q.instrument_id != self.cfg.instrument_id
                || ticks
                    .binary_search_by_key(&bar_ts, |t| t.timestamp_us)
                    .is_err()
                || q.observed_at.as_micros() > bar_ts
            {
                return Err(SimError::InvalidInput(
                    "invalid execution quote binding".into(),
                ));
            }
            let _ = norm_finite(q.mark_price, "mark_price")?;
            let (Some(b), Some(a)) = (q.bid_price, q.ask_price) else {
                return Err(SimError::InvalidInput(
                    "execution quote requires bid and ask".into(),
                ));
            };
            let (b, a) = (norm_finite(b, "bid")?, norm_finite(a, "ask")?);
            if b <= 0.0 || a < b || bbo_by_ts.insert(bar_ts, (b, a, q.observed_at)).is_some() {
                return Err(SimError::InvalidInput("invalid/dup BBO".into()));
            }
        }
        let vk_c = (&self.gate_vk, Some(self.clock.now_us()), trial_ledger);
        let (ws, fam) = (self.cfg.workspace_id, self.cfg.family_id.as_str());
        let (ho, sym) = (
            receipt.allow_holdout_ceremony,
            self.cfg.instrument.symbol.as_str(),
        );
        let map_e = |e| match e {
            BacktestError::ReceiptGuard(m) => SimError::ReceiptGuard(m),
            o => SimError::Backtest(o),
        };
        let in_shas = verify_strategy_input_receipts(frames, sym, vk_c, (ws, fam, ho), inputs)
            .await
            .map_err(map_e)?;
        let (bbo_r_sha, bbo_dig) = if let Some(b) = bbo {
            let dig = canonical_bbo_digest(sym, &b.2)?;
            if b.0 != sym || b.1 != self.cfg.instrument_id || b.2.is_empty() || dig != b.4 {
                return Err(SimError::ReceiptGuard("BBO batch mismatch".into()));
            }
            let a = (&b.3, &self.gate_vk, self.clock.now_us(), trial_ledger);
            (
                verify_slice_receipt(a, (ws, fam, sym, ho), (lo, hi, b.2.len(), &dig)).await?,
                dig,
            )
        } else {
            (String::new(), String::new())
        };
        let (ir, mut ex_rcpts) = (inputs, bbo.map(|b| &b.3).into_iter().collect::<Vec<_>>());
        let rs = [&ir.primary_bars, &ir.auxiliary_bars, &ir.indicators];
        for (s, r) in in_shas.iter().zip(rs) {
            if let Some(e) = r.as_ref().filter(|_| !s.is_empty()) {
                ex_rcpts.push(e);
            }
        }
        let (mut per_bar_cfs, mut per_bar_bbos, mut cf_bits, mut q_bits) =
            (Vec::new(), Vec::new(), Vec::new(), Vec::new());
        for f in frames {
            let ts = f.tick.timestamp_us;
            let cf = cf_by_ts.get(&ts).copied().unwrap_or(0.0);
            let bbo = bbo_by_ts.get(&ts).copied();
            per_bar_cfs.push((ts, cf));
            per_bar_bbos.push(bbo);
            cf_bits.push((ts, format!("0x{:016x}", cf.to_bits())));
            q_bits.push((
                ts,
                bbo.map(|(b, a, obs)| {
                    (
                        format!("0x{:016x}", b.to_bits()),
                        format!("0x{:016x}", a.to_bits()),
                        obs.as_micros(),
                    )
                }),
            ));
        }
        let cash_flows_sha256 = sha256_hex(canonical_json_string(&json!(cf_bits))?.as_bytes());
        let quotes_sha256 = sha256_hex(canonical_json_string(&json!(q_bits))?.as_bytes());
        let r_sha = receipt
            .receipt
            .ledger_entry_sha256
            .clone()
            .ok_or_else(|| SimError::ReceiptGuard("missing ledger_entry_sha256".into()))?;
        let frames_inputs_sha256 =
            sha256_hex(canonical_json_string(&json!(frame_shas))?.as_bytes());
        let config_sha256 =
            sha256_hex(canonical_json_string(&serde_json::to_value(&self.cfg)?)?.as_bytes());
        let (prev_batch_digest, next_batch) = (self.last_batch_digest.clone(), self.batch_seq + 1);
        let canon_in: Vec<_> = in_shas
            .iter()
            .filter(|s| !s.is_empty())
            .cloned()
            .collect::<std::collections::BTreeSet<_>>()
            .into_iter()
            .collect();
        let batch_digest = sha256_hex(
            canonical_json_string(&json!([
                prev_batch_digest,
                next_batch,
                config_sha256,
                r_sha,
                frames_inputs_sha256,
                cash_flows_sha256,
                quotes_sha256,
                bbo_r_sha,
                bbo_dig,
                canon_in
            ]))?
            .as_bytes(),
        );
        let auth_engine = BacktestEngine::with_clock(self.gate_vk, self.clock.clone());
        let (mut auths, mut candidate_attempt_sha256s, mut r_pub, mut b_sha) =
            (Vec::new(), BTreeMap::new(), String::new(), String::new());
        for s in &self.slots {
            if let Some(ref bl) = s.baseline {
                bl.verify_against_ledger(trial_ledger).await?;
            }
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
                quotes_sha256
            ]);
            let tid = format!(
                "psim:{}",
                sha256_hex(canonical_json_string(&tid_key)?.as_bytes())
            );
            let cfg_dig = accounting_config_digest_sha256(
                &self.cfg.instrument,
                self.cfg.initial_cash,
                self.cfg.collateral.as_ref(),
            )?;
            let sc = (ws, fam, s.id.as_str(), tid.as_str());
            let mk = ((sym, self.cfg.instrument.mode), ticks.as_slice());
            let (rc, dg) = (
                (receipt, ex_rcpts.as_slice()),
                (cfg_dig.as_str(), batch_digest.as_str()),
            );
            let auth = auth_engine
                .authorize_forward_attempt_with_inputs(sc, mk, rc, dg, trial_ledger, at)
                .await
                .map_err(|e| match e {
                    BacktestError::ReceiptGuard(m) => SimError::ReceiptGuard(m),
                    BacktestError::IdempotencyConflict(m) => SimError::IdempotencyConflict(m),
                    other => SimError::Backtest(other),
                })?;
            (r_pub, b_sha) = (
                auth.receipt_public_sha256().to_owned(),
                auth.bars_sha256().to_owned(),
            );
            candidate_attempt_sha256s
                .insert(s.id.clone(), auth.attempt_ledger_entry_sha256().to_owned());
            auths.push(auth);
        }
        for (s, auth) in self.slots.iter_mut().zip(auths) {
            match &mut s.stp {
                Some(stp) => stp.extend_authorization(auth)?,
                None => {
                    let stp = AccountingStepper::from_authorized(
                        self.cfg.instrument.clone(),
                        self.cfg.initial_cash,
                        self.cfg.collateral.clone(),
                        auth,
                    )?;
                    if let Some(ref bl) = s.baseline {
                        s.cf_tracks = Some(CounterfactualTracks::fork(&stp, bl)?);
                    }
                    s.stp = Some(stp);
                }
            }
        }
        let sym = self.cfg.instrument.symbol.as_str();
        for (((f, f_sha), (_, authorized_cf)), authorized_bbo) in frames
            .iter()
            .zip(frame_shas)
            .zip(per_bar_cfs)
            .zip(per_bar_bbos)
        {
            self.authorized.push_back(AuthorizedFrame {
                timestamp_us: f.tick.timestamp_us,
                bar_sha256: attested_bars_sha256(&[f.tick.to_attested_bar(sym)]),
                frame_sha256: f_sha,
                authorized_cf,
                authorized_bbo,
                candidate_attempts: candidate_attempt_sha256s.clone(),
            });
        }
        (
            self.batch_seq,
            self.last_batch_digest,
            self.last_authorized_ts,
        ) = (next_batch, Some(batch_digest), prev);
        Ok(SimAttemptCommitment {
            candidate_attempt_sha256s,
            receipt_public_sha256: r_pub,
            bars_sha256: b_sha,
            frames_inputs_sha256,
            cash_flows_sha256,
            quotes_sha256,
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
        if q.bid_price
            .is_some_and(|b| norm_finite(b, "bid").is_err_and(|_| true) || b <= 0.0)
            || q.ask_price
                .is_some_and(|a| norm_finite(a, "ask").is_err_and(|_| true) || a <= 0.0)
            || q.bid_price.zip(q.ask_price).is_some_and(|(b, a)| b > a)
        {
            return Err(SimError::InvalidInput("invalid intraday BBO quote".into()));
        }
        for s in &mut self.slots {
            let (eq, nav) = match &s.stp {
                Some(stp) => stp.intraday_nav_preview(m)?,
                None => (self.cfg.initial_cash, 1.0),
            };
            s.intraday = Some((q, eq, nav));
        }
        Ok(())
    }
    pub fn on_closed_bar(&mut self, f: &StrategyBarFrame, cf: f64) -> Result<(), SimError> {
        let cf = norm_finite(cf, "cash_flow")?;
        validate_frame_step(&self.cfg, self.last_tick_ts, f)?;
        let auth = self
            .authorized
            .front()
            .ok_or_else(|| SimError::ReceiptGuard("frame not authorized".into()))?;
        let bar_sha = attested_bars_sha256(&[f.tick.to_attested_bar(&self.cfg.instrument.symbol)]);
        let f_sha = frame_inputs_sha256(f)?;
        if f.tick.timestamp_us != auth.timestamp_us
            || bar_sha != auth.bar_sha256
            || f_sha != auth.frame_sha256
            || cf.to_bits() != auth.authorized_cf.to_bits()
        {
            return Err(SimError::ReceiptGuard(
                "frame or cash_flow does not match authorized batch".into(),
            ));
        }
        let mut next_sched = self.sched.clone();
        let due = next_sched.ingest_and_drain_due(f);
        let (inst, cs, lot_size, prev_tick_ts, auth_bbo) = (
            self.cfg.instrument_id,
            self.cfg.instrument.contract_size,
            self.cfg.lot_size,
            self.last_tick_ts,
            auth.authorized_bbo,
        );
        let staged = self
            .slots
            .par_iter()
            .map(|s| -> Result<_, SimError> {
                let base_stp = s
                    .stp
                    .as_ref()
                    .ok_or_else(|| SimError::ReceiptGuard("candidate not authorized".into()))?;
                let observed_bbo = s
                    .intraday
                    .filter(|(q, _, _)| q.observed_at.as_micros() <= f.tick.timestamp_us)
                    .and_then(|(q, _, _)| {
                        q.bid_price
                            .zip(q.ask_price)
                            .map(|(b, a)| (b, a, q.observed_at))
                    });
                let bbo_eq = observed_bbo.map(|(b, a, t)| (b.to_bits(), a.to_bits(), t))
                    == auth_bbo.map(|(b, a, t)| (b.to_bits(), a.to_bits(), t));
                if !bbo_eq {
                    return Err(SimError::ReceiptGuard(
                        "intraday execution BBO does not match authorized ReadReceiptV2 batch"
                            .into(),
                    ));
                }
                let obs_s = s.baseline.as_ref().and_then(|bl| {
                    let same = s.strat.spec().spec_hash() == bl.strategy_spec_hash();
                    s.bl_strat.as_deref().or(same.then_some(s.strat.as_ref()))
                });
                let cp = |st_impl: &dyn DynStrategy, x: &DynStrategyState| {
                    st_impl.load_state(&st_impl.dump_state(x)?)
                };
                let mut obs_st = obs_s
                    .zip(s.obs_st.as_ref())
                    .map(|(o, t)| cp(o, t))
                    .transpose()?;
                let (mut st, mut theo_st, mut fill_st, mut stp, mut mon) = (
                    cp(s.strat.as_ref(), &s.st)?,
                    cp(s.strat.as_ref(), &s.theo_st)?,
                    cp(s.strat.as_ref(), &s.fill_st)?,
                    base_stp.clone_head_without_history()?,
                    s.mon.clone(),
                );
                let pre_as_of = TimestampUs(prev_tick_ts.unwrap_or(f.bar.open_time.as_micros()));
                let pre_pf = stp.portfolio_snapshot(inst, pre_as_of, f.tick.mark_price)?;
                let open = stp.begin_bar(&f.tick, s.stop, cf)?;
                let (mut new_tgts, mut new_digs) =
                    (Vec::with_capacity(due.len()), Vec::with_capacity(due.len()));
                for &dt in &due {
                    let pf = if dt.as_micros() < f.tick.timestamp_us {
                        pre_pf.clone()
                    } else {
                        stp.portfolio_snapshot(inst, dt, f.tick.mark_price)?
                    };
                    let ctx = next_sched.build_ctx(dt, pf)?;
                    let tgt = s.strat.on_bar(&mut st, &ctx)?;
                    new_digs.push(tgt.canonical_sha256()?);
                    new_tgts.push(tgt);
                }
                let latest_tgt = new_tgts.last();
                let (live_slvs_raw, ht, nstop) =
                    target_to_sleeves(latest_tgt, inst, f.tick.mark_price, cs, stp.total_equity())?;
                let live_slvs = quantize_sleeves(&live_slvs_raw, lot_size)?;
                let (bbo_opt, bbo_obs_at) = match auth_bbo {
                    Some((b, a, obs)) => (Some((b, a)), Some(obs)),
                    None => (
                        None,
                        s.intraday
                            .filter(|(q, _, _)| q.observed_at.as_micros() <= f.tick.timestamp_us)
                            .map(|(q, _, _)| q.observed_at),
                    ),
                };
                let step =
                    stp.finish_bar_counterfactual(&f.tick, open, &live_slvs, bbo_opt, None)?;
                let next_st = next_stop(&step, ht, nstop, s.stop);
                let exec_dt = due
                    .last()
                    .copied()
                    .unwrap_or(TimestampUs(f.tick.timestamp_us));
                let cfc = CfCtx {
                    tick: &f.tick,
                    cf,
                    inst,
                    cs,
                    primary: &stp,
                };
                let cf_in = (&s.baseline, &s.cf_tracks, obs_s, obs_st.as_mut());
                let (staged_cf, attribution, e_val, e_trig) = match cf_in {
                    (Some(bl), Some(tracks), Some(b_strat), Some(ost))
                        if bl
                            .step_timestamps()
                            .last()
                            .is_some_and(|&e| f.tick.timestamp_us <= e)
                            && !tracks.0.iter().any(|(t, _)| t.is_bankrupt()) =>
                    {
                        let ts = f.tick.timestamp_us;
                        let (mut cf_t, bf) = (tracks.clone_heads()?, bl.funding_at_ts(ts));
                        let bl_idx = bl.step_timestamps().binary_search(&ts).ok();
                        let aligned_r_l0 = bl_idx.and_then(|idx| {
                            (idx.checked_sub(1).map(|i| bl.step_timestamps()[i]) == prev_tick_ts)
                                .then(|| bl.returns()[idx])
                        });
                        let sc1 = (b_strat, &next_sched, pre_as_of, &due[..]);
                        let sc2 = (s.strat.as_ref(), &next_sched, pre_as_of, &due[..]);
                        let mut run_cf = || -> Result<_, SimError> {
                            let s1 =
                                step_strat_cf(&mut cf_t.0[0], &cfc, ost, sc1, (None, None, bf))?;
                            let s2 = step_strat_cf(
                                &mut cf_t.0[1],
                                &cfc,
                                &mut theo_st,
                                sc2,
                                (None, None, bf),
                            )?;
                            let s3 = step_strat_cf(
                                &mut cf_t.0[2],
                                &cfc,
                                &mut fill_st,
                                sc2,
                                (lot_size, bbo_opt, bf),
                            )?;
                            Ok((s1, s2, s3))
                        };
                        match (run_cf(), aligned_r_l0) {
                            (Err(SimError::Backtest(BacktestError::InvalidInput(ref m))), _)
                                if m.contains("cash flow") =>
                            {
                                let reason = "counterfactual cannot afford cash flow".into();
                                (None, DriftAttribution::Unbound { reason }, None, false)
                            }
                            (Err(e), _) => return Err(e),
                            (Ok((s1, s2, s3)), Some(r_l0)) => {
                                let attr = evaluate_telescope(TelescopeSnapshot {
                                    r_l0,
                                    r_obs_bt: s1.unit_return,
                                    r_live_wt_theo: s2.unit_return,
                                    r_real_fill_theo_carry: s3.unit_return,
                                    r_live: step.unit_return,
                                })?;
                                let trig = mon.observe(attr.total_drift)?;
                                let sources = DriftReturnSources {
                                    baseline_sha256: bl.baseline_sha256().to_owned(),
                                    decision_time: exec_dt,
                                    execution_timestamp_us: ts,
                                    bbo_observed_at: bbo_obs_at,
                                    r_l0_ideal_baseline: r_l0,
                                    r_obs_bt_delay_degraded: s1.unit_return,
                                    r_live_wt_theo_signal: s2.unit_return,
                                    r_real_fill_theo_carry_bbo: s3.unit_return,
                                    r_live_actual: step.unit_return,
                                };
                                (
                                    Some(cf_t),
                                    DriftAttribution::Bound { attr, sources },
                                    Some(mon.e_value()),
                                    trig,
                                )
                            }
                            (Ok(_), None) => (
                                Some(cf_t),
                                DriftAttribution::Unbound {
                                    reason: format!("baseline interval unaligned at ts {ts}"),
                                },
                                None,
                                false,
                            ),
                        }
                    }
                    _ => (
                        None,
                        DriftAttribution::Unbound {
                            reason: "no FrozenBacktestBaseline bound".into(),
                        },
                        None,
                        false,
                    ),
                };
                let nav_pt = UnitNavPoint {
                    intraday_mark_price: s.intraday.map(|x| x.0.mark_price),
                    step,
                };
                let drift_pt = DriftBreakdown {
                    timestamp_us: f.tick.timestamp_us,
                    attribution,
                    e_value: e_val,
                    e_value_triggered: e_trig,
                };
                let st = (st, obs_st, theo_st, fill_st);
                Ok((
                    st, stp, staged_cf, mon, next_st, nav_pt, drift_pt, new_tgts, new_digs, exec_dt,
                ))
            })
            .collect::<Result<Vec<_>, _>>()?;

        for (s, item) in self.slots.iter().zip(&staged) {
            if let Some(ref live_stp) = s.stp {
                live_stp.validate_head_from(&item.1)?;
            }
        }
        let done = self.authorized.pop_front();
        if let Some(&last_dt) = due.last() {
            next_sched.compact_through(last_dt);
        }
        self.sched = next_sched;
        for (
            s,
            (st, stp, staged_cf, mon, next_st, nav_pt, drift_pt, new_tgts, new_digs, exec_dt),
        ) in self.slots.iter_mut().zip(staged)
        {
            (s.st, s.obs_st, s.theo_st, s.fill_st) = st;
            if let Some(ref mut live_stp) = s.stp {
                live_stp.apply_head_from(stp)?;
            }
            s.cf_tracks = staged_cf;
            (s.mon, s.stop, s.last_dt, s.intraday) = (mon, next_st, Some(exec_dt), None);
            s.navs.push(nav_pt);
            s.drifts.push(drift_pt);
            s.targets.extend(new_tgts);
            s.digests.extend(new_digs);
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
            let (attr_status, [l1, l2, l3, l4]) = match &d.attribution {
                DriftAttribution::Bound { attr: a, .. } => (
                    "bound".into(),
                    [
                        a.l1_signal_logic,
                        a.l2_execution_slippage,
                        a.l3_funding_and_carry,
                        a.l4_data_revision,
                    ]
                    .map(Some),
                ),
                DriftAttribution::Unbound { .. } => ("unbound".into(), [None; 4]),
            };
            out.push(ledger.append(ShadowLedgerWrite {
                workspace_id: self.cfg.workspace_id, arena_id: self.cfg.arena_id.clone(), candidate_id: s.id.clone(),
                event_kind: "daily_snapshot".into(), idempotency_key: format!("bar:{}:dt:{}", s.navs.len(), dt.as_micros()),
                strategy_spec_hash: s.strat.spec().spec_hash().into(), trading_day: day, decision_time: dt,
                target_sha256: ts.clone(), unit_nav: n.step.unit_nav, total_equity: n.step.total_equity,
                attribution_status: attr_status, l1_drift: l1, l2_drift: l2, l3_drift: l3, l4_drift: l4,
                payload: json!({ "unit_nav_point": n, "drift_breakdown": d, "trial_attempt_sha256": s.last_attempt_sha256 }),
            }, at).await?);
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
