//! Zero-rewrite `Strategy` backtest runner with mandatory `ReadReceiptV2` guard + 2-phase
//! `TrialLedger` commitment (`bt_attempt` + `bt_result`), monotonic multi-instrument
//! [`CausalFrameScheduler`], and tamper-evident [`FrozenBacktestBaseline`].

use std::collections::{BTreeMap, BTreeSet};

use ed25519_dalek::VerifyingKey;
use qdp_access::{
    AttestedInputRow, PendingLedgerWrite, TrialLedger, attested_input_rows_sha256,
    canonical_json_string, is_sha256_hex, returns_series_sha256, sha256_hex, timeline_sha256,
    trial_commitment_sha256,
};
use qdp_core::{ClosedBar, ClosedBarInput, InstrumentId, TimestampUs};
use qdp_strategy::{
    DegradedSignal, DynStrategy, ExecutionPreference, GuardedDecisionCtx, PortfolioSnapshot,
    Strategy, TargetPortfolio, TargetUnits, TimedIndicatorOutput, erase_strategy,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use uuid::Uuid;

use crate::engine::{
    QTY_EPS, US_PER_HOUR, accounting_config_digest_sha256, aggregate_holdout_rows_exposed,
    validate_instrument_and_cash, verify_receipt_core, verify_slice_on_chain,
};
use crate::{
    AccountingStepper, AssetMode, BacktestConfig, BacktestEngine, BacktestError as BE,
    BacktestReport, CashFlowEvent, InstrumentSpec, MarketTick, ProtectiveStop, ReceiptEnvelope,
    SleeveTarget, YieldCollateral,
};

fn bad(ok: bool, m: &str) -> Result<(), BE> {
    ok.then_some(()).ok_or_else(|| BE::InvalidInput(m.into()))
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct StrategyBarFrame {
    pub bar: ClosedBar,
    pub tick: MarketTick,
    #[serde(default)]
    pub auxiliary_bars: Vec<ClosedBar>,
    #[serde(default)]
    pub indicators: Vec<TimedIndicatorOutput>,
    #[serde(default)]
    pub degraded_signals: Vec<DegradedSignal>,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct StrategyInputReceipts {
    pub primary_bars: Option<ReceiptEnvelope>,
    pub auxiliary_bars: Option<ReceiptEnvelope>,
    pub indicators: Option<ReceiptEnvelope>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct StrategyBacktestRequest {
    pub config: BacktestConfig,
    pub instrument_id: InstrumentId,
    pub instrument: InstrumentSpec,
    pub receipt: ReceiptEnvelope,
    #[serde(default)]
    pub input_receipts: StrategyInputReceipts,
    pub frames: Vec<StrategyBarFrame>,
    pub cash_flows: Vec<CashFlowEvent>,
}

pub fn closed_bar_to_attested(b: &ClosedBar) -> AttestedInputRow {
    let t = [b.open_time.0, b.close_time.0, b.available_at.0];
    let o = [b.open, b.high, b.low, b.close, b.volume];
    let p = [b.turnover, b.mark_close, b.funding_rate];
    AttestedInputRow::Bar(b.instrument_id.0, t, o, p, b.price_domain())
}
pub fn timed_indicator_to_attested(x: &TimedIndicatorOutput) -> AttestedInputRow {
    let (t, d) = ([x.as_of_time.0, x.available_at.0], x.output.digest_hex());
    AttestedInputRow::Indicator(x.instrument_id.0, t, x.spec_hash.clone(), d)
}
pub async fn verify_strategy_input_receipts(
    fs: &[StrategyBarFrame],
    sym: &str,
    (vk, now, ledger): (&VerifyingKey, Option<i64>, &TrialLedger),
    (ws, fam, trial_ho): (Uuid, &str, bool),
    ins: &StrategyInputReceipts,
) -> Result<[String; 3], BE> {
    let ch = ledger.verify_ledger_chain(ws, fam).await?;
    let av = &["available_at", "available_at_us"][..];
    let bc: &[&[&str]] = &[&["symbol"], &["open"], &["close"], &["volume"], av];
    let ic: &[&[&str]] = &[&["symbol"], &["spec_hash"], &["output_sha256"], av];
    let (mut pri, mut aux, mut ind) = (Vec::with_capacity(fs.len()), Vec::new(), Vec::new());
    for f in fs {
        pri.push(closed_bar_to_attested(&f.bar));
        aux.extend(f.auxiliary_bars.iter().map(closed_bar_to_attested));
        ind.extend(f.indicators.iter().map(timed_indicator_to_attested));
    }
    let mut out = [String::new(), String::new(), String::new()];
    let specs = [
        (pri, ins.primary_bars.as_ref(), Some(sym), bc),
        (aux, ins.auxiliary_bars.as_ref(), None, bc),
        (ind, ins.indicators.as_ref(), None, ic),
    ];
    for (i, (rows, env, rs, cs)) in specs.into_iter().enumerate() {
        if rows.is_empty() {
            continue;
        }
        let e = env.ok_or_else(|| BE::ReceiptGuard("missing input receipt".into()))?;
        let mut w = [i64::MAX, i64::MIN, i64::MIN];
        for r in &rows {
            let (t, a) = match r {
                AttestedInputRow::Bar(_, t, _, _, _) => (t[1], t[2]),
                AttestedInputRow::Indicator(_, t, _, _) => (t[0], t[1]),
            };
            w = [w[0].min(t), w[1].max(t), w[2].max(a)];
        }
        let d = attested_input_rows_sha256(&rows)?;
        let k = (e, vk, now, &ch[..]);
        out[i] =
            verify_slice_on_chain(k, (ws, fam, rs, cs, [true, trial_ho]), (w, rows.len(), &d))?;
    }
    Ok(out)
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct StrategyBacktestOutput {
    pub report: BacktestReport,
    pub instrument_id: InstrumentId,
    pub instrument: InstrumentSpec,
    #[serde(default)]
    pub initial_cash: Option<f64>,
    #[serde(default)]
    pub collateral: Option<YieldCollateral>,
    pub strategy_spec_hash: String,
    pub step_funding_rates: Vec<f64>,
    pub targets: Vec<TargetPortfolio>,
    pub target_digests: Vec<String>,
    pub final_checkpoint: Vec<u8>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct BaselineBody {
    source: String,
    workspace_id: Uuid,
    family_id: String,
    candidate_id: String,
    trial_id: String,
    instrument_id: InstrumentId,
    instrument: InstrumentSpec,
    #[serde(default)]
    initial_cash: Option<f64>,
    #[serde(default)]
    collateral: Option<YieldCollateral>,
    strategy_spec_hash: String,
    receipt_sha256: String,
    attempt_ledger_entry_sha256: String,
    result_ledger_entry_sha256: String,
    returns_sha256: String,
    returns: Vec<f64>,
    step_timestamps: Vec<i64>,
    step_funding_rates: Vec<f64>,
    targets: Vec<TargetPortfolio>,
    target_digests: Vec<String>,
}

#[derive(Deserialize)]
struct RawFrozenBacktestBaseline {
    body: BaselineBody,
    baseline_sha256: String,
}

/// Immutable, hash-sealed baseline frozen exclusively from a ledger-committed `qdp-bt` run.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(try_from = "RawFrozenBacktestBaseline")]
pub struct FrozenBacktestBaseline {
    #[serde(rename = "body")]
    b: BaselineBody,
    baseline_sha256: String,
}

pub fn target_trace_sha256(digests: &[String]) -> Result<String, BE> {
    let v = json!({"domain": "qdp.target_trace.v1", "target_digests": digests});
    Ok(sha256_hex(canonical_json_string(&v)?.as_bytes()))
}

fn baseline_hash(b: &BaselineBody) -> Result<String, BE> {
    let cb = b
        .initial_cash
        .map(|x| if x == 0.0 { 0.0 } else { x }.to_bits());
    let pre = json!({
        "domain": "qdp.frozen_backtest_baseline.v1",
        "source": b.source, "workspace_id": b.workspace_id, "family_id": b.family_id,
        "candidate_id": b.candidate_id, "trial_id": b.trial_id, "instrument_id": b.instrument_id,
        "instrument": b.instrument, "initial_cash_bits": cb, "collateral": b.collateral,
        "strategy_spec_hash": b.strategy_spec_hash,
        "receipt_sha256": b.receipt_sha256, "attempt_ledger_entry_sha256": b.attempt_ledger_entry_sha256,
        "result_ledger_entry_sha256": b.result_ledger_entry_sha256, "returns_sha256": b.returns_sha256,
        "step_timestamps": b.step_timestamps, "step_funding_rates": b.step_funding_rates,
        "target_digests": b.target_digests,
    });
    Ok(sha256_hex(canonical_json_string(&pre)?.as_bytes()))
}

impl TryFrom<RawFrozenBacktestBaseline> for FrozenBacktestBaseline {
    type Error = BE;
    fn try_from(raw: RawFrozenBacktestBaseline) -> Result<Self, Self::Error> {
        let b = raw.body;
        bad(b.source == "qdp-bt-strategy", "baseline source mismatch")?;
        bad(
            is_sha256_hex(&b.strategy_spec_hash)
                && is_sha256_hex(&b.receipt_sha256)
                && is_sha256_hex(&b.attempt_ledger_entry_sha256)
                && is_sha256_hex(&b.result_ledger_entry_sha256)
                && !b.trial_id.trim().is_empty(),
            "baseline provenance hashes invalid",
        )?;
        bad(
            b.returns.len() == b.step_timestamps.len()
                && b.step_funding_rates.len() == b.step_timestamps.len()
                && b.step_funding_rates.iter().all(|r| r.is_finite())
                && b.targets.len() == b.target_digests.len()
                && b.returns_sha256 == returns_series_sha256(&b.returns),
            "baseline length/hash mismatch",
        )?;
        for (tgt, dig) in b.targets.iter().zip(&b.target_digests) {
            bad(
                tgt.canonical_sha256()? == *dig,
                "baseline target digest mismatch",
            )?;
        }
        validate_instrument_and_cash(
            &b.instrument,
            b.initial_cash.unwrap_or(1.0),
            b.collateral.as_ref(),
        )?;
        bad(
            raw.baseline_sha256 == baseline_hash(&b)?,
            "baseline_sha256 mismatch",
        )?;
        Ok(Self {
            b,
            baseline_sha256: raw.baseline_sha256,
        })
    }
}

macro_rules! bl_get {
    ($s:ident; $($n:ident : $t:ty => $e:expr),* $(,)?) => {
        $( pub fn $n(&$s) -> $t { $e } )*
    };
}

impl FrozenBacktestBaseline {
    bl_get!(self;
        workspace_id: Uuid => self.b.workspace_id,
        family_id: &str => &self.b.family_id,
        candidate_id: &str => &self.b.candidate_id,
        trial_id: &str => &self.b.trial_id,
        instrument_id: InstrumentId => self.b.instrument_id,
        instrument: &InstrumentSpec => &self.b.instrument,
        initial_cash: Option<f64> => self.b.initial_cash,
        collateral: Option<&YieldCollateral> => self.b.collateral.as_ref(),
        strategy_spec_hash: &str => &self.b.strategy_spec_hash,
        receipt_sha256: &str => &self.b.receipt_sha256,
        attempt_ledger_entry_sha256: &str => &self.b.attempt_ledger_entry_sha256,
        result_ledger_entry_sha256: &str => &self.b.result_ledger_entry_sha256,
        returns_sha256: &str => &self.b.returns_sha256,
        returns: &[f64] => &self.b.returns,
        step_timestamps: &[i64] => &self.b.step_timestamps,
        targets: &[TargetPortfolio] => &self.b.targets,
        target_digests: &[String] => &self.b.target_digests,
        baseline_sha256: &str => &self.baseline_sha256,
    );
    pub fn return_at_ts(&self, ts_us: i64) -> Option<f64> {
        self.b
            .step_timestamps
            .binary_search(&ts_us)
            .ok()
            .and_then(|i| self.b.returns.get(i).copied())
    }
    pub fn funding_at_ts(&self, ts_us: i64) -> Option<f64> {
        self.b
            .step_timestamps
            .binary_search(&ts_us)
            .ok()
            .and_then(|i| self.b.step_funding_rates.get(i).copied())
    }
    pub fn target_at_decision_time(&self, dt: TimestampUs) -> Option<&TargetPortfolio> {
        self.b.targets.iter().find(|t| t.decision_time == dt)
    }
    pub async fn verify_against_ledger(&self, l: &TrialLedger) -> Result<(), BE> {
        let (b, tl) = (&self.b, timeline_sha256(&self.b.step_timestamps));
        let ch = l.verify_ledger_chain(b.workspace_id, &b.family_id).await?;
        let tr = target_trace_sha256(&b.target_digests)?;
        let get = |s: &str| {
            ch.iter()
                .find(|e| e.kind == "evaluation" && e.entry_sha256 == s)
        };
        let (as_, rs_) = (
            &b.attempt_ledger_entry_sha256,
            &b.result_ledger_entry_sha256,
        );
        let (Some(a), Some(r)) = (get(as_), get(rs_)) else {
            return Err(BE::ReceiptGuard("missing bt ledger entry".into()));
        };
        let (ap, rp, sh) = (&a.payload, &r.payload, &b.strategy_spec_hash);
        let mut ok = ap["phase"] == "bt_attempt" && ap["trial_id"] == b.trial_id;
        ok &= ap["candidate_id"] == b.candidate_id && ap["strategy_spec_hash"] == *sh;
        ok &= rp["source"] == "qdp-bt-strategy" && rp["phase"] == "bt_result";
        ok &= rp["trial_id"] == b.trial_id && rp["candidate_id"] == b.candidate_id;
        ok &= rp["strategy_spec_hash"] == *sh && rp["returns_sha256"] == b.returns_sha256;
        ok &= rp["attempt_entry_sha256"] == *as_ && rp["receipt_public_sha256"] == b.receipt_sha256;
        ok &= rp["timeline_sha256"] == tl && rp["target_trace_sha256"] == tr;
        let out: StrategyBacktestOutput = serde_json::from_value(rp["strategy_output"].clone())?;
        let (n, bf) = (b.step_funding_rates.len(), &b.step_funding_rates);
        let bits = |&x: &f64| if x == 0.0 { 0.0 } else { x }.to_bits();
        let cfg_b = accounting_config_digest_sha256(
            &b.instrument,
            b.initial_cash.unwrap_or(1.0),
            b.collateral.as_ref(),
        )?;
        let cfg_o = accounting_config_digest_sha256(
            &out.instrument,
            out.initial_cash.unwrap_or(1.0),
            out.collateral.as_ref(),
        )?;
        ok &= out.instrument_id == b.instrument_id
            && out.instrument == b.instrument
            && out.initial_cash.as_ref().map(bits) == b.initial_cash.as_ref().map(bits)
            && out.collateral == b.collateral
            && cfg_o == cfg_b
            && ap
                .get("config_digest_sha256")
                .and_then(Value::as_str)
                .is_none_or(|d| d == cfg_b);
        ok &= out
            .step_funding_rates
            .get(..n)
            .is_some_and(|s| s.iter().map(bits).eq(bf.iter().map(bits)));
        if !ok {
            return Err(BE::ReceiptGuard("bt_result mismatch".into()));
        }
        Ok(())
    }
}

impl StrategyBacktestOutput {
    pub fn freeze_baseline(&self) -> Result<FrozenBacktestBaseline, BE> {
        let attempt_sha = self
            .report
            .attempt_ledger_entry_sha256
            .clone()
            .ok_or_else(|| BE::ReceiptGuard("missing attempt_ledger_entry_sha256".into()))?;
        let result_sha = self
            .report
            .result_ledger_entry_sha256
            .clone()
            .ok_or_else(|| BE::ReceiptGuard("missing result_ledger_entry_sha256".into()))?;
        let n = self.report.returns.len();
        let body = BaselineBody {
            source: "qdp-bt-strategy".into(),
            workspace_id: self.report.workspace_id,
            family_id: self.report.family_id.clone(),
            candidate_id: self.report.candidate_id.clone(),
            trial_id: self.report.trial_id.clone(),
            instrument_id: self.instrument_id,
            instrument: self.instrument.clone(),
            initial_cash: self.initial_cash,
            collateral: self.collateral.clone(),
            strategy_spec_hash: self.strategy_spec_hash.clone(),
            receipt_sha256: self.report.receipt_sha256.clone(),
            attempt_ledger_entry_sha256: attempt_sha,
            result_ledger_entry_sha256: result_sha,
            returns_sha256: self.report.returns_sha256.clone(),
            returns: self.report.returns.clone(),
            step_timestamps: self
                .report
                .steps
                .iter()
                .take(n)
                .map(|s| s.timestamp_us)
                .collect(),
            step_funding_rates: self
                .step_funding_rates
                .iter()
                .take(n)
                .map(|&r| if r == 0.0 { 0.0 } else { r })
                .collect(),
            targets: self.targets.clone(),
            target_digests: self.target_digests.clone(),
        };
        let baseline_sha256 = baseline_hash(&body)?;
        FrozenBacktestBaseline::try_from(RawFrozenBacktestBaseline {
            body,
            baseline_sha256,
        })
    }
}

/// Earliest decision timestamp at which every event carried in `f` is observable.
pub fn frame_decision_time(f: &StrategyBarFrame) -> TimestampUs {
    let mut dt = f.bar.close_time.max(f.bar.available_at);
    for b in &f.auxiliary_bars {
        dt = dt.max(b.close_time.max(b.available_at));
    }
    for x in &f.indicators {
        dt = dt.max(x.as_of_time.max(x.available_at));
    }
    for d in &f.degraded_signals {
        dt = dt.max(d.observed_at);
    }
    dt
}

/// Verify overlapping strategy-visible `ClosedBar` fields match the receipt-attested `MarketTick`.
pub fn frame_bar_matches_tick(f: &StrategyBarFrame, mode: AssetMode) -> bool {
    f.bar.close_time.as_micros() == f.tick.timestamp_us
        && f.bar.close == f.tick.trade_price
        && f.bar.high == f.tick.trade_high
        && f.bar.low == f.tick.trade_low
        && match mode {
            AssetMode::LinearPerp => {
                f.bar.mark_close == Some(f.tick.mark_price)
                    && f.bar.funding_rate == Some(f.tick.funding_rate)
            }
            AssetMode::Spot => {
                f.bar.mark_close.is_none_or(|m| m == f.tick.mark_price)
                    && f.bar.funding_rate.is_none_or(|r| r == f.tick.funding_rate)
            }
        }
}

pub fn build_frame_ctx(
    _inst: InstrumentId,
    pf: PortfolioSnapshot,
    f: &StrategyBarFrame,
) -> Result<GuardedDecisionCtx, BE> {
    let mut bars = Vec::with_capacity(1 + f.auxiliary_bars.len());
    bars.push(f.bar);
    bars.extend_from_slice(&f.auxiliary_bars);
    Ok(GuardedDecisionCtx::new(
        frame_decision_time(f),
        pf,
        &bars,
        &f.indicators,
        &f.degraded_signals,
    )?)
}

/// Shared strictly monotonic multi-instrument causal decision dispatcher used identically by
/// `qdp-bt`, `Paper-Sim`, and `Paper-Venue`.
#[derive(Debug, Clone, Default)]
pub struct CausalFrameScheduler {
    bars: Vec<ClosedBar>,
    indicators: Vec<TimedIndicatorOutput>,
    degraded: Vec<DegradedSignal>,
    pending_times: BTreeSet<TimestampUs>,
    last_decision_time: Option<TimestampUs>,
    last_exec_time: Option<TimestampUs>,
}

impl CausalFrameScheduler {
    pub fn new() -> Self {
        Self::default()
    }
    pub fn last_decision_time(&self) -> Option<TimestampUs> {
        self.last_decision_time
    }
    pub fn pending_count(&self) -> usize {
        self.pending_times.len()
    }
    fn schedule_obs(&mut self, r: TimestampUs, o: TimestampUs, te: TimestampUs) -> TimestampUs {
        let wm = self.last_decision_time.max(self.last_exec_time);
        let late = wm.is_some_and(|w| r <= w) || r < o;
        let eff = if late { te } else { r };
        self.pending_times.insert(eff);
        eff
    }
    pub fn ingest_and_drain_due(&mut self, f: &StrategyBarFrame) -> Vec<TimestampUs> {
        let (o, t_exec) = (f.bar.open_time, TimestampUs(f.tick.timestamp_us));
        self.bars.push(f.bar);
        self.schedule_obs(f.bar.close_time.max(f.bar.available_at), o, t_exec);
        for b in &f.auxiliary_bars {
            let eff = self.schedule_obs(b.close_time.max(b.available_at), o, t_exec);
            let mut i: ClosedBarInput = **b;
            i.available_at = b.available_at.max(eff);
            self.bars
                .push(ClosedBar::try_new_with_domain(i, b.price_domain()).unwrap_or(*b));
        }
        for ind in &f.indicators {
            let eff = self.schedule_obs(ind.as_of_time.max(ind.available_at), o, t_exec);
            let mut ni = ind.clone();
            ni.available_at = ni.available_at.max(eff);
            self.indicators.push(ni);
        }
        for deg in &f.degraded_signals {
            let mut d = *deg;
            d.observed_at = self.schedule_obs(deg.observed_at, o, t_exec);
            self.degraded.push(d);
        }
        let mut due = Vec::new();
        while let Some(&next) = self.pending_times.first() {
            if next > t_exec {
                break;
            }
            self.pending_times.pop_first();
            if self.last_decision_time.is_none_or(|prev| next > prev) {
                self.last_decision_time = Some(next);
                due.push(next);
            }
        }
        self.last_exec_time = Some(self.last_exec_time.map_or(t_exec, |p| p.max(t_exec)));
        due
    }
    pub fn build_ctx(
        &self,
        dt: TimestampUs,
        pf: PortfolioSnapshot,
    ) -> Result<GuardedDecisionCtx, BE> {
        Ok(GuardedDecisionCtx::new(
            dt,
            pf,
            &self.bars,
            &self.indicators,
            &self.degraded,
        )?)
    }
    pub fn compact_through(&mut self, dt: TimestampUs) {
        fn compact<T, K: Ord, S: Ord>(
            xs: &mut Vec<T>,
            is_future: impl Fn(&T) -> bool,
            key: impl Fn(&T) -> K,
            stamp: impl Fn(&T) -> S,
        ) {
            let (mut latest, mut future) = (BTreeMap::<K, (S, T)>::new(), Vec::new());
            for x in xs.drain(..) {
                if is_future(&x) {
                    future.push(x);
                } else {
                    let (k, s) = (key(&x), stamp(&x));
                    if latest.get(&k).is_none_or(|(cs, _)| s >= *cs) {
                        latest.insert(k, (s, x));
                    }
                }
            }
            xs.extend(latest.into_values().map(|(_, v)| v).chain(future));
        }
        compact(
            &mut self.bars,
            |b| b.close_time > dt || b.available_at > dt,
            |b| b.instrument_id,
            |b| (b.close_time, b.available_at),
        );
        compact(
            &mut self.indicators,
            |x| x.as_of_time > dt || x.available_at > dt,
            |x| (x.instrument_id, x.spec_hash.clone()),
            |x| (x.as_of_time, x.available_at),
        );
        compact(
            &mut self.degraded,
            |d| d.observed_at > dt,
            |d| d.instrument_id,
            |d| d.observed_at,
        );
    }
}

pub fn target_portfolio_to_bt_inputs(
    tgt: &TargetPortfolio,
    inst: InstrumentId,
    mark: f64,
    cs: f64,
    eq: f64,
) -> Result<(Vec<SleeveTarget>, Option<ProtectiveStop>), BE> {
    let Some(e) = tgt.targets.get(&inst) else {
        return Ok((Vec::new(), None));
    };
    bad(
        mark.is_finite() && cs.is_finite() && eq.is_finite(),
        "non-finite valuation",
    )?;
    let mut sleeves = Vec::with_capacity(e.sleeves.len());
    for (id, s) in &e.sleeves {
        let q = match s.units {
            TargetUnits::Quantity => s.target_value,
            TargetUnits::Weight => {
                bad(mark > 0.0 && cs > 0.0, "positive mark/cs required")?;
                (s.target_value * eq) / (mark * cs)
            }
        };
        bad(q.is_finite(), "non-finite sleeve qty")?;
        sleeves.push(SleeveTarget {
            sleeve_id: id.clone(),
            target_qty: if q == 0.0 { 0.0 } else { q },
            is_maker: s.execution == ExecutionPreference::Maker,
        });
    }
    let stop = e.stop_loss.map(|s| ProtectiveStop {
        trigger_mark_price: s.trigger_mark_price,
        is_long_stop_below: s.is_long_stop_below,
    });
    Ok((sleeves, stop))
}

fn validate_frames(req: &StrategyBacktestRequest) -> Result<Vec<MarketTick>, BE> {
    let c = &req.config;
    bad(
        !req.frames.is_empty() && c.initial_cash.is_finite() && c.periods_per_year.is_finite(),
        "bad req",
    )?;
    let fs = i64::from(req.instrument.funding_interval_h) * US_PER_HOUR;
    let chk_f = req.instrument.mode == AssetMode::LinearPerp && fs > 0;
    let (mut prev, mut ticks) = (None, Vec::with_capacity(req.frames.len()));
    for f in &req.frames {
        let gap_ok = !chk_f
            || prev
                .is_none_or(|p: i64| (f.tick.timestamp_us - 1).div_euclid(fs) <= p.div_euclid(fs));
        bad(
            f.bar.instrument_id == req.instrument_id
                && frame_bar_matches_tick(f, req.instrument.mode)
                && prev.is_none_or(|p| f.tick.timestamp_us > p)
                && gap_ok,
            "bad frames",
        )?;
        prev = Some(f.tick.timestamp_us);
        ticks.push(f.tick.clone());
    }
    bad(
        req.cash_flows.iter().all(|cf| {
            cf.amount.is_finite()
                && ticks
                    .binary_search_by_key(&cf.timestamp_us, |t| t.timestamp_us)
                    .is_ok()
        }),
        "bad cash_flows",
    )?;
    Ok(ticks)
}

impl BacktestEngine {
    pub async fn run_strategy<S: Strategy + 'static>(
        &self,
        s: S,
        req: &StrategyBacktestRequest,
        l: &TrialLedger,
        at: Option<TimestampUs>,
    ) -> Result<StrategyBacktestOutput, BE> {
        self.run_dyn_strategy(erase_strategy(s).as_ref(), req, l, at)
            .await
    }

    pub async fn run_dyn_strategy(
        &self,
        strat: &dyn DynStrategy,
        req: &StrategyBacktestRequest,
        ledger: &TrialLedger,
        at: Option<TimestampUs>,
    ) -> Result<StrategyBacktestOutput, BE> {
        let (ticks, c) = (validate_frames(req)?, &req.config);
        let sm = (req.instrument.symbol.as_str(), req.instrument.mode);
        let (r_pub, b_sha) = verify_receipt_core(
            &req.receipt,
            &self.gate_vk,
            c.workspace_id,
            &c.family_id,
            sm,
            &ticks,
            (None, false),
        )?;
        let vk_ctx = (&self.gate_vk, None, ledger);
        let scope = (
            c.workspace_id,
            c.family_id.as_str(),
            req.receipt.allow_holdout_ceremony,
        );
        let in_shas =
            verify_strategy_input_receipts(&req.frames, sm.0, vk_ctx, scope, &req.input_receipts)
                .await?;
        let canon_in: Vec<_> = in_shas
            .iter()
            .filter(|s| !s.is_empty())
            .cloned()
            .collect::<std::collections::BTreeSet<_>>()
            .into_iter()
            .collect();
        let r_sha = req
            .receipt
            .receipt
            .ledger_entry_sha256
            .clone()
            .ok_or_else(|| BE::ReceiptGuard("missing ledger_entry_sha256".into()))?;
        let spec_hash = strat.spec().spec_hash().to_owned();
        let mut rv = serde_json::to_value(req)?;
        (rv["config"]["trial_id"], rv["receipt"]) = (Value::Null, json!([r_pub, b_sha]));
        rv["input_receipts"] = json!(canon_in);
        let req_sha = sha256_hex(
            canonical_json_string(&json!({"strategy_spec_hash": spec_hash, "request": rv}))?
                .as_bytes(),
        );
        let tid = match &c.trial_id {
            Some(t) => t.clone(),
            None => format!(
                "bt:{}",
                sha256_hex(
                    canonical_json_string(&json!([
                        c.workspace_id,
                        c.family_id,
                        c.candidate_id,
                        spec_hash,
                        r_sha,
                        req_sha
                    ]))?
                    .as_bytes()
                )
            ),
        };
        bad(!tid.trim().is_empty(), "empty trial_id")?;

        let cfg_dig = accounting_config_digest_sha256(
            &req.instrument,
            c.initial_cash,
            c.collateral.as_ref(),
        )?;
        let mut ap = json!({
            "source": "qdp-bt-strategy", "phase": "bt_attempt", "trial_id": tid,
            "candidate_id": c.candidate_id, "strategy_spec_hash": spec_hash,
            "config_digest_sha256": cfg_dig,
            "receipt_entry_sha256": r_sha, "receipt_public_sha256": r_pub,
            "input_receipt_entry_sha256s": canon_in,
            "bars_sha256": b_sha, "request_sha256": req_sha, "steps": ticks.len(),
            "holdout_rows_exposed": req.receipt.receipt.claim.holdout_rows_exposed,
        });
        let ir = &req.input_receipts;
        let irs = [&ir.primary_bars, &ir.auxiliary_bars, &ir.indicators];
        let mut ex = Vec::new();
        for (s, r) in in_shas.iter().zip(irs) {
            if let Some(e) = r.as_ref().filter(|_| !s.is_empty()) {
                ex.push(e);
            }
        }
        ap["holdout_rows_exposed"] = json!(aggregate_holdout_rows_exposed(&req.receipt, &ex)?);
        let rc = (&req.receipt, ex.as_slice());
        let (a_sha, prior_res) = self
            .commit_attempt_raw(c, rc, (&tid, &req_sha, &r_pub), ap, ledger, at)
            .await?;
        if let Some(res) = prior_res
            && let Some(raw) = res.payload.get("strategy_output")
        {
            let mut o: StrategyBacktestOutput = serde_json::from_value(raw.clone())?;
            bad(
                o.strategy_spec_hash == spec_hash
                    && res
                        .payload
                        .get("attempt_entry_sha256")
                        .and_then(Value::as_str)
                        == Some(a_sha.as_str())
                    && o.report.returns_sha256 == returns_series_sha256(&o.report.returns),
                "committed bt_result mismatch",
            )?;
            (
                o.report.result_ledger_entry_sha256,
                o.report.ledger_entry_sha256,
            ) = (Some(res.entry_sha256.clone()), Some(res.entry_sha256));
            return Ok(o);
        }

        let mut stp = AccountingStepper::try_new(
            req.instrument.clone(),
            c.initial_cash,
            c.collateral.clone(),
        )?;
        let mut cfs: BTreeMap<i64, f64> = BTreeMap::new();
        req.cash_flows
            .iter()
            .for_each(|cf| *cfs.entry(cf.timestamp_us).or_default() += cf.amount);
        let (mut st, mut stop, mut sched, mut prev_tick_ts) = (
            strat.init_state(),
            None,
            CausalFrameScheduler::new(),
            None::<i64>,
        );
        let (mut targets, mut digests) = (
            Vec::with_capacity(req.frames.len()),
            Vec::with_capacity(req.frames.len()),
        );
        for f in &req.frames {
            let pre_as_of = TimestampUs(prev_tick_ts.unwrap_or(f.bar.open_time.as_micros()));
            let pre_pf = stp.portfolio_snapshot(req.instrument_id, pre_as_of, f.tick.mark_price)?;
            let open = stp.begin_bar(
                &f.tick,
                stop,
                cfs.remove(&f.tick.timestamp_us).unwrap_or(0.0),
            )?;
            let due = sched.ingest_and_drain_due(f);
            let mut latest_tgt: Option<TargetPortfolio> = None;
            for &dt in &due {
                let pf = if dt.as_micros() < f.tick.timestamp_us {
                    pre_pf.clone()
                } else {
                    stp.portfolio_snapshot(req.instrument_id, dt, f.tick.mark_price)?
                };
                let tgt = strat.on_bar(&mut st, &sched.build_ctx(dt, pf)?)?;
                digests.push(tgt.canonical_sha256()?);
                targets.push(tgt.clone());
                latest_tgt = Some(tgt);
            }
            if let Some(&last_dt) = due.last() {
                sched.compact_through(last_dt);
            }
            let (slvs, has_target, nstop) = match &latest_tgt {
                Some(tgt) => {
                    let ht = tgt
                        .targets
                        .get(&req.instrument_id)
                        .is_some_and(|e| !e.sleeves.is_empty());
                    let (sv, ns) = target_portfolio_to_bt_inputs(
                        tgt,
                        req.instrument_id,
                        f.tick.mark_price,
                        req.instrument.contract_size,
                        stp.total_equity(),
                    )?;
                    (sv, ht, ns)
                }
                None => (Vec::new(), false, None),
            };
            let snap = stp.finish_bar(&f.tick, open, &slvs)?;
            stop = if snap.position_qty.abs() > QTY_EPS && !snap.bankrupt {
                if has_target || nstop.is_some() {
                    nstop
                } else {
                    stop
                }
            } else {
                None
            };
            prev_tick_ts = Some(f.tick.timestamp_us);
        }
        let final_checkpoint = strat.dump_state(&st)?;
        let mut report = stp.build_report(c, tid.clone(), r_pub.clone(), Some(a_sha.clone()))?;
        let csha = trial_commitment_sha256(
            &report.trial_id,
            &report.candidate_id,
            report.returns.len(),
            &report.returns_sha256,
        );
        let ts: Vec<i64> = ticks
            .iter()
            .take(report.returns.len())
            .map(|t| t.timestamp_us)
            .collect();
        let out = StrategyBacktestOutput {
            report: report.clone(),
            instrument_id: req.instrument_id,
            instrument: req.instrument.clone(),
            initial_cash: Some(c.initial_cash),
            collateral: c.collateral.clone(),
            strategy_spec_hash: spec_hash.clone(),
            step_funding_rates: ticks
                .iter()
                .take(report.returns.len())
                .map(|t| t.funding_rate)
                .collect(),
            targets,
            target_digests: digests,
            final_checkpoint,
        };
        let trace_sha = target_trace_sha256(&out.target_digests)?;
        let rw = PendingLedgerWrite {
            kind: "evaluation".into(),
            candidate_id: Some(c.candidate_id.clone()),
            verdict: None,
            payload: json!({
                "source": "qdp-bt-strategy", "phase": "bt_result", "trial_id": report.trial_id,
                "candidate_id": report.candidate_id, "strategy_spec_hash": spec_hash,
                "attempt_entry_sha256": a_sha, "receipt_entry_sha256": r_sha,
                "receipt_public_sha256": r_pub, "request_sha256": req_sha,
                "returns_len": report.returns.len(), "returns_sha256": report.returns_sha256,
                "target_trace_sha256": trace_sha, "timeline_sha256": timeline_sha256(&ts),
                "sharpe": report.sharpe,
                "max_drawdown": report.max_drawdown, "final_unit_nav": report.final_unit_nav,
                "bankrupt": report.bankrupt, "bankruptcy_deficit": report.bankruptcy_deficit,
                "report": serde_json::to_value(&report)?, "strategy_output": serde_json::to_value(&out)?,
            }),
            receipt_digests: vec![r_pub, r_sha, csha],
        };
        let rsha =
            Self::commit_result_raw(c, (&tid, &a_sha, &report.returns_sha256), rw, ledger, at)
                .await?;
        (
            report.result_ledger_entry_sha256,
            report.ledger_entry_sha256,
        ) = (Some(rsha.clone()), Some(rsha));
        Ok(StrategyBacktestOutput { report, ..out })
    }
}
