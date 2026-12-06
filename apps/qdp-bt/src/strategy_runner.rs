//! Zero-rewrite `Strategy` backtest runner with mandatory `ReadReceiptV2` guard + 2-phase
//! `TrialLedger` commitment (`bt_attempt` + `bt_result`), and shared frame-context builder.

use std::collections::BTreeMap;

use qdp_access::{
    PendingLedgerWrite, TrialLedger, canonical_json_string, returns_series_sha256, sha256_hex,
    timeline_sha256, trial_commitment_sha256,
};
use qdp_core::{ClosedBar, InstrumentId, TimestampUs};
use qdp_indicators::IndicatorOutput;
use qdp_strategy::{
    DegradedSignal, DynStrategy, ExecutionPreference, GuardedDecisionCtx, PortfolioSnapshot,
    Strategy, TargetPortfolio, TargetUnits, TimedIndicatorOutput, erase_strategy,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::engine::{QTY_EPS, US_PER_HOUR, verify_receipt_core};
use crate::{
    AccountingStepper, AssetMode, BacktestConfig, BacktestEngine, BacktestError as BE,
    BacktestReport, CashFlowEvent, InstrumentSpec, MarketTick, ProtectiveStop, ReceiptEnvelope,
    SleeveTarget,
};

fn bad(ok: bool, m: &str) -> Result<(), BE> {
    ok.then_some(()).ok_or_else(|| BE::InvalidInput(m.into()))
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct StrategyBarFrame {
    pub bar: ClosedBar,
    pub tick: MarketTick,
    pub indicators: BTreeMap<String, IndicatorOutput>,
    pub degraded: bool,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct StrategyBacktestRequest {
    pub config: BacktestConfig,
    pub instrument_id: InstrumentId,
    pub instrument: InstrumentSpec,
    pub receipt: ReceiptEnvelope,
    pub frames: Vec<StrategyBarFrame>,
    pub cash_flows: Vec<CashFlowEvent>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct StrategyBacktestOutput {
    pub report: BacktestReport,
    pub strategy_spec_hash: String,
    pub targets: Vec<TargetPortfolio>,
    pub target_digests: Vec<String>,
    pub final_checkpoint: Vec<u8>,
}

/// Earliest decision timestamp at which a sealed bar and its indicators are observable.
pub fn frame_decision_time(f: &StrategyBarFrame) -> TimestampUs {
    f.bar.close_time.max(f.bar.available_at)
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
    inst: InstrumentId,
    pf: PortfolioSnapshot,
    f: &StrategyBarFrame,
) -> Result<GuardedDecisionCtx, BE> {
    let dt = frame_decision_time(f);
    let inds: Vec<_> = f
        .indicators
        .iter()
        .map(|(h, o)| TimedIndicatorOutput {
            instrument_id: inst,
            spec_hash: h.clone(),
            as_of_time: f.bar.close_time,
            available_at: f.bar.available_at,
            output: o.clone(),
        })
        .collect();
    let deg = [DegradedSignal {
        instrument_id: inst,
        observed_at: dt,
        degraded: f.degraded,
    }];
    Ok(GuardedDecisionCtx::new(
        dt,
        pf,
        std::slice::from_ref(&f.bar),
        &inds,
        &deg,
    )?)
}

/// Convert a [`TargetPortfolio`] into backtest sleeves and optional protective stop.
/// Omitting `inst` (or emitting empty sleeves) uses **Hold** semantics consistently across
/// `qdp-bt`, `Paper-Sim`, and `Paper-Venue`; explicit flattening must emit zero-valued sleeves.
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
            None,
        )?;
        let r_sha = req
            .receipt
            .receipt
            .ledger_entry_sha256
            .clone()
            .ok_or_else(|| BE::ReceiptGuard("missing ledger_entry_sha256".into()))?;
        let spec_hash = strat.spec().spec_hash().to_owned();
        let mut rv = serde_json::to_value(req)?;
        (rv["config"]["trial_id"], rv["receipt"]) = (Value::Null, json!([r_pub, b_sha]));
        let req_sha = sha256_hex(
            canonical_json_string(&json!({"strategy_spec_hash": spec_hash, "request": rv}))?
                .as_bytes(),
        );
        let tid = match &c.trial_id {
            Some(t) => t.clone(),
            None => {
                let k = json!([
                    c.workspace_id,
                    c.family_id,
                    c.candidate_id,
                    spec_hash,
                    r_sha,
                    req_sha
                ]);
                format!("bt:{}", sha256_hex(canonical_json_string(&k)?.as_bytes()))
            }
        };
        bad(!tid.trim().is_empty(), "empty trial_id")?;

        let ap = json!({
            "source": "qdp-bt-strategy", "phase": "bt_attempt", "trial_id": tid,
            "candidate_id": c.candidate_id, "strategy_spec_hash": spec_hash,
            "receipt_entry_sha256": r_sha, "receipt_public_sha256": r_pub,
            "bars_sha256": b_sha, "request_sha256": req_sha, "steps": ticks.len(),
            "holdout_rows_exposed": req.receipt.receipt.claim.holdout_rows_exposed,
        });
        let (a_sha, prior_res) = self
            .commit_attempt_raw(c, &req.receipt, (&tid, &req_sha, &r_pub), ap, ledger, at)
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
        let (mut st, mut stop) = (strat.init_state(), None);
        let (mut targets, mut digests) = (
            Vec::with_capacity(req.frames.len()),
            Vec::with_capacity(req.frames.len()),
        );
        for f in &req.frames {
            let open = stp.begin_bar(
                &f.tick,
                stop,
                cfs.remove(&f.tick.timestamp_us).unwrap_or(0.0),
            )?;
            let dt = frame_decision_time(f);
            let pf = stp.portfolio_snapshot(req.instrument_id, dt, f.tick.mark_price)?;
            let tgt = strat.on_bar(&mut st, &build_frame_ctx(req.instrument_id, pf, f)?)?;
            let dig = tgt.canonical_sha256()?;
            let has_target = tgt
                .targets
                .get(&req.instrument_id)
                .is_some_and(|e| !e.sleeves.is_empty());
            let (slvs, nstop) = target_portfolio_to_bt_inputs(
                &tgt,
                req.instrument_id,
                f.tick.mark_price,
                req.instrument.contract_size,
                stp.total_equity(),
            )?;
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
            targets.push(tgt);
            digests.push(dig);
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
            strategy_spec_hash: spec_hash.clone(),
            targets,
            target_digests: digests,
            final_checkpoint,
        };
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
                "timeline_sha256": timeline_sha256(&ts), "sharpe": report.sharpe,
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
