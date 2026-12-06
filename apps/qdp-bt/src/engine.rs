//! Mandatory `ReadReceiptV2` guard, on-chain provenance, pre/post `TrialLedger` commitments
//! (`bt_attempt` + `bt_result`), 7 cross-asset accounting primitives, and bankruptcy terminal state.

use crate::{
    AssetMode, BacktestError as BE, BacktestReport, BacktestRequest, LiquidationEvent, MarginTier,
    MarketTick, ReceiptEnvelope, StepSnapshot,
};
use ed25519_dalek::VerifyingKey;
use qdp_access::{
    LedgerEntry, PendingLedgerWrite, TrialLedger, attested_bars_sha256, canonical_json_string,
    returns_series_sha256, sha256_hex, trial_commitment_sha256,
};
use qdp_core::TimestampUs;
use rayon::prelude::*;
use serde_json::{Value, json};
use std::{collections::BTreeMap, sync::Arc};
use uuid::Uuid;
const US_PER_HOUR: i64 = 3_600_000_000;
const US_PER_DAY: i64 = 86_400_000_000;
const QTY_EPS: f64 = 1e-12;
/// Trusted wall-clock source for receipt expiration verification.
pub trait Clock: Send + Sync {
    fn now_us(&self) -> i64;
}
#[derive(Debug, Clone, Copy, Default)]
pub struct SystemClock;
impl Clock for SystemClock {
    fn now_us(&self) -> i64 {
        let d = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default();
        i64::try_from(d.as_micros()).unwrap_or(i64::MAX)
    }
}
#[derive(Debug, Clone, Copy)]
pub struct FixedClock(pub i64);
impl Clock for FixedClock {
    fn now_us(&self) -> i64 {
        self.0
    }
}
fn bad(ok: bool, m: &str) -> Result<(), BE> {
    ok.then_some(()).ok_or_else(|| BE::InvalidInput(m.into()))
}
fn rej(ok: bool, m: &str) -> Result<(), BE> {
    ok.then_some(()).ok_or_else(|| BE::ReceiptGuard(m.into()))
}
/// Verify `ReadReceiptV2` signature, metering, trusted-clock expiry, holdout policy,
/// symbol/window coverage, and `bars_sha256` integrity.
pub fn verify_receipt_guard(
    env: &ReceiptEnvelope,
    gate_vk: &VerifyingKey,
    ws: Uuid,
    fam: &str,
    sym: &str,
    ticks: &[MarketTick],
    now: i64,
) -> Result<(String, String), BE> {
    let re = |e: qdp_access::AccessError| BE::ReceiptGuard(e.to_string());
    let (r, c) = (&env.receipt, &env.receipt.claim);
    r.verify_offline(gate_vk).map_err(re)?;
    rej(r.seq >= 1 && r.ledger_entry_sha256.is_some(), "unmetered")?;
    rej(c.workspace_id == ws && c.family_id == fam, "scope mismatch")?;
    let valid_t =
        c.issued_at_us <= c.expires_at_us && (c.issued_at_us..=c.expires_at_us).contains(&now);
    rej(valid_t, "expired")?;
    let h_ok = if env.allow_holdout_ceremony {
        c.holdout_unlocked
    } else {
        c.holdout_rows_exposed == 0 && !c.holdout_unlocked
    };
    rej(h_ok, "holdout policy violation")?;
    let cov = c
        .coverage
        .as_ref()
        .ok_or_else(|| BE::ReceiptGuard("missing coverage".into()))?;
    rej(cov.symbols.iter().any(|s| s == sym), "symbol not covered")?;
    let (Some(first), Some(last)) = (ticks.first(), ticks.last()) else {
        return Err(BE::InvalidInput("empty ticks".into()));
    };
    let in_w = first.timestamp_us >= cov.min_event_time_us
        && last.timestamp_us <= cov.max_event_time_us
        && last.timestamp_us <= cov.max_available_at_us
        && c.effective_cutoff_us
            .is_none_or(|cut| last.timestamp_us <= cut && cov.max_available_at_us <= cut);
    rej(in_w, "tick window exceeds receipt coverage or cutoff")?;
    let bars: Vec<_> = ticks.iter().map(|t| t.to_attested_bar(sym)).collect();
    let bars_sha = attested_bars_sha256(&bars);
    rej(bars_sha == cov.bars_sha256, "bars_sha256 mismatch")?;
    Ok((
        env.receipt
            .to_public_receipt()
            .map_err(re)?
            .canonical_sha256()
            .map_err(re)?,
        bars_sha,
    ))
}
/// Progressive tiered maintenance margin computation (Primitive 4).
pub fn tiered_maintenance_margin(notional: f64, tiers: &[MarginTier]) -> Result<f64, BE> {
    bad(notional.is_finite(), "non-finite notional")?;
    if notional <= 0.0 || tiers.is_empty() {
        return Ok(0.0);
    }
    let (mut prev, mut mm, mut cov) = (0.0, 0.0, 0.0);
    for t in tiers {
        bad(t.mmr.is_finite() && (0.0..=1.0).contains(&t.mmr), "bad mmr")?;
        bad(t.max_notional > prev && !t.max_notional.is_nan(), "tiers")?;
        let up = notional.min(t.max_notional);
        if up > prev {
            (mm, cov) = (mm + (up - prev) * t.mmr, up);
        }
        prev = t.max_notional;
        if cov >= notional {
            break;
        }
    }
    if cov < notional
        && let Some(last) = tiers.last()
    {
        mm += (notional - cov) * last.mmr;
    }
    Ok(mm)
}
fn validate_inputs(req: &BacktestRequest) -> Result<(), BE> {
    let (s, c, ticks) = (&req.instrument, &req.config, &req.ticks);
    let iv = [
        s.contract_size,
        s.bankruptcy_fee_rate,
        s.maker_fee_rate,
        s.taker_fee_rate,
        s.half_spread_bps,
        s.slippage_bps,
    ];
    bad(
        iv.into_iter().all(f64::is_finite) && s.contract_size > 0.0,
        "bad instrument",
    )?;
    let f_ok = match s.mode {
        AssetMode::Spot => s.funding_interval_h == 0,
        AssetMode::LinearPerp => matches!(s.funding_interval_h, 1 | 2 | 4 | 8),
    };
    bad(f_ok && !ticks.is_empty(), "bad funding_interval_h or ticks")?;
    let mut prev: Option<i64> = None;
    for t in ticks {
        let tv = [
            t.trade_price,
            t.trade_high,
            t.trade_low,
            t.mark_price,
            t.mark_high,
            t.mark_low,
            t.funding_rate,
        ];
        bad(
            prev.is_none_or(|p| t.timestamp_us > p) && tv.into_iter().all(f64::is_finite),
            "bad tick",
        )?;
        prev = Some(t.timestamp_us);
    }
    let ok = c.initial_cash.is_finite()
        && c.periods_per_year.is_finite()
        && req.sleeve_targets.len() == ticks.len()
        && (req.protective_stops.is_empty() || req.protective_stops.len() == ticks.len())
        && req.cash_flows.iter().all(|cf| {
            cf.amount.is_finite()
                && ticks
                    .binary_search_by_key(&cf.timestamp_us, |t| t.timestamp_us)
                    .is_ok()
        });
    bad(ok, "invalid backtest config, targets, stops, or cash_flows")
}
fn compute_sharpe(returns: &[f64], periods_per_year: f64) -> f64 {
    let scale = returns.iter().fold(0.0_f64, |m, &r| m.max(r.abs()));
    if returns.len() < 2
        || !scale.is_finite()
        || scale == 0.0
        || returns.iter().all(|&r| r == returns[0])
    {
        return 0.0;
    }
    let n = returns.len() as f64;
    let mu = returns.iter().map(|&r| r / scale).sum::<f64>() / n;
    let d: Vec<f64> = returns.iter().map(|&r| r / scale - mu).collect();
    let md = d.iter().fold(0.0_f64, |m, &v| m.max(v.abs()));
    if md == 0.0 {
        return 0.0;
    }
    let m2: f64 = d.iter().map(|&v| (v / md).powi(2)).sum();
    let sr = ((mu / md) / (m2 / (n - 1.0)).sqrt()) * periods_per_year.sqrt();
    if sr.is_finite() { sr } else { 0.0 }
}
/// Deterministic cross-asset backtest engine with `ReadReceiptV2` guard and `TrialLedger` commitments.
#[derive(Clone)]
pub struct BacktestEngine {
    gate_vk: VerifyingKey,
    clock: Arc<dyn Clock>,
}
impl std::fmt::Debug for BacktestEngine {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BacktestEngine")
            .field("gate_vk", &self.gate_vk.to_bytes())
            .finish()
    }
}
impl BacktestEngine {
    pub fn new(gate_vk: VerifyingKey) -> Self {
        Self::with_clock(gate_vk, Arc::new(SystemClock))
    }
    pub fn with_clock(gate_vk: VerifyingKey, clock: Arc<dyn Clock>) -> Self {
        Self { gate_vk, clock }
    }
    pub fn gate_verifying_key(&self) -> &VerifyingKey {
        &self.gate_vk
    }
    async fn append_eval(
        ledger: &TrialLedger,
        req: &BacktestRequest,
        at: Option<TimestampUs>,
        payload: Value,
        receipt_digests: Vec<String>,
        check: impl FnOnce(&[LedgerEntry]) -> Result<(), BE>,
    ) -> Result<String, BE> {
        let c = &req.config;
        let (ins, ()) = ledger
            .append_checked::<_, (), BE>(c.workspace_id, &c.family_id, at, |ch| {
                check(ch)?;
                Ok((
                    Some(PendingLedgerWrite {
                        kind: "evaluation".into(),
                        candidate_id: Some(c.candidate_id.clone()),
                        verdict: None,
                        payload,
                        receipt_digests,
                    }),
                    (),
                ))
            })
            .await?;
        Ok(ins
            .ok_or_else(|| BE::InvalidInput("missing entry".into()))?
            .entry_sha256)
    }
    fn receipt_entry_sha(req: &BacktestRequest) -> Result<String, BE> {
        req.receipt
            .receipt
            .ledger_entry_sha256
            .clone()
            .ok_or_else(|| BE::ReceiptGuard("missing ledger_entry_sha256".into()))
    }
    async fn pre_record_attempt(
        &self,
        req: &BacktestRequest,
        r_pub: &str,
        b_sha: &str,
        ledger: &TrialLedger,
        at: Option<TimestampUs>,
    ) -> Result<(String, String), BE> {
        let r_sha = Self::receipt_entry_sha(req)?;
        let (r_seq, pc_sha) = (
            req.receipt.receipt.seq,
            req.receipt.receipt.claim.public_claim_sha256()?,
        );
        let tid = req
            .config
            .trial_id
            .clone()
            .unwrap_or_else(|| Uuid::now_v7().to_string());
        bad(!tid.trim().is_empty(), "empty trial_id")?;
        let in_dig = sha256_hex(
            canonical_json_string(&json!({
                "candidate_id": req.config.candidate_id, "symbol": req.instrument.symbol,
                "bars_sha256": b_sha, "receipt_public_sha256": r_pub, "steps": req.ticks.len(),
            }))?
            .as_bytes(),
        );
        let payload = json!({
            "source": "qdp-bt", "phase": "bt_attempt", "trial_id": tid,
            "candidate_id": req.config.candidate_id, "receipt_entry_sha256": r_sha,
            "receipt_public_sha256": r_pub, "bars_sha256": b_sha, "input_digest": in_dig,
            "steps": req.ticks.len(), "holdout_rows_exposed": req.receipt.receipt.claim.holdout_rows_exposed,
        });
        let sha = Self::append_eval(
            ledger,
            req,
            at,
            payload,
            vec![r_pub.into(), r_sha.clone()],
            |ch| {
                let on = ch.iter().any(|e| {
                    e.kind == "read_receipt"
                        && e.seq == r_seq
                        && e.entry_sha256 == r_sha
                        && e.receipt_digests.contains(&pc_sha)
                });
                let dup = ch.iter().any(|e| {
                    e.kind == "evaluation"
                        && e.payload.get("trial_id").and_then(Value::as_str) == Some(tid.as_str())
                });
                rej(on, "receipt not on chain")?;
                bad(!dup, "duplicate trial_id")
            },
        )
        .await?;
        Ok((tid, sha))
    }
    async fn record_result(
        &self,
        req: &BacktestRequest,
        rep: &BacktestReport,
        a_sha: &str,
        r_pub: &str,
        ledger: &TrialLedger,
        at: Option<TimestampUs>,
    ) -> Result<String, BE> {
        let r_sha = Self::receipt_entry_sha(req)?;
        let commit = trial_commitment_sha256(
            &rep.trial_id,
            &rep.candidate_id,
            rep.returns.len(),
            &rep.returns_sha256,
        );
        let payload = json!({
            "source": "qdp-bt", "phase": "bt_result", "trial_id": rep.trial_id,
            "candidate_id": rep.candidate_id, "attempt_entry_sha256": a_sha,
            "receipt_entry_sha256": r_sha, "receipt_public_sha256": r_pub,
            "returns_len": rep.returns.len(), "returns_sha256": rep.returns_sha256,
            "sharpe": rep.sharpe, "max_drawdown": rep.max_drawdown,
            "final_unit_nav": rep.final_unit_nav, "bankrupt": rep.bankrupt,
            "bankruptcy_deficit": rep.bankruptcy_deficit,
        });
        Self::append_eval(
            ledger,
            req,
            at,
            payload,
            vec![r_pub.into(), r_sha, commit],
            |ch| {
                let ok = ch.iter().any(|e| {
                    e.kind == "evaluation"
                        && e.entry_sha256 == a_sha
                        && e.payload.get("phase").and_then(Value::as_str) == Some("bt_attempt")
                        && e.payload.get("trial_id").and_then(Value::as_str)
                            == Some(rep.trial_id.as_str())
                });
                bad(ok, "missing bt_attempt for bt_result")
            },
        )
        .await
    }
    fn validate_and_guard(&self, req: &BacktestRequest) -> Result<(String, String), BE> {
        validate_inputs(req)?;
        let c = &req.config;
        verify_receipt_guard(
            &req.receipt,
            &self.gate_vk,
            c.workspace_id,
            &c.family_id,
            &req.instrument.symbol,
            &req.ticks,
            self.clock.now_us(),
        )
    }
    pub async fn record_attempt(
        &self,
        req: &BacktestRequest,
        ledger: &TrialLedger,
        at: Option<TimestampUs>,
    ) -> Result<(String, String), BE> {
        let (r_sha, b_sha) = self.validate_and_guard(req)?;
        self.pre_record_attempt(req, &r_sha, &b_sha, ledger, at)
            .await
    }
    pub async fn run(
        &self,
        req: &BacktestRequest,
        ledger: &TrialLedger,
        at: Option<TimestampUs>,
    ) -> Result<BacktestReport, BE> {
        let mut reps = self
            .run_batch_parallel(std::slice::from_ref(req), ledger, at)
            .await?;
        reps.pop()
            .ok_or_else(|| BE::InvalidInput("missing backtest report".into()))
    }
    pub async fn run_and_record(
        &self,
        req: &BacktestRequest,
        ledger: &TrialLedger,
        at: Option<TimestampUs>,
    ) -> Result<BacktestReport, BE> {
        self.run(req, ledger, at).await
    }
    pub async fn run_batch_parallel(
        &self,
        reqs: &[BacktestRequest],
        ledger: &TrialLedger,
        at: Option<TimestampUs>,
    ) -> Result<Vec<BacktestReport>, BE> {
        let mut prep = Vec::with_capacity(reqs.len());
        for req in reqs {
            let (r_sha, b_sha) = self.validate_and_guard(req)?;
            let (tid, a_sha) = self
                .pre_record_attempt(req, &r_sha, &b_sha, ledger, at)
                .await?;
            prep.push((req, tid, r_sha, a_sha));
        }
        let mut reps: Vec<BacktestReport> = prep
            .par_iter()
            .map(|(req, tid, r, a)| {
                self.execute_accounting(req, tid.clone(), r.clone(), Some(a.clone()))
            })
            .collect::<Result<_, _>>()?;
        for ((req, _, r, a), rep) in prep.iter().zip(&mut reps) {
            let s = self.record_result(req, rep, a, r, ledger, at).await?;
            (rep.result_ledger_entry_sha256, rep.ledger_entry_sha256) = (Some(s.clone()), Some(s));
        }
        Ok(reps)
    }
    fn execute_accounting(
        &self,
        req: &BacktestRequest,
        trial_id: String,
        receipt_sha256: String,
        attempt_ledger_entry_sha256: Option<String>,
    ) -> Result<BacktestReport, BE> {
        let mut col = req.config.collateral.clone();
        if let Some(c) = &col {
            let ok = [c.balance, c.annual_yield_rate, c.haircut]
                .into_iter()
                .all(f64::is_finite)
                && (0.0..1.0).contains(&c.haircut)
                && c.balance >= 0.0;
            bad(ok, "invalid collateral")?;
        }
        let mut cash = req.config.initial_cash;
        let init_eq = cash + col.as_ref().map_or(0.0, |c| c.balance);
        bad(init_eq > 0.0, "initial equity must be positive")?;
        let (mut shares, mut prev_nav, mut peak_nav, mut max_dd) =
            (init_eq, 1.0_f64, 1.0_f64, 0.0_f64);
        let (mut pos_qty, mut prev_mark) = (0.0_f64, req.ticks[0].mark_price);
        let (mut prev_day, mut last_fund) =
            (req.ticks[0].timestamp_us.div_euclid(US_PER_DAY), None);
        let mut cfs: BTreeMap<i64, f64> = BTreeMap::new();
        req.cash_flows
            .iter()
            .for_each(|cf| *cfs.entry(cf.timestamp_us).or_default() += cf.amount);
        let (mut steps, mut navs, mut returns, mut liqs) =
            (Vec::new(), Vec::new(), Vec::new(), Vec::new());
        let (mut tot_fees, mut tot_fund, mut tot_yield, mut tot_bfee) = (0.0, 0.0, 0.0, 0.0);
        let (mut stops_hit, mut bankrupt, mut deficit) = (0usize, false, 0.0_f64);
        let (cs, spec) = (req.instrument.contract_size, &req.instrument);
        let (slip, fund_step) = (
            (spec.half_spread_bps + spec.slippage_bps) / 10_000.0,
            i64::from(spec.funding_interval_h) * US_PER_HOUR,
        );
        let eff_c = |c: &Option<crate::YieldCollateral>| {
            c.as_ref().map_or(0.0, |x| x.effective_margin_value())
        };
        let mut liq_check = |tick: &MarketTick,
                             (chk, ref_m): (f64, f64),
                             col: &Option<crate::YieldCollateral>,
                             st: (&mut f64, &mut f64, &mut f64)|
         -> Result<bool, BE> {
            let (cash, pos, net_tr) = st;
            let eq = *cash + eff_c(col) + *pos * cs * (chk - ref_m);
            let notional = pos.abs() * cs * chk;
            let mm = tiered_maintenance_margin(notional, &spec.margin_tiers)?;
            if eq >= mm {
                return Ok(false);
            }
            let px = tick.trade_price * (1.0 - pos.signum() * slip);
            let bfee = notional * spec.bankruptcy_fee_rate;
            (*cash, tot_bfee) = (*cash + *pos * cs * (px - ref_m) - bfee, tot_bfee + bfee);
            liqs.push(LiquidationEvent {
                timestamp_us: tick.timestamp_us,
                closed_qty: *pos,
                mark_price: chk,
                maintenance_margin: mm,
                effective_margin_equity: eq,
                bankruptcy_fee: bfee,
            });
            (*net_tr, *pos) = (*net_tr - *pos, 0.0);
            Ok(true)
        };
        for (idx, tick) in req.ticks.iter().enumerate() {
            let (mut y_acc, mut f_cf, mut fee_paid, mut net_tr) = (0.0, 0.0, 0.0, 0.0);
            if bankrupt {
                bad(
                    cfs.remove(&tick.timestamp_us).is_none_or(|c| c == 0.0),
                    "cash flow on bankrupt",
                )?;
            } else {
                let day = tick.timestamp_us.div_euclid(US_PER_DAY);
                if day > prev_day {
                    if let Some(c) = col.as_mut() {
                        for _ in 0..((day - prev_day) as u64) {
                            let i = c.balance * c.annual_yield_rate / 365.0;
                            (c.balance, y_acc) = (c.balance + i, y_acc + i);
                        }
                        tot_yield += y_acc;
                    }
                    prev_day = day;
                }
                let (mut liq_step, mut stop_step) = (false, false);
                if pos_qty.abs() > QTY_EPS {
                    if let Some(Some(stop)) = req.protective_stops.get(idx) {
                        let hit = (pos_qty > 0.0
                            && stop.is_long_stop_below
                            && tick.mark_low <= stop.trigger_mark_price)
                            || (pos_qty < 0.0
                                && !stop.is_long_stop_below
                                && tick.mark_high >= stop.trigger_mark_price);
                        let beyond = hit && spec.mode == AssetMode::LinearPerp && {
                            let sn = pos_qty.abs() * cs * stop.trigger_mark_price;
                            cash + eff_c(&col)
                                + pos_qty * cs * (stop.trigger_mark_price - prev_mark)
                                < tiered_maintenance_margin(sn, &spec.margin_tiers)?
                        };
                        if hit && !beyond {
                            let cq = -pos_qty;
                            let base = if pos_qty > 0.0 {
                                tick.trade_price.min(stop.trigger_mark_price)
                            } else {
                                tick.trade_price.max(stop.trigger_mark_price)
                            };
                            let px = base * (1.0 + cq.signum() * slip);
                            let fee = cq.abs() * cs * px * spec.taker_fee_rate;
                            cash += pos_qty * cs * (px - prev_mark) - fee;
                            (fee_paid, tot_fees, net_tr, pos_qty, stop_step, stops_hit) = (
                                fee_paid + fee,
                                tot_fees + fee,
                                net_tr + cq,
                                0.0,
                                true,
                                stops_hit + 1,
                            );
                        }
                    }
                    if !stop_step && spec.mode == AssetMode::LinearPerp {
                        let wm = if pos_qty > 0.0 {
                            tick.mark_low
                        } else {
                            tick.mark_high
                        };
                        liq_step = liq_check(
                            tick,
                            (wm, prev_mark),
                            &col,
                            (&mut cash, &mut pos_qty, &mut net_tr),
                        )?;
                    }
                    if pos_qty.abs() > QTY_EPS {
                        cash += pos_qty * cs * (tick.mark_price - prev_mark);
                    }
                }
                if let Some(cf) = cfs.remove(&tick.timestamp_us)
                    && cf != 0.0
                {
                    let pre = cash + col.as_ref().map_or(0.0, |c| c.balance);
                    bad(
                        pre > 0.0 && shares > 0.0 && pre + cf > 0.0,
                        "invalid equity for cash flow",
                    )?;
                    (shares, cash) = (shares + cf / (pre / shares), cash + cf);
                }
                if cash + col.as_ref().map_or(0.0, |c| c.balance) > 0.0
                    && !liq_step
                    && !stop_step
                    && !req.sleeve_targets[idx].is_empty()
                {
                    let (mut tgt, mut taker) = (0.0, false);
                    for s in &req.sleeve_targets[idx] {
                        bad(s.target_qty.is_finite(), "non-finite target_qty")?;
                        (tgt, taker) = (tgt + s.target_qty, taker || !s.is_maker);
                    }
                    let dq = tgt - pos_qty;
                    if dq.abs() > QTY_EPS {
                        let px =
                            tick.trade_price * (1.0 + dq.signum() * if taker { slip } else { 0.0 });
                        let rate = if taker {
                            spec.taker_fee_rate
                        } else {
                            spec.maker_fee_rate
                        };
                        let fee = dq.abs() * cs * px * rate;
                        cash += dq * cs * (tick.mark_price - px) - fee;
                        (fee_paid, tot_fees, net_tr, pos_qty) =
                            (fee_paid + fee, tot_fees + fee, net_tr + dq, tgt);
                    }
                }
                if spec.mode == AssetMode::LinearPerp
                    && fund_step > 0
                    && tick.timestamp_us.rem_euclid(fund_step) == 0
                    && last_fund != Some(tick.timestamp_us)
                    && pos_qty.abs() > QTY_EPS
                {
                    f_cf = -pos_qty * cs * tick.mark_price * tick.funding_rate;
                    (cash, tot_fund, last_fund) =
                        (cash + f_cf, tot_fund + f_cf, Some(tick.timestamp_us));
                }
                if spec.mode == AssetMode::LinearPerp && pos_qty.abs() > QTY_EPS {
                    liq_check(
                        tick,
                        (tick.mark_price, tick.mark_price),
                        &col,
                        (&mut cash, &mut pos_qty, &mut net_tr),
                    )?;
                }
            }
            prev_mark = tick.mark_price;
            let col_bal = col.as_ref().map_or(0.0, |c| c.balance);
            let raw_eq = cash + col_bal;
            let was_bk = bankrupt;
            let (total_equity, eff_m_eq, unit_nav, unit_ret, dd) = if was_bk {
                (0.0, 0.0, 0.0, 0.0, -1.0)
            } else if raw_eq <= 0.0 {
                (pos_qty, bankrupt, deficit) = (0.0, true, (-raw_eq).max(0.0));
                let ret = if prev_nav > 0.0 { -1.0 } else { 0.0 };
                (prev_nav, max_dd) = (0.0, max_dd.min(-1.0));
                (0.0, 0.0, 0.0, ret, -1.0)
            } else {
                let nav = raw_eq / shares;
                let ret = if prev_nav > 0.0 {
                    nav / prev_nav - 1.0
                } else {
                    0.0
                };
                (prev_nav, peak_nav) = (nav, peak_nav.max(nav));
                let dd = if peak_nav > 0.0 {
                    (nav - peak_nav) / peak_nav
                } else {
                    0.0
                };
                max_dd = max_dd.min(dd);
                (raw_eq, cash + eff_c(&col), nav, ret, dd)
            };
            navs.push(unit_nav);
            if !was_bk {
                returns.push(unit_ret);
            }
            steps.push(StepSnapshot {
                timestamp_us: tick.timestamp_us,
                position_qty: pos_qty,
                net_traded_qty: net_tr,
                cash,
                collateral_balance: col_bal,
                total_equity,
                effective_margin_equity: eff_m_eq,
                shares,
                unit_nav,
                unit_return: unit_ret,
                funding_cashflow: f_cf,
                fee_paid,
                yield_accrued: y_acc,
                drawdown: dd,
                bankrupt,
                bankruptcy_deficit: deficit,
            });
        }
        let sharpe = compute_sharpe(&returns, req.config.periods_per_year);
        let final_equity = steps.last().map_or(init_eq, |s| s.total_equity);
        let final_unit_nav = navs.last().copied().unwrap_or(1.0);
        let returns_sha256 = returns_series_sha256(&returns);
        Ok(BacktestReport {
            workspace_id: req.config.workspace_id,
            family_id: req.config.family_id.clone(),
            candidate_id: req.config.candidate_id.clone(),
            trial_id,
            receipt_sha256,
            attempt_ledger_entry_sha256,
            result_ledger_entry_sha256: None,
            ledger_entry_sha256: None,
            returns_sha256,
            steps,
            unit_nav_series: navs,
            returns,
            final_equity,
            final_unit_nav,
            bankrupt,
            bankruptcy_deficit: deficit,
            sharpe,
            max_drawdown: max_dd,
            breached_25pct_dd: max_dd <= -0.25,
            breached_35pct_dd: max_dd <= -0.35,
            total_fees_paid: tot_fees,
            total_funding_pnl: tot_fund,
            total_yield_accrued: tot_yield,
            total_bankruptcy_fees: tot_bfee,
            liquidations: liqs,
            protective_stops_triggered: stops_hit,
        })
    }
}
