//! Mandatory `ReadReceiptV2` guard, on-chain provenance, pre/post `TrialLedger` commitments
//! (`bt_attempt` + `bt_result`), 7 cross-asset accounting primitives, and bankruptcy terminal state.

use crate::{
    AssetMode, BacktestError as BE, BacktestReport, BacktestRequest, LiquidationEvent, MarginTier,
    MarketTick, ReceiptEnvelope, StepSnapshot,
};
use ed25519_dalek::VerifyingKey;
pub use qdp_access::{Clock, FixedClock, SystemClock};
use qdp_access::{
    LedgerEntry, PendingLedgerWrite, TrialLedger, attested_bars_sha256, canonical_json_string,
    returns_series_sha256, sha256_hex, timeline_sha256, trial_commitment_sha256,
};
use qdp_core::TimestampUs;
use rayon::prelude::*;
use serde_json::{Value, json};
use std::{collections::BTreeMap, sync::Arc};
use uuid::Uuid;
const US_PER_HOUR: i64 = 3_600_000_000;
const US_PER_DAY: i64 = 86_400_000_000;
const QTY_EPS: f64 = 1e-12;
fn find_phase<'a>(ch: &'a [LedgerEntry], phase: &str, tid: &str) -> Option<&'a LedgerEntry> {
    ch.iter().find(|e| {
        e.kind == "evaluation"
            && e.payload.get("phase").and_then(Value::as_str) == Some(phase)
            && e.payload.get("trial_id").and_then(Value::as_str) == Some(tid)
    })
}
fn bad(ok: bool, m: &str) -> Result<(), BE> {
    ok.then_some(()).ok_or_else(|| BE::InvalidInput(m.into()))
}
fn rej(ok: bool, m: &str) -> Result<(), BE> {
    ok.then_some(()).ok_or_else(|| BE::ReceiptGuard(m.into()))
}
fn check_not_expired(c: &qdp_access::ReadReceiptClaim, now: i64) -> Result<(), BE> {
    rej(
        c.issued_at_us <= c.expires_at_us && (c.issued_at_us..=c.expires_at_us).contains(&now),
        "expired",
    )
}
/// Verify `ReadReceiptV2` signature, metering, trusted-clock expiry, holdout policy,
/// symbol/window coverage, and `bars_sha256` integrity.
pub fn verify_receipt_guard(
    env: &ReceiptEnvelope,
    gate_vk: &VerifyingKey,
    ws: Uuid,
    fam: &str,
    sm: (&str, AssetMode),
    ticks: &[MarketTick],
    now: i64,
) -> Result<(String, String), BE> {
    verify_receipt_core(env, gate_vk, ws, fam, sm, ticks, Some(now))
}
fn verify_receipt_core(
    env: &ReceiptEnvelope,
    gate_vk: &VerifyingKey,
    ws: Uuid,
    fam: &str,
    (sym, mode): (&str, AssetMode),
    ticks: &[MarketTick],
    now: Option<i64>,
) -> Result<(String, String), BE> {
    let re = |e: qdp_access::AccessError| BE::ReceiptGuard(e.to_string());
    let (r, c) = (&env.receipt, &env.receipt.claim);
    r.verify_offline(gate_vk).map_err(re)?;
    rej(r.seq >= 1 && r.ledger_entry_sha256.is_some(), "unmetered")?;
    rej(c.workspace_id == ws && c.family_id == fam, "scope mismatch")?;
    if let Some(now_us) = now {
        check_not_expired(c, now_us)?;
    }
    let ho_ok = if env.allow_holdout_ceremony {
        c.holdout_unlocked
    } else {
        c.holdout_rows_exposed == 0 && !c.holdout_unlocked
    };
    rej(ho_ok, "holdout policy violation")?;
    let cov = c
        .coverage
        .as_ref()
        .ok_or_else(|| BE::ReceiptGuard("missing coverage".into()))?;
    rej(cov.symbols.iter().any(|s| s == sym), "symbol not covered")?;
    rej(
        mode != AssetMode::LinearPerp || cov.funding_attested,
        "unattested perp funding",
    )?;
    rej(
        mode != AssetMode::LinearPerp || cov.mark_attested,
        "unattested perp mark",
    )?;
    let (Some(first), Some(last)) = (ticks.first(), ticks.last()) else {
        return Err(BE::InvalidInput("empty ticks".into()));
    };
    let in_w = cov.delayed_availability_rows == 0
        && cov.max_available_at_us <= cov.max_event_time_us
        && first.timestamp_us >= cov.min_event_time_us
        && last.timestamp_us <= cov.max_event_time_us
        && c.effective_cutoff_us
            .is_none_or(|cut| last.timestamp_us <= cut && cov.max_available_at_us <= cut);
    rej(in_w, "tick window exceeds coverage/availability/cutoff")?;
    let bars: Vec<_> = ticks.iter().map(|t| t.to_attested_bar(sym)).collect();
    let bars_sha = attested_bars_sha256(&bars);
    rej(bars_sha == cov.bars_sha256, "bars_sha256 mismatch")?;
    let pub_r = r.to_public_receipt().map_err(re)?;
    Ok((pub_r.canonical_sha256().map_err(re)?, bars_sha))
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
    let f = |xs: &[f64]| xs.iter().all(|v| v.is_finite());
    let s_ok = f(&[
        s.contract_size,
        s.bankruptcy_fee_rate,
        s.maker_fee_rate,
        s.taker_fee_rate,
    ]) && f(&[s.half_spread_bps, s.slippage_bps])
        && s.contract_size > 0.0;
    bad(s_ok, "bad instrument")?;
    let f_ok = match s.mode {
        AssetMode::Spot => s.funding_interval_h == 0,
        AssetMode::LinearPerp => matches!(s.funding_interval_h, 1 | 2 | 4 | 8),
    };
    bad(f_ok && !ticks.is_empty(), "bad funding_interval_h or ticks")?;
    let check_fund =
        s.mode == AssetMode::LinearPerp && req.sleeve_targets.iter().any(|v| !v.is_empty());
    let fs = i64::from(s.funding_interval_h) * US_PER_HOUR;
    let mut prev: Option<i64> = None;
    for t in ticks {
        let gap_ok = !check_fund
            || prev.is_none_or(|p| (t.timestamp_us - 1).div_euclid(fs) <= p.div_euclid(fs));
        bad(
            prev.is_none_or(|p| t.timestamp_us > p)
                && gap_ok
                && f(&[t.trade_price, t.trade_high, t.trade_low, t.mark_price])
                && f(&[t.mark_high, t.mark_low, t.funding_rate]),
            "bad tick or skipped funding boundary",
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
type PreparedAttempt = (String, String, String, String, Option<Box<BacktestReport>>);
fn recover_committed_report(
    req: &BacktestRequest,
    (tid, r_sha, r_pub, req_sha, a_sha): (&str, &str, &str, &str, &str),
    res: &LedgerEntry,
) -> Result<BacktestReport, BE> {
    let (p, c) = (&res.payload, &req.config);
    let s = |k: &str| p.get(k).and_then(Value::as_str);
    let meta_ok = s("attempt_entry_sha256") == Some(a_sha)
        && s("receipt_entry_sha256") == Some(r_sha)
        && s("receipt_public_sha256") == Some(r_pub)
        && s("candidate_id") == Some(c.candidate_id.as_str())
        && s("request_sha256").is_none_or(|v| v == req_sha);
    bad(meta_ok, "committed bt_result metadata mismatch")?;
    let raw = p
        .get("report")
        .cloned()
        .ok_or_else(|| BE::InvalidInput("committed bt_result missing report".into()))?;
    let mut rep: BacktestReport = serde_json::from_value(raw)?;
    let ret_sha = returns_series_sha256(&rep.returns);
    let rep_ok = rep.workspace_id == c.workspace_id
        && rep.family_id == c.family_id
        && rep.candidate_id == c.candidate_id
        && rep.trial_id == tid
        && rep.receipt_sha256 == r_pub
        && rep.attempt_ledger_entry_sha256.as_deref() == Some(a_sha)
        && rep.returns_sha256 == ret_sha
        && s("returns_sha256") == Some(ret_sha.as_str())
        && p.get("returns_len").and_then(Value::as_u64) == Some(rep.returns.len() as u64);
    bad(rep_ok, "committed bt_result report integrity mismatch")?;
    (rep.result_ledger_entry_sha256, rep.ledger_entry_sha256) = (
        Some(res.entry_sha256.clone()),
        Some(res.entry_sha256.clone()),
    );
    Ok(rep)
}
/// Deterministic cross-asset backtest engine with `ReadReceiptV2` guard and `TrialLedger` commitments.
#[derive(Clone)]
pub struct BacktestEngine {
    gate_vk: VerifyingKey,
    clock: Arc<dyn Clock>,
}
impl BacktestEngine {
    pub fn new(gate_vk: VerifyingKey) -> Self {
        Self::with_clock(gate_vk, Arc::new(SystemClock))
    }
    pub fn with_clock(gate_vk: VerifyingKey, clock: Arc<dyn Clock>) -> Self {
        Self { gate_vk, clock }
    }
    fn eval_write(req: &BacktestRequest, payload: Value, dg: Vec<String>) -> PendingLedgerWrite {
        PendingLedgerWrite {
            kind: "evaluation".into(),
            candidate_id: Some(req.config.candidate_id.clone()),
            verdict: None,
            payload,
            receipt_digests: dg,
        }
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
        ledger: &TrialLedger,
        at: Option<TimestampUs>,
    ) -> Result<PreparedAttempt, BE> {
        validate_inputs(req)?;
        let c = &req.config;
        let (r_pub, b_sha) = verify_receipt_core(
            &req.receipt,
            &self.gate_vk,
            c.workspace_id,
            &c.family_id,
            (&req.instrument.symbol, req.instrument.mode),
            &req.ticks,
            None,
        )?;
        let now = self.clock.now_us();
        let r_sha = Self::receipt_entry_sha(req)?;
        let (r_seq, pc_sha) = (
            req.receipt.receipt.seq,
            req.receipt.receipt.claim.public_claim_sha256()?,
        );
        // Every economic input except the idempotency key itself; receipt bound by its public digest.
        let mut rv = serde_json::to_value(req)?;
        (rv["config"]["trial_id"], rv["receipt"]) = (Value::Null, json!([r_pub, b_sha]));
        let req_sha = sha256_hex(canonical_json_string(&rv)?.as_bytes());
        let tid = match &c.trial_id {
            Some(t) => t.clone(),
            None => {
                let k = json!([c.workspace_id, c.family_id, c.candidate_id, r_sha, req_sha]);
                format!("bt:{}", sha256_hex(canonical_json_string(&k)?.as_bytes()))
            }
        };
        bad(!tid.trim().is_empty(), "empty trial_id")?;
        let in_dig = sha256_hex(
            canonical_json_string(&json!({
                "candidate_id": c.candidate_id, "symbol": req.instrument.symbol,
                "bars_sha256": b_sha, "receipt_public_sha256": r_pub, "steps": req.ticks.len(),
            }))?
            .as_bytes(),
        );
        let payload = json!({
            "source": "qdp-bt", "phase": "bt_attempt", "trial_id": tid,
            "candidate_id": c.candidate_id, "receipt_entry_sha256": r_sha,
            "receipt_public_sha256": r_pub, "bars_sha256": b_sha, "input_digest": in_dig,
            "request_sha256": req_sha, "steps": req.ticks.len(),
            "holdout_rows_exposed": req.receipt.receipt.claim.holdout_rows_exposed,
        });
        let w = Self::eval_write(req, payload, vec![r_pub.clone(), r_sha.clone()]);
        type Prior = Option<(String, Option<Box<BacktestReport>>)>;
        let (ins, prior) = ledger
            .append_checked::<_, Prior, BE>(c.workspace_id, &c.family_id, at, |ch| {
                let on = ch.iter().any(|e| {
                    e.kind == "read_receipt"
                        && e.seq == r_seq
                        && e.entry_sha256 == r_sha
                        && e.receipt_digests.contains(&pc_sha)
                });
                rej(on, "receipt not on chain")?;
                let Some(a) = find_phase(ch, "bt_attempt", &tid) else {
                    check_not_expired(&req.receipt.receipt.claim, now)?;
                    return Ok((Some(w), None));
                };
                // Same trial_id: identical request replays the committed trial, otherwise conflict.
                if a.payload.get("request_sha256").and_then(Value::as_str) != Some(&req_sha) {
                    return Err(BE::IdempotencyConflict(tid.clone()));
                }
                if let Some(res) = find_phase(ch, "bt_result", &tid) {
                    let rep = recover_committed_report(
                        req,
                        (&tid, &r_sha, &r_pub, &req_sha, &a.entry_sha256),
                        res,
                    )?;
                    return Ok((None, Some((a.entry_sha256.clone(), Some(Box::new(rep))))));
                }
                check_not_expired(&req.receipt.receipt.claim, now)?;
                Ok((None, Some((a.entry_sha256.clone(), None))))
            })
            .await?;
        let (sha, done) = match prior {
            Some(p) => p,
            None => (
                ins.ok_or_else(|| BE::InvalidInput("missing entry".into()))?
                    .entry_sha256,
                None,
            ),
        };
        Ok((tid, r_pub, req_sha, sha, done))
    }
    async fn record_result(
        req: &BacktestRequest,
        rep: &BacktestReport,
        (a_sha, r_pub, req_sha): (&str, &str, &str),
        ledger: &TrialLedger,
        at: Option<TimestampUs>,
    ) -> Result<String, BE> {
        let r_sha = Self::receipt_entry_sha(req)?;
        let c = trial_commitment_sha256(
            &rep.trial_id,
            &rep.candidate_id,
            rep.returns.len(),
            &rep.returns_sha256,
        );
        let ts: Vec<i64> = req
            .ticks
            .iter()
            .take(rep.returns.len())
            .map(|t| t.timestamp_us)
            .collect();
        let payload = json!({
            "source": "qdp-bt", "phase": "bt_result", "trial_id": rep.trial_id,
            "candidate_id": rep.candidate_id, "attempt_entry_sha256": a_sha,
            "receipt_entry_sha256": r_sha, "receipt_public_sha256": r_pub,
            "request_sha256": req_sha, "returns_len": rep.returns.len(),
            "returns_sha256": rep.returns_sha256, "timeline_sha256": timeline_sha256(&ts),
            "sharpe": rep.sharpe, "max_drawdown": rep.max_drawdown,
            "final_unit_nav": rep.final_unit_nav, "bankrupt": rep.bankrupt,
            "bankruptcy_deficit": rep.bankruptcy_deficit, "report": serde_json::to_value(rep)?,
        });
        let w = Self::eval_write(req, payload, vec![r_pub.into(), r_sha, c]);
        let (cfg, tid) = (&req.config, rep.trial_id.as_str());
        let (ins, prior) = ledger
            .append_checked::<_, Option<String>, BE>(cfg.workspace_id, &cfg.family_id, at, |ch| {
                let a_ok =
                    find_phase(ch, "bt_attempt", tid).is_some_and(|e| e.entry_sha256 == a_sha);
                bad(a_ok, "missing bt_attempt for bt_result")?;
                if let Some(ex) = find_phase(ch, "bt_result", tid) {
                    bad(
                        ex.payload.get("returns_sha256").and_then(Value::as_str)
                            == Some(rep.returns_sha256.as_str()),
                        "bt_result returns_sha256 mismatch",
                    )?;
                    return Ok((None, Some(ex.entry_sha256.clone())));
                }
                Ok((Some(w), None))
            })
            .await?;
        prior
            .or(ins.map(|e| e.entry_sha256))
            .ok_or_else(|| BE::InvalidInput("missing entry".into()))
    }
    pub async fn record_attempt(
        &self,
        req: &BacktestRequest,
        ledger: &TrialLedger,
        at: Option<TimestampUs>,
    ) -> Result<(String, String), BE> {
        let (tid, _, _, sha, _) = self.pre_record_attempt(req, ledger, at).await?;
        Ok((tid, sha))
    }
    pub async fn run(
        &self,
        req: &BacktestRequest,
        ledger: &TrialLedger,
        at: Option<TimestampUs>,
    ) -> Result<BacktestReport, BE> {
        self.run_batch_parallel(std::slice::from_ref(req), ledger, at)
            .await?
            .pop()
            .ok_or_else(|| BE::InvalidInput("missing backtest report".into()))
    }
    pub async fn run_batch_parallel(
        &self,
        reqs: &[BacktestRequest],
        ledger: &TrialLedger,
        at: Option<TimestampUs>,
    ) -> Result<Vec<BacktestReport>, BE> {
        let mut prep = Vec::with_capacity(reqs.len());
        for req in reqs {
            prep.push((req, self.pre_record_attempt(req, ledger, at).await?));
        }
        let mut reps: Vec<BacktestReport> = prep
            .par_iter()
            .map(|(req, (tid, r, _, a, done))| match done {
                Some(rep) => Ok((**rep).clone()),
                None => self.execute_accounting(req, tid.clone(), r.clone(), Some(a.clone())),
            })
            .collect::<Result<_, _>>()?;
        for ((req, (_, r, rq, a, done)), rep) in prep.iter().zip(&mut reps) {
            if done.is_none() {
                let s = Self::record_result(req, rep, (a, r, rq), ledger, at).await?;
                (rep.result_ledger_entry_sha256, rep.ledger_entry_sha256) =
                    (Some(s.clone()), Some(s));
            }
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
        bad(
            init_eq.is_finite() && init_eq > 0.0,
            "initial equity must be positive",
        )?;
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
                             st: (&mut f64, &mut f64, &mut f64, &mut f64)|
         -> Result<bool, BE> {
            let (cash, pos, net_tr, fee_p) = st;
            let eq = *cash + eff_c(col) + *pos * cs * (chk - ref_m);
            let notional = pos.abs() * cs * chk.abs();
            let mm = tiered_maintenance_margin(notional, &spec.margin_tiers)?;
            bad(eq.is_finite(), "non-finite accounting result")?;
            if eq >= mm {
                return Ok(false);
            }
            let px = tick.trade_price - pos.signum() * tick.trade_price.abs() * slip;
            let (fee, bfee) = (
                pos.abs() * cs * px.abs() * spec.taker_fee_rate,
                notional * spec.bankruptcy_fee_rate,
            );
            (*cash, *fee_p, tot_bfee) = (
                *cash + *pos * cs * (px - ref_m) - fee - bfee,
                *fee_p + fee,
                tot_bfee + bfee,
            );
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
                            let sn = pos_qty.abs() * cs * stop.trigger_mark_price.abs();
                            cash + eff_c(&col)
                                + pos_qty * cs * (stop.trigger_mark_price - prev_mark)
                                < tiered_maintenance_margin(sn, &spec.margin_tiers)?
                        };
                        if hit && !beyond {
                            let cq = -pos_qty;
                            let px = tick.trade_price + cq.signum() * tick.trade_price.abs() * slip;
                            let fee = cq.abs() * cs * px.abs() * spec.taker_fee_rate;
                            cash += pos_qty * cs * (px - prev_mark) - fee;
                            (fee_paid, net_tr, pos_qty, stop_step, stops_hit) =
                                (fee_paid + fee, net_tr + cq, 0.0, true, stops_hit + 1);
                        }
                    }
                    if !stop_step && spec.mode == AssetMode::LinearPerp {
                        let wm = [tick.mark_high, tick.mark_low][usize::from(pos_qty > 0.0)];
                        liq_step = liq_check(
                            tick,
                            (wm, prev_mark),
                            &col,
                            (&mut cash, &mut pos_qty, &mut net_tr, &mut fee_paid),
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
                        let px = tick.trade_price
                            + dq.signum() * tick.trade_price.abs() * if taker { slip } else { 0.0 };
                        let rate = [spec.maker_fee_rate, spec.taker_fee_rate][usize::from(taker)];
                        let fee = dq.abs() * cs * px.abs() * rate;
                        cash += dq * cs * (tick.mark_price - px) - fee;
                        (fee_paid, net_tr, pos_qty) = (fee_paid + fee, net_tr + dq, tgt);
                    }
                }
                if spec.mode == AssetMode::LinearPerp
                    && fund_step > 0
                    && tick.timestamp_us.rem_euclid(fund_step) == 0
                    && last_fund != Some(tick.timestamp_us)
                    && pos_qty.abs() > QTY_EPS
                {
                    f_cf = -pos_qty * cs * tick.mark_price.abs() * tick.funding_rate;
                    (cash, tot_fund, last_fund) =
                        (cash + f_cf, tot_fund + f_cf, Some(tick.timestamp_us));
                }
                if spec.mode == AssetMode::LinearPerp && pos_qty.abs() > QTY_EPS {
                    liq_check(
                        tick,
                        (tick.mark_price, tick.mark_price),
                        &col,
                        (&mut cash, &mut pos_qty, &mut net_tr, &mut fee_paid),
                    )?;
                }
            }
            tot_fees += fee_paid;
            prev_mark = tick.mark_price;
            let col_bal = col.as_ref().map_or(0.0, |c| c.balance);
            let raw_eq = cash + col_bal;
            bad(
                [
                    cash, col_bal, raw_eq, pos_qty, net_tr, fee_paid, f_cf, y_acc, tot_fees,
                    tot_fund, tot_yield, shares,
                ]
                .into_iter()
                .all(f64::is_finite),
                "non-finite accounting result",
            )?;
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
                let div = |a: f64, b: f64| if b > 0.0 { a / b } else { 0.0 };
                let ret = div(nav - prev_nav, prev_nav);
                (prev_nav, peak_nav) = (nav, peak_nav.max(nav));
                let dd = div(nav - peak_nav, peak_nav);
                max_dd = max_dd.min(dd);
                (raw_eq, cash + eff_c(&col), nav, ret, dd)
            };
            bad(
                [
                    total_equity,
                    eff_m_eq,
                    unit_nav,
                    unit_ret,
                    dd,
                    deficit,
                    max_dd,
                ]
                .into_iter()
                .all(f64::is_finite),
                "non-finite accounting result",
            )?;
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
        let fin = |x: &f64| x.is_finite();
        bad(
            [tot_bfee, sharpe].iter().all(fin)
                && returns.iter().chain(&navs).all(fin)
                && liqs.iter().all(|l| {
                    [
                        l.closed_qty,
                        l.maintenance_margin,
                        l.effective_margin_equity,
                        l.mark_price,
                        l.bankruptcy_fee,
                    ]
                    .iter()
                    .all(fin)
                }),
            "non-finite accounting result",
        )?;
        let ret_sha = returns_series_sha256(&returns);
        let (final_equity, final_unit_nav) = (
            steps.last().map_or(init_eq, |s| s.total_equity),
            navs.last().copied().unwrap_or(1.0),
        );
        Ok(BacktestReport {
            workspace_id: req.config.workspace_id,
            family_id: req.config.family_id.clone(),
            candidate_id: req.config.candidate_id.clone(),
            trial_id,
            receipt_sha256,
            attempt_ledger_entry_sha256,
            result_ledger_entry_sha256: None,
            ledger_entry_sha256: None,
            returns_sha256: ret_sha,
            steps,
            unit_nav_series: navs,
            sharpe,
            returns,
            final_equity,
            final_unit_nav,
            bankrupt,
            bankruptcy_deficit: deficit,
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
