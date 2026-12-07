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
    is_sha256_hex, returns_series_sha256, sha256_hex, timeline_sha256, trial_commitment_sha256,
};
use qdp_core::TimestampUs;
use rayon::prelude::*;
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, VecDeque},
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
};
use uuid::Uuid;
pub(crate) const US_PER_HOUR: i64 = 3_600_000_000;
pub(crate) const US_PER_DAY: i64 = 86_400_000_000;
pub(crate) const QTY_EPS: f64 = 1e-12;
pub(crate) fn find_phase<'a>(
    ch: &'a [LedgerEntry],
    phase: &str,
    tid: &str,
) -> Option<&'a LedgerEntry> {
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
pub(crate) fn check_not_expired(c: &qdp_access::ReadReceiptClaim, now: i64) -> Result<(), BE> {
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
    verify_receipt_core(env, gate_vk, ws, fam, sm, ticks, (Some(now), true))
}
pub(crate) fn verify_receipt_core(
    env: &ReceiptEnvelope,
    gate_vk: &VerifyingKey,
    ws: Uuid,
    fam: &str,
    (sym, mode): (&str, AssetMode),
    ticks: &[MarketTick],
    (now, req_unl): (Option<i64>, bool),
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
        c.holdout_unlocked || (!req_unl && c.holdout_rows_exposed == 0)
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
fn has_read(ch: &[LedgerEntry], sq: i64, sh: &str, pc: &String) -> bool {
    let hit = |e: &LedgerEntry| e.kind == "read_receipt" && e.seq == sq && e.entry_sha256 == sh;
    ch.iter().any(|e| hit(e) && e.receipt_digests.contains(pc))
}
pub(crate) fn verify_slice_on_chain(
    (env, vk, now, ch): (&ReceiptEnvelope, &VerifyingKey, Option<i64>, &[LedgerEntry]),
    (ws, fam, sym, req_cols, [allow_del, ho]): (Uuid, &str, Option<&str>, &[&[&str]], [bool; 2]),
    (w, rows, dig): ([i64; 3], usize, &str),
) -> Result<String, BE> {
    let (r, c) = (&env.receipt, &env.receipt.claim);
    r.verify_offline(vk)
        .map_err(|e| BE::ReceiptGuard(e.to_string()))?;
    now.map_or(Ok(()), |t| check_not_expired(c, t))?;
    let sha = r.ledger_entry_sha256.as_deref().unwrap_or("");
    let mut ok = r.seq >= 1 && is_sha256_hex(sha) && c.workspace_id == ws && c.family_id == fam;
    let ho_ok = (ho && c.holdout_unlocked) || (!c.holdout_unlocked && c.holdout_rows_exposed == 0);
    let h_ok = env.allow_holdout_ceremony == ho && ho_ok;
    let cs = &c.projected_columns;
    let has = |ks: &[&str]| cs.values().flatten().any(|k| ks.contains(&k.as_str()));
    ok &= h_ok && !c.table_fqns.is_empty() && req_cols.iter().all(|ks| has(ks));
    let v = c
        .coverage
        .as_ref()
        .ok_or_else(|| BE::ReceiptGuard("cov".into()))?;
    ok &= v.bars_sha256 == dig && v.rows_scanned as usize == rows;
    let s_ok = sym.map_or(!v.symbols.is_empty(), |s| {
        v.symbols.iter().any(|x| x == s) && (allow_del || v.symbols.len() == 1)
    });
    ok &= (allow_del || v.delayed_availability_rows == 0) && s_ok;
    let in_w = w[0] >= v.min_event_time_us && w[1] <= v.max_event_time_us;
    ok &= in_w && w[2] <= v.max_available_at_us;
    ok &= c
        .effective_cutoff_us
        .is_none_or(|x| v.max_available_at_us <= x && w[2] <= x);
    let pc = c.public_claim_sha256()?;
    let hit = |e: &LedgerEntry| e.kind == "read_receipt" && e.seq == r.seq && e.entry_sha256 == sha;
    ok &= ch.iter().any(|e| hit(e) && e.receipt_digests.contains(&pc));
    rej(ok, "slice receipt unverified")?;
    Ok(sha.to_owned())
}
pub(crate) fn aggregate_holdout_rows_exposed(
    p: &ReceiptEnvelope,
    ex: &[&ReceiptEnvelope],
) -> Result<u64, BE> {
    let all = || std::iter::once(p).chain(ex.iter().copied());
    let has_u = all().any(|e| e.receipt.claim.holdout_unlocked);
    rej(
        !p.allow_holdout_ceremony || has_u,
        "ceremony without unlock",
    )?;
    let m: BTreeMap<_, _> = all()
        .filter_map(|r| {
            let s = r.receipt.ledger_entry_sha256.as_deref()?;
            Some((s, r.receipt.claim.holdout_rows_exposed))
        })
        .collect();
    Ok(m.values().copied().fold(0u64, u64::saturating_add))
}
fn canonical_input_shas(v: Option<&Value>) -> Option<Vec<String>> {
    let f = |a: &Value| {
        a.as_array()?
            .iter()
            .map(|x| x.as_str().map(str::to_owned))
            .collect()
    };
    let xs: Vec<_> = v.map_or(Some(Vec::new()), f)?;
    let set: std::collections::BTreeSet<_> = xs.into_iter().filter(|s| !s.is_empty()).collect();
    Some(set.into_iter().collect())
}
fn same_attempt_inputs(a: &Value, b: &Value) -> bool {
    let shas = |v: &Value| canonical_input_shas(v.get("input_receipt_entry_sha256s"));
    shas(a).is_some()
        && shas(a) == shas(b)
        && a.get("holdout_rows_exposed") == b.get("holdout_rows_exposed")
}
pub async fn verify_slice_receipt(
    (env, vk, now, l): (&ReceiptEnvelope, &VerifyingKey, i64, &TrialLedger),
    (ws, fam, sym, ho): (Uuid, &str, &str, bool),
    (lo, hi, rows, dig): (i64, i64, usize, &str),
) -> Result<String, BE> {
    let ch = l.verify_ledger_chain(ws, fam).await?;
    let c: &[&[&str]] = &[&["symbol"], &["bid", "bid_price"], &["ask", "ask_price"]];
    let (k, s) = (
        (env, vk, Some(now), &ch[..]),
        (ws, fam, Some(sym), c, [false, ho]),
    );
    verify_slice_on_chain(k, s, ([lo, hi, i64::MIN], rows, dig))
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
pub(crate) fn compute_sharpe(returns: &[f64], periods_per_year: f64) -> f64 {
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
    pub(crate) gate_vk: VerifyingKey,
    pub(crate) clock: Arc<dyn Clock>,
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
    pub(crate) async fn commit_attempt_raw(
        &self,
        c: &crate::BacktestConfig,
        (rcpt, extra): (&ReceiptEnvelope, &[&ReceiptEnvelope]),
        (tid, req_sha, r_pub): (&str, &str, &str),
        payload: Value,
        ledger: &TrialLedger,
        at: Option<TimestampUs>,
    ) -> Result<(String, Option<LedgerEntry>), BE> {
        let now = self.clock.now_us();
        let r_sha = rcpt
            .receipt
            .ledger_entry_sha256
            .clone()
            .ok_or_else(|| BE::ReceiptGuard("missing ledger_entry_sha256".into()))?;
        let (r_seq, pc_sha) = (rcpt.receipt.seq, rcpt.receipt.claim.public_claim_sha256()?);
        let w = PendingLedgerWrite {
            kind: "evaluation".into(),
            candidate_id: Some(c.candidate_id.clone()),
            verdict: None,
            payload,
            receipt_digests: vec![r_pub.into(), r_sha.clone()],
        };
        type Prior = Option<(String, Option<LedgerEntry>)>;
        let (ins, prior) = ledger
            .append_checked::<_, Prior, BE>(c.workspace_id, &c.family_id, at, |ch| {
                let on = ch.iter().any(|e| {
                    e.kind == "read_receipt"
                        && e.seq == r_seq
                        && e.entry_sha256 == r_sha
                        && e.receipt_digests.contains(&pc_sha)
                });
                rej(on, "receipt not on chain")?;
                let exp = || -> Result<(), BE> {
                    check_not_expired(&rcpt.receipt.claim, now)?;
                    extra
                        .iter()
                        .try_for_each(|r| check_not_expired(&r.receipt.claim, now))
                };
                let Some(a) = find_phase(ch, "bt_attempt", tid) else {
                    exp()?;
                    return Ok((Some(w), None));
                };
                let same_req =
                    a.payload.get("request_sha256").and_then(Value::as_str) == Some(req_sha);
                if !same_req || !same_attempt_inputs(&a.payload, &w.payload) {
                    return Err(BE::IdempotencyConflict(tid.into()));
                }
                if let Some(res) = find_phase(ch, "bt_result", tid) {
                    return Ok((None, Some((a.entry_sha256.clone(), Some(res.clone())))));
                }
                exp()?;
                Ok((None, Some((a.entry_sha256.clone(), None))))
            })
            .await?;
        Ok(match prior {
            Some(p) => p,
            None => (
                ins.ok_or_else(|| BE::InvalidInput("missing entry".into()))?
                    .entry_sha256,
                None,
            ),
        })
    }
    pub(crate) async fn commit_result_raw(
        c: &crate::BacktestConfig,
        (tid, a_sha, ret_sha): (&str, &str, &str),
        w: PendingLedgerWrite,
        ledger: &TrialLedger,
        at: Option<TimestampUs>,
    ) -> Result<String, BE> {
        let (ins, prior) = ledger
            .append_checked::<_, Option<String>, BE>(c.workspace_id, &c.family_id, at, |ch| {
                bad(
                    find_phase(ch, "bt_attempt", tid).is_some_and(|e| e.entry_sha256 == a_sha),
                    "missing bt_attempt for bt_result",
                )?;
                if let Some(ex) = find_phase(ch, "bt_result", tid) {
                    bad(
                        ex.payload.get("returns_sha256").and_then(Value::as_str) == Some(ret_sha),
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
            (None, true),
        )?;
        let r_sha = Self::receipt_entry_sha(req)?;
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
        let (sha, prior_res) = self
            .commit_attempt_raw(
                c,
                (&req.receipt, &[]),
                (&tid, &req_sha, &r_pub),
                payload,
                ledger,
                at,
            )
            .await?;
        let done = match prior_res {
            Some(res) => Some(Box::new(recover_committed_report(
                req,
                (&tid, &r_sha, &r_pub, &req_sha, &sha),
                &res,
            )?)),
            None => None,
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
        Self::commit_result_raw(
            &req.config,
            (&rep.trial_id, a_sha, &rep.returns_sha256),
            w,
            ledger,
            at,
        )
        .await
    }
    #[allow(clippy::too_many_arguments)]
    pub async fn authorize_forward_attempt(
        &self,
        ws: Uuid,
        family_id: &str,
        candidate_id: &str,
        trial_id: &str,
        sm: (&str, AssetMode),
        ticks: &[MarketTick],
        receipt: &ReceiptEnvelope,
        config_digest_sha256: &str,
        batch_digest: &str,
        ledger: &TrialLedger,
        at: Option<TimestampUs>,
    ) -> Result<MeteredAccountingAuth, BE> {
        let sc = (ws, family_id, candidate_id, trial_id);
        let dg = (config_digest_sha256, batch_digest);
        self.authorize_forward_attempt_with_inputs(sc, (sm, ticks), (receipt, &[]), dg, ledger, at)
            .await
    }
    pub async fn authorize_forward_attempt_with_inputs(
        &self,
        (ws, family_id, candidate_id, trial_id): (Uuid, &str, &str, &str),
        (sm, ticks): ((&str, AssetMode), &[MarketTick]),
        (receipt, ex): (&ReceiptEnvelope, &[&ReceiptEnvelope]),
        (config_digest_sha256, batch_digest): (&str, &str),
        ledger: &TrialLedger,
        at: Option<TimestampUs>,
    ) -> Result<MeteredAccountingAuth, BE> {
        let ids = [family_id, candidate_id, trial_id];
        let mut ok = ids.iter().all(|s| !s.trim().is_empty());
        ok &= is_sha256_hex(config_digest_sha256) && is_sha256_hex(batch_digest);
        bad(ok, "bad attempt args")?;
        let now = self.clock.now_us();
        let (r_pub, b_sha) = verify_receipt_core(
            receipt,
            &self.gate_vk,
            ws,
            family_id,
            sm,
            ticks,
            (Some(now), false),
        )?;
        let r_sha = receipt
            .receipt
            .ledger_entry_sha256
            .clone()
            .ok_or_else(|| BE::ReceiptGuard("missing ledger_entry_sha256".into()))?;
        let (mut ex_chk, ho) = (Vec::with_capacity(ex.len()), receipt.allow_holdout_ceremony);
        for e in ex {
            let (er, ec) = (&e.receipt, &e.receipt.claim);
            er.verify_offline(&self.gate_vk)
                .map_err(|x| BE::ReceiptGuard(x.to_string()))?;
            check_not_expired(ec, now)?;
            let s = er.ledger_entry_sha256.as_deref().unwrap_or("");
            let ho_ok = (ho && ec.holdout_unlocked)
                || (!ec.holdout_unlocked && ec.holdout_rows_exposed == 0);
            let ok = er.seq >= 1
                && is_sha256_hex(s)
                && ec.workspace_id == ws
                && ec.family_id == family_id;
            rej(
                ok && e.allow_holdout_ceremony == ho && ho_ok,
                "extra receipt",
            )?;
            ex_chk.push((er.seq, s.to_owned(), ec.public_claim_sha256()?));
        }
        let in_set: std::collections::BTreeSet<_> =
            ex_chk.iter().map(|(_, s, _)| s.clone()).collect();
        let in_shas: Vec<_> = in_set.into_iter().collect();
        let ho_exp = aggregate_holdout_rows_exposed(receipt, ex)?;
        let (r_seq, pc_sha) = (
            receipt.receipt.seq,
            receipt.receipt.claim.public_claim_sha256()?,
        );
        let w = PendingLedgerWrite {
            kind: "evaluation".into(),
            candidate_id: Some(candidate_id.to_owned()),
            verdict: None,
            payload: json!({
                "source": "qdp-bt-forward", "phase": "bt_attempt", "trial_id": trial_id, "candidate_id": candidate_id,
                "symbol": sm.0, "receipt_entry_sha256": r_sha, "receipt_public_sha256": r_pub, "bars_sha256": b_sha,
                "input_receipt_entry_sha256s": in_shas,
                "config_digest_sha256": config_digest_sha256, "batch_digest": batch_digest, "steps": ticks.len(),
                "holdout_rows_exposed": ho_exp,
            }),
            receipt_digests: vec![r_pub.clone(), r_sha.clone()],
        };
        let (ins, prior) = ledger
            .append_checked::<_, Option<String>, BE>(ws, family_id, at, |ch| {
                let on = has_read(ch, r_seq, &r_sha, &pc_sha)
                    && ex_chk.iter().all(|(sq, sh, pc)| has_read(ch, *sq, sh, pc));
                rej(on, "receipt not on chain")?;
                if let Some(a) = find_phase(ch, "bt_attempt", trial_id) {
                    let g = |k| a.payload.get(k).and_then(Value::as_str);
                    if g("batch_digest") != Some(batch_digest)
                        || g("config_digest_sha256") != Some(config_digest_sha256)
                        || g("candidate_id") != Some(candidate_id)
                        || g("receipt_entry_sha256") != Some(r_sha.as_str())
                        || g("receipt_public_sha256") != Some(r_pub.as_str())
                        || g("bars_sha256") != Some(b_sha.as_str())
                        || !same_attempt_inputs(&a.payload, &w.payload)
                    {
                        return Err(BE::IdempotencyConflict(trial_id.to_owned()));
                    }
                    return Ok((None, Some(a.entry_sha256.clone())));
                }
                Ok((Some(w), None))
            })
            .await?;
        let attempt_sha = prior
            .or(ins.map(|e| e.entry_sha256))
            .ok_or_else(|| BE::ReceiptGuard("missing bt_attempt entry".into()))?;
        let authorized_ticks = ticks
            .iter()
            .map(|t| {
                (
                    t.timestamp_us,
                    attested_bars_sha256(&[t.to_attested_bar(sm.0)]),
                )
            })
            .collect();
        Ok(MeteredAccountingAuth {
            workspace_id: ws,
            family_id: family_id.to_owned(),
            candidate_id: candidate_id.to_owned(),
            trial_id: trial_id.to_owned(),
            receipt_public_sha256: r_pub,
            attempt_ledger_entry_sha256: attempt_sha,
            bars_sha256: b_sha,
            config_digest_sha256: config_digest_sha256.to_owned(),
            symbol: sm.0.to_owned(),
            authorized_ticks,
        })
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
        let mut stp = AccountingStepper::try_new(
            req.instrument.clone(),
            req.config.initial_cash,
            req.config.collateral.clone(),
        )?;
        let mut cfs: BTreeMap<i64, f64> = BTreeMap::new();
        req.cash_flows
            .iter()
            .for_each(|cf| *cfs.entry(cf.timestamp_us).or_default() += cf.amount);
        for (i, tick) in req.ticks.iter().enumerate() {
            let stop = req.protective_stops.get(i).copied().flatten();
            let o = stp.begin_bar(tick, stop, cfs.remove(&tick.timestamp_us).unwrap_or(0.0))?;
            let _ = stp.finish_bar(tick, o, &req.sleeve_targets[i])?;
        }
        stp.build_report(
            &req.config,
            trial_id,
            receipt_sha256,
            attempt_ledger_entry_sha256,
        )
    }
}

/// Sealed cleanroom authorization minted exclusively after `ReadReceiptV2` verification and
/// `TrialLedger` `bt_attempt` persistence; required to construct or extend external `AccountingStepper`.
#[derive(Debug)]
pub struct MeteredAccountingAuth {
    workspace_id: Uuid,
    family_id: String,
    candidate_id: String,
    trial_id: String,
    receipt_public_sha256: String,
    attempt_ledger_entry_sha256: String,
    bars_sha256: String,
    config_digest_sha256: String,
    symbol: String,
    authorized_ticks: VecDeque<(i64, String)>,
}

macro_rules! auth_get {
    ($s:ident; $($n:ident : $t:ty => $e:expr),* $(,)?) => { $( pub fn $n(&$s) -> $t { $e } )* };
}

impl MeteredAccountingAuth {
    auth_get!(self;
        workspace_id: Uuid => self.workspace_id,
        family_id: &str => &self.family_id,
        candidate_id: &str => &self.candidate_id,
        trial_id: &str => &self.trial_id,
        receipt_public_sha256: &str => &self.receipt_public_sha256,
        attempt_ledger_entry_sha256: &str => &self.attempt_ledger_entry_sha256,
        bars_sha256: &str => &self.bars_sha256,
        config_digest_sha256: &str => &self.config_digest_sha256,
        frames_authorized: usize => self.authorized_ticks.len(),
    );
}

pub fn accounting_config_digest_sha256(
    s: &crate::InstrumentSpec,
    cash: f64,
    col: Option<&crate::YieldCollateral>,
) -> Result<String, BE> {
    validate_instrument_and_cash(s, cash, col)?;
    let v = json!([
        "qdp.accounting_config.v1",
        s,
        col,
        if cash == 0.0 { 0.0 } else { cash }.to_bits()
    ]);
    Ok(sha256_hex(canonical_json_string(&v)?.as_bytes()))
}

static NEXT_PRIMARY_ID: AtomicU64 = AtomicU64::new(1);

#[derive(Debug, Clone, PartialEq, Eq)]
struct CfPrimaryId(Uuid, String, String, String, String, String, u64);

#[derive(Debug, Clone, PartialEq, Eq)]
struct StagedMeta(u64, Option<(i64, String)>, usize, Option<(i64, String)>);

pub fn validate_instrument_and_cash(
    spec: &crate::InstrumentSpec,
    cash: f64,
    col: Option<&crate::YieldCollateral>,
) -> Result<(), BE> {
    let ok_s = [
        spec.contract_size,
        spec.bankruptcy_fee_rate,
        spec.maker_fee_rate,
        spec.taker_fee_rate,
        spec.half_spread_bps,
        spec.slippage_bps,
        cash,
    ]
    .into_iter()
    .all(f64::is_finite)
        && spec.contract_size > 0.0;
    let ok_f = match spec.mode {
        AssetMode::Spot => spec.funding_interval_h == 0,
        AssetMode::LinearPerp => matches!(spec.funding_interval_h, 1 | 2 | 4 | 8),
    };
    bad(ok_s && ok_f, "bad instrument/cash")?;
    if let Some(c) = col {
        bad(
            [c.balance, c.annual_yield_rate, c.haircut]
                .into_iter()
                .all(f64::is_finite)
                && (0.0..1.0).contains(&c.haircut)
                && c.balance >= 0.0,
            "invalid collateral",
        )?;
    }
    let init_eq = cash + col.map_or(0.0, |c| c.balance);
    bad(
        init_eq.is_finite() && init_eq > 0.0,
        "initial equity must be positive",
    )
}

/// Exact step-by-step cross-asset accounting kernel shared identically by `qdp-bt` and `qdp-sim`.
/// External construction requires a [`MeteredAccountingAuth`] minted from verified `ReadReceiptV2`
/// + `TrialLedger` `bt_attempt` persistence, preventing any cleanroom bypass.
#[derive(Debug)]
pub struct AccountingStepper {
    spec: crate::InstrumentSpec,
    col: Option<crate::YieldCollateral>,
    /// `(cash, init_eq, shares, prev_nav, peak_nav, max_dd, pos_qty, prev_mark, deficit)`
    s: [f64; 9],
    /// `(tot_fees, tot_fund, tot_yield, tot_bfee)`
    t: [f64; 4],
    prev_day: Option<i64>,
    last_fund: Option<i64>,
    stops_hit: usize,
    bankrupt: bool,
    steps: Vec<StepSnapshot>,
    navs: Vec<f64>,
    returns: Vec<f64>,
    liqs: Vec<LiquidationEvent>,
    authorized_ticks: Option<VecDeque<(i64, String)>>,
    active_tick: Option<(i64, String)>,
    cf_bind: (u8, Option<CfPrimaryId>, Option<(i64, String)>),
    stepper_id: u64,
    staged_from: Option<StagedMeta>,
}

impl AccountingStepper {
    pub(crate) fn try_new(
        spec: crate::InstrumentSpec,
        cash: f64,
        col: Option<crate::YieldCollateral>,
    ) -> Result<Self, BE> {
        validate_instrument_and_cash(&spec, cash, col.as_ref())?;
        let init_eq = cash + col.as_ref().map_or(0.0, |c| c.balance);
        Ok(Self {
            spec,
            col,
            s: [cash, init_eq, init_eq, 1.0, 1.0, 0.0, 0.0, 0.0, 0.0],
            t: [0.0; 4],
            prev_day: None,
            last_fund: None,
            stops_hit: 0,
            bankrupt: false,
            steps: Vec::new(),
            navs: Vec::new(),
            returns: Vec::new(),
            liqs: Vec::new(),
            authorized_ticks: None,
            active_tick: None,
            cf_bind: (0, None, None),
            stepper_id: NEXT_PRIMARY_ID.fetch_add(1, Ordering::Relaxed),
            staged_from: None,
        })
    }
    pub fn from_authorized(
        spec: crate::InstrumentSpec,
        cash: f64,
        col: Option<crate::YieldCollateral>,
        auth: MeteredAccountingAuth,
    ) -> Result<Self, BE> {
        rej(spec.symbol == auth.symbol, "authorized symbol mismatch")?;
        let cfg_sha = accounting_config_digest_sha256(&spec, cash, col.as_ref())?;
        rej(cfg_sha == auth.config_digest_sha256, "config_digest")?;
        let mut stp = Self::try_new(spec, cash, col)?;
        let id = NEXT_PRIMARY_ID.fetch_add(1, Ordering::Relaxed);
        let (ws, f, c, t, a) = (
            auth.workspace_id,
            auth.family_id,
            auth.candidate_id,
            auth.trial_id,
            auth.attempt_ledger_entry_sha256,
        );
        stp.cf_bind.1 = Some(CfPrimaryId(ws, f, c, t, a, cfg_sha, id));
        stp.authorized_ticks = Some(auth.authorized_ticks);
        Ok(stp)
    }
    pub fn extend_authorization(&mut self, auth: MeteredAccountingAuth) -> Result<(), BE> {
        let ok = self.cf_bind.0 == 0 && self.spec.symbol == auth.symbol;
        let same = self.cf_bind.1.as_ref().is_some_and(|p| {
            p.0 == auth.workspace_id
                && p.1 == auth.family_id
                && p.2 == auth.candidate_id
                && p.5 == auth.config_digest_sha256
        });
        rej(ok && same, "scope")?;
        match &mut self.authorized_ticks {
            Some(q) => q.extend(auth.authorized_ticks),
            None => self.authorized_ticks = Some(auth.authorized_ticks),
        }
        Ok(())
    }
    pub fn fork_counterfactual(&self, ovr: crate::InstrumentSpec) -> Result<Self, BE> {
        self.fork_counterfactual_with_collateral(ovr, (None, self.col.clone()))
    }
    pub fn fork_counterfactual_with_collateral(
        &self,
        ovr: crate::InstrumentSpec,
        (ovr_cash, ovr_col): (Option<f64>, Option<crate::YieldCollateral>),
    ) -> Result<Self, BE> {
        let ok = self.cf_bind.0 == 0 && self.cf_bind.1.is_some() && self.authorized_ticks.is_some();
        rej(ok && ovr.symbol == self.spec.symbol, "cf requires auth")?;
        let mut cf = self.clone_head_without_history()?;
        let norm_bits = |x: f64| if x == 0.0 { 0.0 } else { x }.to_bits();
        let cash_chg = ovr_cash.is_some_and(|c| norm_bits(c) != norm_bits(cf.s[0]));
        if ovr_col != cf.col || cash_chg {
            rej(
                self.steps.is_empty() && self.cf_bind.2.is_none(),
                "cf funding override after step",
            )?;
            let eq = cf.s[0] + self.col_b();
            cf.col = ovr_col;
            cf.s[0] = ovr_cash.unwrap_or_else(|| eq - cf.col_b());
            let init_eq = cf.s[0] + cf.col_b();
            (cf.s[1], cf.s[2]) = (init_eq, init_eq);
        }
        validate_instrument_and_cash(&ovr, cf.s[0], cf.col.as_ref())?;
        (cf.spec, cf.authorized_ticks, cf.cf_bind.0, cf.staged_from) =
            (ovr, Some(VecDeque::new()), 1, None);
        Ok(cf)
    }
    pub fn arm_cf(&mut self, p: &Self, t: &MarketTick) -> Result<(), BE> {
        let got = attested_bars_sha256(&[t.to_attested_bar(&self.spec.symbol)]);
        let mut ok = (self.cf_bind.0, p.cf_bind.0) == (1, 0) && self.cf_bind.1.is_some();
        ok &= self.cf_bind.1 == p.cf_bind.1 && p.cf_bind.2 == Some((t.timestamp_us, got.clone()));
        let prev = self.cf_bind.2.as_ref();
        ok &= prev.is_none_or(|(ts, _)| t.timestamp_us > *ts);
        rej(ok, "cf not bound to primary tick")?;
        self.authorized_ticks = Some(VecDeque::from([(t.timestamp_us, got)]));
        self.cf_bind.0 = 2;
        Ok(())
    }
    pub fn spec(&self) -> &crate::InstrumentSpec {
        &self.spec
    }
    pub fn position_qty(&self) -> f64 {
        self.s[6]
    }
    fn eff_c(&self) -> f64 {
        self.col
            .as_ref()
            .map_or(0.0, |x| x.effective_margin_value())
    }
    fn col_b(&self) -> f64 {
        self.col.as_ref().map_or(0.0, |c| c.balance)
    }
    fn slip(&self) -> f64 {
        (self.spec.half_spread_bps + self.spec.slippage_bps) / 10_000.0
    }
    pub fn total_equity(&self) -> f64 {
        if self.bankrupt {
            0.0
        } else {
            (self.s[0] + self.col_b()).max(0.0)
        }
    }
    pub fn unit_nav(&self) -> f64 {
        self.s[3]
    }
    pub fn is_bankrupt(&self) -> bool {
        self.bankrupt
    }
    /// O(1) snapshot of the mutable accounting head without copying accumulated history vectors.
    pub fn clone_head_without_history(&self) -> Result<Self, BE> {
        self.clone_head_inner(false)
    }
    pub fn clone_cf_head(&self) -> Result<Self, BE> {
        self.clone_head_inner(true)
    }
    fn clone_head_inner(&self, cf: bool) -> Result<Self, BE> {
        let ok = self.active_tick.is_none() && self.cf_bind.0 == u8::from(cf);
        rej(ok, "unsettled/cf")?;
        let exp_tick = self
            .authorized_ticks
            .as_ref()
            .and_then(|q| q.front().cloned());
        let next_auth = if cf {
            Some(VecDeque::new())
        } else {
            self.authorized_ticks
                .as_ref()
                .map(|_| exp_tick.clone().into_iter().collect())
        };
        let (id, d, n) = (self.stepper_id, self.cf_bind.2.clone(), self.steps.len());
        let sm = (!cf).then_some(StagedMeta(id, d, n, exp_tick));
        Ok(Self {
            spec: self.spec.clone(),
            col: self.col.clone(),
            s: self.s,
            t: self.t,
            prev_day: self.prev_day,
            last_fund: self.last_fund,
            stops_hit: self.stops_hit,
            bankrupt: self.bankrupt,
            steps: Vec::new(),
            navs: Vec::new(),
            returns: Vec::new(),
            liqs: Vec::new(),
            authorized_ticks: next_auth,
            active_tick: None,
            cf_bind: self.cf_bind.clone(),
            stepper_id: NEXT_PRIMARY_ID.fetch_add(1, Ordering::Relaxed),
            staged_from: sm,
        })
    }
    pub fn validate_head_from(&self, staged: &Self) -> Result<(), BE> {
        rej(self.active_tick.is_none(), "receiver has unfinished bar")?;
        let Some(ref m) = staged.staged_from else {
            return Err(BE::ReceiptGuard("staged".into()));
        };
        let mut ok = (self.cf_bind.0, staged.cf_bind.0) == (0, 0) && self.cf_bind.1.is_some();
        ok &= self.cf_bind.1 == staged.cf_bind.1 && m.0 == self.stepper_id;
        ok &= m.1 == self.cf_bind.2 && m.2 == self.steps.len();
        ok &= self.spec == staged.spec && staged.active_tick.is_none();
        let l1 = staged.steps.len() == 1 && staged.navs.len() == 1;
        ok &= l1 && staged.returns.len() == usize::from(!self.bankrupt);
        let front = self.authorized_ticks.as_ref().and_then(VecDeque::front);
        ok &= m.3.is_some() && front == m.3.as_ref() && staged.cf_bind.2 == m.3;
        ok &= staged
            .authorized_ticks
            .as_ref()
            .is_some_and(VecDeque::is_empty);
        rej(ok, "staged head mismatch")
    }
    /// O(1) transactional commit of a staged step created via [`Self::clone_head_without_history`].
    pub fn apply_head_from(&mut self, staged: Self) -> Result<(), BE> {
        self.validate_head_from(&staged)?;
        if let Some(q) = &mut self.authorized_ticks {
            let _ = q.pop_front();
        }
        self.col = staged.col;
        self.s = staged.s;
        self.t = staged.t;
        self.prev_day = staged.prev_day;
        self.last_fund = staged.last_fund;
        self.stops_hit = staged.stops_hit;
        self.bankrupt = staged.bankrupt;
        self.cf_bind.2 = staged.cf_bind.2;
        self.steps.extend(staged.steps);
        self.navs.extend(staged.navs);
        self.returns.extend(staged.returns);
        self.liqs.extend(staged.liqs);
        Ok(())
    }
    pub fn intraday_nav_preview(&self, mark: f64) -> Result<(f64, f64), BE> {
        bad(mark.is_finite(), "non-finite intraday mark")?;
        if self.bankrupt {
            return Ok((0.0, 0.0));
        }
        let rm = if self.prev_day.is_none() {
            mark
        } else {
            self.s[7]
        };
        let eq = self.s[0] + self.col_b() + self.s[6] * self.spec.contract_size * (mark - rm);
        bad(eq.is_finite(), "non-finite intraday equity")?;
        Ok(if eq <= 0.0 || self.s[2] <= 0.0 {
            (0.0, 0.0)
        } else {
            (eq, eq / self.s[2])
        })
    }
    pub fn portfolio_snapshot(
        &self,
        inst: qdp_core::InstrumentId,
        as_of: TimestampUs,
        _mark: f64,
    ) -> Result<qdp_strategy::PortfolioSnapshot, BE> {
        let mut positions = BTreeMap::new();
        if self.s[6].abs() > QTY_EPS {
            positions.insert(inst, self.s[6]);
        }
        let eq = self.total_equity();
        let nav = if self.bankrupt || self.s[2] <= 0.0 {
            0.0
        } else {
            eq / self.s[2]
        };
        Ok(qdp_strategy::PortfolioSnapshot {
            as_of,
            cash: self.s[0],
            total_equity: eq,
            unit_nav: nav,
            positions,
        }
        .canonicalize()?)
    }
    fn liq_check(
        &mut self,
        tick: &MarketTick,
        (chk, ref_m): (f64, f64),
        net_tr: &mut f64,
        fee_p: &mut f64,
    ) -> Result<bool, BE> {
        let (cs, pos) = (self.spec.contract_size, self.s[6]);
        let eq = self.s[0] + self.eff_c() + pos * cs * (chk - ref_m);
        let notional = pos.abs() * cs * chk.abs();
        let mm = tiered_maintenance_margin(notional, &self.spec.margin_tiers)?;
        bad(eq.is_finite(), "non-finite accounting result")?;
        if eq >= mm {
            return Ok(false);
        }
        let px = tick.trade_price - pos.signum() * tick.trade_price.abs() * self.slip();
        let (fee, bfee) = (
            pos.abs() * cs * px.abs() * self.spec.taker_fee_rate,
            notional * self.spec.bankruptcy_fee_rate,
        );
        self.s[0] += pos * cs * (px - ref_m) - fee - bfee;
        (*fee_p, self.t[3], *net_tr, self.s[6]) =
            (*fee_p + fee, self.t[3] + bfee, *net_tr - pos, 0.0);
        self.liqs.push(LiquidationEvent {
            timestamp_us: tick.timestamp_us,
            closed_qty: pos,
            mark_price: chk,
            maintenance_margin: mm,
            effective_margin_equity: eq,
            bankruptcy_fee: bfee,
        });
        Ok(true)
    }
    pub fn begin_bar(
        &mut self,
        tick: &MarketTick,
        stop: Option<crate::ProtectiveStop>,
        cf: f64,
    ) -> Result<(f64, f64, f64, bool, bool), BE> {
        rej(self.cf_bind.0 != 1, "cf track requires step_bound_cf")?;
        if let Some(q) = &mut self.authorized_ticks {
            let (exp_ts, exp_sha) = q.front().ok_or_else(|| {
                BE::ReceiptGuard("no metered authorization remaining for tick".into())
            })?;
            let got_sha = attested_bars_sha256(&[tick.to_attested_bar(&self.spec.symbol)]);
            rej(
                tick.timestamp_us == *exp_ts && got_sha == *exp_sha,
                "tick does not match metered ReadReceiptV2 authorization",
            )?;
            self.active_tick = q.pop_front();
        }
        bad(
            [
                tick.trade_price,
                tick.trade_high,
                tick.trade_low,
                tick.mark_price,
                tick.mark_high,
                tick.mark_low,
                tick.funding_rate,
                cf,
            ]
            .into_iter()
            .all(f64::is_finite),
            "non-finite tick/cf",
        )?;
        if self.prev_day.is_none() {
            (self.s[7], self.prev_day) = (
                tick.mark_price,
                Some(tick.timestamp_us.div_euclid(US_PER_DAY)),
            );
        }
        let (mut y_acc, mut fee_paid, mut net_tr, mut liq_step, mut stop_step) =
            (0.0, 0.0, 0.0, false, false);
        if self.bankrupt {
            bad(cf == 0.0, "cash flow on bankrupt")?;
            return Ok((y_acc, fee_paid, net_tr, liq_step, stop_step));
        }
        let day = tick.timestamp_us.div_euclid(US_PER_DAY);
        let prev_day = self.prev_day.unwrap_or(day);
        if day > prev_day {
            if let Some(c) = self.col.as_mut() {
                for _ in 0..((day - prev_day) as u64) {
                    let i = c.balance * c.annual_yield_rate / 365.0;
                    (c.balance, y_acc) = (c.balance + i, y_acc + i);
                }
                self.t[2] += y_acc;
            }
            self.prev_day = Some(day);
        }
        let (cs, slip) = (self.spec.contract_size, self.slip());
        if self.s[6].abs() > QTY_EPS {
            if let Some(st) = stop {
                let pos = self.s[6];
                let hit =
                    (pos > 0.0 && st.is_long_stop_below && tick.mark_low <= st.trigger_mark_price)
                        || (pos < 0.0
                            && !st.is_long_stop_below
                            && tick.mark_high >= st.trigger_mark_price);
                let beyond = hit && self.spec.mode == AssetMode::LinearPerp && {
                    let sn = pos.abs() * cs * st.trigger_mark_price.abs();
                    self.s[0] + self.eff_c() + pos * cs * (st.trigger_mark_price - self.s[7])
                        < tiered_maintenance_margin(sn, &self.spec.margin_tiers)?
                };
                if hit && !beyond {
                    let (cq, px) = (
                        -pos,
                        tick.trade_price - pos.signum() * tick.trade_price.abs() * slip,
                    );
                    let fee = cq.abs() * cs * px.abs() * self.spec.taker_fee_rate;
                    self.s[0] += pos * cs * (px - self.s[7]) - fee;
                    (fee_paid, net_tr, self.s[6], stop_step, self.stops_hit) =
                        (fee_paid + fee, net_tr + cq, 0.0, true, self.stops_hit + 1);
                }
            }
            if !stop_step && self.spec.mode == AssetMode::LinearPerp {
                let (wm, rm) = (
                    [tick.mark_high, tick.mark_low][usize::from(self.s[6] > 0.0)],
                    self.s[7],
                );
                liq_step = self.liq_check(tick, (wm, rm), &mut net_tr, &mut fee_paid)?;
            }
            if self.s[6].abs() > QTY_EPS {
                self.s[0] += self.s[6] * cs * (tick.mark_price - self.s[7]);
            }
        }
        if cf != 0.0 {
            let pre = self.s[0] + self.col_b();
            bad(
                pre > 0.0 && self.s[2] > 0.0 && pre + cf > 0.0,
                "invalid equity for cash flow",
            )?;
            (self.s[2], self.s[0]) = (self.s[2] + cf / (pre / self.s[2]), self.s[0] + cf);
        }
        Ok((y_acc, fee_paid, net_tr, liq_step, stop_step))
    }
    pub fn finish_bar(
        &mut self,
        tick: &MarketTick,
        open: (f64, f64, f64, bool, bool),
        sleeves: &[crate::SleeveTarget],
    ) -> Result<StepSnapshot, BE> {
        self.finish_bar_counterfactual(tick, open, sleeves, None, None)
    }
    pub fn finish_bar_counterfactual(
        &mut self,
        tick: &MarketTick,
        (y_acc, mut fee_paid, mut net_tr, liq_step, stop_step): (f64, f64, f64, bool, bool),
        sleeves: &[crate::SleeveTarget],
        bbo: Option<(f64, f64)>,
        funding_rate_override: Option<f64>,
    ) -> Result<StepSnapshot, BE> {
        let ok = self.cf_bind.0 != 1 && (funding_rate_override.is_none() || self.cf_bind.0 == 2);
        rej(ok, "use arm_cf")?;
        self.cf_bind.0 = u8::from(self.cf_bind.0 != 0);
        let got_sha = attested_bars_sha256(&[tick.to_attested_bar(&self.spec.symbol)]);
        if self.authorized_ticks.is_some() {
            let (exp_ts, exp_sha) = self
                .active_tick
                .take()
                .ok_or_else(|| BE::ReceiptGuard("finish_bar without matching begin_bar".into()))?;
            rej(
                tick.timestamp_us == exp_ts && got_sha == exp_sha,
                "finish_bar tick diverged from authorized begin_bar tick",
            )?;
        }
        let eff_funding = match funding_rate_override {
            Some(r) => {
                bad(r.is_finite(), "non-finite funding override")?;
                r
            }
            None => tick.funding_rate,
        };
        let (mut f_cf, cs, slip, fs) = (
            0.0,
            self.spec.contract_size,
            self.slip(),
            i64::from(self.spec.funding_interval_h) * US_PER_HOUR,
        );
        if !self.bankrupt {
            if self.s[0] + self.col_b() > 0.0 && !liq_step && !stop_step && !sleeves.is_empty() {
                let (mut tgt, mut taker) = (0.0, false);
                for s in sleeves {
                    bad(s.target_qty.is_finite(), "non-finite target_qty")?;
                    (tgt, taker) = (tgt + s.target_qty, taker || !s.is_maker);
                }
                let dq = tgt - self.s[6];
                if dq.abs() > QTY_EPS {
                    let px = match bbo {
                        Some((bid, ask)) => {
                            bad(
                                bid.is_finite() && ask.is_finite() && bid > 0.0 && ask >= bid,
                                "invalid BBO quote",
                            )?;
                            if dq > 0.0 { ask } else { bid }
                        }
                        None => {
                            tick.trade_price
                                + dq.signum()
                                    * tick.trade_price.abs()
                                    * if taker { slip } else { 0.0 }
                        }
                    };
                    let fee = dq.abs()
                        * cs
                        * px.abs()
                        * [self.spec.maker_fee_rate, self.spec.taker_fee_rate][usize::from(taker)];
                    self.s[0] += dq * cs * (tick.mark_price - px) - fee;
                    (fee_paid, net_tr, self.s[6]) = (fee_paid + fee, net_tr + dq, tgt);
                }
            }
            if self.spec.mode == AssetMode::LinearPerp
                && fs > 0
                && tick.timestamp_us.rem_euclid(fs) == 0
                && self.last_fund != Some(tick.timestamp_us)
                && self.s[6].abs() > QTY_EPS
            {
                f_cf = -self.s[6] * cs * tick.mark_price.abs() * eff_funding;
                (self.s[0], self.t[1], self.last_fund) =
                    (self.s[0] + f_cf, self.t[1] + f_cf, Some(tick.timestamp_us));
            }
            if self.spec.mode == AssetMode::LinearPerp && self.s[6].abs() > QTY_EPS {
                self.liq_check(
                    tick,
                    (tick.mark_price, tick.mark_price),
                    &mut net_tr,
                    &mut fee_paid,
                )?;
            }
        }
        (self.t[0], self.s[7]) = (self.t[0] + fee_paid, tick.mark_price);
        let (col_bal, raw_eq) = (self.col_b(), self.s[0] + self.col_b());
        bad(
            [
                self.s[0], col_bal, raw_eq, self.s[6], net_tr, fee_paid, f_cf, y_acc, self.t[0],
                self.t[1], self.t[2], self.s[2],
            ]
            .into_iter()
            .all(f64::is_finite),
            "non-finite accounting result",
        )?;
        let was_bk = self.bankrupt;
        let (total_equity, eff_m_eq, unit_nav, unit_ret, dd) = if was_bk {
            (0.0, 0.0, 0.0, 0.0, -1.0)
        } else if raw_eq <= 0.0 {
            let ret = if self.s[3] > 0.0 { -1.0 } else { 0.0 };
            (self.s[6], self.bankrupt, self.s[8], self.s[3], self.s[5]) =
                (0.0, true, (-raw_eq).max(0.0), 0.0, self.s[5].min(-1.0));
            (0.0, 0.0, 0.0, ret, -1.0)
        } else {
            let nav = raw_eq / self.s[2];
            let div = |a: f64, b: f64| if b > 0.0 { a / b } else { 0.0 };
            let ret = div(nav - self.s[3], self.s[3]);
            (self.s[3], self.s[4]) = (nav, self.s[4].max(nav));
            let dd = div(nav - self.s[4], self.s[4]);
            self.s[5] = self.s[5].min(dd);
            (raw_eq, self.s[0] + self.eff_c(), nav, ret, dd)
        };
        bad(
            [
                total_equity,
                eff_m_eq,
                unit_nav,
                unit_ret,
                dd,
                self.s[8],
                self.s[5],
            ]
            .into_iter()
            .all(f64::is_finite),
            "non-finite accounting result",
        )?;
        self.navs.push(unit_nav);
        if !was_bk {
            self.returns.push(unit_ret);
        }
        let snap = StepSnapshot {
            timestamp_us: tick.timestamp_us,
            position_qty: self.s[6],
            net_traded_qty: net_tr,
            cash: self.s[0],
            collateral_balance: col_bal,
            total_equity,
            effective_margin_equity: eff_m_eq,
            shares: self.s[2],
            unit_nav,
            unit_return: unit_ret,
            funding_cashflow: f_cf,
            fee_paid,
            yield_accrued: y_acc,
            drawdown: dd,
            bankrupt: self.bankrupt,
            bankruptcy_deficit: self.s[8],
        };
        self.cf_bind.2 = Some((tick.timestamp_us, got_sha));
        if self.cf_bind.0 == 0 {
            self.steps.push(snap.clone());
        }
        Ok(snap)
    }
    pub(crate) fn build_report(
        &self,
        cfg: &crate::BacktestConfig,
        trial_id: String,
        receipt_sha256: String,
        attempt_ledger_entry_sha256: Option<String>,
    ) -> Result<BacktestReport, BE> {
        rej(self.cf_bind.0 == 0, "cf cannot export report")?;
        let sharpe = compute_sharpe(&self.returns, cfg.periods_per_year);
        let fin = |x: &f64| x.is_finite();
        bad(
            [self.t[3], sharpe].iter().all(fin)
                && self.returns.iter().chain(&self.navs).all(fin)
                && self.liqs.iter().all(|l| {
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
        Ok(BacktestReport {
            workspace_id: cfg.workspace_id,
            family_id: cfg.family_id.clone(),
            candidate_id: cfg.candidate_id.clone(),
            trial_id,
            receipt_sha256,
            attempt_ledger_entry_sha256,
            result_ledger_entry_sha256: None,
            ledger_entry_sha256: None,
            returns_sha256: returns_series_sha256(&self.returns),
            steps: self.steps.clone(),
            unit_nav_series: self.navs.clone(),
            sharpe,
            returns: self.returns.clone(),
            final_equity: self.steps.last().map_or(self.s[1], |s| s.total_equity),
            final_unit_nav: self.navs.last().copied().unwrap_or(1.0),
            bankrupt: self.bankrupt,
            bankruptcy_deficit: self.s[8],
            max_drawdown: self.s[5],
            breached_25pct_dd: self.s[5] <= -0.25,
            breached_35pct_dd: self.s[5] <= -0.35,
            total_fees_paid: self.t[0],
            total_funding_pnl: self.t[1],
            total_yield_accrued: self.t[2],
            total_bankruptcy_fees: self.t[3],
            liquidations: self.liqs.clone(),
            protective_stops_triggered: self.stops_hit,
        })
    }
}
