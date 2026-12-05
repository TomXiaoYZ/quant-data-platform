//! Mandatory `ReadReceiptV2` guard, pre-execution `TrialLedger` metering, deterministic
//! 7-primitive accounting loop, and Rayon parallel batch execution.

use std::collections::BTreeMap;

use ed25519_dalek::VerifyingKey;
use qdp_access::{TrialLedger, sha256_hex};
use qdp_core::TimestampUs;
use rayon::prelude::*;
use serde_json::json;

use crate::{
    AssetMode, BacktestError as BE, BacktestReport, BacktestRequest, InstrumentSpec,
    LiquidationEvent, MarginTier, MarketTick, ReceiptEnvelope, StepSnapshot,
};

const US_PER_HOUR: i64 = 3_600_000_000;
const US_PER_DAY: i64 = 86_400_000_000;
const QTY_EPS: f64 = 1e-12;

fn check_finite(val: f64, name: &str) -> Result<(), BE> {
    val.is_finite()
        .then_some(())
        .ok_or_else(|| BE::InvalidInput(format!("non-finite `{name}`")))
}

/// Mandatory gatekeeper verifying `ReadReceiptV2` Ed25519 signature, ledger metering provenance,
/// expiration, signed holdout authorization, workspace/family binding, and bar timestamp bounds.
pub fn verify_receipt_guard(
    env: &ReceiptEnvelope,
    gate_vk: &VerifyingKey,
    workspace_id: uuid::Uuid,
    family_id: &str,
    ticks: &[MarketTick],
) -> Result<String, BE> {
    env.receipt
        .verify_offline(gate_vk)
        .map_err(|e| BE::ReceiptGuard(format!("invalid Ed25519 signature: {e}")))?;
    if env.receipt.seq < 1 || env.receipt.ledger_entry_sha256.is_none() {
        return Err(BE::ReceiptGuard(
            "unmetered receipt rejected (requires seq >= 1 and ledger_entry_sha256)".into(),
        ));
    }
    if env.receipt.claim.workspace_id != workspace_id || env.receipt.claim.family_id != family_id {
        return Err(BE::ReceiptGuard(
            "receipt workspace_id or family_id mismatch".into(),
        ));
    }
    if env.expires_at_us.is_some_and(|exp| env.now_us > exp) {
        return Err(BE::ReceiptGuard("receipt expired".into()));
    }
    // Never let an unsigned caller flag bypass a gateway-signed holdout restriction.
    if env.allow_holdout_ceremony {
        if !env.receipt.claim.holdout_unlocked {
            return Err(BE::ReceiptGuard(
                "ceremony mode requires gateway-signed holdout_unlocked=true receipt".into(),
            ));
        }
    } else {
        if env.holdout_rows_exposed != 0 {
            return Err(BE::ReceiptGuard(format!(
                "holdout_rows_exposed must be 0 outside ceremony (got {})",
                env.holdout_rows_exposed
            )));
        }
        if env.receipt.claim.holdout_unlocked {
            return Err(BE::ReceiptGuard(
                "holdout_unlocked receipt rejected outside ceremony".into(),
            ));
        }
    }
    // Always enforce any gateway-signed cutoff regardless of caller flags.
    if let Some(cutoff) = env.receipt.claim.effective_cutoff_us
        && let Some(bad) = ticks.iter().find(|t| t.timestamp_us > cutoff)
    {
        return Err(BE::ReceiptGuard(format!(
            "bar timestamp {} exceeds receipt effective_cutoff_us {cutoff}",
            bad.timestamp_us
        )));
    }
    let canonical = env
        .receipt
        .to_canonical_json()
        .map_err(|e| BE::ReceiptGuard(format!("canonical receipt encode: {e}")))?;
    Ok(sha256_hex(canonical.as_bytes()))
}

/// Progressive tiered maintenance margin computation (Primitive 4).
pub fn tiered_maintenance_margin(notional: f64, tiers: &[MarginTier]) -> Result<f64, BE> {
    check_finite(notional, "notional")?;
    if notional <= 0.0 || tiers.is_empty() {
        return Ok(0.0);
    }
    let (mut prev, mut mm, mut covered) = (0.0, 0.0, 0.0);
    for tier in tiers {
        if !tier.mmr.is_finite() || !(0.0..=1.0).contains(&tier.mmr) {
            return Err(BE::InvalidInput("invalid tier mmr".into()));
        }
        if tier.max_notional <= prev || tier.max_notional.is_nan() {
            return Err(BE::InvalidInput(
                "tiers must have increasing max_notional".into(),
            ));
        }
        let upper = notional.min(tier.max_notional);
        if upper > prev {
            mm += (upper - prev) * tier.mmr;
            covered = upper;
        }
        prev = tier.max_notional;
        if covered >= notional {
            break;
        }
    }
    if covered < notional
        && let Some(last) = tiers.last()
    {
        mm += (notional - covered) * last.mmr;
    }
    Ok(mm)
}

fn validate_instrument(s: &InstrumentSpec) -> Result<(), BE> {
    for (v, n) in [
        (s.contract_size, "contract_size"),
        (s.bankruptcy_fee_rate, "bankruptcy_fee_rate"),
        (s.maker_fee_rate, "maker_fee_rate"),
        (s.taker_fee_rate, "taker_fee_rate"),
        (s.half_spread_bps, "half_spread_bps"),
        (s.slippage_bps, "slippage_bps"),
    ] {
        check_finite(v, n)?;
    }
    if s.contract_size <= 0.0 {
        return Err(BE::InvalidInput("contract_size must be positive".into()));
    }
    match s.mode {
        AssetMode::Spot if s.funding_interval_h != 0 => {
            Err(BE::InvalidInput("spot funding_interval_h must be 0".into()))
        }
        AssetMode::LinearPerp if !matches!(s.funding_interval_h, 1 | 2 | 4 | 8) => Err(
            BE::InvalidInput("linear perp funding_interval_h must be 1, 2, 4, or 8".into()),
        ),
        _ => Ok(()),
    }
}

fn validate_ticks(ticks: &[MarketTick]) -> Result<(), BE> {
    if ticks.is_empty() {
        return Err(BE::InvalidInput("ticks must not be empty".into()));
    }
    let mut prev_ts: Option<i64> = None;
    for t in ticks {
        if prev_ts.is_some_and(|p| t.timestamp_us <= p) {
            return Err(BE::InvalidInput(
                "ticks must have strictly increasing timestamp_us".into(),
            ));
        }
        prev_ts = Some(t.timestamp_us);
        for (v, n) in [
            (t.trade_price, "trade_price"),
            (t.trade_high, "trade_high"),
            (t.trade_low, "trade_low"),
            (t.mark_price, "mark_price"),
            (t.mark_high, "mark_high"),
            (t.mark_low, "mark_low"),
            (t.funding_rate, "funding_rate"),
        ] {
            check_finite(v, n)?;
        }
    }
    Ok(())
}

fn compute_sharpe(returns: &[f64], periods_per_year: f64) -> f64 {
    if returns.len() < 2 {
        return 0.0;
    }
    let n = returns.len() as f64;
    let mean = returns.iter().sum::<f64>() / n;
    let var = returns.iter().map(|r| (r - mean).powi(2)).sum::<f64>() / (n - 1.0);
    if var <= 0.0 {
        0.0
    } else {
        (mean / var.sqrt()) * periods_per_year.sqrt()
    }
}

/// Deterministic cross-asset backtest engine enforcing `ReadReceiptV2` verification and
/// pre-execution immutable logging in `TrialLedger`.
#[derive(Debug, Clone)]
pub struct BacktestEngine {
    gate_vk: VerifyingKey,
}

impl BacktestEngine {
    pub fn new(gate_vk: VerifyingKey) -> Self {
        Self { gate_vk }
    }

    pub fn gate_verifying_key(&self) -> &VerifyingKey {
        &self.gate_vk
    }

    async fn pre_record_evaluation(
        &self,
        req: &BacktestRequest,
        receipt_sha256: &str,
        ledger: &TrialLedger,
        recorded_at: Option<TimestampUs>,
    ) -> Result<String, BE> {
        let mut digests = vec![receipt_sha256.to_owned()];
        if let Some(sha) = &req.receipt.receipt.ledger_entry_sha256 {
            digests.push(sha.clone());
        }
        let payload = json!({
            "source": "qdp-bt",
            "phase": "pre_execution",
            "candidate_id": req.config.candidate_id,
            "symbol": req.instrument.symbol,
            "steps": req.ticks.len(),
            "holdout_rows_exposed": req.receipt.holdout_rows_exposed,
        });
        let entry = ledger
            .append(
                (req.config.workspace_id, &req.config.family_id, "evaluation"),
                payload,
                digests,
                recorded_at,
            )
            .await?;
        Ok(entry.entry_sha256)
    }

    fn validate_and_guard(&self, req: &BacktestRequest) -> Result<String, BE> {
        validate_instrument(&req.instrument)?;
        validate_ticks(&req.ticks)?;
        check_finite(req.config.initial_cash, "initial_cash")?;
        check_finite(req.config.periods_per_year, "periods_per_year")?;
        if req.sleeve_targets.len() != req.ticks.len() {
            return Err(BE::InvalidInput("sleeve_targets length mismatch".into()));
        }
        if !req.protective_stops.is_empty() && req.protective_stops.len() != req.ticks.len() {
            return Err(BE::InvalidInput("protective_stops length mismatch".into()));
        }
        for cf in &req.cash_flows {
            check_finite(cf.amount, "cash_flow.amount")?;
            if req
                .ticks
                .binary_search_by_key(&cf.timestamp_us, |t| t.timestamp_us)
                .is_err()
            {
                return Err(BE::InvalidInput(format!(
                    "cash_flow timestamp {} does not match any market tick",
                    cf.timestamp_us
                )));
            }
        }
        verify_receipt_guard(
            &req.receipt,
            &self.gate_vk,
            req.config.workspace_id,
            &req.config.family_id,
            &req.ticks,
        )
    }

    /// Execute a single deterministic backtest after verifying `ReadReceiptV2` and durably
    /// recording the evaluation entry in `TrialLedger` BEFORE running the accounting loop.
    pub async fn run(
        &self,
        req: &BacktestRequest,
        ledger: &TrialLedger,
        recorded_at: Option<TimestampUs>,
    ) -> Result<BacktestReport, BE> {
        let receipt_sha256 = self.validate_and_guard(req)?;
        let ledger_sha = self
            .pre_record_evaluation(req, &receipt_sha256, ledger, recorded_at)
            .await?;
        self.execute_accounting(req, receipt_sha256, Some(ledger_sha))
    }

    /// Alias of [`Self::run`] emphasizing ledger recording before execution.
    pub async fn run_and_record(
        &self,
        req: &BacktestRequest,
        ledger: &TrialLedger,
        recorded_at: Option<TimestampUs>,
    ) -> Result<BacktestReport, BE> {
        self.run(req, ledger, recorded_at).await
    }

    /// Guard and pre-record every evaluation in `TrialLedger` BEFORE running the parameter sweep
    /// in parallel via `rayon` with deterministic output order.
    pub async fn run_batch_parallel(
        &self,
        requests: &[BacktestRequest],
        ledger: &TrialLedger,
        recorded_at: Option<TimestampUs>,
    ) -> Result<Vec<BacktestReport>, BE> {
        let mut prepared = Vec::with_capacity(requests.len());
        for req in requests {
            let receipt_sha = self.validate_and_guard(req)?;
            let ledger_sha = self
                .pre_record_evaluation(req, &receipt_sha, ledger, recorded_at)
                .await?;
            prepared.push((req, receipt_sha, ledger_sha));
        }
        prepared
            .par_iter()
            .map(|(req, rsha, lsha)| self.execute_accounting(req, rsha.clone(), Some(lsha.clone())))
            .collect()
    }

    fn execute_accounting(
        &self,
        req: &BacktestRequest,
        receipt_sha256: String,
        ledger_entry_sha256: Option<String>,
    ) -> Result<BacktestReport, BE> {
        let mut collateral = req.config.collateral.clone();
        if let Some(c) = &collateral {
            for (v, n) in [
                (c.balance, "collateral.balance"),
                (c.annual_yield_rate, "collateral.annual_yield_rate"),
                (c.haircut, "collateral.haircut"),
            ] {
                check_finite(v, n)?;
            }
            if !(0.0..1.0).contains(&c.haircut) || c.balance < 0.0 {
                return Err(BE::InvalidInput(
                    "invalid collateral balance or haircut".into(),
                ));
            }
        }

        let mut cash = req.config.initial_cash;
        let init_equity = cash + collateral.as_ref().map_or(0.0, |c| c.balance);
        if init_equity <= 0.0 {
            return Err(BE::InvalidInput(
                "initial total equity must be positive".into(),
            ));
        }

        let (mut shares, mut prev_nav, mut peak_nav, mut max_dd) =
            (init_equity, 1.0_f64, 1.0_f64, 0.0_f64);
        let (mut pos_qty, mut prev_mark) = (0.0_f64, req.ticks[0].mark_price);
        let mut prev_day = req.ticks[0].timestamp_us.div_euclid(US_PER_DAY);
        let mut last_funding_ts: Option<i64> = None;

        let mut cf_by_ts: BTreeMap<i64, f64> = BTreeMap::new();
        for cf in &req.cash_flows {
            check_finite(cf.amount, "cash_flow.amount")?;
            *cf_by_ts.entry(cf.timestamp_us).or_insert(0.0) += cf.amount;
        }

        let mut steps = Vec::with_capacity(req.ticks.len());
        let mut unit_nav_series = Vec::with_capacity(req.ticks.len());
        let mut returns = Vec::with_capacity(req.ticks.len());
        let mut liquidations = Vec::new();
        let (mut tot_fees, mut tot_funding, mut tot_yield, mut tot_bfee) = (0.0, 0.0, 0.0, 0.0);
        let mut stops_hit = 0usize;
        let cs = req.instrument.contract_size;
        let funding_step_us = i64::from(req.instrument.funding_interval_h) * US_PER_HOUR;

        for (idx, tick) in req.ticks.iter().enumerate() {
            // Primitive 5: daily yield accrual on yield-bearing collateral.
            let mut yield_accrued = 0.0;
            let cur_day = tick.timestamp_us.div_euclid(US_PER_DAY);
            if cur_day > prev_day {
                if let Some(c) = collateral.as_mut() {
                    for _ in 0..((cur_day - prev_day) as u64) {
                        let interest = c.balance * c.annual_yield_rate / 365.0;
                        c.balance += interest;
                        yield_accrued += interest;
                    }
                    tot_yield += yield_accrued;
                }
                prev_day = cur_day;
            }

            let (mut liq_step, mut stop_step, mut fee_paid, mut net_traded) =
                (false, false, 0.0, 0.0);

            if pos_qty.abs() > QTY_EPS {
                // Primitive 3: trigger on MarkPrice rails, price execution on Trade track (gap-aware).
                if let Some(Some(stop)) = req.protective_stops.get(idx) {
                    let hit = (pos_qty > 0.0
                        && stop.is_long_stop_below
                        && tick.mark_low <= stop.trigger_mark_price)
                        || (pos_qty < 0.0
                            && !stop.is_long_stop_below
                            && tick.mark_high >= stop.trigger_mark_price);
                    // Only execute stop if margin stays above maintenance at the stop trigger;
                    // otherwise liquidation boundary was crossed first.
                    let stop_beyond_liq = hit && req.instrument.mode == AssetMode::LinearPerp && {
                        let spnl = pos_qty * cs * (stop.trigger_mark_price - prev_mark);
                        let ecol = collateral
                            .as_ref()
                            .map_or(0.0, |c| c.effective_margin_value());
                        let snot = pos_qty.abs() * cs * stop.trigger_mark_price;
                        cash + ecol + spnl
                            < tiered_maintenance_margin(snot, &req.instrument.margin_tiers)?
                    };
                    if hit && !stop_beyond_liq {
                        let close_q = -pos_qty;
                        let base_fill = if pos_qty > 0.0 {
                            tick.trade_price.min(stop.trigger_mark_price)
                        } else {
                            tick.trade_price.max(stop.trigger_mark_price)
                        };
                        let slip = (req.instrument.half_spread_bps + req.instrument.slippage_bps)
                            / 10_000.0;
                        let exec_px = base_fill * (1.0 + close_q.signum() * slip);
                        let fee = close_q.abs() * cs * exec_px * req.instrument.taker_fee_rate;
                        cash += pos_qty * cs * (exec_px - prev_mark) - fee;
                        fee_paid += fee;
                        tot_fees += fee;
                        net_traded += close_q;
                        pos_qty = 0.0;
                        stop_step = true;
                        stops_hit += 1;
                    }
                }

                // Primitives 3 & 4: trigger liquidation on MarkPrice rail, realize fill on Trade track.
                if !stop_step && req.instrument.mode == AssetMode::LinearPerp {
                    let worst_mark = if pos_qty > 0.0 {
                        tick.mark_low
                    } else {
                        tick.mark_high
                    };
                    let worst_pnl = pos_qty * cs * (worst_mark - prev_mark);
                    let eff_col = collateral
                        .as_ref()
                        .map_or(0.0, |c| c.effective_margin_value());
                    let worst_margin_eq = cash + eff_col + worst_pnl;
                    let notional = pos_qty.abs() * cs * worst_mark;
                    let mm = tiered_maintenance_margin(notional, &req.instrument.margin_tiers)?;
                    if worst_margin_eq < mm {
                        let slip = (req.instrument.half_spread_bps + req.instrument.slippage_bps)
                            / 10_000.0;
                        let exec_px = tick.trade_price * (1.0 - pos_qty.signum() * slip);
                        let bfee = notional * req.instrument.bankruptcy_fee_rate;
                        cash += pos_qty * cs * (exec_px - prev_mark) - bfee;
                        tot_bfee += bfee;
                        liquidations.push(LiquidationEvent {
                            timestamp_us: tick.timestamp_us,
                            closed_qty: pos_qty,
                            mark_price: worst_mark,
                            maintenance_margin: mm,
                            effective_margin_equity: worst_margin_eq,
                            bankruptcy_fee: bfee,
                        });
                        net_traded -= pos_qty;
                        pos_qty = 0.0;
                        liq_step = true;
                    }
                }

                // Primitive 1: linear contract & spot dual-mode mark-to-market PnL.
                if pos_qty.abs() > QTY_EPS {
                    cash += pos_qty * cs * (tick.mark_price - prev_mark);
                }
            }

            // Primitive 7: external cash flows adjust shares at current unit_nav (consumed once).
            if let Some(cf) = cf_by_ts.remove(&tick.timestamp_us)
                && cf != 0.0
            {
                let pre_eq = cash + collateral.as_ref().map_or(0.0, |c| c.balance);
                if pre_eq <= 0.0 || shares <= 0.0 || pre_eq + cf <= 0.0 {
                    return Err(BE::InvalidInput(
                        "invalid equity state for cash flow".into(),
                    ));
                }
                let nav_now = pre_eq / shares;
                cash += cf;
                shares += cf / nav_now;
            }

            // Primitive 6: multi-sleeve in-memory signed net position aggregation.
            if !liq_step && !stop_step && !req.sleeve_targets[idx].is_empty() {
                let mut target_net = 0.0;
                let mut any_taker = false;
                for s in &req.sleeve_targets[idx] {
                    check_finite(s.target_qty, "sleeve.target_qty")?;
                    target_net += s.target_qty;
                    any_taker |= !s.is_maker;
                }
                let delta_q = target_net - pos_qty;
                if delta_q.abs() > QTY_EPS {
                    let cost_bps = if any_taker {
                        req.instrument.half_spread_bps + req.instrument.slippage_bps
                    } else {
                        0.0
                    };
                    let exec_px = tick.trade_price * (1.0 + delta_q.signum() * cost_bps / 10_000.0);
                    let fee_rate = if any_taker {
                        req.instrument.taker_fee_rate
                    } else {
                        req.instrument.maker_fee_rate
                    };
                    let fee = delta_q.abs() * cs * exec_px * fee_rate;
                    cash += delta_q * cs * (tick.mark_price - exec_px) - fee;
                    fee_paid += fee;
                    tot_fees += fee;
                    net_traded += delta_q;
                    pos_qty = target_net;
                }
            }

            // Primitive 2: discrete 1/2/4/8h top-of-hour funding settled once per boundary on MarkPrice.
            let mut funding_cf = 0.0;
            if req.instrument.mode == AssetMode::LinearPerp
                && funding_step_us > 0
                && tick.timestamp_us.rem_euclid(funding_step_us) == 0
                && last_funding_ts != Some(tick.timestamp_us)
                && pos_qty.abs() > QTY_EPS
            {
                funding_cf = -pos_qty * cs * tick.mark_price * tick.funding_rate;
                cash += funding_cf;
                tot_funding += funding_cf;
                last_funding_ts = Some(tick.timestamp_us);
            }

            // Primitive 4 (post-trade/withdrawal/funding): enforce maintenance margin on resulting position.
            if req.instrument.mode == AssetMode::LinearPerp && pos_qty.abs() > QTY_EPS {
                let eff_col = collateral
                    .as_ref()
                    .map_or(0.0, |c| c.effective_margin_value());
                let post_margin_eq = cash + eff_col;
                let notional = pos_qty.abs() * cs * tick.mark_price;
                let mm = tiered_maintenance_margin(notional, &req.instrument.margin_tiers)?;
                if post_margin_eq < mm {
                    let slip =
                        (req.instrument.half_spread_bps + req.instrument.slippage_bps) / 10_000.0;
                    let exec_px = tick.trade_price * (1.0 - pos_qty.signum() * slip);
                    let bfee = notional * req.instrument.bankruptcy_fee_rate;
                    cash += pos_qty * cs * (exec_px - tick.mark_price) - bfee;
                    tot_bfee += bfee;
                    liquidations.push(LiquidationEvent {
                        timestamp_us: tick.timestamp_us,
                        closed_qty: pos_qty,
                        mark_price: tick.mark_price,
                        maintenance_margin: mm,
                        effective_margin_equity: post_margin_eq,
                        bankruptcy_fee: bfee,
                    });
                    net_traded -= pos_qty;
                    pos_qty = 0.0;
                }
            }
            prev_mark = tick.mark_price;

            // Primitive 7: Unit NAV, return, drawdown, and -25% / -35% watermarks.
            let col_bal = collateral.as_ref().map_or(0.0, |c| c.balance);
            let eff_col = collateral
                .as_ref()
                .map_or(0.0, |c| c.effective_margin_value());
            let total_equity = cash + col_bal;
            let unit_nav = total_equity / shares;
            let unit_return = if prev_nav > 0.0 {
                unit_nav / prev_nav - 1.0
            } else {
                0.0
            };
            prev_nav = unit_nav;
            peak_nav = peak_nav.max(unit_nav);
            let drawdown = if peak_nav > 0.0 {
                (unit_nav - peak_nav) / peak_nav
            } else {
                0.0
            };
            max_dd = max_dd.min(drawdown);

            unit_nav_series.push(unit_nav);
            returns.push(unit_return);
            steps.push(StepSnapshot {
                timestamp_us: tick.timestamp_us,
                position_qty: pos_qty,
                net_traded_qty: net_traded,
                cash,
                collateral_balance: col_bal,
                total_equity,
                effective_margin_equity: cash + eff_col,
                shares,
                unit_nav,
                unit_return,
                funding_cashflow: funding_cf,
                fee_paid,
                yield_accrued,
                drawdown,
            });
        }

        let sharpe = compute_sharpe(&returns, req.config.periods_per_year);
        let final_equity = steps.last().map_or(init_equity, |s| s.total_equity);
        let final_unit_nav = unit_nav_series.last().copied().unwrap_or(1.0);

        Ok(BacktestReport {
            workspace_id: req.config.workspace_id,
            family_id: req.config.family_id.clone(),
            candidate_id: req.config.candidate_id.clone(),
            receipt_sha256,
            ledger_entry_sha256,
            steps,
            unit_nav_series,
            returns,
            final_equity,
            final_unit_nav,
            sharpe,
            max_drawdown: max_dd,
            breached_25pct_dd: max_dd <= -0.25,
            breached_35pct_dd: max_dd <= -0.35,
            total_fees_paid: tot_fees,
            total_funding_pnl: tot_funding,
            total_yield_accrued: tot_yield,
            total_bankruptcy_fees: tot_bfee,
            liquidations,
            protective_stops_triggered: stops_hit,
        })
    }
}
