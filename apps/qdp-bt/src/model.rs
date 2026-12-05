//! Domain types for the cross-asset deterministic backtest engine.

use qdp_access::ReadReceiptV2;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use uuid::Uuid;

use crate::BacktestError;

/// Instrument settlement mode (Primitive 1).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AssetMode {
    Spot,
    LinearPerp,
}

/// Progressive maintenance margin tier (Primitive 4).
///
/// Tiers are sorted ascending by `max_notional`; the final tier may use `f64::INFINITY`
/// (or a large upper bound) to cover notional above all lower brackets.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct MarginTier {
    pub max_notional: f64,
    pub mmr: f64,
}

impl MarginTier {
    /// Parse `margin_tiers_json` array of `{ "max_notional": ..., "mmr": ... }`.
    pub fn parse_json(value: &Value) -> Result<Vec<Self>, BacktestError> {
        let arr = value.as_array().ok_or_else(|| {
            BacktestError::InvalidInput("margin_tiers_json must be an array".into())
        })?;
        let mut tiers = Vec::with_capacity(arr.len());
        for item in arr {
            let max_notional = match item.get("max_notional") {
                Some(Value::Null) => f64::INFINITY,
                Some(v) => v.as_f64().ok_or_else(|| {
                    BacktestError::InvalidInput("margin tier max_notional must be numeric".into())
                })?,
                None => {
                    return Err(BacktestError::InvalidInput(
                        "margin tier missing max_notional".into(),
                    ));
                }
            };
            let mmr = item.get("mmr").and_then(Value::as_f64).ok_or_else(|| {
                BacktestError::InvalidInput("margin tier missing numeric mmr".into())
            })?;
            tiers.push(Self { max_notional, mmr });
        }
        Ok(tiers)
    }
}

/// Instrument contract, fee, funding, and margin specification.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct InstrumentSpec {
    pub symbol: String,
    pub mode: AssetMode,
    pub contract_size: f64,
    /// Discrete funding interval in hours (`0` for spot; `1`, `2`, `4`, or `8` for linear perp).
    pub funding_interval_h: u8,
    pub margin_tiers: Vec<MarginTier>,
    pub bankruptcy_fee_rate: f64,
    pub maker_fee_rate: f64,
    pub taker_fee_rate: f64,
    pub half_spread_bps: f64,
    pub slippage_bps: f64,
}

/// Yield-bearing collateral with daily accrual and venue haircut (Primitive 5).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct YieldCollateral {
    pub asset: String,
    pub balance: f64,
    pub annual_yield_rate: f64,
    /// Collateral haircut in `[0.0, 1.0)`. Margin contribution is `balance * (1.0 - haircut)`.
    pub haircut: f64,
}

impl YieldCollateral {
    /// Effective collateral value counted toward margin after venue haircut.
    pub fn effective_margin_value(&self) -> f64 {
        self.balance * (1.0 - self.haircut)
    }
}

/// Dual-track market bar/tick separating execution (`trade_*`) from liquidation/funding (`mark_*`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct MarketTick {
    pub timestamp_us: i64,
    pub trade_price: f64,
    pub trade_high: f64,
    pub trade_low: f64,
    pub mark_price: f64,
    pub mark_high: f64,
    pub mark_low: f64,
    pub funding_rate: f64,
}

/// Server-side protective stop strictly bound to `MarkPrice` high/low rails (Primitive 3).
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct ProtectiveStop {
    pub trigger_mark_price: f64,
    /// `true` for long stop triggered when `mark_low <= trigger_mark_price`;
    /// `false` for short stop triggered when `mark_high >= trigger_mark_price`.
    pub is_long_stop_below: bool,
}

/// One sub-strategy sleeve's signed target position at a step (Primitive 6).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SleeveTarget {
    pub sleeve_id: String,
    pub target_qty: f64,
    pub is_maker: bool,
}

/// External deposit (`amount > 0`) or withdrawal (`amount < 0`) event (Primitive 7).
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct CashFlowEvent {
    pub timestamp_us: i64,
    pub amount: f64,
}

/// Signed access receipt envelope checked at `BacktestEngine::run` boundary.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReceiptEnvelope {
    pub receipt: ReadReceiptV2,
    /// Exposed holdout row count reported by the data scan; must be `0` outside ceremony mode.
    pub holdout_rows_exposed: u64,
    /// Explicit holdout unlock ceremony flag; default `false`.
    pub allow_holdout_ceremony: bool,
    /// Optional receipt expiration timestamp in microseconds.
    pub expires_at_us: Option<i64>,
    /// Evaluation timestamp in microseconds used for expiration check.
    pub now_us: i64,
}

/// Account-level configuration for a deterministic backtest run.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct BacktestConfig {
    pub workspace_id: Uuid,
    pub family_id: String,
    pub candidate_id: String,
    pub initial_cash: f64,
    pub collateral: Option<YieldCollateral>,
    pub periods_per_year: f64,
}

/// Complete input to a single deterministic backtest run.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct BacktestRequest {
    pub config: BacktestConfig,
    pub instrument: InstrumentSpec,
    pub receipt: ReceiptEnvelope,
    pub ticks: Vec<MarketTick>,
    /// Per-tick multi-sleeve signed target positions (length must equal `ticks.len()`).
    pub sleeve_targets: Vec<Vec<SleeveTarget>>,
    /// Optional per-tick protective stop bound to `MarkPrice` rails.
    pub protective_stops: Vec<Option<ProtectiveStop>>,
    /// External deposits/withdrawals matched by exact `timestamp_us`.
    pub cash_flows: Vec<CashFlowEvent>,
}

/// Record of a forced liquidation event (Primitive 4).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct LiquidationEvent {
    pub timestamp_us: i64,
    pub closed_qty: f64,
    pub mark_price: f64,
    pub maintenance_margin: f64,
    pub effective_margin_equity: f64,
    pub bankruptcy_fee: f64,
}

/// Step-by-step accounting state snapshot for exact auditability.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct StepSnapshot {
    pub timestamp_us: i64,
    pub position_qty: f64,
    pub net_traded_qty: f64,
    pub cash: f64,
    pub collateral_balance: f64,
    pub total_equity: f64,
    pub effective_margin_equity: f64,
    pub shares: f64,
    pub unit_nav: f64,
    pub unit_return: f64,
    pub funding_cashflow: f64,
    pub fee_paid: f64,
    pub yield_accrued: f64,
    pub drawdown: f64,
}

/// Deterministic backtest report with `Unit NAV`-based metrics and ledger provenance.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct BacktestReport {
    pub workspace_id: Uuid,
    pub family_id: String,
    pub candidate_id: String,
    pub receipt_sha256: String,
    pub ledger_entry_sha256: Option<String>,
    pub steps: Vec<StepSnapshot>,
    pub unit_nav_series: Vec<f64>,
    pub returns: Vec<f64>,
    pub final_equity: f64,
    pub final_unit_nav: f64,
    pub sharpe: f64,
    pub max_drawdown: f64,
    pub breached_25pct_dd: bool,
    pub breached_35pct_dd: bool,
    pub total_fees_paid: f64,
    pub total_funding_pnl: f64,
    pub total_yield_accrued: f64,
    pub total_bankruptcy_fees: f64,
    pub liquidations: Vec<LiquidationEvent>,
    pub protective_stops_triggered: usize,
}
