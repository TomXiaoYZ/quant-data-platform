//! Domain types for the cross-asset deterministic backtest engine.

use crate::BacktestError;
use qdp_access::{AttestedBar, ReadReceiptV2};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use uuid::Uuid;
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AssetMode {
    Spot,
    LinearPerp,
}
fn de_opt_inf<'de, D: serde::Deserializer<'de>>(d: D) -> Result<f64, D::Error> {
    Ok(Option::<f64>::deserialize(d)?.unwrap_or(f64::INFINITY))
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct MarginTier {
    #[serde(deserialize_with = "de_opt_inf")]
    pub max_notional: f64,
    pub mmr: f64,
}
impl MarginTier {
    pub fn parse_json(value: &Value) -> Result<Vec<Self>, BacktestError> {
        let bad = |m: &str| BacktestError::InvalidInput(m.into());
        let arr = value
            .as_array()
            .ok_or_else(|| bad("margin_tiers_json must be array"))?;
        arr.iter()
            .map(|it| {
                let max_notional = match it.get("max_notional") {
                    Some(Value::Null) => f64::INFINITY,
                    Some(v) => v
                        .as_f64()
                        .ok_or_else(|| bad("max_notional must be numeric"))?,
                    None => return Err(bad("missing max_notional")),
                };
                let mmr = it
                    .get("mmr")
                    .and_then(Value::as_f64)
                    .ok_or_else(|| bad("missing mmr"))?;
                Ok(Self { max_notional, mmr })
            })
            .collect()
    }
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct InstrumentSpec {
    pub symbol: String,
    pub mode: AssetMode,
    pub contract_size: f64,
    pub funding_interval_h: u8,
    pub margin_tiers: Vec<MarginTier>,
    pub bankruptcy_fee_rate: f64,
    pub maker_fee_rate: f64,
    pub taker_fee_rate: f64,
    pub half_spread_bps: f64,
    pub slippage_bps: f64,
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct YieldCollateral {
    pub asset: String,
    pub balance: f64,
    pub annual_yield_rate: f64,
    pub haircut: f64,
}
impl YieldCollateral {
    pub fn effective_margin_value(&self) -> f64 {
        self.balance * (1.0 - self.haircut)
    }
}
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
impl MarketTick {
    pub fn to_attested_bar(&self, symbol: &str) -> AttestedBar {
        AttestedBar {
            symbol: symbol.to_owned(),
            timestamp_us: self.timestamp_us,
            trade_price: self.trade_price,
            trade_high: self.trade_high,
            trade_low: self.trade_low,
            mark_price: self.mark_price,
            mark_high: self.mark_high,
            mark_low: self.mark_low,
            funding_rate: self.funding_rate,
        }
    }
    pub fn from_attested_bar(b: &AttestedBar) -> Self {
        Self {
            timestamp_us: b.timestamp_us,
            trade_price: b.trade_price,
            trade_high: b.trade_high,
            trade_low: b.trade_low,
            mark_price: b.mark_price,
            mark_high: b.mark_high,
            mark_low: b.mark_low,
            funding_rate: b.funding_rate,
        }
    }
}
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct ProtectiveStop {
    pub trigger_mark_price: f64,
    pub is_long_stop_below: bool,
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SleeveTarget {
    pub sleeve_id: String,
    pub target_qty: f64,
    pub is_maker: bool,
}
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct CashFlowEvent {
    pub timestamp_us: i64,
    pub amount: f64,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReceiptEnvelope {
    pub receipt: ReadReceiptV2,
    pub allow_holdout_ceremony: bool,
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct BacktestConfig {
    pub workspace_id: Uuid,
    pub family_id: String,
    pub candidate_id: String,
    #[serde(default)]
    pub trial_id: Option<String>,
    pub initial_cash: f64,
    pub collateral: Option<YieldCollateral>,
    pub periods_per_year: f64,
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct BacktestRequest {
    pub config: BacktestConfig,
    pub instrument: InstrumentSpec,
    pub receipt: ReceiptEnvelope,
    pub ticks: Vec<MarketTick>,
    pub sleeve_targets: Vec<Vec<SleeveTarget>>,
    pub protective_stops: Vec<Option<ProtectiveStop>>,
    pub cash_flows: Vec<CashFlowEvent>,
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct LiquidationEvent {
    pub timestamp_us: i64,
    pub closed_qty: f64,
    pub mark_price: f64,
    pub maintenance_margin: f64,
    pub effective_margin_equity: f64,
    pub bankruptcy_fee: f64,
}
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
    pub bankrupt: bool,
    pub bankruptcy_deficit: f64,
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct BacktestReport {
    pub workspace_id: Uuid,
    pub family_id: String,
    pub candidate_id: String,
    pub trial_id: String,
    pub receipt_sha256: String,
    pub attempt_ledger_entry_sha256: Option<String>,
    pub result_ledger_entry_sha256: Option<String>,
    pub ledger_entry_sha256: Option<String>,
    pub returns_sha256: String,
    pub steps: Vec<StepSnapshot>,
    pub unit_nav_series: Vec<f64>,
    pub returns: Vec<f64>,
    pub final_equity: f64,
    pub final_unit_nav: f64,
    pub bankrupt: bool,
    pub bankruptcy_deficit: f64,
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
