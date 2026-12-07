//! Generic exchange-agnostic [`VenueAdapter`] trait and microstructure specifications.

use std::collections::BTreeMap;

use async_trait::async_trait;
use qdp_core::InstrumentId;
use serde::{Deserialize, Serialize};

use crate::error::VenueError;

/// Order direction.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum OrderSide {
    Buy,
    Sell,
}

/// Execution order type.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum OrderType {
    Market,
    LimitPostOnly,
    ProtectiveLimit,
}

/// Lifecycle state of an order reported by a venue.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum OrderStatus {
    Accepted,
    Filled,
    Cancelled,
    Rejected,
}

/// Deterministic order submission request carrying an idempotent `client_order_id`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct OrderRequest {
    pub client_order_id: String,
    pub symbol: String,
    pub side: OrderSide,
    pub quantity: f64,
    pub order_type: OrderType,
    pub reduce_only: bool,
    pub limit_price: Option<f64>,
}

/// Order acknowledgement returned by a venue.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct OrderAck {
    pub client_order_id: String,
    pub venue_order_id: String,
    pub symbol: String,
    pub side: OrderSide,
    pub filled_qty: f64,
    pub avg_fill_price: f64,
    pub status: OrderStatus,
}

/// Trigger price source for server-side protective stop-loss orders.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum StopTriggerType {
    MarkPrice,
    LastPrice,
    IndexPrice,
}

/// Request to place a server-side `MarkPrice` protective stop-loss order.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct StopLossOrderRequest {
    pub client_order_id: String,
    pub symbol: String,
    pub side: OrderSide,
    pub quantity: f64,
    pub trigger_price: f64,
    pub trigger_type: StopTriggerType,
    pub reduce_only: bool,
}

/// Active protective stop-loss order returned on placement or readback.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct StopLossOrderAck {
    pub client_order_id: String,
    pub venue_order_id: String,
    pub symbol: String,
    pub side: OrderSide,
    pub quantity: f64,
    pub trigger_price: f64,
    pub trigger_type: StopTriggerType,
    pub reduce_only: bool,
}

/// Signed venue position snapshot (`quantity > 0` long, `< 0` short).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct VenuePosition {
    pub symbol: String,
    pub quantity: f64,
    pub mark_price: f64,
}

/// Point-in-time account state fetched from the venue.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AccountSnapshot {
    pub total_equity: f64,
    pub available_margin: f64,
    pub yield_bearing_balance: f64,
    pub positions: BTreeMap<String, VenuePosition>,
}

/// Direction for idle margin yield conversion.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum IdleMarginDirection {
    ConvertToYield,
    RedeemToCash,
}

/// Request to convert idle margin into or out of compliant yield-bearing collateral.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct IdleMarginConversion {
    pub direction: IdleMarginDirection,
    pub amount: f64,
}

/// Venue acknowledgement for an idle margin conversion.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct IdleMarginReceipt {
    pub direction: IdleMarginDirection,
    pub converted_amount: f64,
}

/// Mapping from a research [`InstrumentId`] to a venue execution symbol and microstructure rules.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct InstrumentMapping {
    pub instrument_id: InstrumentId,
    pub venue_symbol: String,
    /// Conversion multiplier from research units to venue contract units (default `1.0`).
    pub price_ratio: f64,
    pub contract_size: f64,
    pub lot_size: f64,
    pub min_notional: f64,
    pub max_spread_bps: f64,
}

/// Exchange-agnostic execution adapter trait.
#[async_trait]
pub trait VenueAdapter: Send + Sync {
    fn venue_name(&self) -> &str;

    async fn fetch_account_snapshot(&self) -> Result<AccountSnapshot, VenueError>;

    async fn submit_order(&self, req: &OrderRequest) -> Result<OrderAck, VenueError>;

    async fn query_order_by_client_id(
        &self,
        client_order_id: &str,
    ) -> Result<Option<OrderAck>, VenueError>;

    async fn place_stop_loss(
        &self,
        req: &StopLossOrderRequest,
    ) -> Result<StopLossOrderAck, VenueError>;

    async fn fetch_open_stop_losses(
        &self,
        symbol: &str,
    ) -> Result<Vec<StopLossOrderAck>, VenueError>;

    /// Selectively cancels a single superseded protective stop-loss order by `venue_order_id`
    /// without disturbing the newly verified stop or resting maker orders.
    async fn cancel_stop_loss(
        &self,
        _symbol: &str,
        _venue_order_id: &str,
    ) -> Result<(), VenueError> {
        Ok(())
    }

    async fn cancel_all_open_orders(&self, symbol: Option<&str>) -> Result<usize, VenueError>;

    async fn convert_idle_margin(
        &self,
        req: &IdleMarginConversion,
    ) -> Result<IdleMarginReceipt, VenueError>;
}
