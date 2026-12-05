//! Deterministic cross-asset event-driven backtester with mandatory `ReadReceiptV2` guard
//! and 7 exact accounting primitives.

pub mod engine;
pub mod model;

pub use engine::{BacktestEngine, tiered_maintenance_margin, verify_receipt_guard};
pub use model::{
    AssetMode, BacktestConfig, BacktestReport, BacktestRequest, CashFlowEvent, InstrumentSpec,
    LiquidationEvent, MarginTier, MarketTick, ProtectiveStop, ReceiptEnvelope, SleeveTarget,
    StepSnapshot, YieldCollateral,
};

use thiserror::Error;

/// Typed errors for the deterministic backtest kernel.
#[derive(Debug, Error)]
pub enum BacktestError {
    /// Receipt verification, holdout exposure, or time-window boundary failure.
    #[error("receipt guard rejected backtest: {0}")]
    ReceiptGuard(String),
    /// Invalid configuration or non-finite numeric input.
    #[error("invalid backtest input: {0}")]
    InvalidInput(String),
    /// Shared SQL hash-chain ledger error.
    #[error("trial ledger error: {0}")]
    Ledger(#[from] qdp_access::AccessError),
    /// JSON serialization error.
    #[error("serialization error: {0}")]
    Serde(#[from] serde_json::Error),
}
