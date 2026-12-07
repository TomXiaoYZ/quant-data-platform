//! Deterministic cross-asset event-driven backtester with mandatory `ReadReceiptV2` guard
//! and 7 exact accounting primitives.

pub mod engine;
pub mod model;
pub mod strategy_runner;
pub use engine::{
    AccountingStepper, BacktestEngine, Clock, FixedClock, MeteredAccountingAuth, SystemClock,
    tiered_maintenance_margin, validate_instrument_and_cash, verify_receipt_guard,
};
pub use model::{
    AssetMode, BacktestConfig, BacktestReport, BacktestRequest, CashFlowEvent, InstrumentSpec,
    LiquidationEvent, MarginTier, MarketTick, ProtectiveStop, ReceiptEnvelope, SleeveTarget,
    StepSnapshot, YieldCollateral,
};
pub use strategy_runner::{
    CausalFrameScheduler, FrozenBacktestBaseline, StrategyBacktestOutput, StrategyBacktestRequest,
    StrategyBarFrame, StrategyInputReceipts, build_frame_ctx, closed_bar_to_attested,
    frame_bar_matches_tick, frame_decision_time, target_portfolio_to_bt_inputs,
    timed_indicator_to_attested, verify_strategy_input_receipts,
};
use thiserror::Error;
#[derive(Debug, Error)]
pub enum BacktestError {
    #[error("receipt guard rejected backtest: {0}")]
    ReceiptGuard(String),
    #[error("invalid backtest input: {0}")]
    InvalidInput(String),
    #[error("idempotency conflict: trial_id `{0}` already bound to a different request")]
    IdempotencyConflict(String),
    #[error("strategy contract error: {0}")]
    Strategy(#[from] qdp_strategy::StrategyError),
    #[error("trial ledger error: {0}")]
    Ledger(#[from] qdp_access::AccessError),
    #[error("serialization error: {0}")]
    Serde(#[from] serde_json::Error),
}
