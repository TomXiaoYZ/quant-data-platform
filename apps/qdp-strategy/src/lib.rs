//! Four-state isomorphic strategy contract (`Strategy::on_bar`), construction-time causal
//! truncation (`GuardedDecisionCtx`), deterministic multi-sleeve `TargetPortfolio`, checkpoint
//! equivalence verifier, and clean-room public reference strategy.

pub mod ctx;
pub mod equivalence;
pub mod portfolio;

pub use ctx::{
    DecisionCtx, DegradedSignal, GuardedDecisionCtx, PortfolioSnapshot, TimedIndicatorOutput,
};
pub use equivalence::{
    DualMaFundingConfig, DualMaFundingState, DualMaFundingStrategy, MIN_STRATEGY_EQUIVALENCE_BARS,
    StrategyEquivalenceError, assert_strategy_checkpoint_equivalence,
    check_strategy_checkpoint_equivalence, random_split_pairs,
};
pub use portfolio::{
    DynStrategy, DynStrategyState, ExecutionPreference, InstrumentTarget, SleeveTargetSpec,
    StopLossHint, Strategy, StrategySpec, TargetPortfolio, TargetUnits, decode_strategy_checkpoint,
    encode_strategy_checkpoint, erase_strategy, strategy_checkpoint_spec_hash,
};

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum StrategyError {
    #[error("non-finite floating-point value for `{field}`")]
    NonFiniteValue { field: &'static str },
    #[error("invalid strategy parameter `{param}`: {reason}")]
    InvalidParameter { param: &'static str, reason: String },
    #[error("portfolio snapshot timestamp {as_of} exceeds decision_time {decision_time}")]
    FuturePortfolioSnapshot { as_of: i64, decision_time: i64 },
    #[error("corrupt strategy checkpoint: {0}")]
    CorruptCheckpoint(String),
    #[error("checkpoint spec hash {found} does not match strategy spec hash {expected}")]
    SpecMismatch { expected: String, found: String },
    #[error("state belongs to a different strategy than {expected}")]
    StateMismatch { expected: String },
    #[error("checkpoint encoding failed: {0}")]
    Encode(String),
}

pub(crate) fn canonical_finite_f64(v: f64, field: &'static str) -> Result<f64, StrategyError> {
    if !v.is_finite() {
        return Err(StrategyError::NonFiniteValue { field });
    }
    Ok(if v == 0.0 { 0.0 } else { v })
}

pub(crate) fn write_len_str(out: &mut Vec<u8>, s: &str) {
    out.extend_from_slice(&(s.len() as u64).to_be_bytes());
    out.extend_from_slice(s.as_bytes());
}
