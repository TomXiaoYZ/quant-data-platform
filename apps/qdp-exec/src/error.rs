//! Strongly-typed fail-closed errors for `qdp-exec`.

use thiserror::Error;

/// Failure returned by a [`crate::venue::VenueAdapter`] implementation.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum VenueError {
    /// Network or venue timeout where remote execution outcome is unknown.
    #[error("venue request timed out: {0}")]
    Timeout(String),
    /// Deterministic order rejection by the venue (safe to mark terminal).
    #[error("venue rejected request: {0}")]
    Rejected(String),
    /// Other transport or protocol failure.
    #[error("venue transport error: {0}")]
    Transport(String),
}

/// Top-level fail-closed error type for the zero-trust live execution kernel.
#[derive(Debug, Error)]
pub enum ExecError {
    #[error("invalid input: {0}")]
    InvalidInput(String),

    #[error("cryptographic signature invalid: {0}")]
    SignatureInvalid(String),

    #[error("gate 2 dual lock denied activation: {0}")]
    Gate2Locked(String),

    #[error(
        "kill order replay detected: nonce {nonce} <= last_executed_nonce {last_executed_nonce}"
    )]
    ReplayDetected {
        nonce: u64,
        last_executed_nonce: u64,
    },

    #[error("kill order expired: now {now_secs} > expires_at {expires_at_secs}")]
    KillOrderExpired { now_secs: i64, expires_at_secs: i64 },

    #[error("kill order TTL {ttl_secs}s exceeds max allowed {max_ttl_secs}s")]
    KillOrderTtlExceeded { ttl_secs: i64, max_ttl_secs: i64 },

    #[error("webauthn verification failed: {0}")]
    WebAuthnInvalid(String),

    #[error("rebalance window closed: elapsed {elapsed_secs}s exceeds max {max_window_secs}s")]
    RebalanceWindowClosed {
        elapsed_secs: i64,
        max_window_secs: i64,
    },

    #[error("trading halted: {reason}")]
    TradingHalted { reason: String },

    #[error("position unprotected for {symbol}: {reason}")]
    UnprotectedPosition { symbol: String, reason: String },

    #[error("venue error: {0}")]
    Venue(#[from] VenueError),

    #[error("intent WAL error: {0}")]
    Wal(String),

    #[error("mailbox error: {0}")]
    Mailbox(String),

    #[error("io error: {0}")]
    Io(#[from] std::io::Error),

    #[error("json error: {0}")]
    Json(#[from] serde_json::Error),

    #[error("strategy contract error: {0}")]
    Strategy(#[from] qdp_strategy::StrategyError),
}
