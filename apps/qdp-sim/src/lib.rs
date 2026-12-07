//! Parallel forward paper-trading arena (`Paper-Sim`), append-only dual-DB hash-chain
//! `ShadowForwardLedger`, sandbox venue executor (`Paper-Venue`), and hard `Gate 1` evaluator.

pub mod gate1;
pub mod ledger;
pub mod paper_sim;
pub mod paper_venue;

use qdp_catalog::MigrationSet;

pub use gate1::{
    AuditRunMeta, GATE1_MIN_ACTIVE_REBALANCES, GATE1_MIN_ELAPSED_DAYS, Gate1DiagnosticConfig,
    Gate1DiagnosticEvaluator, Gate1DiagnosticReport, Gate1Evaluator, Gate1FailureReason,
    Gate1Input, Gate1PromotionCertificate, Gate1Verdict, RemoteAdapterSessionProof,
    SignedSandboxObservation, SimulatedGate1Pass, TrustedSandboxObserver, issue_remote_medium_seal,
    record_sandbox_observation, register_trusted_sandbox_observer,
    resolve_trusted_sandbox_observer,
};
pub use ledger::{
    PaperVenueAuditRecord, ShadowForwardLedger, ShadowLedgerEntry, ShadowLedgerWrite,
    verify_shadow_chain,
};
pub use paper_sim::{
    CandidateSimReport, CandidateSummary, DriftAttribution, DriftBreakdown, DriftReturnSources,
    GuardedBboBatch, IntradayQuote, PaperSimConfig, PaperSimEngine, SignalDriftSummary,
    SimAttemptCommitment, UnitNavPoint, canonical_bbo_digest, compare_target_signals,
};
pub use paper_venue::{
    ClockSource, DEFAULT_MAX_OBSERVATION_GAP_US, ExecutionMedium, ExecutionMode,
    InMemorySandboxVenue, MarkStopOrder, MarkStopRequest, OFFICIAL_SANDBOX_HOSTS,
    OrderPlanDisposition, PaginatedPage, PaperVenueConfig, PaperVenueRunArtifact, PaperVenueRunner,
    QuantizedOrderPlan, ReconciliationDiff, RemoteMediumSeal, SandboxEndpoint, SandboxFaults,
    SandboxVenueAdapter, VenueFill, VenueOrderAck, VenueOrderRequest, VenuePosition, VenueResource,
    VenueRules, fetch_all_pages, net_and_quantize_order, qty_to_exact_lots, round_down_lot_size,
};

pub static QUANT_APPS_MIGRATIONS: MigrationSet = MigrationSet {
    ledger: "_qdp_quant_apps_migrations",
    postgres: sqlx::migrate!("../../migrations/quant_apps/postgres"),
    sqlite: sqlx::migrate!("../../migrations/quant_apps/sqlite"),
};

#[derive(Debug, thiserror::Error)]
pub enum SimError {
    #[error("invalid simulation input: {0}")]
    InvalidInput(String),
    #[error("receipt guard rejected paper-sim evaluation: {0}")]
    ReceiptGuard(String),
    #[error("idempotency conflict: {0}")]
    IdempotencyConflict(String),
    #[error("non-sandbox or live trading endpoint rejected: {0}")]
    LiveEndpointRejected(String),
    #[error("shadow forward ledger integrity error: {0}")]
    LedgerIntegrity(String),
    #[error("venue pagination error: {0}")]
    PaginationError(String),
    #[error("sandbox venue transport error: {0}")]
    VenueTransport(String),
    #[error("strategy error: {0}")]
    Strategy(#[from] qdp_strategy::StrategyError),
    #[error("backtest accounting error: {0}")]
    Backtest(#[from] qdp_bt::BacktestError),
    #[error("drift watchdog error: {0}")]
    Watchdog(#[from] qdp_trial_judge::JudgeError),
    #[error("access crypto error: {0}")]
    Access(#[from] qdp_access::AccessError),
    #[error("catalog error: {0}")]
    Catalog(#[from] qdp_catalog::CatalogError),
    #[error("database error: {0}")]
    Database(#[from] sqlx::Error),
    #[error("serialization error: {0}")]
    Serde(#[from] serde_json::Error),
}

pub(crate) fn norm_finite(v: f64, label: &str) -> Result<f64, SimError> {
    if !v.is_finite() {
        return Err(SimError::InvalidInput(format!("non-finite {label}")));
    }
    Ok(if v == 0.0 { 0.0 } else { v })
}
