//! Statistical overfitting trial judge over the authoritative `access_trial_ledger`:
//! eigenvalue effective trial count (`N_eff`), `PSR`/`DSR`, online `LORD++` alpha-wealth,
//! exact `BigRational` Gram-Schmidt orthogonal gate, `forward_watchdog` telescoping attribution,
//! and zero-leakage signed `ProofBundle` verified offline by `qdp-verify`.

pub mod judge;
pub mod orthogonal;
pub mod stats;
pub mod watchdog;

pub use judge::{
    CandidateEvaluationInput, JudgeConfig, JudgeOutcome, ProofBundle, ReceiptAttestation,
    TrialJudge, TrialVerdict, verify_proof_bundle, verify_proof_bundle_json,
};
pub use orthogonal::{OrthogonalGateConfig, OrthogonalGateResult, evaluate_orthogonal_gate};
pub use stats::{
    DsrMetrics, LordDecision, LordPlusPlus, LordSummary, compute_effective_trials, compute_psr_dsr,
    symmetric_jacobi_eigenvalues,
};
pub use watchdog::{
    CONSERVATION_EPS, EValueDriftMonitor, TelescopeAttribution, TelescopeSnapshot,
    evaluate_telescope, verify_telescope_gates,
};

use thiserror::Error;

/// Typed errors returned by `qdp-trial-judge` and `qdp-verify`.
#[derive(Debug, Error)]
pub enum JudgeError {
    /// Invalid or non-finite external numeric input or mismatched series lengths.
    #[error("invalid judge input: {0}")]
    InvalidInput(String),
    /// Invalid `ReadReceiptV2` signature, scope, or holdout violation.
    #[error("receipt rejected: {0}")]
    ReceiptRejected(String),
    /// Shared SQL hash-chain ledger error.
    #[error("trial ledger error: {0}")]
    Ledger(#[from] qdp_access::AccessError),
    /// Forward watchdog conservation or `L1 == 0` gate violation.
    #[error("forward watchdog violation: {0}")]
    WatchdogViolation(String),
    /// Offline `ProofBundle` verification failure.
    #[error("proof bundle verification failed: {0}")]
    BundleVerification(String),
    /// Serialization/deserialization error.
    #[error("serde error: {0}")]
    Serde(#[from] serde_json::Error),
}

/// Validate that a return series is non-empty and contains only finite floating-point numbers.
pub fn validate_finite_series(series: &[f64], label: &str) -> Result<(), JudgeError> {
    if series.is_empty() {
        return Err(JudgeError::InvalidInput(format!(
            "`{label}` must not be empty"
        )));
    }
    for (idx, &v) in series.iter().enumerate() {
        if !v.is_finite() {
            return Err(JudgeError::InvalidInput(format!(
                "non-finite value in `{label}` at index {idx}"
            )));
        }
    }
    Ok(())
}
