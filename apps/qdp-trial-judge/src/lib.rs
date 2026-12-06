//! Statistical overfitting trial judge over the authoritative `access_trial_ledger`:
//! eigenvalue effective trial count (`N_eff`), `PSR`/`DSR`, online `LORD++` alpha-wealth,
//! exact `BigRational` Gram-Schmidt orthogonal gate, `forward_watchdog` telescoping attribution,
//! and zero-leakage signed `ProofBundle` verified offline by `qdp-verify`.

pub mod judge;
pub mod orthogonal;
pub mod stats;
pub mod watchdog;
pub use judge::{
    CandidateEvaluationInput, JudgeConfig, JudgeOutcome, LORD_CONTROLLER_FAMILY_ID, ProofBundle,
    ReceiptAttestation, TrialJudge, TrialVerdict, TrustAnchors, verify_proof_bundle,
    verify_proof_bundle_json,
};
pub use orthogonal::{OrthogonalGateConfig, OrthogonalGateResult, evaluate_orthogonal_gate};
pub use stats::{
    DsrMetrics, LordDecision, LordPlusPlus, LordSummary, compute_effective_trials, compute_psr_dsr,
    compute_psr_dsr_with_penalty, symmetric_jacobi_eigenvalues,
};
use thiserror::Error;
pub use watchdog::{
    CONSERVATION_EPS, EValueDriftMonitor, TelescopeAttribution, TelescopeSnapshot,
    evaluate_telescope, verify_telescope_gates,
};
#[derive(Debug, Error)]
pub enum JudgeError {
    #[error("invalid judge input: {0}")]
    InvalidInput(String),
    #[error("receipt rejected: {0}")]
    ReceiptRejected(String),
    #[error("trial ledger error: {0}")]
    Ledger(#[from] qdp_access::AccessError),
    #[error("forward watchdog violation: {0}")]
    WatchdogViolation(String),
    #[error("proof bundle verification failed: {0}")]
    BundleVerification(String),
    #[error("serde error: {0}")]
    Serde(#[from] serde_json::Error),
}
pub fn validate_finite_series(series: &[f64], label: &str) -> Result<(), JudgeError> {
    if series.is_empty() || !series.iter().all(|v| v.is_finite()) {
        return Err(JudgeError::InvalidInput(format!("invalid `{label}`")));
    }
    Ok(())
}
