//! Hard, non-relaxable `Gate 1` promotion evaluator bound to a ledger-committed
//! [`FrozenBacktestBaseline`] and sealed [`PaperVenueRunArtifact`], plus a strictly separate
//! non-promotion diagnostic evaluator.

use chrono::Utc;
use qdp_access::{canonical_json_string, sha256_hex};
use qdp_bt::FrozenBacktestBaseline;
use qdp_core::TimestampUs;
use serde::{Deserialize, Serialize};
use serde_json::json;
use uuid::Uuid;

use crate::{
    ExecutionMode, PaperVenueAuditRecord, PaperVenueRunArtifact, ShadowForwardLedger, SimError,
    compare_target_signals, norm_finite,
};

pub const GATE1_MIN_ELAPSED_DAYS: f64 = 14.0;
pub const GATE1_MIN_ACTIVE_REBALANCES: usize = 20;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Gate1Input {
    pub execution_mode: ExecutionMode,
    pub elapsed_days: f64,
    pub observation_count: usize,
    pub max_observation_gap_us: i64,
    pub max_allowed_gap_us: i64,
    pub active_rebalance_count: usize,
    pub protective_stop_fills: usize,
    pub liquidation_fills: usize,
    pub l1_bars_compared: usize,
    pub max_abs_l1_drift: f64,
    pub l1_digest_mismatches: usize,
    pub stop_orders_expected: usize,
    pub stop_orders_confirmed: usize,
    pub reconciliation_discrepancies: usize,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "reason", rename_all = "snake_case")]
pub enum Gate1FailureReason {
    ReplayOnlyNotLiveBurnIn,
    BaselineMismatch {
        detail: String,
    },
    InsufficientDuration {
        elapsed_days: f64,
        required_days: f64,
    },
    ObservationGapExceeded {
        max_gap_us: i64,
        max_allowed_gap_us: i64,
    },
    InsufficientRebalances {
        count: usize,
        required: usize,
    },
    MissingL1SignalComparison,
    NonZeroL1SignalDrift {
        max_abs_l1_drift: f64,
        digest_mismatches: usize,
    },
    MissingProtectiveStops {
        rebalance_count: usize,
    },
    IncompleteStopReadback {
        confirmed: usize,
        expected: usize,
        rate: f64,
        required_rate: f64,
    },
    UnreconciledDiscrepancies {
        count: usize,
        max_allowed: usize,
    },
}

/// Sealed official `Gate 1` promotion certificate minted exclusively by
/// [`Gate1Evaluator::evaluate_gate1_promotion`] when all hard invariants hold.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Gate1PromotionCertificate {
    workspace_id: Uuid,
    candidate_id: String,
    strategy_spec_hash: String,
    baseline_sha256: String,
    artifact_sha256: String,
    certificate_sha256: String,
}

macro_rules! cert_get {
    ($s:ident; $($n:ident : $t:ty => $e:expr),* $(,)?) => { $( pub fn $n(&$s) -> $t { $e } )* };
}

impl Gate1PromotionCertificate {
    cert_get!(self;
        workspace_id: Uuid => self.workspace_id,
        candidate_id: &str => &self.candidate_id,
        strategy_spec_hash: &str => &self.strategy_spec_hash,
        baseline_sha256: &str => &self.baseline_sha256,
        artifact_sha256: &str => &self.artifact_sha256,
        certificate_sha256: &str => &self.certificate_sha256,
    );
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Gate1Verdict {
    pub passed: bool,
    pub stop_readback_rate: f64,
    pub failure_reasons: Vec<Gate1FailureReason>,
    pub promotion_certificate: Option<Gate1PromotionCertificate>,
    #[serde(flatten)]
    pub input: Gate1Input,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AuditRunMeta {
    pub run_id: String,
    pub workspace_id: Uuid,
    pub candidate_id: String,
    pub strategy_spec_hash: String,
    pub venue_name: String,
    pub sandbox_endpoint: String,
    pub started_at: TimestampUs,
    pub ended_at: TimestampUs,
}

/// Hard, non-configurable official `Gate 1` promotion evaluator.
#[derive(Debug, Clone, Copy, Default)]
pub struct Gate1Evaluator;

impl Gate1Evaluator {
    pub fn strict() -> Self {
        Self
    }

    pub fn evaluate_gate1_promotion(
        &self,
        baseline: &FrozenBacktestBaseline,
        artifact: &PaperVenueRunArtifact,
    ) -> Result<Gate1Verdict, SimError> {
        use Gate1FailureReason as F;
        let (mut fails, mut inp) = (Vec::new(), artifact.gate1_input().clone());
        if artifact.execution_mode() != ExecutionMode::LiveSandboxBurnIn
            || !artifact.adapter_is_live_sandbox()
        {
            fails.push(F::ReplayOnlyNotLiveBurnIn);
        }
        if baseline.strategy_spec_hash() != artifact.strategy_spec_hash()
            || baseline.instrument_id() != artifact.instrument_id()
            || artifact.baseline_sha256() != Some(baseline.baseline_sha256())
        {
            fails.push(F::BaselineMismatch {
                detail: "artifact strategy/instrument/baseline_sha256 mismatch".into(),
            });
        }
        let days = norm_finite(inp.elapsed_days, "elapsed_days")?;
        if days < GATE1_MIN_ELAPSED_DAYS {
            fails.push(F::InsufficientDuration {
                elapsed_days: days,
                required_days: GATE1_MIN_ELAPSED_DAYS,
            });
        }
        if inp.observation_count < 2 || inp.max_observation_gap_us > inp.max_allowed_gap_us {
            fails.push(F::ObservationGapExceeded {
                max_gap_us: inp.max_observation_gap_us,
                max_allowed_gap_us: inp.max_allowed_gap_us,
            });
        }
        if inp.active_rebalance_count < GATE1_MIN_ACTIVE_REBALANCES {
            fails.push(F::InsufficientRebalances {
                count: inp.active_rebalance_count,
                required: GATE1_MIN_ACTIVE_REBALANCES,
            });
        }
        if baseline.targets().is_empty() || baseline.targets().len() != artifact.targets().len() {
            inp.l1_bars_compared = 0;
            fails.push(F::MissingL1SignalComparison);
        } else {
            let cmp = compare_target_signals(
                baseline.targets(),
                artifact.targets(),
                artifact.instrument_id(),
                artifact.decision_marks(),
                artifact.contract_size(),
                artifact.decision_equities(),
            )?;
            (
                inp.l1_bars_compared,
                inp.max_abs_l1_drift,
                inp.l1_digest_mismatches,
            ) = (
                cmp.bars_compared,
                cmp.max_abs_qty_diff,
                cmp.digest_mismatches,
            );
            if !cmp.l1_zero {
                fails.push(F::NonZeroL1SignalDrift {
                    max_abs_l1_drift: cmp.max_abs_qty_diff,
                    digest_mismatches: cmp.digest_mismatches,
                });
            }
        }
        let rate = match (inp.stop_orders_expected, inp.active_rebalance_count) {
            (0, r) if r > 0 => {
                fails.push(F::MissingProtectiveStops { rebalance_count: r });
                0.0
            }
            (0, _) => 1.0,
            (exp, _) => inp.stop_orders_confirmed as f64 / exp as f64,
        };
        if (inp.stop_orders_expected > 0 && inp.stop_orders_confirmed != inp.stop_orders_expected)
            || !artifact.stop_readback_failures().is_empty()
        {
            fails.push(F::IncompleteStopReadback {
                confirmed: inp.stop_orders_confirmed,
                expected: inp.stop_orders_expected,
                rate,
                required_rate: 1.0,
            });
        }
        let disc = inp
            .reconciliation_discrepancies
            .max(artifact.reconciliation_diffs().len());
        inp.reconciliation_discrepancies = disc;
        if disc > 0 {
            fails.push(F::UnreconciledDiscrepancies {
                count: disc,
                max_allowed: 0,
            });
        }
        let passed = fails.is_empty();
        let promotion_certificate = if passed {
            let pre = json!({
                "domain": "qdp.gate1_promotion_certificate.v1",
                "workspace_id": baseline.workspace_id(), "candidate_id": baseline.candidate_id(),
                "strategy_spec_hash": baseline.strategy_spec_hash(),
                "baseline_sha256": baseline.baseline_sha256(),
                "artifact_sha256": artifact.artifact_sha256(),
            });
            Some(Gate1PromotionCertificate {
                workspace_id: baseline.workspace_id(),
                candidate_id: baseline.candidate_id().to_owned(),
                strategy_spec_hash: baseline.strategy_spec_hash().to_owned(),
                baseline_sha256: baseline.baseline_sha256().to_owned(),
                artifact_sha256: artifact.artifact_sha256().to_owned(),
                certificate_sha256: sha256_hex(canonical_json_string(&pre)?.as_bytes()),
            })
        } else {
            None
        };
        Ok(Gate1Verdict {
            passed,
            stop_readback_rate: rate,
            failure_reasons: fails,
            promotion_certificate,
            input: inp,
        })
    }

    pub async fn evaluate_and_persist_promotion(
        &self,
        ledger: &ShadowForwardLedger,
        run_id: impl Into<String>,
        baseline: &FrozenBacktestBaseline,
        artifact: &PaperVenueRunArtifact,
        recorded_at: Option<TimestampUs>,
    ) -> Result<Gate1Verdict, SimError> {
        let verdict = self.evaluate_gate1_promotion(baseline, artifact)?;
        let rec = PaperVenueAuditRecord {
            meta: AuditRunMeta {
                run_id: run_id.into(),
                workspace_id: baseline.workspace_id(),
                candidate_id: baseline.candidate_id().to_owned(),
                strategy_spec_hash: artifact.strategy_spec_hash().to_owned(),
                venue_name: artifact.venue_name().to_owned(),
                sandbox_endpoint: artifact.sandbox_endpoint().to_owned(),
                started_at: artifact.started_at(),
                ended_at: artifact.ended_at(),
            },
            verdict: verdict.clone(),
            recorded_at: recorded_at.unwrap_or_else(|| TimestampUs::from_datetime_utc(Utc::now())),
        };
        ledger.record_audit_run(&rec).await?;
        Ok(verdict)
    }
}

/// Non-promotion diagnostic thresholds; cannot mint [`Gate1PromotionCertificate`] or [`Gate1Verdict`].
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Gate1DiagnosticConfig {
    pub min_elapsed_days: f64,
    pub min_active_rebalance_count: usize,
    pub check_zero_l1_drift: bool,
    pub target_stop_readback_rate: f64,
    pub max_reconciliation_discrepancies: usize,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Gate1DiagnosticReport {
    pub is_promotion_eligible: bool,
    pub diagnostic_passed: bool,
    pub stop_readback_rate: f64,
    pub notes: Vec<Gate1FailureReason>,
}

pub struct Gate1DiagnosticEvaluator(Gate1DiagnosticConfig);

impl Gate1DiagnosticEvaluator {
    pub fn new(cfg: Gate1DiagnosticConfig) -> Result<Self, SimError> {
        let r = norm_finite(cfg.target_stop_readback_rate, "rate")?;
        if norm_finite(cfg.min_elapsed_days, "days")? < 0.0 || !(0.0..=1.0).contains(&r) {
            return Err(SimError::InvalidInput("invalid diagnostic config".into()));
        }
        Ok(Self(cfg))
    }

    pub fn diagnose(&self, i: &Gate1Input) -> Result<Gate1DiagnosticReport, SimError> {
        use Gate1FailureReason as F;
        let (days, l1) = (
            norm_finite(i.elapsed_days, "elapsed_days")?,
            norm_finite(i.max_abs_l1_drift, "max_abs_l1_drift")?,
        );
        if days < 0.0 || l1 < 0.0 || i.stop_orders_confirmed > i.stop_orders_expected {
            return Err(SimError::InvalidInput("invalid Gate1Input".into()));
        }
        let (c, mut notes) = (&self.0, Vec::new());
        let mut push_if = |cond: bool, f: F| {
            if cond {
                notes.push(f);
            }
        };
        push_if(
            days < c.min_elapsed_days,
            F::InsufficientDuration {
                elapsed_days: days,
                required_days: c.min_elapsed_days,
            },
        );
        push_if(
            i.active_rebalance_count < c.min_active_rebalance_count,
            F::InsufficientRebalances {
                count: i.active_rebalance_count,
                required: c.min_active_rebalance_count,
            },
        );
        push_if(
            c.check_zero_l1_drift
                && (i.l1_bars_compared == 0 || l1 != 0.0 || i.l1_digest_mismatches > 0),
            if i.l1_bars_compared == 0 {
                F::MissingL1SignalComparison
            } else {
                F::NonZeroL1SignalDrift {
                    max_abs_l1_drift: l1,
                    digest_mismatches: i.l1_digest_mismatches,
                }
            },
        );
        let rate = if i.stop_orders_expected == 0 {
            1.0
        } else {
            i.stop_orders_confirmed as f64 / i.stop_orders_expected as f64
        };
        push_if(
            i.stop_orders_expected > 0 && rate < c.target_stop_readback_rate,
            F::IncompleteStopReadback {
                confirmed: i.stop_orders_confirmed,
                expected: i.stop_orders_expected,
                rate,
                required_rate: c.target_stop_readback_rate,
            },
        );
        push_if(
            i.reconciliation_discrepancies > c.max_reconciliation_discrepancies,
            F::UnreconciledDiscrepancies {
                count: i.reconciliation_discrepancies,
                max_allowed: c.max_reconciliation_discrepancies,
            },
        );
        Ok(Gate1DiagnosticReport {
            is_promotion_eligible: false,
            diagnostic_passed: notes.is_empty(),
            stop_readback_rate: rate,
            notes,
        })
    }
}
