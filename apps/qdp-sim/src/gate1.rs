//! `Gate 1` hard promotion evaluator (`>= 14d`, `>= 20` rebalances, `L1 == 0`,
//! `100%` server-side `MarkPrice` stop readback, and `0` unreconciled pagination diffs).

use chrono::Utc;
use qdp_core::TimestampUs;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::{PaperVenueAuditRecord, ShadowForwardLedger, SimError, norm_finite};

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Gate1Criteria {
    pub min_elapsed_days: f64,
    pub min_rebalance_count: usize,
    pub require_zero_l1_drift: bool,
    pub required_stop_readback_rate: f64,
    pub max_reconciliation_discrepancies: usize,
}

impl Default for Gate1Criteria {
    fn default() -> Self {
        Self {
            min_elapsed_days: 14.0,
            min_rebalance_count: 20,
            require_zero_l1_drift: true,
            required_stop_readback_rate: 1.0,
            max_reconciliation_discrepancies: 0,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Gate1Input {
    pub elapsed_days: f64,
    pub rebalance_count: usize,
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
    InsufficientDuration {
        elapsed_days: f64,
        required_days: f64,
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

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Gate1Verdict {
    pub passed: bool,
    pub stop_readback_rate: f64,
    pub failure_reasons: Vec<Gate1FailureReason>,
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

#[derive(Debug, Clone, Default)]
pub struct Gate1Evaluator {
    criteria: Gate1Criteria,
}

impl Gate1Evaluator {
    pub fn new(criteria: Gate1Criteria) -> Result<Self, SimError> {
        let r = norm_finite(criteria.required_stop_readback_rate, "rate")?;
        if norm_finite(criteria.min_elapsed_days, "days")? < 0.0 || !(0.0..=1.0).contains(&r) {
            return Err(SimError::InvalidInput("invalid Gate1Criteria".into()));
        }
        Ok(Self { criteria })
    }

    pub fn evaluate(&self, i: &Gate1Input) -> Result<Gate1Verdict, SimError> {
        use Gate1FailureReason as F;
        let days = norm_finite(i.elapsed_days, "elapsed_days")?;
        let l1 = norm_finite(i.max_abs_l1_drift, "max_abs_l1_drift")?;
        if days < 0.0 || l1 < 0.0 || i.stop_orders_confirmed > i.stop_orders_expected {
            return Err(SimError::InvalidInput("invalid Gate1Input".into()));
        }
        let (c, mut fails) = (&self.criteria, Vec::new());
        if days < c.min_elapsed_days {
            fails.push(F::InsufficientDuration {
                elapsed_days: days,
                required_days: c.min_elapsed_days,
            });
        }
        if i.rebalance_count < c.min_rebalance_count {
            fails.push(F::InsufficientRebalances {
                count: i.rebalance_count,
                required: c.min_rebalance_count,
            });
        }
        if c.require_zero_l1_drift {
            if i.l1_bars_compared == 0 {
                fails.push(F::MissingL1SignalComparison);
            } else if l1 != 0.0 || i.l1_digest_mismatches > 0 {
                fails.push(F::NonZeroL1SignalDrift {
                    max_abs_l1_drift: l1,
                    digest_mismatches: i.l1_digest_mismatches,
                });
            }
        }
        let rate = match (i.stop_orders_expected, i.rebalance_count) {
            (0, r) if r > 0 => {
                fails.push(F::MissingProtectiveStops { rebalance_count: r });
                0.0
            }
            (0, _) => 1.0,
            (exp, _) => i.stop_orders_confirmed as f64 / exp as f64,
        };
        if i.stop_orders_expected > 0
            && (rate < c.required_stop_readback_rate
                || (c.required_stop_readback_rate == 1.0
                    && i.stop_orders_confirmed != i.stop_orders_expected))
        {
            fails.push(F::IncompleteStopReadback {
                confirmed: i.stop_orders_confirmed,
                expected: i.stop_orders_expected,
                rate,
                required_rate: c.required_stop_readback_rate,
            });
        }
        if i.reconciliation_discrepancies > c.max_reconciliation_discrepancies {
            fails.push(F::UnreconciledDiscrepancies {
                count: i.reconciliation_discrepancies,
                max_allowed: c.max_reconciliation_discrepancies,
            });
        }
        Ok(Gate1Verdict {
            passed: fails.is_empty(),
            stop_readback_rate: rate,
            failure_reasons: fails,
            input: i.clone(),
        })
    }

    pub async fn evaluate_and_persist(
        &self,
        ledger: &ShadowForwardLedger,
        meta: &AuditRunMeta,
        input: &Gate1Input,
        recorded_at: Option<TimestampUs>,
    ) -> Result<Gate1Verdict, SimError> {
        let verdict = self.evaluate(input)?;
        let rec = PaperVenueAuditRecord {
            meta: meta.clone(),
            verdict: verdict.clone(),
            recorded_at: recorded_at.unwrap_or_else(|| TimestampUs::from_datetime_utc(Utc::now())),
        };
        ledger.record_audit_run(&rec).await?;
        Ok(verdict)
    }
}
