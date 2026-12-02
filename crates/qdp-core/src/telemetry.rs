//! Platform-wide `tracing` / OpenTelemetry naming contract.
//!
//! Every crate names spans, span fields and metrics with these constants so one OTel
//! pipeline can join lake commits, queries and ingestion without per-crate mapping.
//! Names follow OTel semantic-convention style: dot-namespaced, lowercase, units in UCUM.

use serde::{Deserialize, Serialize};

use crate::TimestampUs;

/// Span names (`tracing::info_span!(span::LAKE_COMMIT, ...)`).
pub mod span {
    pub const LAKE_COMMIT: &str = "qdp.lake.commit";
    pub const LAKE_MAINTENANCE: &str = "qdp.lake.maintenance";
    pub const QUERY_EXECUTE: &str = "qdp.query.execute";
    pub const ACCESS_SCAN: &str = "qdp.access.scan";
    pub const INGEST_BATCH: &str = "qdp.ingest.batch";
    pub const INGEST_WAL_SEGMENT: &str = "qdp.ingest.wal_segment";
}

/// Span and event field keys shared by every span above.
pub mod field {
    pub const TABLE: &str = "qdp.table";
    pub const TABLE_OWNER: &str = "qdp.table.owner";
    pub const ACCESS_CLASS: &str = "qdp.table.access_class";
    pub const SNAPSHOT_ID: &str = "qdp.snapshot.id";
    pub const PARTITION: &str = "qdp.partition";
    pub const ROLE: &str = "qdp.role";
    pub const TRIAL_ID: &str = "qdp.trial.id";
    pub const ROWS: &str = "qdp.rows";
    pub const BYTES: &str = "qdp.bytes";
    pub const OUTCOME: &str = "qdp.outcome";
}

/// Metric instrument names with their UCUM unit.
pub mod metric {
    pub const COMMIT_DURATION: (&str, &str) = ("qdp.lake.commit.duration", "s");
    pub const COMMIT_ROWS: (&str, &str) = ("qdp.lake.commit.rows", "{row}");
    pub const COMMIT_FILES: (&str, &str) = ("qdp.lake.commit.files", "{file}");
    pub const COMMIT_BYTES: (&str, &str) = ("qdp.lake.commit.bytes", "By");
    pub const COMMIT_CAS_ATTEMPTS: (&str, &str) = ("qdp.lake.commit.cas_attempts", "{attempt}");
    pub const TABLE_FRESHNESS_LAG: (&str, &str) = ("qdp.table.freshness_lag", "s");
}

/// Structured event emitted once per successful table commit; the source of commit metrics.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TableCommitMetrics {
    pub table: String,
    pub owner: String,
    pub snapshot_id: i64,
    pub committed_at: TimestampUs,
    /// Latest `available_at` among the committed rows; drives the freshness-lag gauge.
    pub data_available_upto: TimestampUs,
    pub added_files: u64,
    pub added_rows: u64,
    pub added_bytes: u64,
    pub cas_attempts: u32,
    pub duration_us: u64,
}

impl TableCommitMetrics {
    /// `(metric name, value)` pairs in the instrument units declared in [`metric`].
    pub fn metric_points(&self) -> [(&'static str, f64); 6] {
        let lag_us = self.committed_at.0 - self.data_available_upto.0;
        [
            (metric::COMMIT_DURATION.0, self.duration_us as f64 / 1e6),
            (metric::COMMIT_ROWS.0, self.added_rows as f64),
            (metric::COMMIT_FILES.0, self.added_files as f64),
            (metric::COMMIT_BYTES.0, self.added_bytes as f64),
            (metric::COMMIT_CAS_ATTEMPTS.0, f64::from(self.cas_attempts)),
            (metric::TABLE_FRESHNESS_LAG.0, lag_us as f64 / 1e6),
        ]
    }
}
