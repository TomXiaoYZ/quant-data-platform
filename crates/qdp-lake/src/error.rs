use thiserror::Error;

/// Strongly typed lake failures; only CAS contention is retried internally.
#[derive(Debug, Error)]
pub enum LakeError {
    #[error("role `{role}` is not the registered single writer of `{table}`")]
    UnauthorizedWriter { table: String, role: String },
    #[error("bitemporal violation: null or `available_at` < `event_time` at row {row}")]
    TemporalViolation { row: usize },
    #[error("invalid batch: {0}")]
    InvalidBatch(String),
    #[error("partition column `{0}` has a type outside int/long/date/string")]
    UnsupportedPartitionType(String),
    #[error("snapshot {0} does not exist")]
    SnapshotNotFound(i64),
    #[error("`{0}` is not a valid tag name (empty or reserved branch)")]
    InvalidRefName(String),
    #[error("rollback precondition failed: expected current snapshot {expected}, found {actual:?}")]
    SnapshotMismatch { expected: i64, actual: Option<i64> },
    #[error("optimistic CAS on `{0}` lost after all retries")]
    CommitConflict(String),
    #[error("table `{0}` already exists")]
    TableExists(String),
    #[error(transparent)]
    Sql(#[from] sqlx::Error),
    #[error(transparent)]
    ObjectStore(#[from] Box<object_store::Error>),
    #[error(transparent)]
    Parquet(#[from] parquet::errors::ParquetError),
    #[error(transparent)]
    Arrow(#[from] arrow::error::ArrowError),
    #[error(transparent)]
    Avro(#[from] Box<apache_avro::Error>),
    #[error(transparent)]
    Json(#[from] serde_json::Error),
    #[error(transparent)]
    Url(#[from] url::ParseError),
}

impl From<object_store::Error> for LakeError {
    fn from(e: object_store::Error) -> Self {
        Self::ObjectStore(Box::new(e))
    }
}

impl From<apache_avro::Error> for LakeError {
    fn from(e: apache_avro::Error) -> Self {
        Self::Avro(Box::new(e))
    }
}
