use thiserror::Error;

/// Strongly typed lake failures; only CAS pointer contention is retried internally.
#[derive(Debug, Error)]
pub enum LakeError {
    #[error("role `{role}` is not the registered single writer of `{table}`")]
    UnauthorizedWriter { table: String, role: String },
    #[error("bitemporal violation: null or `available_at` < `event_time` at row {row}")]
    TemporalViolation { row: usize },
    #[error("invalid batch: {0}")]
    InvalidBatch(String),
    #[error("partition transform not applicable to column `{0}`")]
    UnsupportedPartitionType(String),
    #[error("invalid partition transform: {0}")]
    InvalidTransform(String),
    #[error("invalid decimal: {0}")]
    InvalidDecimal(String),
    #[error("snapshot {0} does not exist")]
    SnapshotNotFound(i64),
    #[error(
        "`{0}` is not a valid ref name here (empty, reserved `main`, already exists, or a tag)"
    )]
    InvalidRefName(String),
    #[error("ref `{0}` does not exist")]
    RefNotFound(String),
    #[error("`{target}` is not an ancestor of `{from}`; fast-forward refused")]
    NotFastForward { target: String, from: String },
    /// A concurrent commit touched data this operation validated against; never retried.
    #[error("semantic conflict: {0}")]
    SemanticConflict(String),
    #[error("rollback precondition failed: expected current snapshot {expected}, found {actual:?}")]
    SnapshotMismatch { expected: i64, actual: Option<i64> },
    #[error("optimistic CAS on `{0}` lost after all retries")]
    CommitConflict(String),
    #[error("table `{0}` already exists")]
    TableExists(String),
    #[error("unsafe orphan retention {requested_secs}s is below minimum {min_secs}s")]
    UnsafeRetention { requested_secs: u64, min_secs: u64 },
    #[error("invalid maintenance path `{path}`: {reason}")]
    InvalidPath { path: String, reason: String },
    #[error(transparent)]
    Catalog(#[from] qdp_catalog::CatalogError),
    #[error(transparent)]
    Sql(#[from] sqlx::Error),
    #[error(transparent)]
    ObjectStore(#[from] Box<object_store::Error>),
    #[error(transparent)]
    Parquet(#[from] parquet::errors::ParquetError),
    #[error(transparent)]
    Arrow(#[from] arrow::error::ArrowError),
    #[error(transparent)]
    Iceberg(#[from] iceberg::Error),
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
