use chrono::NaiveDate;
use thiserror::Error;

/// Details of a fencing-token conflict when a stale worker's lease was superseded.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LeaseLostInfo {
    pub dag_id: String,
    pub run_id: String,
    pub node_id: String,
    pub partition_key: String,
    pub owner: String,
    pub epoch: i64,
}

/// Typed errors for calendar planning, DAG validation, fencing leases, and maintenance triggers.
#[derive(Debug, Error)]
pub enum SchedulerError {
    #[error("invalid calendar range [{start}, {end}]: {reason}")]
    InvalidCalendarRange {
        start: NaiveDate,
        end: NaiveDate,
        reason: String,
    },
    #[error("invalid partition key `{key}` for calendar `{calendar_id}`")]
    InvalidPartitionKey { calendar_id: String, key: String },
    #[error("invalid DAG `{dag_id}`: {reason}")]
    InvalidDag { dag_id: String, reason: String },
    #[error("DAG `{dag_id}` node `{node_id}` references missing upstream `{upstream}`")]
    MissingUpstreamNode {
        dag_id: String,
        node_id: String,
        upstream: String,
    },
    #[error("cyclic dependency detected in DAG `{dag_id}` involving `{cycle}`")]
    CyclicDag { dag_id: String, cycle: String },
    #[error("invalid lease config: {0}")]
    InvalidLeaseConfig(String),
    #[error(
        "fencing lease lost on {}/{}/{}/{} for owner `{}` at epoch {}",
        .0.dag_id, .0.run_id, .0.node_id, .0.partition_key, .0.owner, .0.epoch
    )]
    LeaseLost(Box<LeaseLostInfo>),
    #[error(transparent)]
    Catalog(#[from] qdp_catalog::CatalogError),
    #[error(transparent)]
    Lake(#[from] Box<qdp_lake::LakeError>),
    #[error(transparent)]
    Database(#[from] sqlx::Error),
    #[error(transparent)]
    Json(#[from] serde_json::Error),
}

impl From<qdp_lake::LakeError> for SchedulerError {
    fn from(e: qdp_lake::LakeError) -> Self {
        Self::Lake(Box::new(e))
    }
}
