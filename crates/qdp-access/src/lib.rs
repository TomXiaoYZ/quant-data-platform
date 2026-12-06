//! Data access gateway: PIT/holdout pruning, Ed25519 `ReadReceiptV2`, MAC `Ticket`/`ScanTask`,
//! dual-DB SQL hash-chain ledger (`access_trial_ledger`), and Arrow Flight SQL gRPC server.
pub mod bbo;
pub mod crypto;
pub mod flight;
pub mod gateway;
pub mod ledger;
pub mod put;
pub use bbo::*;
pub use crypto::*;
use datafusion::error::DataFusionError as DfErr;
pub use flight::*;
pub use gateway::*;
pub use ledger::*;
pub use put::*;
use thiserror::Error;
use tonic::Status;
#[derive(Debug, Error)]
pub enum AccessError {
    #[error("unauthenticated: {0}")]
    Unauthenticated(String),
    #[error("permission denied: {0}")]
    PermissionDenied(String),
    #[error("unowned table `{0}`")]
    UnownedTable(String),
    #[error("license `{license}` denied for `{table_fqn}`")]
    LicenseDenied { table_fqn: String, license: String },
    #[error("table `{table_fqn}` missing PIT column `{pit_time_col}`")]
    MissingPitColumn {
        table_fqn: String,
        pit_time_col: String,
    },
    #[error("invalid unlock token: {0}")]
    InvalidUnlockToken(String),
    #[error("invalid ticket: {0}")]
    InvalidTicket(String),
    #[error("invalid receipt: {0}")]
    InvalidReceipt(String),
    #[error("invalid argument: {0}")]
    InvalidArgument(String),
    #[error("table not found: {0}")]
    TableNotFound(String),
    #[error("ledger integrity: {0}")]
    LedgerIntegrity(String),
    #[error("catalog: {0}")]
    Catalog(#[from] qdp_catalog::CatalogError),
    #[error("query: {0}")]
    Query(#[from] qdp_query::QueryError),
    #[error("datafusion: {0}")]
    DataFusion(#[from] DfErr),
    #[error("arrow: {0}")]
    Arrow(#[from] arrow::error::ArrowError),
    #[error("flight: {0}")]
    Flight(#[from] arrow_flight::error::FlightError),
    #[error("database: {0}")]
    Database(#[from] sqlx::Error),
    #[error("serde: {0}")]
    Serde(#[from] serde_json::Error),
    #[error("internal: {0}")]
    Internal(String),
}
impl AccessError {
    pub fn from_df(err: DfErr) -> Self {
        match err {
            DfErr::External(i) => i
                .downcast::<Self>()
                .map_or_else(|o| Self::DataFusion(DfErr::External(o)), |e| *e),
            DfErr::Context(_, i) => Self::from_df(*i),
            o => Self::DataFusion(o),
        }
    }
    pub fn to_grpc_status(&self) -> Status {
        use qdp_query::QueryError as QE;
        let pd = Status::permission_denied;
        let clean = |m: &str| -> String {
            if m.contains('/') || m.contains('\\') || m.contains("os error") {
                return "Request rejected by access gateway policy".into();
            }
            m.chars().filter(|c| !c.is_control()).take(200).collect()
        };
        match self {
            Self::Unauthenticated(_) => Status::unauthenticated("Authentication required"),
            Self::PermissionDenied(m) => Status::permission_denied(clean(m)),
            Self::UnownedTable(_) => pd("Table has no registered owner"),
            Self::LicenseDenied { .. } => pd("License class not permitted"),
            Self::MissingPitColumn { .. } => pd("Missing PIT time column"),
            Self::InvalidUnlockToken(_) => pd("Invalid or expired unlock token"),
            Self::InvalidTicket(_) | Self::Query(QE::InvalidScanTask(_)) => pd("Invalid ticket"),
            Self::InvalidReceipt(_) => pd("Invalid read receipt"),
            Self::InvalidArgument(m) => Status::invalid_argument(clean(m)),
            Self::TableNotFound(_) => Status::not_found("Table not found"),
            Self::Query(QE::ReadOnlyViolation(_)) => pd("Read-only SQL policy violation"),
            Self::Query(QE::InvalidSql(_) | QE::InvalidDecimal(_)) => {
                Status::invalid_argument("Invalid SQL")
            }
            Self::Query(QE::Timeout) => Status::deadline_exceeded("Query timed out"),
            Self::Query(QE::Cancelled) => Status::cancelled("Query cancelled"),
            _ => Status::internal("Access gateway internal error"),
        }
    }
}
impl From<AccessError> for Status {
    fn from(e: AccessError) -> Self {
        e.to_grpc_status()
    }
}
