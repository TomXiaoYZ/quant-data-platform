//! Financial-calendar-aware distributed DAG scheduler, fenced partition leasing,
//! and automatic Iceberg lakehouse table maintenance triggers.

mod calendar;
mod dag;
mod error;
mod maintenance;
mod store;
mod worker;

pub use calendar::{
    DEFAULT_NYSE_LAG_SECS, MAX_PARTITION_EXPANSION, MarketCalendar, PartitionCalendar,
    PartitionWindow,
};
pub use dag::{
    AssetDag, DagNodeSpec, DependencyRule, NodeDependency, PlannedDependency, PlannedPartition,
    PlannedRun,
};
pub use error::{LeaseLostInfo, SchedulerError};
pub use maintenance::{
    AutoMaintenanceTrigger, MaintenanceActionReport, MaintenancePolicy, TableHealthSnapshot,
};
pub use store::{
    PartitionLease, PartitionOutcome, PartitionStatus, RunStatusCounts, SchedulerStore,
};
pub use worker::{
    PartitionContext, PartitionWorker, SharedWorkerStats, WorkerConfig, WorkerRunStats,
};
