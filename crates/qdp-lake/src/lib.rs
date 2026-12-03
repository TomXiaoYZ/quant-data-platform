//! Apache Iceberg v2 single-writer lakehouse committer and catalog on iceberg-rust 0.11.
//!
//! iceberg-rust owns the spec model, Avro manifests and metadata JSON; every byte reaches storage
//! through the pooled `object_store` adapter in [`ObjectStoreRegistry`].

mod committer;
mod error;
pub mod maintenance;
mod storage;
mod stream;
mod writer;

pub use committer::{
    CommitOp, CommittedSnapshot, LakeCommitter, MAX_CAS_RETRIES, OverwriteValidation,
    PartitionPredicate, SqlLakeCommitter, WriterRole, full_jitter_backoff, table_metadata,
    table_metadata_with_sort_order,
};
pub use error::LakeError;
pub use iceberg;
pub use maintenance::{
    DEFAULT_ORPHAN_RETENTION, ExpireSnapshotsOptions, ExpireSnapshotsReport, LakeMaintainer,
    MIN_ORPHAN_RETENTION, RemoveOrphanFilesOptions, RemoveOrphanFilesReport,
    RewriteDataFilesOptions, RewriteDataFilesReport, RewriteManifestsOptions,
    RewriteManifestsReport,
};
pub use storage::ObjectStoreRegistry;
pub use stream::{
    DEFAULT_STREAM_COMMIT_INTERVAL, StreamCompaction, StreamMaintenancePolicy,
    StreamMaintenanceReport, StreamTableMaintainer, StreamWalCompactor, create_stream_table,
};
pub use writer::{ParquetWriteOptions, RollingPartitionedWriter, arrow_schema, write_data_file};

use std::sync::Arc;

use iceberg::io::FileIO;
use iceberg::spec::{FormatVersion, Manifest, ManifestEntry, ManifestFile, ManifestList, Snapshot};

/// Manifest-list entries of a snapshot, including their field-507 partition summaries.
pub async fn manifest_files(
    file_io: &FileIO,
    snapshot: &Snapshot,
) -> Result<Vec<ManifestFile>, LakeError> {
    let bytes = file_io.new_input(snapshot.manifest_list())?.read().await?;
    Ok(ManifestList::parse_with_version(&bytes, FormatVersion::V2)?
        .consume_entries()
        .into_iter()
        .collect())
}

/// Raw entries of one manifest (sequence numbers and snapshot ids not inherited).
pub async fn manifest_entries(
    file_io: &FileIO,
    manifest: &ManifestFile,
) -> Result<Vec<Arc<ManifestEntry>>, LakeError> {
    let bytes = file_io.new_input(&manifest.manifest_path)?.read().await?;
    Ok(Manifest::parse_avro(&bytes)?.entries().to_vec())
}
