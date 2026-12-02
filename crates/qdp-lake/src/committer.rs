//! Single-writer partition-atomic committer over a SQL `iceberg_tables` catalog (G0 protocol).

use std::collections::BTreeMap;
use std::time::Duration;

use async_trait::async_trait;
use sqlx::AnyPool;

use crate::manifest::{
    ManifestEntry, ManifestFile, STATUS_ADDED, STATUS_DELETED, STATUS_EXISTING, read_manifest,
    read_manifest_list, write_manifest, write_manifest_list,
};
use crate::metadata::{
    DataFileMeta, MetadataLogEntry, Snapshot, SnapshotRef, TableMetadata, TableSchema, Value,
    now_ms,
};
use crate::{LakeError, get, put};

/// Backoff before each CAS retry; at most `BACKOFF_MS.len()` retries follow the first attempt.
const BACKOFF_MS: [u64; 5] = [50, 150, 400, 1000, 2500];

const CAS_SQL: &str = "UPDATE iceberg_tables SET metadata_location = $1, previous_metadata_location = $2 \
     WHERE catalog_name = $3 AND table_namespace = $4 AND table_name = $5 AND metadata_location = $2";

/// Process identity checked against `catalog_table_owners.table_owner`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WriterRole {
    Runner,
    Worker,
    Control,
}

impl WriterRole {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Runner => "qdp-runner",
            Self::Worker => "qdp-worker",
            Self::Control => "qdp-control",
        }
    }
}

/// Matches a data file whose partition equals every pair of at least one listed tuple.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct PartitionPredicate {
    pub any_of: Vec<BTreeMap<String, Value>>,
}

impl PartitionPredicate {
    pub fn matches(&self, partition: &BTreeMap<String, Value>) -> bool {
        self.any_of
            .iter()
            .any(|want| want.iter().all(|(k, v)| partition.get(k) == Some(v)))
    }
}

#[derive(Debug, Clone)]
pub enum CommitOp {
    FastAppend {
        added_files: Vec<DataFileMeta>,
        properties_patch: BTreeMap<String, String>,
    },
    /// Copy-on-write: matched live files become DELETED(2) entries, replacements ADDED(1); zero delete files.
    OverwritePartitions {
        partition_filter: PartitionPredicate,
        replacement_files: Vec<DataFileMeta>,
        properties_patch: BTreeMap<String, String>,
    },
    SetSnapshotTag {
        tag_name: String,
        snapshot_id: i64,
        max_ref_age_ms: i64,
    },
    RollbackMainToSnapshot {
        expected_current_snapshot_id: i64,
        target_snapshot_id: i64,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommittedSnapshot {
    pub metadata_location: String,
    pub snapshot_id: Option<i64>,
    /// CAS attempts used, `1` when no contention occurred.
    pub attempts: u32,
}

#[async_trait]
pub trait LakeCommitter: Send + Sync {
    async fn commit(
        &self,
        caller_role: WriterRole,
        table_fqn: &str,
        op: CommitOp,
    ) -> Result<CommittedSnapshot, LakeError>;
}

/// Committer backed by SQLite or PostgreSQL through `sqlx::AnyPool`.
#[derive(Debug, Clone)]
pub struct SqlLakeCommitter {
    pool: AnyPool,
    catalog_name: String,
    warehouse: String,
}

impl SqlLakeCommitter {
    /// `warehouse` is a `file://`, `gs://` or `s3://` URI; tables live at `{warehouse}/{ns}/{table}`.
    pub async fn connect(
        database_url: &str,
        catalog_name: &str,
        warehouse: &str,
    ) -> Result<Self, LakeError> {
        sqlx::any::install_default_drivers();
        Ok(Self {
            pool: AnyPool::connect(database_url).await?,
            catalog_name: catalog_name.to_owned(),
            warehouse: warehouse.trim_end_matches('/').to_owned(),
        })
    }

    pub fn pool(&self) -> &AnyPool {
        &self.pool
    }

    async fn authorize(&self, role: WriterRole, table_fqn: &str) -> Result<(), LakeError> {
        let owner: Option<String> =
            sqlx::query_scalar("SELECT table_owner FROM catalog_table_owners WHERE table_fqn = $1")
                .bind(table_fqn)
                .fetch_optional(&self.pool)
                .await?;
        if owner.as_deref() == Some(role.as_str()) {
            Ok(())
        } else {
            Err(LakeError::UnauthorizedWriter {
                table: table_fqn.to_owned(),
                role: role.as_str().to_owned(),
            })
        }
    }

    /// Registers a new empty table via `INSERT ... ON CONFLICT DO NOTHING`; returns its metadata URI.
    pub async fn create_table(
        &self,
        caller_role: WriterRole,
        table_fqn: &str,
        schema: TableSchema,
        partition_cols: &[&str],
        properties: BTreeMap<String, String>,
    ) -> Result<String, LakeError> {
        self.authorize(caller_role, table_fqn).await?;
        let (ns, name) = split_fqn(table_fqn);
        let location = format!("{}/{ns}/{name}", self.warehouse);
        let meta = TableMetadata::new(location, schema, partition_cols, properties);
        let metadata_location = write_metadata(&meta).await?;
        let inserted = sqlx::query(
            "INSERT INTO iceberg_tables (catalog_name, table_namespace, table_name, metadata_location, \
             previous_metadata_location, iceberg_type) VALUES ($1, $2, $3, $4, NULL, 'TABLE') \
             ON CONFLICT DO NOTHING",
        )
        .bind(&self.catalog_name)
        .bind(ns)
        .bind(name)
        .bind(&metadata_location)
        .execute(&self.pool)
        .await?
        .rows_affected();
        if inserted == 0 {
            return Err(LakeError::TableExists(table_fqn.to_owned()));
        }
        Ok(metadata_location)
    }

    /// Current catalog pointer and the metadata it references.
    pub async fn load_table(&self, table_fqn: &str) -> Result<(String, TableMetadata), LakeError> {
        let (ns, name) = split_fqn(table_fqn);
        let location: String = sqlx::query_scalar(
            "SELECT metadata_location FROM iceberg_tables \
             WHERE catalog_name = $1 AND table_namespace = $2 AND table_name = $3",
        )
        .bind(&self.catalog_name)
        .bind(ns)
        .bind(name)
        .fetch_one(&self.pool)
        .await?;
        let meta = serde_json::from_slice(&get(&location).await?)?;
        Ok((location, meta))
    }
}

#[async_trait]
impl LakeCommitter for SqlLakeCommitter {
    async fn commit(
        &self,
        caller_role: WriterRole,
        table_fqn: &str,
        op: CommitOp,
    ) -> Result<CommittedSnapshot, LakeError> {
        self.authorize(caller_role, table_fqn).await?;
        let (ns, name) = split_fqn(table_fqn);
        for attempt in 0..=BACKOFF_MS.len() {
            // Every attempt re-reads the latest pointer and rebuilds manifests on top of it.
            let (base_location, base) = self.load_table(table_fqn).await?;
            let next = apply(base, &base_location, &op).await?;
            let metadata_location = write_metadata(&next).await?;
            let swapped = sqlx::query(CAS_SQL)
                .bind(&metadata_location)
                .bind(&base_location)
                .bind(&self.catalog_name)
                .bind(ns)
                .bind(name)
                .execute(&self.pool)
                .await?
                .rows_affected();
            if swapped == 1 {
                return Ok(CommittedSnapshot {
                    metadata_location,
                    snapshot_id: next.current_snapshot_id,
                    attempts: attempt as u32 + 1,
                });
            }
            if let Some(ms) = BACKOFF_MS.get(attempt) {
                tokio::time::sleep(Duration::from_millis(*ms)).await;
            }
        }
        Err(LakeError::CommitConflict(table_fqn.to_owned()))
    }
}

fn split_fqn(table_fqn: &str) -> (&str, &str) {
    table_fqn.rsplit_once('.').unwrap_or(("", table_fqn))
}

async fn write_metadata(meta: &TableMetadata) -> Result<String, LakeError> {
    let version = meta.metadata_log.len() + 1;
    let location = format!(
        "{}/metadata/v{version}-{}.metadata.json",
        meta.location,
        uuid::Uuid::new_v4()
    );
    put(&location, serde_json::to_vec_pretty(meta)?).await?;
    Ok(location)
}

/// Boundary check: refs may only point at snapshots recorded in `meta`.
fn require_snapshot(meta: &TableMetadata, id: i64) -> Result<(), LakeError> {
    meta.snapshot(id)
        .map(|_| ())
        .ok_or(LakeError::SnapshotNotFound(id))
}

/// Current manifests minus DELETED-only ones, which belong solely to the snapshot that wrote them.
async fn current_manifests(meta: &TableMetadata) -> Result<Vec<ManifestFile>, LakeError> {
    let Some(s) = meta.current_snapshot() else {
        return Ok(Vec::new());
    };
    let mut manifests = read_manifest_list(&s.manifest_list).await?;
    manifests.retain(|m| m.added_files_count + m.existing_files_count > 0);
    Ok(manifests)
}

/// Builds the next metadata version for `op` on top of `meta` (pure apart from new files).
async fn apply(
    mut meta: TableMetadata,
    base_location: &str,
    op: &CommitOp,
) -> Result<TableMetadata, LakeError> {
    meta.metadata_log.push(MetadataLogEntry {
        timestamp_ms: meta.last_updated_ms,
        metadata_file: base_location.to_owned(),
    });
    meta.last_updated_ms = now_ms();
    let snapshot_id = (uuid::Uuid::new_v4().as_u64_pair().0 & i64::MAX as u64) as i64;
    match op {
        CommitOp::FastAppend {
            added_files,
            properties_patch,
        } => {
            meta.properties.extend(properties_patch.clone());
            let kept = current_manifests(&meta).await?;
            add_snapshot(meta, snapshot_id, "append", kept, added_files, (0, 0)).await
        }
        CommitOp::OverwritePartitions {
            partition_filter,
            replacement_files,
            properties_patch,
        } => {
            meta.properties.extend(properties_patch.clone());
            let seq = meta.last_sequence_number + 1;
            let mut manifests = Vec::new();
            let mut deleted = (0, 0);
            for mf in current_manifests(&meta).await? {
                let mut live = read_manifest(&mf).await?;
                live.retain(|e| e.status != STATUS_DELETED);
                if !live
                    .iter()
                    .any(|e| partition_filter.matches(&e.file.partition))
                {
                    manifests.push(mf); // untouched partitions: reuse the manifest as-is
                    continue;
                }
                for e in &mut live {
                    e.status = STATUS_EXISTING;
                    if partition_filter.matches(&e.file.partition) {
                        (e.status, e.snapshot_id) = (STATUS_DELETED, snapshot_id);
                        deleted.0 += 1;
                        deleted.1 += e.file.record_count;
                    }
                }
                manifests.push(write_manifest(&meta, snapshot_id, seq, &live).await?);
            }
            let added = replacement_files;
            add_snapshot(meta, snapshot_id, "overwrite", manifests, added, deleted).await
        }
        CommitOp::SetSnapshotTag {
            tag_name,
            snapshot_id,
            max_ref_age_ms,
        } => {
            if tag_name.is_empty() || tag_name == "main" {
                return Err(LakeError::InvalidRefName(tag_name.clone()));
            }
            require_snapshot(&meta, *snapshot_id)?;
            meta.refs.insert(
                tag_name.clone(),
                SnapshotRef {
                    snapshot_id: *snapshot_id,
                    kind: "tag".to_owned(),
                    max_ref_age_ms: Some(*max_ref_age_ms),
                },
            );
            Ok(meta)
        }
        CommitOp::RollbackMainToSnapshot {
            expected_current_snapshot_id,
            target_snapshot_id,
        } => {
            if meta.current_snapshot_id != Some(*expected_current_snapshot_id) {
                return Err(LakeError::SnapshotMismatch {
                    expected: *expected_current_snapshot_id,
                    actual: meta.current_snapshot_id,
                });
            }
            require_snapshot(&meta, *target_snapshot_id)?;
            meta.set_main(*target_snapshot_id);
            Ok(meta)
        }
    }
}

/// Writes the ADDED manifest and manifest list, appends the snapshot and moves `main` to it.
async fn add_snapshot(
    mut meta: TableMetadata,
    snapshot_id: i64,
    operation: &str,
    mut manifests: Vec<ManifestFile>,
    added: &[DataFileMeta],
    (deleted_files, deleted_records): (i64, i64),
) -> Result<TableMetadata, LakeError> {
    let seq = meta.last_sequence_number + 1;
    if !added.is_empty() {
        let entries: Vec<ManifestEntry> = added
            .iter()
            .map(|file| ManifestEntry {
                status: STATUS_ADDED,
                snapshot_id,
                sequence_number: seq,
                file_sequence_number: seq,
                file: file.clone(),
            })
            .collect();
        manifests.insert(0, write_manifest(&meta, snapshot_id, seq, &entries).await?);
    }
    let parent = meta.current_snapshot_id;
    let manifest_list = write_manifest_list(&meta, snapshot_id, parent, seq, &manifests).await?;
    let prev_total = |key: &str| -> i64 {
        meta.current_snapshot()
            .and_then(|s| s.summary.get(key))
            .and_then(|v| v.parse().ok())
            .unwrap_or(0)
    };
    let added_files = added.len() as i64;
    let added_records: i64 = added.iter().map(|f| f.record_count).sum();
    let total_files = prev_total("total-data-files") + added_files - deleted_files;
    let total_records = prev_total("total-records") + added_records - deleted_records;
    let summary = [
        ("operation", operation.to_owned()),
        ("added-data-files", added_files.to_string()),
        ("added-records", added_records.to_string()),
        ("deleted-data-files", deleted_files.to_string()),
        ("deleted-records", deleted_records.to_string()),
        ("total-data-files", total_files.to_string()),
        ("total-records", total_records.to_string()),
        ("total-delete-files", "0".to_owned()),
        ("total-position-deletes", "0".to_owned()),
        ("total-equality-deletes", "0".to_owned()),
    ]
    .into_iter()
    .map(|(k, v)| (k.to_owned(), v))
    .collect();
    meta.snapshots.push(Snapshot {
        snapshot_id,
        parent_snapshot_id: parent,
        sequence_number: seq,
        timestamp_ms: meta.last_updated_ms,
        manifest_list,
        summary,
        schema_id: meta.current_schema_id,
    });
    meta.last_sequence_number = seq;
    meta.set_main(snapshot_id);
    Ok(meta)
}
