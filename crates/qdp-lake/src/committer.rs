//! Single-writer partition-atomic committer over a SQL `iceberg_tables` catalog (G0 protocol).
//!
//! Iceberg v2 metadata, manifests and manifest lists are built and serialised by iceberg-rust; this
//! module owns the writer authorisation, conflict validation, copy-on-write rewrites, branch refs
//! (write-audit-publish) and the full-jitter CAS loop.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::str::FromStr;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use iceberg::MetadataLocation;
use iceberg::io::FileIO;
use iceberg::spec::{
    DataFile, FormatVersion, Literal, MAIN_BRANCH, ManifestFile, ManifestListWriter,
    ManifestStatus, ManifestWriterBuilder, Operation, PrimitiveType, Schema, Snapshot,
    SnapshotReference, SnapshotRetention, SortOrder, Summary, TableMetadata, TableMetadataBuilder,
    Transform, Type, UnboundPartitionSpec,
};
use sqlx::AnyPool;

use crate::{LakeError, ObjectStoreRegistry, manifest_entries, manifest_files};

/// CAS retries after the first attempt; only pure pointer races are retried.
pub const MAX_CAS_RETRIES: u32 = 9;
const BACKOFF_BASE_MS: u64 = 25;
const BACKOFF_CAP_MS: u64 = 2_000;

/// Full-jitter exponential backoff: uniform in `[0, min(cap, base * 2^retry)]` ms, drawn
/// deterministically from `draw` (splitmix64), so a seeded committer replays the same delays.
pub fn full_jitter_backoff(draw: u64, retry: u32) -> Duration {
    let ceiling = BACKOFF_CAP_MS.min(BACKOFF_BASE_MS << retry.min(16));
    let mut z = draw.wrapping_add(0x9E37_79B9_7F4A_7C15);
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    Duration::from_millis((z ^ (z >> 31)) % (ceiling + 1))
}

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

/// Matches a data file whose partition equals every `(partition field name, value)` pair of at least
/// one listed tuple, evaluated against the spec the file was written with.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct PartitionPredicate {
    pub any_of: Vec<BTreeMap<String, Literal>>,
}

impl PartitionPredicate {
    fn matches(&self, meta: &TableMetadata, spec_id: i32, file: &DataFile) -> bool {
        let Some(spec) = meta.partition_spec_by_id(spec_id) else {
            return false;
        };
        let values = file.partition().fields();
        let value_of = |name: &str| {
            let idx = spec.fields().iter().position(|f| f.name == name)?;
            values.get(idx)?.as_ref()
        };
        (self.any_of.iter()).any(|want| want.iter().all(|(k, v)| value_of(k) == Some(v)))
    }
}

/// One atomic table change. Data operations target a named `branch` (`MAIN_BRANCH` for readers);
/// committing to a missing branch creates it from an empty parent.
#[derive(Debug, Clone)]
pub enum CommitOp {
    FastAppend {
        branch: String,
        added_files: Vec<DataFile>,
        properties_patch: BTreeMap<String, String>,
    },
    /// Copy-on-write: matched live files become DELETED(2) entries, replacements ADDED(1); zero delete files.
    /// With `base_snapshot_id`, any file added or deleted in a matched partition between that snapshot
    /// and the branch head is a `SemanticConflict` (Iceberg `validateNoConflictingDataFiles`).
    OverwritePartitions {
        branch: String,
        partition_filter: PartitionPredicate,
        base_snapshot_id: Option<i64>,
        replacement_files: Vec<DataFile>,
        properties_patch: BTreeMap<String, String>,
    },
    /// Compaction: every `files_to_delete` path must be live on the branch head, else `SemanticConflict`.
    ReplaceFiles {
        branch: String,
        files_to_delete: Vec<String>,
        files_to_add: Vec<DataFile>,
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
    /// New branch at an existing snapshot; existing ref names are rejected.
    CreateBranch { branch: String, snapshot_id: i64 },
    /// Zero-copy publish: moves `target` to the head of `source` iff `target` is its ancestor.
    FastForwardBranch { target: String, source: String },
    /// Removes a branch ref (snapshots stay until expiry); `main` cannot be dropped.
    DropBranch { branch: String },
}

impl CommitOp {
    /// The branch whose head `CommittedSnapshot::snapshot_id` reports.
    fn reported_branch(&self) -> &str {
        match self {
            Self::FastAppend { branch, .. }
            | Self::OverwritePartitions { branch, .. }
            | Self::ReplaceFiles { branch, .. }
            | Self::CreateBranch { branch, .. }
            | Self::FastForwardBranch { target: branch, .. } => branch,
            _ => MAIN_BRANCH,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommittedSnapshot {
    pub metadata_location: String,
    /// Head of the op's branch (`main` for tags, rollbacks and dropped branches) after the commit.
    pub snapshot_id: Option<i64>,
    /// CAS attempts used, `1` when no contention occurred.
    pub attempts: u32,
}

#[async_trait]
pub trait LakeCommitter: Send + Sync {
    /// Applies `op` atomically; semantic conflicts fail fast, pointer races retry with full jitter.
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
    file_io: FileIO,
    /// Backoff draw counter shared by clones; seeded randomly unless `with_backoff_seed` is used.
    jitter: Arc<AtomicU64>,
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
            file_io: ObjectStoreRegistry::shared().file_io(),
            jitter: Arc::new(AtomicU64::new(uuid::Uuid::new_v4().as_u64_pair().0)),
        })
    }

    /// Makes the retry delays reproducible: the n-th backoff draws `full_jitter_backoff(seed + n, ..)`.
    pub fn with_backoff_seed(self, seed: u64) -> Self {
        Self {
            jitter: Arc::new(AtomicU64::new(seed)),
            ..self
        }
    }

    pub fn pool(&self) -> &AnyPool {
        &self.pool
    }

    /// The pooled `object_store`-backed I/O every metadata, manifest and data file goes through.
    pub fn file_io(&self) -> &FileIO {
        &self.file_io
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
        schema: Schema,
        partition: &[(&str, Transform)],
        properties: BTreeMap<String, String>,
    ) -> Result<String, LakeError> {
        self.authorize(caller_role, table_fqn).await?;
        let (ns, name) = split_fqn(table_fqn);
        let location = format!("{}/{ns}/{name}", self.warehouse);
        let meta = table_metadata(location, schema, partition, properties)?;
        let metadata_location = MetadataLocation::try_new_with_metadata(&meta)?;
        meta.write_to(&self.file_io, &metadata_location).await?;
        let metadata_location = metadata_location.to_string();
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
        let meta = TableMetadata::read_from(&self.file_io, &location).await?;
        Ok((location, meta))
    }

    /// Builds the next metadata version for `op` on top of `base` (pure apart from new files).
    async fn apply(
        &self,
        base: TableMetadata,
        base_location: &str,
        op: &CommitOp,
    ) -> Result<TableMetadata, LakeError> {
        let snapshot_id = (uuid::Uuid::new_v4().as_u64_pair().0 & i64::MAX as u64) as i64;
        let builder = |meta: TableMetadata| meta.into_builder(Some(base_location.to_owned()));
        let head_of = |branch: &str| base.snapshot_for_ref(branch).cloned();
        let (branch, patch, snapshot) = match op {
            CommitOp::FastAppend {
                branch,
                added_files,
                properties_patch,
            } => {
                let head = head_of(branch);
                let kept = current_manifests(&self.file_io, head.as_deref()).await?;
                let summary = (Operation::Append, (0, 0));
                let snap = self
                    .snapshot(
                        &base,
                        head.as_deref(),
                        snapshot_id,
                        kept,
                        added_files,
                        summary,
                    )
                    .await?;
                (branch, Some(properties_patch), snap)
            }
            CommitOp::OverwritePartitions {
                branch,
                partition_filter,
                base_snapshot_id,
                replacement_files,
                properties_patch,
            } => {
                let head = head_of(branch);
                let matches = |spec_id, f: &DataFile| partition_filter.matches(&base, spec_id, f);
                if let Some(from) = base_snapshot_id {
                    self.validate_unchanged_since(&base, head.as_deref(), *from, matches)
                        .await?;
                }
                let (manifests, deleted) = self
                    .rewrite_matched(&base, head.as_deref(), snapshot_id, matches)
                    .await?;
                let summary = (Operation::Overwrite, deleted);
                let snap = self
                    .snapshot(
                        &base,
                        head.as_deref(),
                        snapshot_id,
                        manifests,
                        replacement_files,
                        summary,
                    )
                    .await?;
                (branch, Some(properties_patch), snap)
            }
            CommitOp::ReplaceFiles {
                branch,
                files_to_delete,
                files_to_add,
            } => {
                let head = head_of(branch);
                let doomed: HashSet<&str> = files_to_delete.iter().map(String::as_str).collect();
                let (manifests, deleted) = self
                    .rewrite_matched(&base, head.as_deref(), snapshot_id, |_, f| {
                        doomed.contains(f.file_path())
                    })
                    .await?;
                if deleted.0 != doomed.len() as u64 {
                    return Err(LakeError::SemanticConflict(format!(
                        "only {} of {} files to replace are live on `{branch}`",
                        deleted.0,
                        doomed.len()
                    )));
                }
                let summary = (Operation::Replace, deleted);
                let snap = self
                    .snapshot(
                        &base,
                        head.as_deref(),
                        snapshot_id,
                        manifests,
                        files_to_add,
                        summary,
                    )
                    .await?;
                (branch, None, snap)
            }
            CommitOp::SetSnapshotTag {
                tag_name,
                snapshot_id,
                max_ref_age_ms,
            } => {
                if tag_name.is_empty() || tag_name == MAIN_BRANCH {
                    return Err(LakeError::InvalidRefName(tag_name.clone()));
                }
                require_snapshot(&base, *snapshot_id)?;
                let retention = SnapshotRetention::Tag {
                    max_ref_age_ms: Some(*max_ref_age_ms),
                };
                let tag = SnapshotReference::new(*snapshot_id, retention);
                return Ok(builder(base).set_ref(tag_name, tag)?.build()?.metadata);
            }
            CommitOp::RollbackMainToSnapshot {
                expected_current_snapshot_id,
                target_snapshot_id,
            } => {
                if base.current_snapshot_id() != Some(*expected_current_snapshot_id) {
                    return Err(LakeError::SnapshotMismatch {
                        expected: *expected_current_snapshot_id,
                        actual: base.current_snapshot_id(),
                    });
                }
                require_snapshot(&base, *target_snapshot_id)?;
                let retention = retention_of(&refs(&base)?, MAIN_BRANCH);
                let main = SnapshotReference::new(*target_snapshot_id, retention);
                return Ok(builder(base).set_ref(MAIN_BRANCH, main)?.build()?.metadata);
            }
            CommitOp::CreateBranch {
                branch,
                snapshot_id,
            } => {
                if branch.is_empty() || refs(&base)?.contains_key(branch) {
                    return Err(LakeError::InvalidRefName(branch.clone()));
                }
                require_snapshot(&base, *snapshot_id)?;
                let retention = SnapshotRetention::branch(None, None, None);
                let new = SnapshotReference::new(*snapshot_id, retention);
                return Ok(builder(base).set_ref(branch, new)?.build()?.metadata);
            }
            CommitOp::FastForwardBranch { target, source } => {
                let refs = refs(&base)?;
                let to = (refs.get(source))
                    .ok_or_else(|| LakeError::RefNotFound(source.clone()))?
                    .snapshot_id;
                if refs.get(target).is_some_and(|r| !r.is_branch()) {
                    return Err(LakeError::InvalidRefName(target.clone()));
                }
                if let Some(from) = refs.get(target)
                    && !lineage(&base, Some(to)).any(|s| s.snapshot_id() == from.snapshot_id)
                {
                    return Err(LakeError::NotFastForward {
                        target: target.clone(),
                        from: source.clone(),
                    });
                }
                let moved = SnapshotReference::new(to, retention_of(&refs, target));
                return Ok(builder(base).set_ref(target, moved)?.build()?.metadata);
            }
            CommitOp::DropBranch { branch } => {
                let tag = refs(&base)?.get(branch).is_some_and(|r| !r.is_branch());
                if branch == MAIN_BRANCH || tag {
                    return Err(LakeError::InvalidRefName(branch.clone()));
                }
                return Ok(builder(base).remove_ref(branch).build()?.metadata);
            }
        };
        let mut next = builder(base);
        if let Some(patch) = patch.filter(|p| !p.is_empty()) {
            next = next.set_properties(patch.clone().into_iter().collect())?;
        }
        Ok(next
            .set_branch_snapshot(snapshot, branch)?
            .build()?
            .metadata)
    }

    /// Fails if any snapshot after `from` up to `head` added or deleted a file `matches` selects,
    /// or if `from` is not an ancestor of `head` at all.
    async fn validate_unchanged_since(
        &self,
        meta: &TableMetadata,
        head: Option<&Snapshot>,
        from: i64,
        matches: impl Fn(i32, &DataFile) -> bool,
    ) -> Result<(), LakeError> {
        for snap in lineage(meta, head.map(Snapshot::snapshot_id)) {
            let id = snap.snapshot_id();
            if id == from {
                return Ok(());
            }
            for mf in manifest_files(&self.file_io, snap).await? {
                if mf.added_snapshot_id != id {
                    continue; // carried over from an older snapshot
                }
                for e in manifest_entries(&self.file_io, &mf).await? {
                    if e.status != ManifestStatus::Existing
                        && matches(mf.partition_spec_id, &e.data_file)
                    {
                        return Err(LakeError::SemanticConflict(format!(
                            "snapshot {id} changed `{}` after base snapshot {from}",
                            e.data_file.file_path()
                        )));
                    }
                }
            }
        }
        Err(LakeError::SemanticConflict(format!(
            "base snapshot {from} is not an ancestor of the branch head"
        )))
    }

    /// Rewrites only manifests holding a matched live file: matches become DELETED, the rest EXISTING.
    async fn rewrite_matched(
        &self,
        meta: &TableMetadata,
        head: Option<&Snapshot>,
        snapshot_id: i64,
        matches: impl Fn(i32, &DataFile) -> bool,
    ) -> Result<(Vec<ManifestFile>, (u64, u64)), LakeError> {
        let mut manifests = Vec::new();
        let mut deleted = (0, 0);
        for mf in current_manifests(&self.file_io, head).await? {
            let mut live = manifest_entries(&self.file_io, &mf).await?;
            live.retain(|e| e.status != ManifestStatus::Deleted);
            let spec_id = mf.partition_spec_id;
            if !live.iter().any(|e| matches(spec_id, &e.data_file)) {
                manifests.push(mf); // untouched partitions: reuse the manifest as-is
                continue;
            }
            let mut writer = self.manifest_writer(meta, snapshot_id, spec_id)?;
            for e in live {
                let seq = e.sequence_number.unwrap_or(mf.sequence_number);
                let file_seq = e.file_sequence_number.unwrap_or(seq);
                let df = e.data_file.clone();
                if matches(spec_id, &df) {
                    deleted.0 += 1;
                    deleted.1 += df.record_count();
                    writer.add_delete_file(df, seq, Some(file_seq))?;
                } else {
                    let added_by = e.snapshot_id.unwrap_or(mf.added_snapshot_id);
                    writer.add_existing_file(df, added_by, seq, Some(file_seq))?;
                }
            }
            manifests.push(writer.write_manifest_file().await?);
        }
        Ok((manifests, deleted))
    }

    fn manifest_writer(
        &self,
        meta: &TableMetadata,
        snapshot_id: i64,
        spec_id: i32,
    ) -> Result<iceberg::spec::ManifestWriter, LakeError> {
        let spec = meta
            .partition_spec_by_id(spec_id)
            .ok_or_else(|| LakeError::InvalidBatch(format!("unknown partition spec {spec_id}")))?;
        let path = format!(
            "{}/metadata/{}-m0.avro",
            meta.location(),
            uuid::Uuid::new_v4()
        );
        let output = self.file_io.new_output(path)?;
        let schema = meta.current_schema().clone();
        Ok(
            ManifestWriterBuilder::new(output, Some(snapshot_id), schema, (**spec).clone())
                .build_v2_data(),
        )
    }

    /// Writes the ADDED manifest (default spec) plus the manifest list; returns the child of `head`.
    async fn snapshot(
        &self,
        meta: &TableMetadata,
        head: Option<&Snapshot>,
        snapshot_id: i64,
        mut manifests: Vec<ManifestFile>,
        added: &[DataFile],
        (operation, (deleted_files, deleted_records)): (Operation, (u64, u64)),
    ) -> Result<Snapshot, LakeError> {
        let seq = meta.next_sequence_number();
        if !added.is_empty() {
            let spec_id = meta.default_partition_spec_id();
            let mut writer = self.manifest_writer(meta, snapshot_id, spec_id)?;
            for f in added {
                writer.add_file(f.clone(), seq)?;
            }
            manifests.insert(0, writer.write_manifest_file().await?);
        }
        let parent = head.map(Snapshot::snapshot_id);
        let list_path = format!(
            "{}/metadata/snap-{snapshot_id}-{}.avro",
            meta.location(),
            uuid::Uuid::new_v4()
        );
        let out = self.file_io.new_output(&list_path)?.writer().await?;
        let mut list = ManifestListWriter::v2(out, snapshot_id, parent, seq);
        list.add_manifests(manifests.into_iter())?;
        list.close().await?;

        let prev_total = |key: &str| -> u64 {
            head.and_then(|s| s.summary().additional_properties.get(key)?.parse().ok())
                .unwrap_or(0)
        };
        let added_files = added.len() as u64;
        let added_records: u64 = added.iter().map(DataFile::record_count).sum();
        // Saturating: an external writer may have omitted the optional totals on the parent.
        let total_files =
            (prev_total("total-data-files") + added_files).saturating_sub(deleted_files);
        let total_records =
            (prev_total("total-records") + added_records).saturating_sub(deleted_records);
        let additional_properties: HashMap<String, String> = [
            ("added-data-files", added_files),
            ("added-records", added_records),
            ("deleted-data-files", deleted_files),
            ("deleted-records", deleted_records),
            ("total-data-files", total_files),
            ("total-records", total_records),
            ("total-delete-files", 0),
            ("total-position-deletes", 0),
            ("total-equality-deletes", 0),
        ]
        .into_iter()
        .map(|(k, v)| (k.to_owned(), v.to_string()))
        .collect();
        let now_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| d.as_millis() as i64);
        Ok(Snapshot::builder()
            .with_snapshot_id(snapshot_id)
            .with_parent_snapshot_id(parent)
            .with_sequence_number(seq)
            .with_timestamp_ms(now_ms.max(meta.last_updated_ms()))
            .with_manifest_list(list_path)
            .with_summary(Summary {
                operation,
                additional_properties,
            })
            .with_schema_id(meta.current_schema_id())
            .build())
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
        let branch = op.reported_branch();
        for attempt in 0..=MAX_CAS_RETRIES {
            // Every attempt re-reads the latest pointer and rebuilds manifests on top of it.
            let (base_location, base) = self.load_table(table_fqn).await?;
            let next = self.apply(base, &base_location, &op).await?;
            // The version derives from the current pointer, so it rises even after the log is trimmed.
            let location = MetadataLocation::from_str(&base_location)?
                .try_with_new_metadata(&next)?
                .with_next_version();
            next.write_to(&self.file_io, &location).await?;
            let metadata_location = location.to_string();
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
                    snapshot_id: next.snapshot_for_ref(branch).map(|s| s.snapshot_id()),
                    attempts: attempt + 1,
                });
            }
            if attempt < MAX_CAS_RETRIES {
                let draw = self.jitter.fetch_add(1, Ordering::Relaxed);
                tokio::time::sleep(full_jitter_backoff(draw, attempt)).await;
            }
        }
        Err(LakeError::CommitConflict(table_fqn.to_owned()))
    }
}

/// Fresh v2 metadata with hidden partition transforms named after their source columns.
pub fn table_metadata(
    location: String,
    schema: Schema,
    partition: &[(&str, Transform)],
    properties: BTreeMap<String, String>,
) -> Result<TableMetadata, LakeError> {
    for id in 1..=schema.highest_field_id() {
        let ty = schema.field_by_id(id).map(|f| f.field_type.as_ref());
        if let Some(Type::Primitive(PrimitiveType::Decimal { precision, scale })) = ty
            && (!(1..=38).contains(precision) || scale > precision)
        {
            let msg = format!("field {id} is decimal({precision},{scale})");
            return Err(LakeError::InvalidDecimal(msg));
        }
    }
    let mut spec = UnboundPartitionSpec::builder();
    for (col, transform) in partition {
        let field = schema
            .field_by_name(col)
            .ok_or_else(|| LakeError::InvalidTransform(format!("unknown column `{col}`")))?;
        let name = match transform {
            Transform::Identity => (*col).to_owned(),
            Transform::Bucket(0) | Transform::Truncate(0) => {
                return Err(LakeError::InvalidTransform(format!(
                    "{transform} on `{col}`"
                )));
            }
            Transform::Bucket(n) => format!("{col}_bucket_{n}"),
            Transform::Truncate(w) => format!("{col}_trunc_{w}"),
            other => format!("{col}_{other}"),
        };
        if transform.result_type(&field.field_type).is_err() {
            return Err(LakeError::UnsupportedPartitionType((*col).to_owned()));
        }
        spec = spec.add_partition_field(field.id, name, *transform)?;
    }
    let builder = TableMetadataBuilder::new(
        schema,
        spec.build(),
        SortOrder::unsorted_order(),
        location,
        FormatVersion::V2,
        properties.into_iter().collect(),
    )?;
    Ok(builder.build()?.metadata)
}

fn split_fqn(table_fqn: &str) -> (&str, &str) {
    table_fqn.rsplit_once('.').unwrap_or(("", table_fqn))
}

/// Boundary check: refs may only point at snapshots recorded in `meta`.
fn require_snapshot(meta: &TableMetadata, id: i64) -> Result<(), LakeError> {
    meta.snapshot_by_id(id)
        .map(|_| ())
        .ok_or(LakeError::SnapshotNotFound(id))
}

/// `head` and its ancestors, newest first; bounded so corrupt parent cycles terminate.
fn lineage(meta: &TableMetadata, head: Option<i64>) -> impl Iterator<Item = &Snapshot> {
    let parent = |s: &&Snapshot| {
        meta.snapshot_by_id(s.parent_snapshot_id()?)
            .map(AsRef::as_ref)
    };
    let first = head
        .and_then(|id| meta.snapshot_by_id(id))
        .map(AsRef::as_ref);
    std::iter::successors(first, parent).take(meta.snapshots().count())
}

/// All refs of `meta`; iceberg 0.11 exposes them only through the serialised metadata.
fn refs(meta: &TableMetadata) -> Result<HashMap<String, SnapshotReference>, LakeError> {
    let mut json = serde_json::to_value(meta)?;
    Ok(serde_json::from_value(json["refs"].take())?)
}

/// Keeps a ref's existing retention when it is re-pointed; new branches get the defaults.
fn retention_of(refs: &HashMap<String, SnapshotReference>, name: &str) -> SnapshotRetention {
    (refs.get(name)).map_or(SnapshotRetention::branch(None, None, None), |r| {
        r.retention.clone()
    })
}

/// Branch-head manifests minus DELETED-only ones, which belong solely to the snapshot that wrote them.
async fn current_manifests(
    file_io: &FileIO,
    head: Option<&Snapshot>,
) -> Result<Vec<ManifestFile>, LakeError> {
    let Some(s) = head else {
        return Ok(Vec::new());
    };
    let mut manifests = manifest_files(file_io, s).await?;
    manifests.retain(|m| m.has_added_files() || m.has_existing_files());
    Ok(manifests)
}
