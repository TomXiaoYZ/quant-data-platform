//! Single-writer partition-atomic committer over a SQL `iceberg_tables` catalog (G0 protocol).
//!
//! Iceberg v2 metadata, manifests and manifest lists are built and serialised by iceberg-rust; this
//! module owns the writer authorisation, conflict validation, copy-on-write rewrites, branch refs
//! (write-audit-publish) and the full-jitter CAS loop.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::future::Future;
use std::str::FromStr;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use chrono::Utc;
use iceberg::MetadataLocation;
use iceberg::io::FileIO;
use iceberg::spec::{
    DataFile, FormatVersion, Literal, MAIN_BRANCH, ManifestEntry, ManifestFile, ManifestListWriter,
    ManifestStatus, ManifestWriterBuilder, Operation, PrimitiveType, Schema, Snapshot,
    SnapshotReference, SnapshotRetention, SortOrder, Summary, TableMetadata, TableMetadataBuilder,
    Transform, Type, UnboundPartitionSpec,
};
use qdp_catalog::{CatalogDbConfig, CatalogPool, with_backend};
use qdp_core::TimestampUs;

use crate::maintenance::LakeMaintainer;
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
const EVENT_SQL: &str = "INSERT INTO table_commit_events (table_fqn, snapshot_id, parent_snapshot_id, \
     operation, writer_id, metadata_location, added_rows, added_files, added_bytes, cas_attempts, committed_at) \
     VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11) ON CONFLICT (table_fqn, snapshot_id) DO NOTHING";

/// Process identity checked against `catalog_table_owners.table_owner` and `writer_identities`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WriterRole {
    Runner,
    Worker,
    Control,
    Ingest,
    Etl,
    Maintainer,
}

impl WriterRole {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Runner => "qdp-runner",
            Self::Worker => "qdp-worker",
            Self::Control => "qdp-control",
            Self::Ingest => "qdp-ingest",
            Self::Etl => "qdp-etl",
            Self::Maintainer => "qdp-maintainer",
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

/// Conflict check of an overwrite against the branch state its writer read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OverwriteValidation {
    /// Blind overwrite: whatever the matched partitions hold at commit time is replaced.
    Unchecked,
    /// Any file added or deleted in a matched partition after this snapshot is a `SemanticConflict`
    /// (Iceberg `validateNoConflictingDataFiles`); `None` means the writer read an empty branch.
    Since(Option<i64>),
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
    /// Stream-table append on `main` folding WAL segments `(prev_wal_hw, wal_hw]`: the snapshot summary
    /// records `wal_hw` under `qdp.wal-hw`, so the WAL binding swaps atomically with the CAS pointer.
    /// `SemanticConflict` unless the head still records `prev_wal_hw` (no double-fold on races).
    StreamAppend {
        added_files: Vec<DataFile>,
        prev_wal_hw: i64,
        wal_hw: i64,
    },
    /// Copy-on-write: matched live files become DELETED(2) entries, replacements ADDED(1); zero delete files.
    OverwritePartitions {
        branch: String,
        partition_filter: PartitionPredicate,
        validation: OverwriteValidation,
        replacement_files: Vec<DataFile>,
        properties_patch: BTreeMap<String, String>,
    },
    /// Compaction: `files_to_delete` must be distinct, non-empty and all live on the branch head, else
    /// `SemanticConflict` before anything is written.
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
    /// New branch at an existing snapshot; existing ref names and `main` are rejected (an empty `main`
    /// is first published with `FastForwardBranch`).
    CreateBranch { branch: String, snapshot_id: i64 },
    /// Zero-copy publish: moves branch `target` to the head of branch `source` iff `target` is its
    /// ancestor; a missing `target` is created.
    FastForwardBranch { target: String, source: String },
    /// Removes a branch ref (snapshots stay until expiry); `main` cannot be dropped.
    DropBranch { branch: String },
}

impl CommitOp {
    /// The branch a data operation writes a snapshot to.
    fn data_branch(&self) -> Option<&str> {
        match self {
            Self::FastAppend { branch, .. }
            | Self::OverwritePartitions { branch, .. }
            | Self::ReplaceFiles { branch, .. } => Some(branch),
            Self::StreamAppend { .. } => Some(MAIN_BRANCH),
            _ => None,
        }
    }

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

/// Snapshot operation, `(deleted files, deleted records)` and an optional summary key override.
pub(crate) struct SummarySpec(Operation, (u64, u64), Option<(&'static str, String)>);
impl From<(Operation, (u64, u64))> for SummarySpec {
    fn from((op, deleted): (Operation, (u64, u64))) -> Self {
        Self(op, deleted, None)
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

/// Structured payload recorded into `table_commit_events` after a snapshot-creating CAS succeeds.
#[derive(Debug, Clone, Default)]
pub(crate) struct CommitEvent {
    pub snapshot_id: i64,
    pub parent_snapshot_id: Option<i64>,
    pub operation: &'static str,
    pub added_rows: i64,
    pub added_files: i64,
    pub added_bytes: i64,
}

/// Committer backed by SQLite or PostgreSQL through `qdp-catalog`'s [`CatalogPool`].
#[derive(Clone)]
pub struct SqlLakeCommitter {
    pool: CatalogPool,
    catalog_name: String,
    warehouse: String,
    registry: ObjectStoreRegistry,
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
        let pool = CatalogDbConfig::new(database_url).connect().await?;
        Ok(Self::from_pool(pool, catalog_name, warehouse))
    }

    /// Reuses an existing `qdp-catalog` connection pool with the process-wide `ObjectStoreRegistry`.
    pub fn from_pool(pool: CatalogPool, catalog_name: &str, warehouse: &str) -> Self {
        let registry = ObjectStoreRegistry::shared();
        let file_io = registry.file_io();
        Self {
            pool,
            catalog_name: catalog_name.to_owned(),
            warehouse: warehouse.trim_end_matches('/').to_owned(),
            registry,
            file_io,
            jitter: Arc::new(AtomicU64::new(uuid::Uuid::new_v4().as_u64_pair().0)),
        }
    }

    /// Makes the retry delays reproducible: the n-th backoff draws `full_jitter_backoff(seed + n, ..)`.
    pub fn with_backoff_seed(self, seed: u64) -> Self {
        Self {
            jitter: Arc::new(AtomicU64::new(seed)),
            ..self
        }
    }

    pub fn pool(&self) -> &CatalogPool {
        &self.pool
    }

    pub fn registry(&self) -> &ObjectStoreRegistry {
        &self.registry
    }

    /// The pooled `object_store`-backed I/O every metadata, manifest and data file goes through.
    pub fn file_io(&self) -> &FileIO {
        &self.file_io
    }

    /// Returns the maintenance engine bound to this committer and its catalog pool.
    pub fn maintainer(&self) -> LakeMaintainer {
        LakeMaintainer::new(self.clone())
    }

    pub async fn close(&self) {
        with_backend!(self, |pool| { pool.close().await });
    }

    pub(crate) async fn authorize(
        &self,
        role: WriterRole,
        table_fqn: &str,
        allow_maintainer: bool,
    ) -> Result<(), LakeError> {
        let owner: Option<String> = with_backend!(self, |pool| {
            sqlx::query_scalar("SELECT table_owner FROM catalog_table_owners WHERE table_fqn = $1")
                .bind(table_fqn)
                .fetch_optional(pool)
                .await?
        });
        let denied = || LakeError::UnauthorizedWriter {
            table: table_fqn.to_owned(),
            role: role.as_str().to_owned(),
        };
        let owner = owner.ok_or_else(denied)?;
        if owner == role.as_str() {
            return Ok(());
        }
        if allow_maintainer && role == WriterRole::Maintainer {
            let active: Option<String> = with_backend!(self, |pool| {
                sqlx::query_scalar(
                    "SELECT writer_id FROM writer_identities \
                     WHERE writer_id = $1 AND kind = 'internal'",
                )
                .bind(role.as_str())
                .fetch_optional(pool)
                .await?
            });
            if active.is_some() {
                return Ok(());
            }
        }
        Err(denied())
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
        self.create_table_with_sort_order(
            caller_role,
            table_fqn,
            schema,
            partition,
            SortOrder::unsorted_order(),
            properties,
        )
        .await
    }

    /// Registers a new empty table declaring a default [`SortOrder`]; returns its metadata URI.
    pub async fn create_table_with_sort_order(
        &self,
        caller_role: WriterRole,
        table_fqn: &str,
        schema: Schema,
        partition: &[(&str, Transform)],
        sort_order: SortOrder,
        properties: BTreeMap<String, String>,
    ) -> Result<String, LakeError> {
        self.authorize(caller_role, table_fqn, false).await?;
        let (ns, name) = split_fqn(table_fqn);
        let location = format!("{}/{ns}/{name}", self.warehouse);
        let meta =
            table_metadata_with_sort_order(location, schema, partition, sort_order, properties)?;
        let metadata_location = MetadataLocation::try_new_with_metadata(&meta)?;
        meta.write_to(&self.file_io, &metadata_location).await?;
        let metadata_location = metadata_location.to_string();
        let inserted = with_backend!(self, |pool| {
            sqlx::query(
                "INSERT INTO iceberg_tables (catalog_name, table_namespace, table_name, metadata_location, \
                 previous_metadata_location, iceberg_type) VALUES ($1, $2, $3, $4, NULL, 'TABLE') \
                 ON CONFLICT DO NOTHING",
            )
            .bind(&self.catalog_name)
            .bind(ns)
            .bind(name)
            .bind(&metadata_location)
            .execute(pool)
            .await?
            .rows_affected()
        });
        if inserted == 0 {
            return Err(LakeError::TableExists(table_fqn.to_owned()));
        }
        Ok(metadata_location)
    }

    /// Current catalog pointer and the metadata it references.
    pub async fn load_table(&self, table_fqn: &str) -> Result<(String, TableMetadata), LakeError> {
        let (ns, name) = split_fqn(table_fqn);
        let location: String = with_backend!(self, |pool| {
            sqlx::query_scalar(
                "SELECT metadata_location FROM iceberg_tables \
                 WHERE catalog_name = $1 AND table_namespace = $2 AND table_name = $3",
            )
            .bind(&self.catalog_name)
            .bind(ns)
            .bind(name)
            .fetch_one(pool)
            .await?
        });
        let meta = TableMetadata::read_from(&self.file_io, &location).await?;
        Ok((location, meta))
    }

    /// Runs the full-jitter CAS loop, committing pointer swap and `table_commit_events` in one tx.
    pub(crate) async fn commit_cas<F, Fut, T>(
        &self,
        caller_role: WriterRole,
        table_fqn: &str,
        mut build_next: F,
    ) -> Result<Option<(String, u32, T)>, LakeError>
    where
        F: FnMut(TableMetadata, String) -> Fut,
        Fut: Future<Output = Result<Option<(TableMetadata, Option<CommitEvent>, T)>, LakeError>>,
    {
        let (ns, name) = split_fqn(table_fqn);
        for attempt in 0..=MAX_CAS_RETRIES {
            let (base_location, base) = self.load_table(table_fqn).await?;
            let Some((next, event, payload)) = build_next(base, base_location.clone()).await?
            else {
                return Ok(None);
            };
            // The version derives from the current pointer, so it rises even after the log is trimmed.
            let location = MetadataLocation::from_str(&base_location)?
                .try_with_new_metadata(&next)?
                .with_next_version();
            next.write_to(&self.file_io, &location).await?;
            let metadata_location = location.to_string();
            let swapped = with_backend!(self, |pool, c| {
                let mut tx = pool.begin_with(c::BEGIN_WRITE).await?;
                let rows = sqlx::query(CAS_SQL)
                    .bind(&metadata_location)
                    .bind(&base_location)
                    .bind(&self.catalog_name)
                    .bind(ns)
                    .bind(name)
                    .execute(&mut *tx)
                    .await?
                    .rows_affected();
                if rows == 1
                    && let Some(ev) = &event
                {
                    let ts = c::ts(TimestampUs::from_datetime_utc(Utc::now()))?;
                    sqlx::query(EVENT_SQL)
                        .bind(table_fqn)
                        .bind(ev.snapshot_id)
                        .bind(ev.parent_snapshot_id)
                        .bind(ev.operation)
                        .bind(caller_role.as_str())
                        .bind(&metadata_location)
                        .bind(ev.added_rows)
                        .bind(ev.added_files)
                        .bind(ev.added_bytes)
                        .bind((attempt + 1) as i32)
                        .bind(ts)
                        .execute(&mut *tx)
                        .await?;
                }
                tx.commit().await?;
                rows
            });
            if swapped == 1 {
                return Ok(Some((metadata_location, attempt + 1, payload)));
            }
            if attempt < MAX_CAS_RETRIES {
                let draw = self.jitter.fetch_add(1, Ordering::Relaxed);
                tokio::time::sleep(full_jitter_backoff(draw, attempt)).await;
            }
        }
        Err(LakeError::CommitConflict(table_fqn.to_owned()))
    }

    /// Builds the next metadata version for `op` on top of `base` (pure apart from new files).
    async fn apply(
        &self,
        base: TableMetadata,
        base_location: &str,
        op: &CommitOp,
    ) -> Result<(TableMetadata, Option<CommitEvent>), LakeError> {
        let snapshot_id = new_snapshot_id();
        let builder = |meta: TableMetadata| meta.into_builder(Some(base_location.to_owned()));
        let head_of = |branch: &str| base.snapshot_for_ref(branch).cloned();
        let refs = refs(&base)?;
        if let Some(branch) = op.data_branch() {
            writable_branch(&refs, branch)?;
        }
        let (branch, patch, snapshot, event) = match op {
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
                let ev = commit_event(&snap, "append", added_files);
                (branch.as_str(), Some(properties_patch), snap, ev)
            }
            CommitOp::StreamAppend {
                added_files,
                prev_wal_hw,
                wal_hw,
            } => {
                let head = head_of(MAIN_BRANCH);
                let cur = qdp_catalog::wal_high_watermark(head.as_deref());
                if cur != *prev_wal_hw || wal_hw <= prev_wal_hw {
                    return Err(LakeError::SemanticConflict(format!(
                        "WAL high watermark is {cur}, expected {prev_wal_hw} below {wal_hw}"
                    )));
                }
                let kept = current_manifests(&self.file_io, head.as_deref()).await?;
                let hw = Some((qdp_catalog::WAL_HW_SUMMARY_KEY, wal_hw.to_string()));
                let snap = self
                    .snapshot(
                        &base,
                        head.as_deref(),
                        snapshot_id,
                        kept,
                        added_files,
                        SummarySpec(Operation::Append, (0, 0), hw),
                    )
                    .await?;
                let ev = commit_event(&snap, "append", added_files);
                (MAIN_BRANCH, None, snap, ev)
            }
            CommitOp::OverwritePartitions {
                branch,
                partition_filter,
                validation,
                replacement_files,
                properties_patch,
            } => {
                let head = head_of(branch);
                let matches = |spec_id, f: &DataFile| partition_filter.matches(&base, spec_id, f);
                if let OverwriteValidation::Since(from) = validation {
                    self.validate_unchanged_since(&base, head.as_deref(), *from, matches)
                        .await?;
                }
                let live = self.live_manifests(head.as_deref()).await?;
                let (manifests, deleted) = self
                    .rewrite_matched(&base, live, snapshot_id, matches)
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
                let ev = commit_event(&snap, "overwrite", replacement_files);
                (branch.as_str(), Some(properties_patch), snap, ev)
            }
            CommitOp::ReplaceFiles {
                branch,
                files_to_delete,
                files_to_add,
            } => {
                let head = head_of(branch);
                let doomed: HashSet<&str> = files_to_delete.iter().map(String::as_str).collect();
                if doomed.is_empty() || doomed.len() != files_to_delete.len() {
                    return Err(LakeError::SemanticConflict(format!(
                        "files to replace must be non-empty and distinct, got {} paths ({} distinct)",
                        files_to_delete.len(),
                        doomed.len()
                    )));
                }
                // The whole live set is checked before any rewritten manifest reaches storage.
                let live = self.live_manifests(head.as_deref()).await?;
                let found = (live.iter().flat_map(|(_, es)| es))
                    .filter(|e| doomed.contains(e.data_file.file_path()))
                    .count();
                if found != doomed.len() {
                    return Err(LakeError::SemanticConflict(format!(
                        "only {found} of {} files to replace are live on `{branch}`",
                        doomed.len()
                    )));
                }
                let (manifests, deleted) = self
                    .rewrite_matched(&base, live, snapshot_id, |_, f| {
                        doomed.contains(f.file_path())
                    })
                    .await?;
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
                let ev = commit_event(&snap, "replace", files_to_add);
                (branch.as_str(), None, snap, ev)
            }
            CommitOp::SetSnapshotTag {
                tag_name,
                snapshot_id,
                max_ref_age_ms,
            } => {
                let branch = refs.get(tag_name).is_some_and(SnapshotReference::is_branch);
                if tag_name.is_empty() || tag_name == MAIN_BRANCH || branch {
                    return Err(LakeError::InvalidRefName(tag_name.clone()));
                }
                require_snapshot(&base, *snapshot_id)?;
                let retention = SnapshotRetention::Tag {
                    max_ref_age_ms: Some(*max_ref_age_ms),
                };
                let tag = SnapshotReference::new(*snapshot_id, retention);
                return Ok((
                    builder(base).set_ref(tag_name, tag)?.build()?.metadata,
                    None,
                ));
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
                let retention = retention_of(&refs, MAIN_BRANCH);
                let main = SnapshotReference::new(*target_snapshot_id, retention);
                return Ok((
                    builder(base).set_ref(MAIN_BRANCH, main)?.build()?.metadata,
                    None,
                ));
            }
            CommitOp::CreateBranch {
                branch,
                snapshot_id,
            } => {
                if branch.is_empty() || branch == MAIN_BRANCH || refs.contains_key(branch) {
                    return Err(LakeError::InvalidRefName(branch.clone()));
                }
                require_snapshot(&base, *snapshot_id)?;
                let retention = SnapshotRetention::branch(None, None, None);
                let new = SnapshotReference::new(*snapshot_id, retention);
                return Ok((builder(base).set_ref(branch, new)?.build()?.metadata, None));
            }
            CommitOp::FastForwardBranch { target, source } => {
                writable_branch(&refs, target)?;
                let from =
                    (refs.get(source)).ok_or_else(|| LakeError::RefNotFound(source.clone()))?;
                if !from.is_branch() {
                    return Err(LakeError::InvalidRefName(source.clone()));
                }
                let to = from.snapshot_id;
                if let Some(from) = refs.get(target)
                    && !lineage(&base, Some(to)).any(|s| s.snapshot_id() == from.snapshot_id)
                {
                    return Err(LakeError::NotFastForward {
                        target: target.clone(),
                        from: source.clone(),
                    });
                }
                let moved = SnapshotReference::new(to, retention_of(&refs, target));
                return Ok((
                    builder(base).set_ref(target, moved)?.build()?.metadata,
                    None,
                ));
            }
            CommitOp::DropBranch { branch } => {
                writable_branch(&refs, branch)?;
                if branch == MAIN_BRANCH {
                    return Err(LakeError::InvalidRefName(branch.clone()));
                }
                if !refs.contains_key(branch) {
                    return Err(LakeError::RefNotFound(branch.clone()));
                }
                return Ok((builder(base).remove_ref(branch).build()?.metadata, None));
            }
        };
        let mut next = builder(base);
        if let Some(patch) = patch.filter(|p| !p.is_empty()) {
            next = next.set_properties(patch.clone().into_iter().collect())?;
        }
        let meta = next
            .set_branch_snapshot(snapshot, branch)?
            .build()?
            .metadata;
        Ok((meta, Some(event)))
    }

    /// Fails if any snapshot after `from` (the whole lineage when `None`) up to `head` added or
    /// deleted a file `matches` selects, if `from` is not an ancestor of `head`, or if expired
    /// snapshots leave an empty base unprovable.
    async fn validate_unchanged_since(
        &self,
        meta: &TableMetadata,
        head: Option<&Snapshot>,
        from: Option<i64>,
        matches: impl Fn(i32, &DataFile) -> bool,
    ) -> Result<(), LakeError> {
        let mut oldest = head;
        for snap in lineage(meta, head.map(Snapshot::snapshot_id)) {
            oldest = Some(snap);
            let id = snap.snapshot_id();
            if from == Some(id) {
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
                            "snapshot {id} changed `{}` after base snapshot {from:?}",
                            e.data_file.file_path()
                        )));
                    }
                }
            }
        }
        match (from, oldest.and_then(Snapshot::parent_snapshot_id)) {
            (None, None) => Ok(()),
            (None, Some(gone)) => Err(LakeError::SemanticConflict(format!(
                "branch history is truncated at expired snapshot {gone}; an empty base is unprovable"
            ))),
            (Some(from), _) => Err(LakeError::SemanticConflict(format!(
                "base snapshot {from} is not an ancestor of the branch head"
            ))),
        }
    }

    /// Branch-head manifests with their non-DELETED entries, read before anything is written.
    pub(crate) async fn live_manifests(
        &self,
        head: Option<&Snapshot>,
    ) -> Result<Vec<(ManifestFile, Vec<Arc<ManifestEntry>>)>, LakeError> {
        let mut out = Vec::new();
        for mf in current_manifests(&self.file_io, head).await? {
            let mut live = manifest_entries(&self.file_io, &mf).await?;
            live.retain(|e| e.status != ManifestStatus::Deleted);
            out.push((mf, live));
        }
        Ok(out)
    }

    /// Rewrites only manifests holding a matched live file: matches become DELETED, the rest EXISTING.
    async fn rewrite_matched(
        &self,
        meta: &TableMetadata,
        live_manifests: Vec<(ManifestFile, Vec<Arc<ManifestEntry>>)>,
        snapshot_id: i64,
        matches: impl Fn(i32, &DataFile) -> bool,
    ) -> Result<(Vec<ManifestFile>, (u64, u64)), LakeError> {
        let mut manifests = Vec::new();
        let mut deleted = (0, 0);
        for (mf, live) in live_manifests {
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

    pub(crate) fn manifest_writer(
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
    /// `qdp.*` summary keys (the WAL high watermark) carry over from `head` unless `patch` sets them.
    pub(crate) async fn snapshot(
        &self,
        meta: &TableMetadata,
        head: Option<&Snapshot>,
        snapshot_id: i64,
        mut manifests: Vec<ManifestFile>,
        added: &[DataFile],
        summary: impl Into<SummarySpec>,
    ) -> Result<Snapshot, LakeError> {
        let SummarySpec(operation, (deleted_files, deleted_records), patch) = summary.into();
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
        let mut additional_properties: HashMap<String, String> = [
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
        let inherited = head.iter().flat_map(|s| &s.summary().additional_properties);
        for (k, v) in inherited.filter(|(k, _)| k.starts_with("qdp.")) {
            additional_properties.insert(k.clone(), v.clone());
        }
        additional_properties.extend(patch.map(|(k, v)| (k.to_owned(), v)));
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
    pub(crate) async fn commit_with_spec(
        &self,
        caller_role: WriterRole,
        table_fqn: &str,
        op: CommitOp,
        expected_spec_id: Option<i32>,
    ) -> Result<CommittedSnapshot, LakeError> {
        let allow_maint = matches!(op, CommitOp::ReplaceFiles { .. });
        self.authorize(caller_role, table_fqn, allow_maint).await?;
        let branch = op.reported_branch().to_owned();
        let (metadata_location, attempts, snapshot_id) = self
            .commit_cas(caller_role, table_fqn, |base, base_location| {
                let op = op.clone();
                let branch = branch.clone();
                async move {
                    if let Some(want) = expected_spec_id
                        && base.default_partition_spec_id() != want
                    {
                        return Err(LakeError::SemanticConflict(format!(
                            "default partition spec changed from {want} to {}",
                            base.default_partition_spec_id()
                        )));
                    }
                    let (next, event) = self.apply(base, &base_location, &op).await?;
                    let snap = next.snapshot_for_ref(&branch).map(|s| s.snapshot_id());
                    Ok(Some((next, event, snap)))
                }
            })
            .await?
            .ok_or_else(|| LakeError::CommitConflict(table_fqn.to_owned()))?;
        Ok(CommittedSnapshot {
            metadata_location,
            snapshot_id,
            attempts,
        })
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
        self.commit_with_spec(caller_role, table_fqn, op, None)
            .await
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

/// Fresh v2 metadata with hidden partition transforms and an explicit default [`SortOrder`].
pub fn table_metadata_with_sort_order(
    location: String,
    schema: Schema,
    partition: &[(&str, Transform)],
    sort_order: SortOrder,
    properties: BTreeMap<String, String>,
) -> Result<TableMetadata, LakeError> {
    let meta = table_metadata(location, schema, partition, properties)?;
    if sort_order.is_unsorted() {
        return Ok(meta);
    }
    Ok(meta
        .into_builder(None)
        .add_sort_order(sort_order)?
        .set_default_sort_order(-1)?
        .build()?
        .metadata)
}

pub(crate) fn new_snapshot_id() -> i64 {
    (uuid::Uuid::new_v4().as_u64_pair().0 & i64::MAX as u64) as i64
}

fn commit_event(snap: &Snapshot, operation: &'static str, added: &[DataFile]) -> CommitEvent {
    CommitEvent {
        snapshot_id: snap.snapshot_id(),
        parent_snapshot_id: snap.parent_snapshot_id(),
        operation,
        added_rows: added.iter().map(DataFile::record_count).sum::<u64>() as i64,
        added_files: added.len() as i64,
        added_bytes: added.iter().map(DataFile::file_size_in_bytes).sum::<u64>() as i64,
    }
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
pub(crate) fn lineage(meta: &TableMetadata, head: Option<i64>) -> impl Iterator<Item = &Snapshot> {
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
pub(crate) fn refs(meta: &TableMetadata) -> Result<HashMap<String, SnapshotReference>, LakeError> {
    let mut json = serde_json::to_value(meta)?;
    Ok(serde_json::from_value(json["refs"].take())?)
}

/// Boundary check: snapshots and branch moves need a non-empty name that is not a tag.
pub(crate) fn writable_branch(
    refs: &HashMap<String, SnapshotReference>,
    name: &str,
) -> Result<(), LakeError> {
    if name.is_empty() || refs.get(name).is_some_and(|r| !r.is_branch()) {
        return Err(LakeError::InvalidRefName(name.to_owned()));
    }
    Ok(())
}

/// Keeps a ref's existing retention when it is re-pointed; new branches get the defaults.
fn retention_of(refs: &HashMap<String, SnapshotReference>, name: &str) -> SnapshotRetention {
    (refs.get(name)).map_or(SnapshotRetention::branch(None, None, None), |r| {
        r.retention.clone()
    })
}

/// Branch-head manifests minus DELETED-only ones, which belong solely to the snapshot that wrote them.
pub(crate) async fn current_manifests(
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
