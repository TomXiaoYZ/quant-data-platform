//! Lakehouse table maintenance engine: snapshot expiry, grace-period orphan GC,
//! manifest compaction and sort-aware data file compaction.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use arrow::array::{Array, ArrayRef, RecordBatch, StructArray, new_null_array};
use arrow::compute::{
    SortColumn, SortOptions, concat_batches, lexsort_to_indices, take_record_batch,
};
use arrow::datatypes::{DataType, Field, Fields, SchemaRef};
use chrono::{DateTime, Utc};
use futures::TryStreamExt;
use iceberg::spec::{
    DataFile, MAIN_BRANCH, ManifestFile, ManifestStatus, NullOrder, Operation, Schema,
    SnapshotRetention, SortDirection, SortOrder, StructType, TableMetadata, TableProperties,
    Transform, Type,
};
use iceberg::transform::create_transform_function;
use object_store::ObjectStoreExt;
use object_store::path::Path as ObjPath;
use parquet::arrow::PARQUET_FIELD_ID_META_KEY;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use qdp_catalog::with_backend;
use url::Url;

use crate::committer::{
    CommitEvent, current_manifests, lineage, new_snapshot_id, refs, writable_branch,
};
use crate::writer::conform;
use crate::{
    CommitOp, LakeError, ParquetWriteOptions, RollingPartitionedWriter, SqlLakeCommitter,
    WriterRole, arrow_schema, manifest_entries, manifest_files,
};

/// Default orphan GC grace period (72 hours, ADR-0002 D4).
pub const DEFAULT_ORPHAN_RETENTION: Duration = Duration::from_secs(72 * 3600);
/// Minimum orphan GC grace period unless `allow_short_retention` is set (1 hour).
pub const MIN_ORPHAN_RETENTION: Duration = Duration::from_secs(3600);
const SORT_WRITE_CHUNK_ROWS: usize = 8_192;
const BYTES_PER_MANIFEST_ENTRY: usize = 2_048;

#[derive(Debug, Clone)]
pub struct ExpireSnapshotsOptions {
    pub max_snapshot_age_ms: i64,
    pub min_snapshots_to_keep: usize,
    pub pinned_snapshot_ids: HashSet<i64>,
    pub previous_versions_max: Option<usize>,
    pub now_ms: Option<i64>,
}
impl Default for ExpireSnapshotsOptions {
    fn default() -> Self {
        Self {
            max_snapshot_age_ms: DEFAULT_ORPHAN_RETENTION.as_millis() as i64,
            min_snapshots_to_keep: 1,
            pinned_snapshot_ids: HashSet::new(),
            previous_versions_max: None,
            now_ms: None,
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ExpireSnapshotsReport {
    pub metadata_location: String,
    pub expired_snapshot_ids: Vec<i64>,
    pub expired_refs: Vec<String>,
    pub retained_snapshot_count: usize,
    pub pruned_metadata_log_entries: usize,
    pub attempts: u32,
}

#[derive(Debug, Clone)]
pub struct RemoveOrphanFilesOptions {
    pub older_than: Duration,
    pub dry_run: bool,
    pub allow_short_retention: bool,
    pub now: Option<DateTime<Utc>>,
}
impl Default for RemoveOrphanFilesOptions {
    fn default() -> Self {
        Self {
            older_than: DEFAULT_ORPHAN_RETENTION,
            dry_run: true,
            allow_short_retention: false,
            now: None,
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RemoveOrphanFilesReport {
    pub dry_run: bool,
    pub orphan_files: Vec<String>,
    pub deleted_files: Vec<String>,
    pub skipped_within_grace_period: usize,
    pub reclaimed_bytes: u64,
}

#[derive(Debug, Clone)]
pub struct RewriteManifestsOptions {
    pub branch: String,
    pub target_manifest_size_bytes: usize,
    pub min_manifests_to_rewrite: usize,
}
impl Default for RewriteManifestsOptions {
    fn default() -> Self {
        Self {
            branch: MAIN_BRANCH.to_owned(),
            target_manifest_size_bytes: 8 << 20,
            min_manifests_to_rewrite: 2,
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RewriteManifestsReport {
    pub metadata_location: Option<String>,
    pub snapshot_id: Option<i64>,
    pub rewritten_manifests_count: usize,
    pub added_manifests_count: usize,
    pub attempts: u32,
}

#[derive(Debug, Clone)]
pub struct RewriteDataFilesOptions {
    pub branch: String,
    pub target_file_size_bytes: usize,
    pub min_file_size_bytes: u64,
    pub min_input_files: usize,
    pub write_options: ParquetWriteOptions,
}
impl Default for RewriteDataFilesOptions {
    fn default() -> Self {
        Self::with_target_file_size(128 << 20)
    }
}
impl RewriteDataFilesOptions {
    pub fn with_target_file_size(target_file_size_bytes: usize) -> Self {
        let min_file_size_bytes = ((target_file_size_bytes as u64).saturating_mul(3) / 4).max(1);
        Self {
            branch: MAIN_BRANCH.to_owned(),
            target_file_size_bytes,
            min_file_size_bytes,
            min_input_files: 2,
            write_options: ParquetWriteOptions::default(),
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RewriteDataFilesReport {
    pub metadata_location: Option<String>,
    pub snapshot_id: Option<i64>,
    pub partitions_rewritten: usize,
    pub rewritten_files_count: usize,
    pub added_files_count: usize,
    pub rewritten_bytes: u64,
    pub added_bytes: u64,
    pub attempts: u32,
}

/// Executes Iceberg v2 maintenance under `table_owner` or registered `qdp-maintainer`.
#[derive(Clone)]
pub struct LakeMaintainer {
    committer: SqlLakeCommitter,
}

impl LakeMaintainer {
    pub fn new(committer: SqlLakeCommitter) -> Self {
        Self { committer }
    }

    pub async fn expire_snapshots(
        &self,
        role: WriterRole,
        table_fqn: &str,
        opts: &ExpireSnapshotsOptions,
    ) -> Result<ExpireSnapshotsReport, LakeError> {
        self.committer.authorize(role, table_fqn, true).await?;
        let mut pinned = self.lineage_pins(table_fqn).await?;
        pinned.extend(&opts.pinned_snapshot_ids);
        let now_ms = opts.now_ms.unwrap_or_else(now_epoch_ms);
        let done = self
            .committer
            .commit_cas(role, table_fqn, |base, loc| {
                let p = &pinned;
                async move { apply_expire(base, loc, opts, p, now_ms) }
            })
            .await?;
        if let Some((loc, attempts, mut rep)) = done {
            (rep.metadata_location, rep.attempts) = (loc, attempts);
            return Ok(rep);
        }
        let (metadata_location, meta) = self.committer.load_table(table_fqn).await?;
        let retained_snapshot_count = meta.snapshots().count();
        Ok(ExpireSnapshotsReport {
            metadata_location,
            retained_snapshot_count,
            ..Default::default()
        })
    }

    pub async fn remove_orphan_files(
        &self,
        role: WriterRole,
        table_fqn: &str,
        opts: &RemoveOrphanFilesOptions,
    ) -> Result<RemoveOrphanFilesReport, LakeError> {
        self.committer.authorize(role, table_fqn, true).await?;
        if !opts.allow_short_retention && opts.older_than < MIN_ORPHAN_RETENTION {
            let (requested_secs, min_secs) =
                (opts.older_than.as_secs(), MIN_ORPHAN_RETENTION.as_secs());
            return Err(LakeError::UnsafeRetention {
                requested_secs,
                min_secs,
            });
        }
        let (meta_loc, meta) = self.committer.load_table(table_fqn).await?;
        let auth = store_authority(meta.location())?;
        let (store, root) = self.committer.registry().resolve(meta.location())?;
        let path_err = |r: String| LakeError::InvalidPath {
            path: meta.location().to_owned(),
            reason: r,
        };
        if root.as_ref().is_empty() {
            return Err(path_err("table location must not be a store root".into()));
        }
        let live = self.reachable_paths(&meta_loc, &meta, &auth).await?;
        let age =
            chrono::Duration::from_std(opts.older_than).map_err(|e| path_err(e.to_string()))?;
        let cutoff = opts.now.unwrap_or_else(Utc::now) - age;
        let mut rep = RemoveOrphanFilesReport {
            dry_run: opts.dry_run,
            ..Default::default()
        };
        let mut stream = store.list(Some(&root));
        while let Some(obj) = stream.try_next().await? {
            if !is_strictly_under(&root, &obj.location) || live.contains(&obj.location) {
                continue;
            }
            if obj.last_modified >= cutoff {
                rep.skipped_within_grace_period += 1;
                continue;
            }
            let uri = format!("{auth}/{}", obj.location);
            rep.orphan_files.push(uri.clone());
            if !opts.dry_run {
                match store.delete(&obj.location).await {
                    Ok(()) | Err(object_store::Error::NotFound { .. }) => {
                        rep.deleted_files.push(uri);
                        rep.reclaimed_bytes += obj.size;
                    }
                    Err(e) => return Err(e.into()),
                }
            }
        }
        rep.orphan_files.sort();
        rep.deleted_files.sort();
        Ok(rep)
    }

    pub async fn rewrite_manifests(
        &self,
        role: WriterRole,
        table_fqn: &str,
        opts: &RewriteManifestsOptions,
    ) -> Result<RewriteManifestsReport, LakeError> {
        self.committer.authorize(role, table_fqn, true).await?;
        let done = self
            .committer
            .commit_cas(role, table_fqn, |b, l| {
                self.apply_rewrite_manifests(b, l, opts)
            })
            .await?;
        Ok(
            done.map_or_else(RewriteManifestsReport::default, |(l, a, mut r)| {
                (r.metadata_location, r.attempts) = (Some(l), a);
                r
            }),
        )
    }

    async fn apply_rewrite_manifests(
        &self,
        base: TableMetadata,
        base_loc: String,
        opts: &RewriteManifestsOptions,
    ) -> Result<Option<(TableMetadata, Option<CommitEvent>, RewriteManifestsReport)>, LakeError>
    {
        writable_branch(&refs(&base)?, &opts.branch)?;
        let Some(head) = base.snapshot_for_ref(&opts.branch).cloned() else {
            return Ok(None);
        };
        let (io, target) = (
            self.committer.file_io(),
            opts.target_manifest_size_bytes as i64,
        );
        let (cands, mut kept): (Vec<_>, Vec<_>) = current_manifests(io, Some(&head))
            .await?
            .into_iter()
            .partition(|m| m.manifest_length < target || m.has_deleted_files());
        if cands.len() < opts.min_manifests_to_rewrite.max(1) {
            return Ok(None);
        }
        let rewritten_manifests_count = cands.len();
        let mut by_spec: BTreeMap<i32, Vec<ManifestFile>> = BTreeMap::new();
        for mf in cands {
            by_spec.entry(mf.partition_spec_id).or_default().push(mf);
        }
        let (sid, cap, mut added) = (
            new_snapshot_id(),
            (opts.target_manifest_size_bytes / BYTES_PER_MANIFEST_ENTRY).max(1),
            Vec::new(),
        );
        for (spec_id, mfs) in by_spec {
            let mut entries = Vec::new();
            for mf in mfs {
                for e in manifest_entries(io, &mf).await? {
                    if e.status != ManifestStatus::Deleted {
                        let by = e.snapshot_id.unwrap_or(mf.added_snapshot_id);
                        let seq = e.sequence_number.unwrap_or(mf.sequence_number);
                        let fseq = e.file_sequence_number.unwrap_or(seq);
                        let pk = format!("{:?}", e.data_file.partition());
                        entries.push((pk, e.data_file.clone(), by, seq, fseq));
                    }
                }
            }
            entries.sort_by(|a, b| a.0.cmp(&b.0).then(a.1.file_path().cmp(b.1.file_path())));
            for chunk in entries.chunks(cap) {
                let mut w = self.committer.manifest_writer(&base, sid, spec_id)?;
                for (_, df, by, seq, fseq) in chunk {
                    w.add_existing_file(df.clone(), *by, *seq, Some(*fseq))?;
                }
                added.push(w.write_manifest_file().await?);
            }
        }
        let added_manifests_count = added.len();
        kept.extend(added);
        let summary = (Operation::Replace, (0, 0));
        let snap = self
            .committer
            .snapshot(&base, Some(&head), sid, kept, &[], summary)
            .await?;
        let ev = CommitEvent {
            snapshot_id: sid,
            parent_snapshot_id: snap.parent_snapshot_id(),
            operation: "replace",
            ..Default::default()
        };
        let next = base
            .into_builder(Some(base_loc))
            .set_branch_snapshot(snap, &opts.branch)?
            .build()?
            .metadata;
        let rep = RewriteManifestsReport {
            snapshot_id: Some(sid),
            rewritten_manifests_count,
            added_manifests_count,
            ..Default::default()
        };
        Ok(Some((next, Some(ev), rep)))
    }

    pub async fn rewrite_data_files(
        &self,
        role: WriterRole,
        table_fqn: &str,
        opts: &RewriteDataFilesOptions,
    ) -> Result<RewriteDataFilesReport, LakeError> {
        self.committer.authorize(role, table_fqn, true).await?;
        let (_, meta) = self.committer.load_table(table_fqn).await?;
        writable_branch(&refs(&meta)?, &opts.branch)?;
        let Some(head) = meta.snapshot_for_ref(&opts.branch) else {
            return Ok(RewriteDataFilesReport::default());
        };
        let mut groups: BTreeMap<(i32, String), Vec<DataFile>> = BTreeMap::new();
        for (mf, live) in self.committer.live_manifests(Some(head)).await? {
            for e in live {
                if e.data_file.file_size_in_bytes() < opts.min_file_size_bytes {
                    let k = (
                        mf.partition_spec_id,
                        format!("{:?}", e.data_file.partition()),
                    );
                    groups.entry(k).or_default().push(e.data_file.clone());
                }
            }
        }
        let (min_files, max_bin) = (
            opts.min_input_files.max(1),
            (opts.target_file_size_bytes as u64).max(1),
        );
        let (mut partitions_rewritten, mut bins) = (0, Vec::new());
        for files in groups.into_values() {
            let packed = bin_pack(files, max_bin, min_files);
            if !packed.is_empty() {
                partitions_rewritten += 1;
                bins.extend(packed);
            }
        }
        if bins.is_empty() {
            return Ok(RewriteDataFilesReport::default());
        }
        let schema = arrow_schema(meta.current_schema())?;
        let sorting = parquet_sorting(meta.current_schema(), meta.default_sort_order());
        let mut wopts = opts.write_options.clone();
        wopts.target_file_size_bytes = opts.target_file_size_bytes;
        wopts.sort_columns.clear();

        let (mut to_del, mut to_add, mut rewritten_bytes) = (Vec::new(), Vec::new(), 0_u64);
        let (reg, io, ord) = (
            self.committer.registry(),
            self.committer.file_io(),
            meta.default_sort_order(),
        );
        for files in bins {
            let mut w = RollingPartitionedWriter::try_new_with_sorting(
                reg,
                &meta,
                &wopts,
                sorting.clone(),
            )?;
            let mut buf = Vec::new();
            for df in &files {
                to_del.push(df.file_path().to_owned());
                rewritten_bytes += df.file_size_in_bytes();
                let raw = io.new_input(df.file_path())?.read().await?;
                for batch in ParquetRecordBatchReaderBuilder::try_new(raw)?.build()? {
                    let batch = project_by_field_id(&batch?, &schema)?;
                    if ord.is_unsorted() {
                        w.write(&batch).await?;
                    } else if batch.num_rows() > 0 {
                        buf.push(batch);
                    }
                }
            }
            if !ord.is_unsorted() && !buf.is_empty() {
                let cat = concat_batches(&schema, &buf)?;
                let sorted = sort_batch(&cat, meta.current_schema(), ord)?;
                for off in (0..sorted.num_rows()).step_by(SORT_WRITE_CHUNK_ROWS) {
                    let len = SORT_WRITE_CHUNK_ROWS.min(sorted.num_rows() - off);
                    w.write(&sorted.slice(off, len)).await?;
                }
            }
            to_add.extend(w.close().await?);
        }
        let added_bytes = to_add.iter().map(DataFile::file_size_in_bytes).sum();
        let (rewritten_files_count, added_files_count) = (to_del.len(), to_add.len());
        let op = CommitOp::ReplaceFiles {
            branch: opts.branch.clone(),
            files_to_delete: to_del,
            files_to_add: to_add.clone(),
        };
        match self
            .committer
            .commit_with_spec(role, table_fqn, op, Some(meta.default_partition_spec_id()))
            .await
        {
            Ok(done) => Ok(RewriteDataFilesReport {
                metadata_location: Some(done.metadata_location),
                snapshot_id: done.snapshot_id,
                partitions_rewritten,
                rewritten_files_count,
                added_files_count,
                rewritten_bytes,
                added_bytes,
                attempts: done.attempts,
            }),
            Err(err) => {
                for df in &to_add {
                    let _ = io.delete(df.file_path()).await;
                }
                Err(err)
            }
        }
    }

    async fn lineage_pins(&self, table_fqn: &str) -> Result<HashSet<i64>, LakeError> {
        type LineageRow = (String, String, String, String, Option<i64>, Option<i64>);
        let sql = "SELECT src_kind, src_id, dst_kind, dst_id, valid_from_snapshot, valid_to_snapshot \
             FROM lineage_edges WHERE src_kind = 'snapshot' OR dst_kind = 'snapshot' \
             OR (src_kind = 'table' AND src_id = $1 AND (valid_from_snapshot IS NOT NULL OR valid_to_snapshot IS NOT NULL)) \
             OR (dst_kind = 'table' AND dst_id = $1 AND (valid_from_snapshot IS NOT NULL OR valid_to_snapshot IS NOT NULL))";
        let rows: Vec<LineageRow> = with_backend!(self.committer, |pool| {
            sqlx::query_as(sql).bind(table_fqn).fetch_all(pool).await?
        });
        let mut pins = HashSet::new();
        for (sk, sid, dk, did, from_s, to_s) in rows {
            if sk == "snapshot" {
                pins.extend(parse_pin(table_fqn, &sid));
            }
            if dk == "snapshot" {
                pins.extend(parse_pin(table_fqn, &did));
            }
            if (sk == "table" && sid == table_fqn) || (dk == "table" && did == table_fqn) {
                pins.extend(from_s.into_iter().chain(to_s));
            }
        }
        Ok(pins)
    }

    async fn reachable_paths(
        &self,
        meta_loc: &str,
        meta: &TableMetadata,
        auth: &str,
    ) -> Result<HashSet<ObjPath>, LakeError> {
        let (reg, io) = (self.committer.registry(), self.committer.file_io());
        let mut live = HashSet::new();
        let mut add = |uri: &str| -> Result<(), LakeError> {
            if store_authority(uri)? == auth {
                live.insert(reg.resolve(uri)?.1);
            }
            Ok(())
        };
        add(meta_loc)?;
        for e in meta.metadata_log() {
            add(&e.metadata_file)?;
        }
        for s in meta.statistics_iter() {
            add(&s.statistics_path)?;
        }
        for s in meta.partition_statistics_iter() {
            add(&s.statistics_path)?;
        }
        let mut seen = HashSet::new();
        for snap in meta.snapshots() {
            add(snap.manifest_list())?;
            for mf in manifest_files(io, snap).await? {
                add(&mf.manifest_path)?;
                if seen.insert(mf.manifest_path.clone()) {
                    for e in manifest_entries(io, &mf).await? {
                        if e.status != ManifestStatus::Deleted {
                            add(e.data_file.file_path())?;
                        }
                    }
                }
            }
        }
        Ok(live)
    }
}

fn apply_expire(
    base: TableMetadata,
    base_loc: String,
    opts: &ExpireSnapshotsOptions,
    pinned: &HashSet<i64>,
    now_ms: i64,
) -> Result<Option<(TableMetadata, Option<CommitEvent>, ExpireSnapshotsReport)>, LakeError> {
    let (mut active, mut expired_refs) = (Vec::new(), Vec::new());
    for (name, r) in refs(&base)? {
        let max_age = match &r.retention {
            SnapshotRetention::Tag { max_ref_age_ms } => *max_ref_age_ms,
            SnapshotRetention::Branch { max_ref_age_ms, .. } => *max_ref_age_ms,
        };
        let old = name != MAIN_BRANCH
            && max_age.is_some_and(|a| {
                base.snapshot_by_id(r.snapshot_id)
                    .is_some_and(|s| now_ms.saturating_sub(s.timestamp_ms()) > a)
            });
        if old {
            expired_refs.push(name);
        } else {
            active.push((name, r));
        }
    }
    expired_refs.sort();

    let mut keep = pinned.clone();
    keep.extend(base.current_snapshot_id());
    for (_, r) in &active {
        keep.insert(r.snapshot_id);
        if let SnapshotRetention::Branch {
            min_snapshots_to_keep,
            max_snapshot_age_ms,
            ..
        } = &r.retention
        {
            let min_k = min_snapshots_to_keep
                .map_or(opts.min_snapshots_to_keep, |n| n.max(1) as usize)
                .max(1);
            let max_a = max_snapshot_age_ms.unwrap_or(opts.max_snapshot_age_ms);
            for (idx, s) in lineage(&base, Some(r.snapshot_id)).enumerate() {
                if idx < min_k || now_ms.saturating_sub(s.timestamp_ms()) <= max_a {
                    keep.insert(s.snapshot_id());
                }
            }
        }
    }
    for s in base.snapshots() {
        if now_ms.saturating_sub(s.timestamp_ms()) <= opts.max_snapshot_age_ms {
            keep.insert(s.snapshot_id());
        }
    }
    let mut expired_ids: Vec<i64> = base
        .snapshots()
        .map(|s| s.snapshot_id())
        .filter(|id| !keep.contains(id))
        .collect();
    expired_ids.sort_unstable();

    let key = TableProperties::PROPERTY_METADATA_PREVIOUS_VERSIONS_MAX;
    let target_prop = opts.previous_versions_max.map(|m| m.max(1).to_string());
    let prop_changed = target_prop
        .as_deref()
        .is_some_and(|want| base.properties().get(key).map(String::as_str) != Some(want));
    let prev_max = opts
        .previous_versions_max
        .or_else(|| base.properties().get(key).and_then(|v| v.parse().ok()))
        .unwrap_or(TableProperties::PROPERTY_METADATA_PREVIOUS_VERSIONS_MAX_DEFAULT)
        .max(1);
    if !prop_changed
        && expired_ids.is_empty()
        && expired_refs.is_empty()
        && base.metadata_log().len() <= prev_max
    {
        return Ok(None);
    }

    let mut b = base.into_builder(Some(base_loc));
    if let Some(val) = target_prop {
        b = b.set_properties(HashMap::from([(key.to_owned(), val)]))?;
    }
    b = expired_refs.iter().fold(b, |b, n| b.remove_ref(n));
    b = expired_ids.iter().fold(b, |b, &id| {
        b.remove_statistics(id).remove_partition_statistics(id)
    });
    if !expired_ids.is_empty() {
        b = b.remove_snapshots(&expired_ids);
    }
    let built = b.build()?;
    let rep = ExpireSnapshotsReport {
        expired_snapshot_ids: expired_ids,
        expired_refs,
        retained_snapshot_count: built.metadata.snapshots().count(),
        pruned_metadata_log_entries: built.expired_metadata_logs.len(),
        ..Default::default()
    };
    Ok(Some((built.metadata, None, rep)))
}

fn bin_pack(files: Vec<DataFile>, max_bytes: u64, min_files: usize) -> Vec<Vec<DataFile>> {
    let (mut bins, mut cur, mut sz) = (Vec::new(), Vec::new(), 0_u64);
    for df in files {
        let len = df.file_size_in_bytes();
        if !cur.is_empty() && sz.saturating_add(len) > max_bytes {
            if cur.len() >= min_files {
                bins.push(cur);
            }
            (cur, sz) = (Vec::new(), 0);
        }
        sz = sz.saturating_add(len);
        cur.push(df);
    }
    if cur.len() >= min_files {
        bins.push(cur);
    }
    bins
}

fn project_by_field_id(batch: &RecordBatch, target: &SchemaRef) -> Result<RecordBatch, LakeError> {
    let cols = project_fields(
        batch.schema().fields(),
        batch.columns(),
        target.fields(),
        batch.num_rows(),
    )?;
    Ok(RecordBatch::try_new(target.clone(), cols)?)
}

fn project_fields(
    src: &Fields,
    cols: &[ArrayRef],
    dst: &Fields,
    rows: usize,
) -> Result<Vec<ArrayRef>, LakeError> {
    let fid = |f: &Field| {
        f.metadata()
            .get(PARQUET_FIELD_ID_META_KEY)?
            .parse::<i32>()
            .ok()
    };
    let by_id: HashMap<i32, usize> = src
        .iter()
        .enumerate()
        .filter_map(|(i, f)| fid(f).map(|id| (id, i)))
        .collect();
    dst.iter()
        .map(|d| {
            let idx = fid(d).map_or_else(
                || src.iter().position(|f| f.name() == d.name()),
                |id| by_id.get(&id).copied(),
            );
            match idx {
                Some(i) => match (d.data_type(), cols[i].data_type()) {
                    (DataType::Struct(df), DataType::Struct(sf)) => {
                        let sa = cols[i]
                            .as_any()
                            .downcast_ref::<StructArray>()
                            .ok_or_else(|| LakeError::InvalidBatch(d.name().clone()))?;
                        let kids = project_fields(sf, sa.columns(), df, rows)?;
                        Ok(
                            Arc::new(StructArray::try_new(df.clone(), kids, sa.nulls().cloned())?)
                                as ArrayRef,
                        )
                    }
                    _ => conform(d, &cols[i]),
                },
                None if d.is_nullable() => Ok(new_null_array(d.data_type(), rows)),
                None => Err(LakeError::InvalidBatch(format!("missing `{}`", d.name()))),
            }
        })
        .collect()
}

fn now_epoch_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as i64)
}

fn store_authority(uri: &str) -> Result<String, LakeError> {
    let u = Url::parse(uri)?;
    Ok(format!("{}://{}", u.scheme(), u.authority()))
}

fn is_strictly_under(root: &ObjPath, cand: &ObjPath) -> bool {
    let (rp, cp): (Vec<_>, Vec<_>) = (root.parts().collect(), cand.parts().collect());
    cp.len() > rp.len() && cp[..rp.len()] == rp[..]
}

fn parse_pin(table_fqn: &str, raw: &str) -> Option<i64> {
    let tail = |s| raw.strip_prefix(table_fqn)?.strip_prefix(s)?.parse().ok();
    raw.parse()
        .ok()
        .or_else(|| ['@', ':', '#'].into_iter().find_map(tail))
}

fn find_path(st: &StructType, id: i32, out: &mut Vec<String>) -> bool {
    for f in st.fields() {
        out.push(f.name.clone());
        if f.id == id || matches!(f.field_type.as_ref(), Type::Struct(n) if find_path(n, id, out)) {
            return true;
        }
        out.pop();
    }
    false
}

fn col_by_id(batch: &RecordBatch, schema: &Schema, id: i32) -> Result<ArrayRef, LakeError> {
    let mut path = Vec::new();
    if !find_path(schema.as_struct(), id, &mut path) {
        return Err(LakeError::InvalidBatch(format!("sort field {id} missing")));
    }
    let mut col = batch.column(batch.schema().index_of(&path[0])?).clone();
    for seg in &path[1..] {
        let sa = col
            .as_any()
            .downcast_ref::<StructArray>()
            .ok_or_else(|| LakeError::InvalidBatch(format!("non-struct `{seg}`")))?;
        col = sa
            .column_by_name(seg)
            .ok_or_else(|| LakeError::InvalidBatch(format!("missing `{seg}`")))?
            .clone();
    }
    Ok(col)
}

fn parquet_sorting(schema: &Schema, order: &SortOrder) -> Option<Vec<(String, bool, bool)>> {
    let mut cols = Vec::new();
    for sf in &order.fields {
        let mut path = Vec::new();
        let ok = sf.transform == Transform::Identity
            && find_path(schema.as_struct(), sf.source_id, &mut path);
        if !ok {
            break;
        }
        cols.push((
            path.join("."),
            sf.direction == SortDirection::Descending,
            sf.null_order == NullOrder::First,
        ));
    }
    (!cols.is_empty()).then_some(cols)
}

fn sort_batch(
    batch: &RecordBatch,
    schema: &Schema,
    order: &SortOrder,
) -> Result<RecordBatch, LakeError> {
    let cols: Vec<_> = order
        .fields
        .iter()
        .map(|sf| -> Result<_, LakeError> {
            let raw = col_by_id(batch, schema, sf.source_id)?;
            let values = match sf.transform {
                Transform::Identity => raw,
                _ => create_transform_function(&sf.transform)?.transform(raw)?,
            };
            let options = Some(SortOptions {
                descending: sf.direction == SortDirection::Descending,
                nulls_first: sf.null_order == NullOrder::First,
            });
            Ok(SortColumn { values, options })
        })
        .collect::<Result<_, _>>()?;
    Ok(take_record_batch(batch, &lexsort_to_indices(&cols, None)?)?)
}
