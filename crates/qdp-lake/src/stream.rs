//! Stream-table hot path on the lake side: 15-minute WAL → Iceberg `StreamAppend` compaction and the
//! 72h metadata maintenance loop (snapshot expiry, manifest / daily sorted data rewrite, WAL GC).
//!
//! Exactly-once rests on the snapshot summary watermark (see `qdp_catalog::stream_wal`): a fold of
//! segments `(H, H']` commits `qdp.wal-hw = H'` atomically with the data files, and only afterwards
//! back-fills the derived `stream_wal_segments` status used by GC. A crash in between is healed by the
//! next run, which re-marks everything at or below the committed watermark.

use std::time::Duration;

use arrow::array::{ArrayRef, BooleanArray, RecordBatch};
use arrow::compute::take_record_batch;
use arrow::compute::{SortColumn, concat_batches, filter_record_batch, lexsort_to_indices};
use arrow::datatypes::{DataType, Field, Schema as ArrowSchema};
use arrow::row::{RowConverter, SortField as RowField};
use iceberg::arrow::arrow_schema_to_schema_auto_assign_ids;
use iceberg::spec::{NullOrder, SortDirection, SortField, SortOrder, Transform};
use object_store::ObjectStoreExt;
use qdp_catalog::{
    CatalogStore, StreamTableSpec, WalSegment, check_contiguous, read_wal_segment,
    wal_high_watermark,
};

use crate::{
    CommitOp, ExpireSnapshotsOptions, LakeError, ParquetWriteOptions, RewriteDataFilesOptions,
    RewriteManifestsOptions, RollingPartitionedWriter, SqlLakeCommitter, WriterRole, arrow_schema,
};

/// Default compaction cadence (ADR-0002 D4: ~96 snapshots per table per day).
pub const DEFAULT_STREAM_COMMIT_INTERVAL: Duration = Duration::from_secs(15 * 60);
/// Default per-fold bounds so backlog recovery advances without materializing an unbounded tail.
pub const DEFAULT_MAX_SEGMENTS_PER_FOLD: usize = 64;
pub const DEFAULT_MAX_BYTES_PER_FOLD: u64 = 128 << 20;

/// Creates a stream table: `day(event_time)` partitions, primary-key sort order and `spec` properties.
/// Arrow `UInt64` columns are stored as Iceberg `long`.
pub async fn create_stream_table(
    committer: &SqlLakeCommitter,
    role: WriterRole,
    table_fqn: &str,
    arrow: &ArrowSchema,
    spec: &StreamTableSpec,
) -> Result<String, LakeError> {
    let fields: Vec<Field> = (arrow.fields().iter())
        .map(|f| match f.data_type() {
            DataType::UInt64 => f.as_ref().clone().with_data_type(DataType::Int64),
            _ => f.as_ref().clone(),
        })
        .collect();
    let schema = arrow_schema_to_schema_auto_assign_ids(&ArrowSchema::new(fields))?;
    let mut order = SortOrder::builder();
    order.with_order_id(1);
    for name in &spec.primary_key {
        let f = (schema.field_by_name(name))
            .ok_or_else(|| LakeError::InvalidBatch(format!("unknown key column `{name}`")))?;
        order.with_sort_field(SortField {
            source_id: f.id,
            transform: Transform::Identity,
            direction: SortDirection::Ascending,
            null_order: NullOrder::First,
        });
    }
    let order = order.build(&schema)?;
    let part = [(spec.event_time_col.as_str(), Transform::Day)];
    let props = spec.to_properties();
    (committer.create_table_with_sort_order(role, table_fqn, schema, &part, order, props)).await
}

/// One committed fold of WAL segments into the lake.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StreamCompaction {
    pub snapshot_id: i64,
    pub prev_wal_hw: i64,
    pub wal_hw: i64,
    pub segments: usize,
    pub rows: usize,
    pub data_files: Vec<String>,
}

/// Folds a bounded contiguous prefix of pending WAL segments into one `StreamAppend` snapshot.
#[derive(Clone)]
pub struct StreamWalCompactor {
    committer: SqlLakeCommitter,
    role: WriterRole,
    write: ParquetWriteOptions,
    max_segments_per_fold: usize,
    max_bytes_per_fold: u64,
}

impl StreamWalCompactor {
    pub fn new(committer: SqlLakeCommitter, role: WriterRole) -> Self {
        Self {
            committer,
            role,
            write: ParquetWriteOptions::default(),
            max_segments_per_fold: DEFAULT_MAX_SEGMENTS_PER_FOLD,
            max_bytes_per_fold: DEFAULT_MAX_BYTES_PER_FOLD,
        }
    }

    pub fn with_fold_limits(mut self, max_segments: usize, max_bytes: u64) -> Self {
        self.max_segments_per_fold = max_segments.max(1);
        self.max_bytes_per_fold = max_bytes.max(1);
        self
    }

    fn store(&self) -> CatalogStore {
        CatalogStore::from_pool(self.committer.pool().clone())
    }

    /// Point-reads a bounded prefix of segments `seq > H(head)` through the index (zero `LIST`),
    /// drops exact duplicate `(primary key, revision)` rows, writes key-sorted Parquet with full
    /// column statistics and commits `StreamAppend`; `None` when nothing is pending.
    pub async fn compact_once(
        &self,
        table_fqn: &str,
        now_us: i64,
    ) -> Result<Option<StreamCompaction>, LakeError> {
        self.committer
            .authorize(self.role, table_fqn, false)
            .await?;
        let (store, (_, meta)) = (self.store(), self.committer.load_table(table_fqn).await?);
        let spec = StreamTableSpec::from_properties(meta.properties()).ok_or_else(|| {
            LakeError::InvalidBatch(format!("`{table_fqn}` is not a stream table"))
        })?;
        let head = meta.current_snapshot();
        let hw = wal_high_watermark(head.map(AsRef::as_ref));
        if let Some(h) = head {
            store
                .mark_wal_compacted(table_fqn, hw, h.snapshot_id(), now_us)
                .await?;
        }
        let all = store.wal_segments_after(table_fqn, hw, None).await?;
        check_contiguous(hw, &all)?;
        let mut take = 0usize;
        let mut bytes = 0u64;
        for s in &all {
            let n = s.byte_size.max(0) as u64;
            if take > 0
                && (take >= self.max_segments_per_fold
                    || bytes.saturating_add(n) > self.max_bytes_per_fold)
            {
                break;
            }
            take += 1;
            bytes = bytes.saturating_add(n);
        }
        let segs = &all[..take];
        let Some(last) = segs.last().map(|s| s.seq) else {
            return Ok(None);
        };
        let target = arrow_schema(meta.current_schema())?;
        let mut batches = Vec::new();
        for s in segs {
            let (os, path) = self.committer.registry().resolve(&s.uri)?;
            batches.extend(read_wal_segment(os.as_ref(), &path, s, &target).await?);
        }
        let rows = dedupe_sorted(&concat_batches(&target, &batches)?, &spec)?;
        let mut opts = self.write.clone();
        opts.sort_columns.clone_from(&spec.primary_key);
        opts.bitemporal = Some((spec.event_time_col.clone(), spec.available_at_col.clone()));
        let mut w = RollingPartitionedWriter::try_new(self.committer.registry(), &meta, &opts)?;
        w.write(&rows).await?;
        let files = w.close().await?;
        let data_files = files.iter().map(|f| f.file_path().to_owned()).collect();
        let op = CommitOp::StreamAppend {
            added_files: files,
            prev_wal_hw: hw,
            wal_hw: last,
        };
        let spec_id = Some(meta.default_partition_spec_id());
        let done = self
            .committer
            .commit_with_spec(self.role, table_fqn, op, spec_id)
            .await?;
        let sid = done.snapshot_id.unwrap_or_default();
        store
            .mark_wal_compacted(table_fqn, last, sid, now_us)
            .await?;
        Ok(Some(StreamCompaction {
            snapshot_id: sid,
            prev_wal_hw: hw,
            wal_hw: last,
            segments: segs.len(),
            rows: rows.num_rows(),
            data_files,
        }))
    }
}

/// Sorts by `(primary key, revision)` and keeps the first row of each identical key (at-least-once
/// redelivery); distinct revisions stay as separate bitemporal rows.
fn dedupe_sorted(b: &RecordBatch, spec: &StreamTableSpec) -> Result<RecordBatch, LakeError> {
    let names = spec.primary_key.iter().chain([&spec.revision_col]);
    let col = |n: &String| {
        b.column_by_name(n)
            .cloned()
            .ok_or_else(|| LakeError::InvalidBatch(format!("missing key column `{n}`")))
    };
    let keys = names.map(col).collect::<Result<Vec<ArrayRef>, _>>()?;
    let sort: Vec<_> = (keys.iter())
        .map(|c| SortColumn {
            values: c.clone(),
            options: None,
        })
        .collect();
    let idx = lexsort_to_indices(&sort, None)?;
    let fields = keys.iter().map(|c| RowField::new(c.data_type().clone()));
    let conv = RowConverter::new(fields.collect())?;
    let sorted_keys = (keys.iter())
        .map(|c| arrow::compute::take(c, &idx, None))
        .collect::<Result<Vec<_>, _>>()?;
    let rows = conv.convert_columns(&sorted_keys)?;
    let keep: BooleanArray = (0..rows.num_rows())
        .map(|i| Some(i == 0 || rows.row(i) != rows.row(i - 1)))
        .collect();
    Ok(filter_record_batch(&take_record_batch(b, &idx)?, &keep)?)
}

/// Stream-table retention: 72h snapshots, a GC safety window for compacted WAL segments (longer than
/// any in-flight query pinned to an older snapshot) and a bounded metadata log.
#[derive(Debug, Clone)]
pub struct StreamMaintenancePolicy {
    pub snapshot_retention: Duration,
    pub wal_gc_safety_window: Duration,
    pub previous_versions_max: usize,
    pub rewrite_data_file_target_bytes: usize,
}

impl Default for StreamMaintenancePolicy {
    fn default() -> Self {
        Self {
            snapshot_retention: Duration::from_secs(72 * 3600),
            wal_gc_safety_window: Duration::from_secs(3600),
            previous_versions_max: 16,
            rewrite_data_file_target_bytes: 128 << 20,
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct StreamMaintenanceReport {
    pub expired_snapshots: usize,
    pub rewritten_manifests: usize,
    pub rewritten_data_files: usize,
    pub deleted_wal_segments: usize,
}

/// Periodic stream-table maintainer; `daily` additionally runs `rewrite_manifests` and the sorted
/// `rewrite_data_files` compaction.
#[derive(Clone)]
pub struct StreamTableMaintainer {
    committer: SqlLakeCommitter,
    role: WriterRole,
    policy: StreamMaintenancePolicy,
}

impl StreamTableMaintainer {
    pub fn new(
        committer: SqlLakeCommitter,
        role: WriterRole,
        policy: StreamMaintenancePolicy,
    ) -> Self {
        Self {
            committer,
            role,
            policy,
        }
    }

    pub async fn run(
        &self,
        table_fqn: &str,
        now_us: i64,
        daily: bool,
    ) -> Result<StreamMaintenanceReport, LakeError> {
        let (m, p, role) = (self.committer.maintainer(), &self.policy, self.role);
        let mut rep = StreamMaintenanceReport::default();
        if daily {
            let o =
                RewriteDataFilesOptions::with_target_file_size(p.rewrite_data_file_target_bytes);
            rep.rewritten_data_files = m
                .rewrite_data_files(role, table_fqn, &o)
                .await?
                .rewritten_files_count;
            let o = RewriteManifestsOptions::default();
            rep.rewritten_manifests = m
                .rewrite_manifests(role, table_fqn, &o)
                .await?
                .rewritten_manifests_count;
        }
        let o = ExpireSnapshotsOptions {
            max_snapshot_age_ms: p.snapshot_retention.as_millis() as i64,
            previous_versions_max: Some(p.previous_versions_max),
            ..Default::default()
        };
        rep.expired_snapshots = m
            .expire_snapshots(role, table_fqn, &o)
            .await?
            .expired_snapshot_ids
            .len();
        rep.deleted_wal_segments = self.gc_wal(table_fqn, now_us).await?;
        Ok(rep)
    }

    /// Validation boundary ③: before an object is deleted the segment must be `COMPACTED`, past the
    /// safety window and at or below the current snapshot's watermark; then object, then index row.
    async fn gc_wal(&self, table_fqn: &str, now_us: i64) -> Result<usize, LakeError> {
        let store = CatalogStore::from_pool(self.committer.pool().clone());
        let cutoff = now_us.saturating_sub(self.policy.wal_gc_safety_window.as_micros() as i64);
        let (_, meta) = self.committer.load_table(table_fqn).await?;
        let hw = wal_high_watermark(meta.current_snapshot().map(AsRef::as_ref));
        let segs = store.wal_gc_candidates(table_fqn, cutoff).await?;
        for s in &segs {
            let safe =
                |s: &WalSegment| s.compacted && s.compacted_at_us.is_some_and(|t| t <= cutoff);
            if !safe(s) || s.seq > hw {
                return Err(LakeError::SemanticConflict(format!(
                    "refusing to GC WAL segment {} seq {} (compacted={}, watermark {hw})",
                    s.uri, s.seq, s.compacted
                )));
            }
            let (os, path) = self.committer.registry().resolve(&s.uri)?;
            match os.delete(&path).await {
                Ok(()) | Err(object_store::Error::NotFound { .. }) => {}
                Err(e) => return Err(e.into()),
            }
            store.delete_wal_segment(table_fqn, s.seq).await?;
        }
        Ok(segs.len())
    }
}
