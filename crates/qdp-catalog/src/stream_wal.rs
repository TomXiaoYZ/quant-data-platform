//! 流表 1 分钟对象存储 WAL 段：Arrow IPC 编解码、读回校验与 `stream_wal_segments` 双后端索引。
//!
//! 冷热切换协议（Snapshot-Pinned Cutover）：段序号 `seq` 在表内单调且连续（登记事务内持表锁取
//! `MAX+1`，故 `n` 先于 `n+1` 可见）；每次合并入湖的 Iceberg 快照在 summary 写入
//! [`WAL_HW_SUMMARY_KEY`] = 已并入的最大段序号 `H`，它随 CAS 指针交换原子生效并被后续维护快照继承。
//! 钉在快照 `S` 的读者恰好读取 `seq > H(S)` 的段：钉在旧快照的在途查询仍读到刚并入新快照的段，
//! 钉在新快照的查询自动跳过；SQL 侧 `committed_snapshot_id` / `status` 只是供 GC 的派生索引。
//! 全程只按索引给出的精确 URI 点读，零 `LIST`。

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use arrow::array::{AsArray, RecordBatch};
use arrow::compute::{cast, max, min};
use arrow::datatypes::{DataType, Int64Type, SchemaRef};
use arrow::ipc::{reader::FileReader, writer::FileWriter};
use bytes::Bytes;
use object_store::{ObjectStore, ObjectStoreExt, path::Path};
use sha2::{Digest, Sha256};

use crate::{CatalogError, CatalogStore, with_backend};

/// Snapshot summary key: highest WAL `seq` folded into the table up to (and including) this snapshot.
pub const WAL_HW_SUMMARY_KEY: &str = "qdp.wal-hw";
const PROP_PK: &str = "qdp.stream.primary-key";
const PROP_REV: &str = "qdp.stream.revision-column";
const PROP_EVENT: &str = "qdp.stream.event-time-column";
const PROP_AVAIL: &str = "qdp.stream.available-at-column";
const COLS: &str = "table_fqn, shard, seq, object_path, row_count, byte_size, content_sha256, \
    idempotency_key, status, min_event_time_us, max_event_time_us, min_available_at_us, \
    max_available_at_us, committed_snapshot_id, compacted_at_us";
type Row = (
    String,
    i32,
    i64,
    String,
    i64,
    i64,
    String,
    Option<String>,
    String,
    Option<i64>,
    Option<i64>,
    Option<i64>,
    Option<i64>,
    Option<i64>,
    Option<i64>,
);

fn storage(e: impl std::fmt::Display) -> CatalogError {
    CatalogError::Storage(e.to_string())
}

/// Primary key and bitemporal columns of a stream table, persisted as Iceberg table properties.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StreamTableSpec {
    pub primary_key: Vec<String>,
    pub revision_col: String,
    pub event_time_col: String,
    pub available_at_col: String,
}

impl StreamTableSpec {
    /// Sealed-bar layout of `qdp-ingest`: one row per `(stream, open time, revision)`.
    pub fn sealed_bars() -> Self {
        let pk = [
            "source",
            "venue",
            "symbol",
            "interval_code",
            "event_time_us",
        ];
        Self {
            primary_key: pk.map(String::from).to_vec(),
            revision_col: "revision_seq".into(),
            event_time_col: "event_time_us".into(),
            available_at_col: "available_at_us".into(),
        }
    }
    pub fn to_properties(&self) -> BTreeMap<String, String> {
        BTreeMap::from([
            (PROP_PK.into(), self.primary_key.join(",")),
            (PROP_REV.into(), self.revision_col.clone()),
            (PROP_EVENT.into(), self.event_time_col.clone()),
            (PROP_AVAIL.into(), self.available_at_col.clone()),
        ])
    }
    /// `None` when the table is not a stream table.
    pub fn from_properties(p: &HashMap<String, String>) -> Option<Self> {
        Some(Self {
            primary_key: p.get(PROP_PK)?.split(',').map(String::from).collect(),
            revision_col: p.get(PROP_REV)?.clone(),
            event_time_col: p.get(PROP_EVENT)?.clone(),
            available_at_col: p.get(PROP_AVAIL)?.clone(),
        })
    }
}

/// `H(S)`: WAL high watermark recorded by snapshot `S` (`0` for an empty table).
pub fn wal_high_watermark(snapshot: Option<&iceberg::spec::Snapshot>) -> i64 {
    snapshot
        .and_then(|s| s.summary().additional_properties.get(WAL_HW_SUMMARY_KEY))
        .and_then(|v| v.parse().ok())
        .unwrap_or(0)
}

/// One immutable WAL segment; `seq`, `compacted`, `committed_snapshot_id` and `compacted_at_us` are
/// assigned by the index and ignored on registration.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WalSegment {
    pub table_fqn: String,
    pub shard: i32,
    pub seq: i64,
    pub uri: String,
    pub row_count: i64,
    pub byte_size: i64,
    pub sha256: String,
    pub idempotency_key: String,
    pub event_time_us: (i64, i64),
    pub available_at_us: (i64, i64),
    pub compacted: bool,
    pub committed_snapshot_id: Option<i64>,
    pub compacted_at_us: Option<i64>,
}

impl WalSegment {
    fn from_row(r: Row) -> Self {
        let b = |lo: Option<i64>, hi: Option<i64>| (lo.unwrap_or(i64::MIN), hi.unwrap_or(i64::MAX));
        Self {
            table_fqn: r.0,
            shard: r.1,
            seq: r.2,
            uri: r.3,
            row_count: r.4,
            byte_size: r.5,
            sha256: r.6.trim().to_owned(),
            idempotency_key: r.7.unwrap_or_default(),
            compacted: r.8 == "COMPACTED",
            event_time_us: b(r.9, r.10),
            available_at_us: b(r.11, r.12),
            committed_snapshot_id: r.13,
            compacted_at_us: r.14,
        }
    }
}

/// Serialized IPC file plus the digest and bounds the index records for it.
#[derive(Debug, Clone)]
pub struct EncodedWal {
    pub bytes: Bytes,
    pub sha256: String,
    pub row_count: i64,
    pub event_time_us: (i64, i64),
    pub available_at_us: (i64, i64),
}

fn bounds(batches: &[RecordBatch], col: &str) -> Result<(i64, i64), CatalogError> {
    let (mut lo, mut hi) = (i64::MAX, i64::MIN);
    for b in batches {
        let c = b
            .column_by_name(col)
            .ok_or_else(|| storage(format!("missing `{col}`")))?;
        let c = cast(c, &DataType::Int64)?;
        let a = c.as_primitive::<Int64Type>();
        lo = lo.min(min(a).unwrap_or(i64::MAX));
        hi = hi.max(max(a).unwrap_or(i64::MIN));
    }
    Ok((lo, hi))
}

/// Encodes same-schema batches as one Arrow IPC file and computes SHA-256 and time bounds.
pub fn encode_wal_segment(
    batches: &[RecordBatch],
    spec: &StreamTableSpec,
) -> Result<EncodedWal, CatalogError> {
    let schema = batches
        .first()
        .ok_or_else(|| storage("empty WAL segment"))?
        .schema();
    let mut w = FileWriter::try_new(Vec::new(), &schema)?;
    for b in batches {
        w.write(b)?;
    }
    let bytes = Bytes::from(w.into_inner()?);
    Ok(EncodedWal {
        sha256: hex::encode(Sha256::digest(&bytes)),
        row_count: batches.iter().map(|b| b.num_rows() as i64).sum(),
        event_time_us: bounds(batches, &spec.event_time_col)?,
        available_at_us: bounds(batches, &spec.available_at_col)?,
        bytes,
    })
}

/// Validation boundary ①: point-reads `seg` (never `LIST`), fails closed on a length / SHA-256
/// mismatch, and casts every `target` column by name (missing or incompatible columns are errors).
pub async fn read_wal_segment(
    store: &dyn ObjectStore,
    path: &Path,
    seg: &WalSegment,
    target: &SchemaRef,
) -> Result<Vec<RecordBatch>, CatalogError> {
    let bytes = store
        .get(path)
        .await
        .map_err(storage)?
        .bytes()
        .await
        .map_err(storage)?;
    let sha = hex::encode(Sha256::digest(&bytes));
    if bytes.len() as i64 != seg.byte_size || sha != seg.sha256 {
        return Err(storage(format!(
            "corrupt WAL segment {} seq {}: {} bytes sha256 {sha}, index records {} bytes sha256 {}",
            seg.uri,
            seg.seq,
            bytes.len(),
            seg.byte_size,
            seg.sha256
        )));
    }
    let mut out = Vec::new();
    for b in FileReader::try_new(std::io::Cursor::new(bytes), None)? {
        let b = b?;
        let cols = (target.fields().iter())
            .map(|f| {
                let c = b.column_by_name(f.name()).ok_or_else(|| {
                    storage(format!(
                        "WAL segment {} lacks column `{}`",
                        seg.uri,
                        f.name()
                    ))
                })?;
                Ok(cast(c, f.data_type())?)
            })
            .collect::<Result<Vec<_>, CatalogError>>()?;
        out.push(RecordBatch::try_new(Arc::clone(target), cols)?);
    }
    Ok(out)
}

/// Fails unless `segs` are exactly `after+1, after+2, ...` (a gap means GC'd or missing segments).
pub fn check_contiguous(after: i64, segs: &[WalSegment]) -> Result<(), CatalogError> {
    for (i, s) in segs.iter().enumerate() {
        if s.seq != after + 1 + i as i64 {
            return Err(storage(format!(
                "WAL segment gap on {}: expected seq {}, found {}",
                s.table_fqn,
                after + 1 + i as i64,
                s.seq
            )));
        }
    }
    Ok(())
}

impl CatalogStore {
    /// Validation boundary ②: registers an already-durable segment under the next table `seq`;
    /// a repeated `idempotency_key` returns the existing row.
    pub async fn register_wal_segment(&self, seg: &WalSegment) -> Result<WalSegment, CatalogError> {
        let bad = |m: &str| Err(CatalogError::InvalidArgument(format!("WAL segment: {m}")));
        let (e, a) = (seg.event_time_us, seg.available_at_us);
        if seg.uri.trim().is_empty() || seg.table_fqn.trim().is_empty() {
            return bad("empty table or uri");
        }
        if e.0 > e.1 || a.0 > a.1 || seg.row_count <= 0 || seg.sha256.len() != 64 {
            return bad("non-monotonic bounds, empty segment or bad sha256");
        }
        let find = format!(
            "SELECT {COLS} FROM stream_wal_segments WHERE table_fqn = $1 AND idempotency_key = $2"
        );
        let row: Row = with_backend!(self, |pool, c| {
            let mut tx = pool.begin_with(c::BEGIN_WRITE).await?;
            if let Some(lock) = c::lock_table("stream_wal_segments") {
                sqlx::query(&lock).execute(&mut *tx).await?;
            }
            let found: Option<Row> = (sqlx::query_as(&find).bind(&seg.table_fqn))
                .bind(&seg.idempotency_key)
                .fetch_optional(&mut *tx)
                .await?;
            if let Some(r) = found {
                return Ok(WalSegment::from_row(r));
            }
            sqlx::query(
                "INSERT INTO stream_wal_segments (table_fqn, shard, seq, object_path, row_count, byte_size, \
                 content_sha256, idempotency_key, min_event_time_us, max_event_time_us, min_available_at_us, \
                 max_available_at_us) SELECT $1, $2, COALESCE(MAX(seq), 0) + 1, $3, $4, $5, $6, $7, $8, $9, $10, $11 \
                 FROM stream_wal_segments WHERE table_fqn = $1",
            )
            .bind(&seg.table_fqn)
            .bind(seg.shard)
            .bind(&seg.uri)
            .bind(seg.row_count)
            .bind(seg.byte_size)
            .bind(&seg.sha256)
            .bind(&seg.idempotency_key)
            .bind(e.0)
            .bind(e.1)
            .bind(a.0)
            .bind(a.1)
            .execute(&mut *tx)
            .await?;
            let r: Row = (sqlx::query_as(&find).bind(&seg.table_fqn))
                .bind(&seg.idempotency_key)
                .fetch_one(&mut *tx)
                .await?;
            tx.commit().await?;
            r
        });
        Ok(WalSegment::from_row(row))
    }

    /// Segments with `after < seq <= upto` in `seq` order, whatever their compaction status.
    pub async fn wal_segments_after(
        &self,
        table_fqn: &str,
        after: i64,
        upto: Option<i64>,
    ) -> Result<Vec<WalSegment>, CatalogError> {
        let sql = format!(
            "SELECT {COLS} FROM stream_wal_segments WHERE table_fqn = $1 AND seq > $2 AND seq <= $3 ORDER BY seq"
        );
        let rows: Vec<Row> = with_backend!(self, |pool| {
            (sqlx::query_as(&sql).bind(table_fqn).bind(after))
                .bind(upto.unwrap_or(i64::MAX))
                .fetch_all(pool)
                .await?
        });
        Ok(rows.into_iter().map(WalSegment::from_row).collect())
    }

    /// Derived GC index: marks `ACTIVE` segments `seq <= upto` as folded into `snapshot_id`.
    pub async fn mark_wal_compacted(
        &self,
        table_fqn: &str,
        upto: i64,
        snapshot_id: i64,
        at_us: i64,
    ) -> Result<u64, CatalogError> {
        Ok(with_backend!(self, |pool| {
            sqlx::query(
                "UPDATE stream_wal_segments SET status = 'COMPACTED', committed_snapshot_id = $3, \
                 compacted_at_us = $4 WHERE table_fqn = $1 AND seq <= $2 AND status = 'ACTIVE'",
            )
            .bind(table_fqn)
            .bind(upto)
            .bind(snapshot_id)
            .bind(at_us)
            .execute(pool)
            .await?
            .rows_affected()
        }))
    }

    /// `COMPACTED` segments compacted at or before `cutoff_us`; the newest row of the table is always
    /// kept so readers can detect a GC'd gap after their pinned watermark.
    pub async fn wal_gc_candidates(
        &self,
        table_fqn: &str,
        cutoff_us: i64,
    ) -> Result<Vec<WalSegment>, CatalogError> {
        let sql = format!(
            "SELECT {COLS} FROM stream_wal_segments WHERE table_fqn = $1 AND status = 'COMPACTED' \
             AND compacted_at_us <= $2 AND seq < (SELECT MAX(seq) FROM stream_wal_segments WHERE table_fqn = $1) \
             ORDER BY seq"
        );
        let rows: Vec<Row> = with_backend!(self, |pool| {
            (sqlx::query_as(&sql).bind(table_fqn).bind(cutoff_us))
                .fetch_all(pool)
                .await?
        });
        Ok(rows.into_iter().map(WalSegment::from_row).collect())
    }

    /// Drops one index row, only if it is `COMPACTED`.
    pub async fn delete_wal_segment(&self, table_fqn: &str, seq: i64) -> Result<u64, CatalogError> {
        Ok(with_backend!(self, |pool| {
            sqlx::query(
                "DELETE FROM stream_wal_segments WHERE table_fqn = $1 AND seq = $2 AND status = 'COMPACTED'",
            )
            .bind(table_fqn)
            .bind(seq)
            .execute(pool)
            .await?
            .rows_affected()
        }))
    }
}
