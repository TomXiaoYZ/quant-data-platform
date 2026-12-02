//! G0 gate: single-writer CAS commits and open-ecosystem (PyIceberg / DuckDB) interop.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::process::Command;
use std::sync::Arc;

use arrow::array::{
    ArrayRef, Date32Array, Float64Array, Int64Array, RecordBatch, StringArray,
    TimestampMicrosecondArray,
};
use arrow::datatypes::Schema;
use parquet::basic::Compression;
use parquet::file::reader::{FileReader, SerializedFileReader};
use qdp_lake::manifest::{
    ManifestEntry, STATUS_ADDED, STATUS_DELETED, read_manifest, read_manifest_list,
};
use qdp_lake::{
    CommitOp, DataFileMeta, IcebergType, LakeCommitter, LakeError, ParquetWriteOptions,
    PartitionPredicate, SqlLakeCommitter, TableMetadata, TableSchema, Value, WriterRole,
    arrow_schema, write_data_file,
};
use serde_json::json;
use sha2::{Digest, Sha256};
use tempfile::TempDir;

const TABLE: &str = "silver.equity_bar_1d";
const WS: &str = "ws-synthetic";
/// 2026-11-30 and 2026-12-01 as days since the Unix epoch.
const D1: i32 = 20_787;
const D2: i32 = 20_788;

const DDL: [&str; 3] = [
    "CREATE TABLE iceberg_tables (catalog_name VARCHAR(255) NOT NULL, table_namespace VARCHAR(255) NOT NULL, \
     table_name VARCHAR(255) NOT NULL, metadata_location VARCHAR(1000), previous_metadata_location VARCHAR(1000), \
     iceberg_type VARCHAR(5), PRIMARY KEY (catalog_name, table_namespace, table_name))",
    "CREATE TABLE catalog_table_owners (table_fqn TEXT PRIMARY KEY, table_owner TEXT NOT NULL \
     CHECK (table_owner IN ('qdp-runner','qdp-worker')), pit_time_col TEXT NOT NULL DEFAULT 'available_at', \
     license_class TEXT NOT NULL DEFAULT 'unknown', updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP)",
    "INSERT INTO catalog_table_owners (table_fqn, table_owner) VALUES \
     ('silver.equity_bar_1d', 'qdp-worker'), ('stream_bronze.perp_kline_1m', 'qdp-runner')",
];

struct Lake {
    _tmp: TempDir,
    db_path: PathBuf,
    warehouse: String,
    committer: SqlLakeCommitter,
}

async fn lake() -> Lake {
    let tmp = TempDir::new().expect("tempdir");
    let root = tmp.path().canonicalize().expect("canonical tempdir");
    let db_path = root.join("catalog.db");
    let warehouse = format!("file://{}/warehouse", root.display());
    let url = format!("sqlite://{}?mode=rwc", db_path.display());
    let committer = SqlLakeCommitter::connect(&url, "qdp", &warehouse)
        .await
        .expect("connect");
    for ddl in DDL {
        sqlx::query(ddl)
            .execute(committer.pool())
            .await
            .expect("ddl");
    }
    Lake {
        _tmp: tmp,
        db_path,
        warehouse,
        committer,
    }
}

fn table_schema() -> TableSchema {
    TableSchema::new(&[
        ("id", IcebergType::Long, true),
        ("workspace_id", IcebergType::String, true),
        ("partition_date", IcebergType::Date, true),
        ("event_time", IcebergType::Timestamptz, true),
        ("available_at", IcebergType::Timestamptz, true),
        ("close", IcebergType::Double, true),
        ("raw_json", IcebergType::String, false),
    ])
}

async fn create(lake: &Lake) -> TableMetadata {
    let props = BTreeMap::from([("qdp.layer".to_owned(), "silver".to_owned())]);
    let schema = table_schema();
    lake.committer
        .create_table(
            WriterRole::Worker,
            TABLE,
            schema,
            &["workspace_id", "partition_date"],
            props,
        )
        .await
        .expect("create table");
    lake.committer.load_table(TABLE).await.expect("load").1
}

#[derive(Clone)]
struct Row {
    id: i64,
    day: i32,
    event: i64,
    avail: i64,
    close: f64,
    raw: Option<String>,
}

/// Synthetic bars (no third-party data): `available_at` lags `event_time` by 20 minutes.
fn rows(day: i32, ids: std::ops::Range<i64>, base: f64) -> Vec<Row> {
    ids.map(|id| {
        let event = i64::from(day) * 86_400_000_000 + 72_000_000_000 + id;
        Row {
            id,
            day,
            event,
            avail: event + 1_200_000_000,
            close: base + id as f64 * 0.25,
            raw: (id % 3 != 0).then(|| format!(r#"{{"seq":{id},"blob":"{}"}}"#, "z".repeat(48))),
        }
    })
    .collect()
}

fn batch(rows: &[Row]) -> RecordBatch {
    let ts = |f: fn(&Row) -> i64| {
        Arc::new(
            TimestampMicrosecondArray::from_iter_values(rows.iter().map(f)).with_timezone("UTC"),
        )
    };
    RecordBatch::try_new(
        arrow_schema(&table_schema()),
        vec![
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.id))),
            Arc::new(StringArray::from_iter_values(rows.iter().map(|_| WS))),
            Arc::new(Date32Array::from_iter_values(rows.iter().map(|r| r.day))),
            ts(|r| r.event),
            ts(|r| r.avail),
            Arc::new(Float64Array::from_iter_values(rows.iter().map(|r| r.close))),
            Arc::new(StringArray::from_iter(
                rows.iter().map(|r| r.raw.as_deref()),
            )),
        ],
    )
    .expect("batch")
}

fn write_opts() -> ParquetWriteOptions {
    ParquetWriteOptions {
        no_stats_columns: vec!["raw_json".to_owned()],
        bitemporal: Some(("event_time".to_owned(), "available_at".to_owned())),
    }
}

async fn write(meta: &TableMetadata, rows: &[Row]) -> DataFileMeta {
    write_data_file(meta, &batch(rows), &write_opts())
        .await
        .expect("write parquet")
}

fn append(files: Vec<DataFileMeta>, props: &[(&str, &str)]) -> CommitOp {
    CommitOp::FastAppend {
        added_files: files,
        properties_patch: patch(props),
    }
}

fn patch(props: &[(&str, &str)]) -> BTreeMap<String, String> {
    props
        .iter()
        .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
        .collect()
}

fn day_filter(day: i32) -> PartitionPredicate {
    PartitionPredicate {
        any_of: vec![BTreeMap::from([
            ("workspace_id".to_owned(), Value::String(WS.to_owned())),
            ("partition_date".to_owned(), Value::Int(day)),
        ])],
    }
}

async fn entries(meta: &TableMetadata) -> Vec<(String, ManifestEntry)> {
    let snap = meta.current_snapshot().expect("current snapshot");
    let mut out = Vec::new();
    for mf in read_manifest_list(&snap.manifest_list)
        .await
        .expect("manifest list")
    {
        for e in read_manifest(&mf).await.expect("manifest") {
            out.push((mf.manifest_path.clone(), e));
        }
    }
    out
}

fn summary<'a>(meta: &'a TableMetadata, key: &str) -> &'a str {
    let snap = meta.current_snapshot().expect("current snapshot");
    snap.summary.get(key).map(String::as_str).unwrap_or("")
}

#[tokio::test]
async fn unauthorized_writer_role_is_rejected_before_commit() {
    let lake = lake().await;
    let denied = lake
        .committer
        .create_table(
            WriterRole::Control,
            TABLE,
            table_schema(),
            &[],
            BTreeMap::new(),
        )
        .await;
    assert!(matches!(denied, Err(LakeError::UnauthorizedWriter { .. })));
    let meta = create(&lake).await;
    let (pointer, _) = lake.committer.load_table(TABLE).await.expect("load");
    let file = write(&meta, &rows(D1, 0..4, 100.0)).await;

    for (role, table) in [
        (WriterRole::Control, TABLE),
        (WriterRole::Runner, TABLE),
        (WriterRole::Worker, "stream_bronze.perp_kline_1m"),
        (WriterRole::Worker, "gold.unregistered_table"),
    ] {
        let err = lake
            .committer
            .commit(role, table, append(vec![file.clone()], &[]))
            .await
            .expect_err("must be rejected");
        match err {
            LakeError::UnauthorizedWriter { table: t, role: r } => {
                assert_eq!((t.as_str(), r.as_str()), (table, role.as_str()));
            }
            other => panic!("unexpected error: {other}"),
        }
    }
    let (after, meta_after) = lake.committer.load_table(TABLE).await.expect("load");
    assert_eq!(after, pointer, "catalog pointer must not move");
    assert!(meta_after.snapshots.is_empty());
}

#[tokio::test]
async fn fast_append_and_partition_overwrite_produce_zero_delete_files() {
    let lake = lake().await;
    let meta = create(&lake).await;

    let mut leaky = rows(D1, 0..2, 50.0);
    leaky[1].avail = leaky[1].event - 1;
    let err = write_data_file(&meta, &batch(&leaky), &write_opts()).await;
    assert!(matches!(err, Err(LakeError::TemporalViolation { row: 1 })));

    let d1_old = write(&meta, &rows(D1, 0..5, 100.0)).await;
    let d2 = write(&meta, &rows(D2, 5..8, 200.0)).await;
    for (file, props) in [
        (d1_old.clone(), [("qdp.source", "synthetic")]),
        (d2.clone(), [("qdp.source", "synthetic")]),
    ] {
        lake.committer
            .commit(WriterRole::Worker, TABLE, append(vec![file], &props))
            .await
            .expect("fast append");
    }
    let appended = lake.committer.load_table(TABLE).await.expect("load").1;
    assert_eq!(summary(&appended, "operation"), "append");
    assert_eq!(summary(&appended, "total-records"), "8");
    let d2_manifest = entries(&appended)
        .await
        .into_iter()
        .find(|(_, e)| e.file.file_path == d2.file_path)
        .expect("d2 entry")
        .0;

    // Parquet footer: field ids bound, ZSTD, and no stats / dictionary on the large JSON column.
    let local = d1_old.file_path.trim_start_matches("file://");
    let reader = SerializedFileReader::new(std::fs::File::open(local).expect("open")).expect("rd");
    let fields = reader
        .metadata()
        .file_metadata()
        .schema_descr()
        .root_schema()
        .get_fields();
    let ids: Vec<i32> = fields.iter().map(|f| f.get_basic_info().id()).collect();
    assert_eq!(ids, (1..=7).collect::<Vec<_>>());
    let rg = reader.metadata().row_group(0);
    for col in rg.columns() {
        assert!(matches!(col.compression(), Compression::ZSTD(_)));
        let path = col.column_path().string();
        assert_eq!(col.statistics().is_some(), path != "raw_json", "{path}");
        if path == "raw_json" {
            assert!(col.dictionary_page_offset().is_none());
        }
    }

    let d1_new = write(&meta, &rows(D1, 100..103, 300.0)).await;
    let committed = lake
        .committer
        .commit(
            WriterRole::Worker,
            TABLE,
            CommitOp::OverwritePartitions {
                partition_filter: day_filter(D1),
                replacement_files: vec![d1_new.clone()],
                properties_patch: patch(&[("qdp.compaction", "d1-rewritten")]),
            },
        )
        .await
        .expect("overwrite");
    let meta = lake.committer.load_table(TABLE).await.expect("load").1;
    assert_eq!(committed.snapshot_id, meta.current_snapshot_id);
    assert_eq!(summary(&meta, "operation"), "overwrite");
    assert_eq!(summary(&meta, "total-delete-files"), "0");
    assert_eq!(summary(&meta, "deleted-data-files"), "1");
    assert_eq!(summary(&meta, "total-records"), "6");
    assert_eq!(meta.properties["qdp.source"], "synthetic");
    assert_eq!(meta.properties["qdp.compaction"], "d1-rewritten");
    assert_eq!(meta.properties["qdp.layer"], "silver");

    let all = entries(&meta).await;
    let status_of = |path: &str| -> Vec<i32> {
        all.iter()
            .filter(|(_, e)| e.file.file_path == path)
            .map(|(_, e)| e.status)
            .collect()
    };
    assert_eq!(status_of(&d1_old.file_path), vec![STATUS_DELETED]);
    assert_eq!(status_of(&d1_new.file_path), vec![1]);
    assert_eq!(
        status_of(&d2.file_path),
        vec![1],
        "untouched entry keeps ADDED"
    );
    assert!(
        all.iter().any(|(m, _)| *m == d2_manifest),
        "untouched manifest reused as-is"
    );
    let deleted = all
        .iter()
        .find(|(_, e)| e.status == STATUS_DELETED)
        .expect("deleted entry");
    assert_eq!(Some(deleted.1.snapshot_id), meta.current_snapshot_id);

    // A second overwrite of D1 retires the first overwrite's DELETED-only manifest.
    let d1_newest = write(&meta, &rows(D1, 200..202, 500.0)).await;
    lake.committer
        .commit(
            WriterRole::Worker,
            TABLE,
            CommitOp::OverwritePartitions {
                partition_filter: day_filter(D1),
                replacement_files: vec![d1_newest.clone()],
                properties_patch: BTreeMap::new(),
            },
        )
        .await
        .expect("second overwrite");
    let meta = lake.committer.load_table(TABLE).await.expect("load").1;
    assert_eq!(summary(&meta, "total-delete-files"), "0");
    assert_eq!(summary(&meta, "total-records"), "5");
    let all = entries(&meta).await;
    let status_of = |path: &str| -> Vec<i32> {
        all.iter()
            .filter(|(_, e)| e.file.file_path == path)
            .map(|(_, e)| e.status)
            .collect()
    };
    assert!(
        status_of(&d1_old.file_path).is_empty(),
        "stale manifest dropped"
    );
    assert_eq!(status_of(&d1_new.file_path), vec![STATUS_DELETED]);
    assert_eq!(status_of(&d1_newest.file_path), vec![STATUS_ADDED]);
    let list = meta
        .current_snapshot()
        .expect("snapshot")
        .manifest_list
        .clone();
    for mf in read_manifest_list(&list).await.expect("manifest list") {
        if mf.added_files_count + mf.existing_files_count == 0 {
            assert_eq!(mf.min_sequence_number, 0, "no live entries");
            assert_eq!(mf.added_snapshot_id, meta.current_snapshot_id.expect("id"));
        }
    }
}

fn with_columns(batch: &RecordBatch, order: &[usize]) -> RecordBatch {
    let schema = batch.schema();
    let fields: Vec<_> = order.iter().map(|&i| schema.field(i).clone()).collect();
    let cols: Vec<ArrayRef> = order.iter().map(|&i| batch.column(i).clone()).collect();
    RecordBatch::try_new(Arc::new(Schema::new(fields)), cols).expect("reordered batch")
}

#[tokio::test]
async fn write_data_file_rejects_invalid_batches() {
    let lake = lake().await;
    let meta = create(&lake).await;
    let opts = write_opts();
    let invalid = |r: Result<DataFileMeta, LakeError>| matches!(r, Err(LakeError::InvalidBatch(_)));

    // Columns bind by name: swapping the two timestamp columns must not swap their field ids.
    let good = batch(&rows(D1, 0..3, 1.0));
    let swapped = with_columns(&good, &[6, 5, 4, 3, 2, 1, 0]);
    let file = write_data_file(&meta, &swapped, &opts)
        .await
        .expect("name-bound");
    let local = file.file_path.trim_start_matches("file://");
    let reader = SerializedFileReader::new(std::fs::File::open(local).expect("open")).expect("rd");
    let fields = reader
        .metadata()
        .file_metadata()
        .schema_descr()
        .root_schema()
        .get_fields()
        .to_vec();
    let named: Vec<_> = fields
        .iter()
        .map(|f| (f.name().to_owned(), f.get_basic_info().id()))
        .collect();
    let want: Vec<_> = table_schema()
        .fields
        .iter()
        .map(|f| (f.name.clone(), f.id))
        .collect();
    assert_eq!(named, want);

    // Null `available_at` is a temporal violation, not a silent pass.
    let two_rows = rows(D1, 0..2, 1.0);
    let null_avail =
        TimestampMicrosecondArray::from(vec![Some(two_rows[0].avail), None]).with_timezone("UTC");
    let two = batch(&two_rows);
    let mut cols = two.columns().to_vec();
    cols[4] = Arc::new(null_avail);
    let mut fields: Vec<_> = two
        .schema()
        .fields()
        .iter()
        .map(|f| f.as_ref().clone())
        .collect();
    fields[4] = fields[4].clone().with_nullable(true);
    let nulls = RecordBatch::try_new(Arc::new(Schema::new(fields)), cols).expect("null batch");
    let err = write_data_file(&meta, &nulls, &opts).await;
    assert!(matches!(err, Err(LakeError::TemporalViolation { row: 1 })));

    let wrong_type = ParquetWriteOptions {
        bitemporal: Some(("id".to_owned(), "available_at".to_owned())),
        ..write_opts()
    };
    assert!(invalid(write_data_file(&meta, &good, &wrong_type).await));
    assert!(invalid(
        write_data_file(&meta, &good.slice(0, 0), &opts).await
    ));
    let mixed = [rows(D1, 0..2, 1.0), rows(D2, 2..3, 1.0)].concat();
    assert!(invalid(write_data_file(&meta, &batch(&mixed), &opts).await));

    // Nullable and unsupported partition sources are rejected without panicking.
    let loc = format!("{}/adhoc", lake.warehouse);
    let by = |col: &str| TableMetadata::new(loc.clone(), table_schema(), &[col], BTreeMap::new());
    assert!(invalid(
        write_data_file(&by("raw_json"), &good, &opts).await
    ));
    let err = write_data_file(&by("close"), &batch(&rows(D1, 0..1, 1.0)), &opts).await;
    assert!(matches!(err, Err(LakeError::UnsupportedPartitionType(c)) if c == "close"));
}

#[tokio::test]
async fn cas_contention_retries_and_snapshot_tag_rollback_succeed() {
    let lake = lake().await;
    let meta = create(&lake).await;
    let pool = lake.committer.pool();
    // A trigger that skips the UPDATE row makes the CAS report 0 affected rows, exactly like losing a race.
    for sql in [
        "CREATE TABLE cas_contention (remaining INTEGER NOT NULL)",
        "INSERT INTO cas_contention (remaining) VALUES (2)",
        "CREATE TRIGGER simulate_cas_race BEFORE UPDATE ON iceberg_tables \
         WHEN (SELECT remaining FROM cas_contention) > 0 BEGIN \
         UPDATE cas_contention SET remaining = remaining - 1; SELECT RAISE(IGNORE); END",
    ] {
        sqlx::query(sql)
            .execute(pool)
            .await
            .expect("contention fixture");
    }
    let first = write(&meta, &rows(D1, 0..3, 10.0)).await;
    let s1 = lake
        .committer
        .commit(WriterRole::Worker, TABLE, append(vec![first], &[]))
        .await
        .expect("append after retries");
    assert_eq!(s1.attempts, 3, "two lost CAS rounds then success");
    let s1_id = s1.snapshot_id.expect("snapshot");

    // Real concurrent writers: the loser re-reads and rebuilds on top of the winner.
    let (a, b) = (
        write(&meta, &rows(D2, 10..12, 20.0)).await,
        write(&meta, &rows(D2, 20..24, 30.0)).await,
    );
    let (ra, rb) = tokio::join!(
        lake.committer
            .commit(WriterRole::Worker, TABLE, append(vec![a], &[])),
        lake.committer
            .commit(WriterRole::Worker, TABLE, append(vec![b], &[])),
    );
    let (ra, rb) = (ra.expect("writer a"), rb.expect("writer b"));
    let (pointer, head) = lake.committer.load_table(TABLE).await.expect("load");
    assert_eq!(summary(&head, "total-records"), "9", "no lost update");
    assert_eq!(head.snapshots.len(), 3);
    assert!(
        head.current_snapshot_id == ra.snapshot_id || head.current_snapshot_id == rb.snapshot_id
    );
    let head_id = head.current_snapshot_id.expect("head");

    // Exhausted retries surface a typed conflict and leave the pointer untouched.
    sqlx::query("UPDATE cas_contention SET remaining = 100")
        .execute(pool)
        .await
        .expect("arm");
    let blocked = lake
        .committer
        .commit(WriterRole::Worker, TABLE, append(vec![], &[]))
        .await;
    assert!(matches!(blocked, Err(LakeError::CommitConflict(_))));
    let remaining: i64 = sqlx::query_scalar("SELECT remaining FROM cas_contention")
        .fetch_one(pool)
        .await
        .expect("remaining");
    assert_eq!(remaining, 94, "exactly 1 + 5 CAS attempts");
    sqlx::query("UPDATE cas_contention SET remaining = 0")
        .execute(pool)
        .await
        .expect("disarm");
    assert_eq!(
        lake.committer.load_table(TABLE).await.expect("load").0,
        pointer
    );

    // Dangling snapshot ids and reserved / empty tag names never reach the catalog.
    let tag_op = |name: &str, id: i64| CommitOp::SetSnapshotTag {
        tag_name: name.to_owned(),
        snapshot_id: id,
        max_ref_age_ms: 1,
    };
    let rollback_to = |target: i64| CommitOp::RollbackMainToSnapshot {
        expected_current_snapshot_id: head_id,
        target_snapshot_id: target,
    };
    let missing = i64::MAX - 7;
    for (op, want) in [
        (tag_op("eod", missing), Some(missing)),
        (rollback_to(missing), Some(missing)),
        (tag_op("main", s1_id), None),
        (tag_op("", s1_id), None),
    ] {
        match lake.committer.commit(WriterRole::Worker, TABLE, op).await {
            Err(LakeError::SnapshotNotFound(id)) => assert_eq!(Some(id), want),
            Err(LakeError::InvalidRefName(_)) => assert_eq!(want, None),
            other => panic!("must be rejected: {other:?}"),
        }
    }
    let (unmoved, unchanged) = lake.committer.load_table(TABLE).await.expect("load");
    assert_eq!(unmoved, pointer);
    assert_eq!(unchanged.refs.len(), 1, "only main");

    let tag = CommitOp::SetSnapshotTag {
        tag_name: "eod-2026-11-30".to_owned(),
        snapshot_id: s1_id,
        max_ref_age_ms: 7 * 86_400_000,
    };
    lake.committer
        .commit(WriterRole::Worker, TABLE, tag)
        .await
        .expect("tag");
    let stale = lake
        .committer
        .commit(
            WriterRole::Worker,
            TABLE,
            CommitOp::RollbackMainToSnapshot {
                expected_current_snapshot_id: s1_id,
                target_snapshot_id: s1_id,
            },
        )
        .await;
    assert!(matches!(
        stale,
        Err(LakeError::SnapshotMismatch { expected, actual }) if expected == s1_id && actual == Some(head_id)
    ));
    let rolled = lake
        .committer
        .commit(
            WriterRole::Worker,
            TABLE,
            CommitOp::RollbackMainToSnapshot {
                expected_current_snapshot_id: head_id,
                target_snapshot_id: s1_id,
            },
        )
        .await
        .expect("rollback");
    assert_eq!(rolled.snapshot_id, Some(s1_id));
    let meta = lake.committer.load_table(TABLE).await.expect("load").1;
    assert_eq!(meta.current_snapshot_id, Some(s1_id));
    assert_eq!(meta.refs["main"].snapshot_id, s1_id);
    assert_eq!(meta.refs["eod-2026-11-30"].kind, "tag");
    assert_eq!(
        meta.refs["eod-2026-11-30"].max_ref_age_ms,
        Some(7 * 86_400_000)
    );
    assert_eq!(meta.snapshots.len(), 3, "rollback keeps history");
    assert_eq!(summary(&meta, "total-records"), "3");
}

/// Canonical per-column SHA-256, mirrored by the Python reader script below.
fn digest(rows: &[Row]) -> serde_json::Value {
    let mut rows = rows.to_vec();
    rows.sort_by_key(|r| r.id);
    let col = |f: &dyn Fn(&Row) -> String| -> String {
        let joined = rows.iter().map(f).collect::<Vec<_>>().join("\n");
        format!("{:x}", Sha256::digest(joined.as_bytes()))
    };
    json!({
        "rows": rows.len(),
        "hashes": {
            "id": col(&|r| r.id.to_string()),
            "workspace_id": col(&|_| WS.to_owned()),
            "partition_date": col(&|r| r.day.to_string()),
            "event_time": col(&|r| r.event.to_string()),
            "available_at": col(&|r| r.avail.to_string()),
            "close": col(&|r| format!("{:.6}", r.close)),
            "raw_json": col(&|r| r.raw.clone().unwrap_or_default()),
        }
    })
}

const READER_PY: &str = r#"
import hashlib, json, sys
import duckdb, pyarrow as pa
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.table import StaticTable

meta_uri, db_path, warehouse, fqn, tag, pruned_day = sys.argv[1:7]

def digest(t):
    t = t.sort_by("id")
    hashes = {}
    for name in t.column_names:
        col = t.column(name)
        if pa.types.is_timestamp(col.type):
            col = col.cast(pa.int64())
        elif pa.types.is_date32(col.type):
            col = col.cast(pa.int32())
        vals = col.to_pylist()
        if pa.types.is_floating(col.type):
            vals = [f"{v:.6f}" for v in vals]
        joined = "\n".join("" if v is None else str(v) for v in vals)
        hashes[name] = hashlib.sha256(joined.encode()).hexdigest()
    return {"rows": t.num_rows, "hashes": hashes}

def pyiceberg_view(table):
    ref = table.metadata.refs[tag]
    pruned = table.scan(row_filter=f"partition_date == '{pruned_day}'")
    return {
        "current": digest(table.scan().to_arrow()),
        "tag": digest(table.scan(snapshot_id=ref.snapshot_id).to_arrow()),
        "tag_ref": [ref.snapshot_id, ref.snapshot_ref_type.value, ref.max_ref_age_ms],
        "pruned_files": len(list(pruned.plan_files())),
        "pruned_rows": pruned.to_arrow().num_rows,
        "properties": dict(table.properties),
        "total_delete_files": table.current_snapshot().summary.get("total-delete-files"),
        "current_snapshot_id": table.current_snapshot().snapshot_id,
    }

catalog = SqlCatalog("qdp", uri=f"sqlite:///{db_path}", warehouse=warehouse)
static = StaticTable.from_metadata(meta_uri)
con = duckdb.connect()
con.execute("INSTALL iceberg; LOAD iceberg;")
local = meta_uri.removeprefix("file://")
tag_id = static.metadata.refs[tag].snapshot_id
scan = lambda extra: con.execute(f"SELECT * FROM iceberg_scan('{local}'{extra})").to_arrow_table()
print(json.dumps({
    "static": pyiceberg_view(static),
    "sql_catalog": pyiceberg_view(catalog.load_table(fqn)),
    "duckdb": {"current": digest(scan("")), "tag": digest(scan(f", snapshot_from_id={tag_id}"))},
}))
"#;

#[tokio::test]
async fn external_iceberg_readers_match_rows_and_hashes() {
    let lake = lake().await;
    let meta = create(&lake).await;
    let (d1_old, d2_rows, d1_new) = (
        rows(D1, 0..6, 100.0),
        rows(D2, 6..10, 200.0),
        rows(D1, 50..54, 400.0),
    );
    let (f1, f2) = (write(&meta, &d1_old).await, write(&meta, &d2_rows).await);
    let appended = lake
        .committer
        .commit(
            WriterRole::Worker,
            TABLE,
            append(vec![f1, f2], &[("qdp.source", "synthetic")]),
        )
        .await
        .expect("append");
    let f3 = write(&meta, &d1_new).await;
    lake.committer
        .commit(
            WriterRole::Worker,
            TABLE,
            CommitOp::OverwritePartitions {
                partition_filter: day_filter(D1),
                replacement_files: vec![f3],
                properties_patch: patch(&[("qdp.compaction", "d1-rewritten")]),
            },
        )
        .await
        .expect("overwrite");
    let tagged = lake
        .committer
        .commit(
            WriterRole::Worker,
            TABLE,
            CommitOp::SetSnapshotTag {
                tag_name: "pre-overwrite".to_owned(),
                snapshot_id: appended.snapshot_id.expect("snapshot"),
                max_ref_age_ms: 86_400_000,
            },
        )
        .await
        .expect("tag");
    let pointer = lake.committer.load_table(TABLE).await.expect("load").0;
    assert_eq!(pointer, tagged.metadata_location);

    let current: Vec<Row> = d2_rows.iter().chain(&d1_new).cloned().collect();
    let before: Vec<Row> = d1_old.iter().chain(&d2_rows).cloned().collect();
    let tag_id = appended.snapshot_id.expect("snapshot");
    assert_external_view(
        &lake,
        &digest(&current),
        &digest(&before),
        tag_id,
        d2_rows.len(),
    )
    .await;

    // Roll main back to the tagged append; external readers must follow the moved pointer.
    let head = tagged.snapshot_id.expect("head");
    let rollback = CommitOp::RollbackMainToSnapshot {
        expected_current_snapshot_id: head,
        target_snapshot_id: tag_id,
    };
    lake.committer
        .commit(WriterRole::Worker, TABLE, rollback)
        .await
        .expect("rollback");
    assert_external_view(
        &lake,
        &digest(&before),
        &digest(&before),
        tag_id,
        d2_rows.len(),
    )
    .await;
}

/// Runs PyIceberg (static + SQL catalog) and DuckDB on the live pointer and checks every view.
async fn assert_external_view(
    lake: &Lake,
    want_current: &serde_json::Value,
    want_tag: &serde_json::Value,
    tag_id: i64,
    pruned_rows: usize,
) {
    let (pointer, meta) = lake.committer.load_table(TABLE).await.expect("load");
    let output = Command::new("uv")
        .args([
            "run",
            "--no-project",
            "--quiet",
            "--managed-python",
            "--python",
            "3.12",
        ])
        .args([
            "--with",
            "pyiceberg[sql-sqlite]==0.12.0",
            "--with",
            "pyarrow==26.0.1",
        ])
        .args(["--with", "duckdb==2.0.1", "--with", "numpy==2.5.5"])
        .args(["python", "-c", READER_PY, &pointer])
        .arg(&lake.db_path)
        .args([&lake.warehouse, TABLE, "pre-overwrite", "2026-12-01"])
        .output()
        .expect("spawn uv (install from https://docs.astral.sh/uv/)");
    assert!(
        output.status.success(),
        "external readers failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let got: serde_json::Value = serde_json::from_slice(&output.stdout).expect("reader json");
    for reader in ["static", "sql_catalog"] {
        let view = &got[reader];
        assert_eq!(&view["current"], want_current, "{reader} current");
        assert_eq!(&view["tag"], want_tag, "{reader} tag time travel");
        assert_eq!(view["tag_ref"], json!([tag_id, "tag", 86_400_000]));
        assert_eq!(view["pruned_files"], 1, "{reader} partition pruning");
        assert_eq!(view["pruned_rows"], pruned_rows);
        assert_eq!(view["total_delete_files"], "0");
        assert_eq!(view["current_snapshot_id"], json!(meta.current_snapshot_id));
        assert_eq!(view["properties"], json!(meta.properties));
        assert_eq!(view["properties"]["qdp.compaction"], "d1-rewritten");
    }
    assert_eq!(&got["duckdb"]["current"], want_current, "duckdb current");
    assert_eq!(&got["duckdb"]["tag"], want_tag, "duckdb tag snapshot");
}
