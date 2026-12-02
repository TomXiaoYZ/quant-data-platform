//! G0 gate: single-writer CAS commits and open-ecosystem (PyIceberg / DuckDB) interop.
//!
//! Catalog legs run on temp SQLite, plus PostgreSQL 16 when `QDP_TEST_PG_URL` is set; the S3 leg runs
//! whenever `QDP_TEST_S3_ENDPOINT` is set (MinIO in CI).

use std::collections::{BTreeMap, HashSet};
use std::path::PathBuf;
use std::process::Command;
use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, Date32Array, Decimal128Array, Float64Array, Int64Array, RecordBatch,
    StringArray, StructArray, TimestampMicrosecondArray,
};
use arrow::compute::{cast, concat_batches, sort_to_indices, take_record_batch};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::util::display::{ArrayFormatter, FormatOptions};
use futures::TryStreamExt;
use object_store::aws::AmazonS3Builder;
use object_store::{ObjectStore, ObjectStoreExt};
use parquet::basic::Compression;
use parquet::file::reader::{FileReader, SerializedFileReader};
use parquet::file::serialized_reader::ReadOptionsBuilder;
use qdp_lake::iceberg::expr::Reference;
use qdp_lake::iceberg::io::FileIO;
use qdp_lake::iceberg::spec::{
    BlobMetadata, DataFile, Datum, Literal, MAIN_BRANCH, ManifestEntry, ManifestStatus,
    NestedField, PrimitiveType, Schema as IcebergSchema, SnapshotReference, SnapshotRetention,
    StatisticsFile, StructType, TableMetadata, Transform, Type, UnboundPartitionSpec,
};
use qdp_lake::iceberg::table::StaticTable;
use qdp_lake::iceberg::{MetadataLocation, TableIdent};
use qdp_lake::{
    CommitOp, CommittedSnapshot, LakeCommitter, LakeError, MAX_CAS_RETRIES, ObjectStoreRegistry,
    OverwriteValidation, ParquetWriteOptions, PartitionPredicate, RollingPartitionedWriter,
    SqlLakeCommitter, WriterRole, arrow_schema, full_jitter_backoff, manifest_entries,
    manifest_files, table_metadata, write_data_file,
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
    lake_at(None, None).await
}

/// Catalog on `db_url` (default: temp SQLite) with tables under `warehouse` (default: temp dir).
async fn lake_at(db_url: Option<&str>, warehouse: Option<String>) -> Lake {
    let tmp = TempDir::new().expect("tempdir");
    let root = tmp.path().canonicalize().expect("canonical tempdir");
    let db_path = root.join("catalog.db");
    let warehouse = warehouse.unwrap_or_else(|| format!("file://{}/warehouse", root.display()));
    let sqlite = format!("sqlite://{}?mode=rwc", db_path.display());
    let url = db_url.unwrap_or(&sqlite);
    let committer = SqlLakeCommitter::connect(url, "qdp", &warehouse)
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

/// A fresh PostgreSQL 16 database for `test` when `QDP_TEST_PG_URL` is set: `(admin pool, url)`.
async fn pg_database(test: &str) -> Option<(sqlx::AnyPool, String)> {
    let url = std::env::var("QDP_TEST_PG_URL").ok()?;
    sqlx::any::install_default_drivers();
    let admin = sqlx::AnyPool::connect(&url).await.expect("pg admin");
    let db = format!("qdp_lake_{test}");
    for sql in [
        format!("DROP DATABASE IF EXISTS {db} WITH (FORCE)"),
        format!("CREATE DATABASE {db}"),
    ] {
        sqlx::query(&sql)
            .execute(&admin)
            .await
            .expect("pg database");
    }
    let (base, _) = url
        .rsplit_once('/')
        .expect("QDP_TEST_PG_URL names a database");
    Some((admin, format!("{base}/{db}")))
}

async fn drop_pg(admin: sqlx::AnyPool, test: &str) {
    let sql = format!("DROP DATABASE IF EXISTS qdp_lake_{test} WITH (FORCE)");
    sqlx::query(&sql)
        .execute(&admin)
        .await
        .expect("drop pg database");
    admin.close().await;
}

fn field(id: i32, name: &str, ty: PrimitiveType, required: bool) -> Arc<NestedField> {
    Arc::new(NestedField::new(id, name, Type::Primitive(ty), required))
}

fn table_schema() -> IcebergSchema {
    use PrimitiveType::{Date, Double, Long, String as Str, Timestamptz};
    let fields = [
        field(1, "id", Long, true),
        field(2, "workspace_id", Str, true),
        field(3, "partition_date", Date, true),
        field(4, "event_time", Timestamptz, true),
        field(5, "available_at", Timestamptz, true),
        field(6, "close", Double, true),
        field(7, "raw_json", Str, false),
    ];
    IcebergSchema::builder()
        .with_fields(fields)
        .build()
        .expect("schema")
}

async fn create(lake: &Lake) -> TableMetadata {
    let props = BTreeMap::from([("qdp.layer".to_owned(), "silver".to_owned())]);
    let schema = table_schema();
    lake.committer
        .create_table(
            WriterRole::Worker,
            TABLE,
            schema,
            &[
                ("workspace_id", Transform::Identity),
                ("partition_date", Transform::Identity),
            ],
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
            TimestampMicrosecondArray::from_iter_values(rows.iter().map(f)).with_timezone("+00:00"),
        )
    };
    RecordBatch::try_new(
        arrow_schema(&table_schema()).expect("arrow schema"),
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
        ..Default::default()
    }
}

async fn write(meta: &TableMetadata, rows: &[Row]) -> DataFile {
    write_data_file(meta, &batch(rows), &write_opts())
        .await
        .expect("write parquet")
}

fn append(files: Vec<DataFile>, props: &[(&str, &str)]) -> CommitOp {
    CommitOp::FastAppend {
        branch: MAIN_BRANCH.to_owned(),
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
            ("workspace_id".to_owned(), Literal::string(WS)),
            ("partition_date".to_owned(), Literal::date(day)),
        ])],
    }
}

async fn entries(meta: &TableMetadata) -> Vec<(String, Arc<ManifestEntry>)> {
    let snap = meta.current_snapshot().expect("current snapshot");
    let io = ObjectStoreRegistry::shared().file_io();
    let mut out = Vec::new();
    for mf in manifest_files(&io, snap).await.expect("manifest list") {
        for e in manifest_entries(&io, &mf).await.expect("manifest") {
            out.push((mf.manifest_path.clone(), e));
        }
    }
    out
}

fn summary<'a>(meta: &'a TableMetadata, key: &str) -> &'a str {
    let s = meta.current_snapshot().expect("current snapshot").summary();
    match key {
        "operation" => s.operation.as_str(),
        _ => s.additional_properties.get(key).map_or("", String::as_str),
    }
}

fn refs(meta: &TableMetadata) -> serde_json::Value {
    serde_json::to_value(meta).expect("metadata json")["refs"].clone()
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
    assert_eq!(meta_after.snapshots().count(), 0);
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
        .find(|(_, e)| e.data_file.file_path() == d2.file_path())
        .expect("d2 entry")
        .0;

    // Parquet footer: field ids bound, ZSTD, and no stats / dictionary on the large JSON column.
    let local = d1_old.file_path().trim_start_matches("file://");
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
                branch: MAIN_BRANCH.to_owned(),
                partition_filter: day_filter(D1),
                validation: OverwriteValidation::Unchecked,
                replacement_files: vec![d1_new.clone()],
                properties_patch: patch(&[("qdp.compaction", "d1-rewritten")]),
            },
        )
        .await
        .expect("overwrite");
    let meta = lake.committer.load_table(TABLE).await.expect("load").1;
    assert_eq!(committed.snapshot_id, meta.current_snapshot_id());
    assert_eq!(summary(&meta, "operation"), "overwrite");
    assert_eq!(summary(&meta, "total-delete-files"), "0");
    assert_eq!(summary(&meta, "deleted-data-files"), "1");
    assert_eq!(summary(&meta, "total-records"), "6");
    assert_eq!(meta.properties()["qdp.source"], "synthetic");
    assert_eq!(meta.properties()["qdp.compaction"], "d1-rewritten");
    assert_eq!(meta.properties()["qdp.layer"], "silver");

    let all = entries(&meta).await;
    let status_of = |path: &str| -> Vec<ManifestStatus> {
        all.iter()
            .filter(|(_, e)| e.data_file.file_path() == path)
            .map(|(_, e)| e.status)
            .collect()
    };
    assert_eq!(status_of(d1_old.file_path()), vec![ManifestStatus::Deleted]);
    assert_eq!(status_of(d1_new.file_path()), vec![ManifestStatus::Added]);
    assert_eq!(
        status_of(d2.file_path()),
        vec![ManifestStatus::Added],
        "untouched entry keeps ADDED"
    );
    assert!(
        all.iter().any(|(m, _)| *m == d2_manifest),
        "untouched manifest reused as-is"
    );
    let deleted = all
        .iter()
        .find(|(_, e)| e.status == ManifestStatus::Deleted)
        .expect("deleted entry");
    assert_eq!(deleted.1.snapshot_id, meta.current_snapshot_id());

    // A second overwrite of D1 retires the first overwrite's DELETED-only manifest.
    let d1_newest = write(&meta, &rows(D1, 200..202, 500.0)).await;
    lake.committer
        .commit(
            WriterRole::Worker,
            TABLE,
            CommitOp::OverwritePartitions {
                branch: MAIN_BRANCH.to_owned(),
                partition_filter: day_filter(D1),
                validation: OverwriteValidation::Unchecked,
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
    let status_of = |path: &str| -> Vec<ManifestStatus> {
        all.iter()
            .filter(|(_, e)| e.data_file.file_path() == path)
            .map(|(_, e)| e.status)
            .collect()
    };
    assert!(
        status_of(d1_old.file_path()).is_empty(),
        "stale manifest dropped"
    );
    assert_eq!(status_of(d1_new.file_path()), vec![ManifestStatus::Deleted]);
    assert_eq!(
        status_of(d1_newest.file_path()),
        vec![ManifestStatus::Added]
    );
    let io = lake.committer.file_io();
    let snap = meta.current_snapshot().expect("snapshot");
    for mf in manifest_files(io, snap).await.expect("manifest list") {
        if !mf.has_added_files() && !mf.has_existing_files() {
            assert_eq!(
                mf.added_snapshot_id,
                meta.current_snapshot_id().expect("id")
            );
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
    let invalid = |r: Result<DataFile, LakeError>| matches!(r, Err(LakeError::InvalidBatch(_)));

    // Columns bind by name: swapping the two timestamp columns must not swap their field ids.
    let good = batch(&rows(D1, 0..3, 1.0));
    let swapped = with_columns(&good, &[6, 5, 4, 3, 2, 1, 0]);
    let file = write_data_file(&meta, &swapped, &opts)
        .await
        .expect("name-bound");
    let local = file.file_path().trim_start_matches("file://");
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
    let want: Vec<_> = (table_schema().as_struct().fields().iter())
        .map(|f| (f.name.clone(), f.id))
        .collect();
    assert_eq!(named, want);

    // Null `available_at` is a temporal violation, not a silent pass.
    let two_rows = rows(D1, 0..2, 1.0);
    let null_avail = TimestampMicrosecondArray::from(vec![Some(two_rows[0].avail), None])
        .with_timezone("+00:00");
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

    // Illegal transform parameters and inapplicable transforms are typed errors at table creation.
    let loc = format!("{}/adhoc", lake.warehouse);
    let by =
        |col: &str, t| table_metadata(loc.clone(), table_schema(), &[(col, t)], BTreeMap::new());
    let bad = by("raw_json", Transform::Bucket(0));
    assert!(matches!(bad, Err(LakeError::InvalidTransform(_))));
    let err = by("close", Transform::Day);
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
    assert_eq!(head.snapshots().count(), 3);
    let head_id = head.current_snapshot_id().expect("head");
    assert!(Some(head_id) == ra.snapshot_id || Some(head_id) == rb.snapshot_id);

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
    let attempts = 1 + i64::from(MAX_CAS_RETRIES);
    assert_eq!(
        remaining,
        100 - attempts,
        "exactly 1 + MAX_CAS_RETRIES CAS attempts"
    );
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
    assert_eq!(
        refs(&unchanged).as_object().map(|m| m.len()),
        Some(1),
        "only main"
    );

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
    assert_eq!(meta.current_snapshot_id(), Some(s1_id));
    let refs = refs(&meta);
    assert_eq!(refs["main"]["snapshot-id"], s1_id);
    assert_eq!(refs["eod-2026-11-30"]["type"], "tag");
    assert_eq!(refs["eod-2026-11-30"]["max-ref-age-ms"], 7 * 86_400_000);
    assert_eq!(meta.snapshots().count(), 3, "rollback keeps history");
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
                branch: MAIN_BRANCH.to_owned(),
                partition_filter: day_filter(D1),
                validation: OverwriteValidation::Unchecked,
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
    let db = lake.db_path.to_string_lossy();
    let args = [
        pointer.as_str(),
        &db,
        &lake.warehouse,
        TABLE,
        "pre-overwrite",
        "2026-12-01",
    ];
    let got = run_py(READER_PY, &args);
    for reader in ["static", "sql_catalog"] {
        let view = &got[reader];
        assert_eq!(&view["current"], want_current, "{reader} current");
        assert_eq!(&view["tag"], want_tag, "{reader} tag time travel");
        assert_eq!(view["tag_ref"], json!([tag_id, "tag", 86_400_000]));
        assert_eq!(view["pruned_files"], 1, "{reader} partition pruning");
        assert_eq!(view["pruned_rows"], pruned_rows);
        assert_eq!(view["total_delete_files"], "0");
        assert_eq!(
            view["current_snapshot_id"],
            json!(meta.current_snapshot_id())
        );
        assert_eq!(view["properties"], json!(meta.properties()));
        assert_eq!(view["properties"]["qdp.compaction"], "d1-rewritten");
    }
    assert_eq!(&got["duckdb"]["current"], want_current, "duckdb current");
    assert_eq!(&got["duckdb"]["tag"], want_tag, "duckdb tag snapshot");
}

/// Runs a Python reader script under pinned PyIceberg / PyArrow / DuckDB and parses its JSON output.
fn run_py(script: &str, args: &[&str]) -> serde_json::Value {
    let output = Command::new("uv")
        .args(["run", "--no-project", "--quiet", "--managed-python"])
        .args([
            "--python",
            "3.12",
            "--with",
            "pyiceberg[sql-sqlite]==0.12.0",
        ])
        .args(["--with", "pyarrow==26.0.1", "--with", "duckdb==2.0.1"])
        .args(["--with", "numpy==2.5.5", "python", "-c", script])
        .args(args)
        .output()
        .expect("spawn uv (install from https://docs.astral.sh/uv/)");
    assert!(
        output.status.success(),
        "external readers failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    serde_json::from_slice(&output.stdout).expect("reader json")
}

fn local(uri: &str) -> &str {
    uri.trim_start_matches("file://")
}

async fn plan(
    pointer: &str,
    io: FileIO,
    filter: Option<qdp_lake::iceberg::expr::Predicate>,
) -> usize {
    let ident = TableIdent::from_strs(["t", "t"]).expect("ident");
    let table = StaticTable::from_metadata_file(pointer, ident, io)
        .await
        .expect("static table");
    let mut scan = table.scan();
    if let Some(f) = filter {
        scan = scan.with_filter(f);
    }
    let tasks = scan
        .build()
        .expect("scan")
        .plan_files()
        .await
        .expect("plan");
    tasks.try_collect::<Vec<_>>().await.expect("tasks").len()
}

#[tokio::test]
async fn manifest_summaries_and_column_bounds_enable_pruning() {
    let lake = lake().await;
    let meta = create(&lake).await;
    let (f1, f2) = (
        write(&meta, &rows(D1, 0..5, 10.0)).await,
        write(&meta, &rows(D2, 5..8, 20.0)).await,
    );
    let done = lake
        .committer
        .commit(WriterRole::Worker, TABLE, append(vec![f1, f2], &[]))
        .await
        .expect("append");
    let meta = lake.committer.load_table(TABLE).await.expect("load").1;
    let io = lake.committer.file_io();
    let snap = meta.current_snapshot().expect("snapshot");

    // Manifest-List field 507: per-partition-field summaries spanning both days.
    let mfs = manifest_files(io, snap).await.expect("manifest list");
    assert_eq!(mfs.len(), 1);
    let parts = mfs[0].partitions.as_ref().expect("field 507");
    let ws = Some(WS.as_bytes().to_vec());
    assert_eq!(parts[0].lower_bound.as_deref(), ws.as_ref());
    assert_eq!(parts[0].upper_bound.as_deref(), ws.as_ref());
    assert_eq!(
        parts[1].lower_bound.as_deref(),
        Some(&D1.to_le_bytes().to_vec())
    );
    assert_eq!(
        parts[1].upper_bound.as_deref(),
        Some(&D2.to_le_bytes().to_vec())
    );
    assert!(!parts[1].contains_null);

    // DataFile stats 108/109/110/125/128; `raw_json` (id 7) keeps counts but no bounds.
    let mut files: Vec<_> = (manifest_entries(io, &mfs[0])
        .await
        .expect("entries")
        .into_iter())
    .map(|e| e.data_file.clone())
    .collect();
    files.sort_by_key(|f| f.record_count());
    let (d2, d1) = (&files[0], &files[1]);
    assert_eq!(d1.lower_bounds()[&1], Datum::long(0));
    assert_eq!(d1.upper_bounds()[&1], Datum::long(4));
    assert_eq!(d2.lower_bounds()[&1], Datum::long(5));
    assert_eq!(d2.upper_bounds()[&3], Datum::date(D2));
    assert_eq!(d1.value_counts()[&7], 5);
    assert_eq!(d1.null_value_counts()[&1], 0);
    assert!(
        !d1.null_value_counts().contains_key(&7),
        "suppressed with its stats"
    );
    assert!(d1.column_sizes()[&1] > 0);
    assert!(!d1.lower_bounds().contains_key(&7) && !d1.upper_bounds().contains_key(&7));

    // iceberg-rust prunes on both the column bounds and the partition summaries.
    let pointer = done.metadata_location;
    assert_eq!(plan(&pointer, io.clone(), None).await, 2);
    let by_id = Reference::new("id").greater_than_or_equal_to(Datum::long(6));
    assert_eq!(plan(&pointer, io.clone(), Some(by_id)).await, 1);
    let by_day = Reference::new("partition_date").equal_to(Datum::date(D1));
    assert_eq!(plan(&pointer, io.clone(), Some(by_day)).await, 1);

    // String bounds truncate to 16 characters (upper = incremented prefix); nulls are counted.
    let schema = IcebergSchema::builder()
        .with_fields([field(1, "note", PrimitiveType::String, false)])
        .build()
        .expect("schema");
    let loc = format!("{}/adhoc/notes", lake.warehouse);
    let notes = table_metadata(loc.clone(), schema.clone(), &[], BTreeMap::new()).expect("meta");
    let long = StringArray::from(vec![
        Some("aaaaaaaaaaaaaaaaaaaa-low"),
        None,
        Some("zzzzzzzzzzzzzzzyyyyy-high"),
    ]);
    let rb = RecordBatch::try_new(arrow_schema(&schema).expect("arrow"), vec![Arc::new(long)]);
    let f = write_data_file(&notes, &rb.expect("batch"), &ParquetWriteOptions::default())
        .await
        .expect("write");
    assert_eq!(f.lower_bounds()[&1], Datum::string("aaaaaaaaaaaaaaaa"));
    assert_eq!(f.upper_bounds()[&1], Datum::string("zzzzzzzzzzzzzzzz"));
    assert_eq!((f.value_counts()[&1], f.null_value_counts()[&1]), (3, 1));

    // Year is a supported hidden transform; it names its field after the source column.
    let yearly = table_metadata(
        loc,
        table_schema(),
        &[("event_time", Transform::Year)],
        BTreeMap::new(),
    );
    let spec = yearly.expect("year spec").default_partition_spec().clone();
    assert_eq!(spec.fields()[0].name, "event_time_year");
}

const DEC_TABLE: &str = "stream_bronze.perp_kline_1m";
const SYMBOLS: [&str; 3] = ["SYN-A", "SYN-B", "SYN-C"];

fn dec_schema() -> IcebergSchema {
    use PrimitiveType::{Long, String as Str, Timestamptz};
    let dec = |precision, scale| PrimitiveType::Decimal { precision, scale };
    let book = StructType::new(vec![
        field(8, "bid", dec(18, 6), true),
        field(9, "venue", Str, false),
    ]);
    let fields = [
        field(1, "id", Long, true),
        field(2, "symbol", Str, true),
        field(3, "event_time", Timestamptz, true),
        field(4, "available_at", Timestamptz, true),
        field(5, "price", dec(18, 6), true),
        field(6, "notional", dec(24, 12), false),
        Arc::new(NestedField::required(7, "book", Type::Struct(book))),
    ];
    IcebergSchema::builder()
        .with_fields(fields)
        .build()
        .expect("schema")
}

/// Synthetic 6-hourly perp bars from 2026-11-23 across the month boundary, incl. negative prices.
fn dec_batch(ids: std::ops::Range<i64>) -> RecordBatch {
    let schema = arrow_schema(&dec_schema()).expect("arrow schema");
    let ids: Vec<i64> = ids.collect();
    let event: Vec<i64> = (ids.iter())
        .map(|i| (20_780 * 24 + i * 6) * 3_600_000_000)
        .collect();
    let ts = |off: i64| {
        let vals = event.iter().map(|e| e + off);
        Arc::new(TimestampMicrosecondArray::from_iter_values(vals).with_timezone("+00:00"))
            as ArrayRef
    };
    let dec = |vals: Vec<Option<i128>>, p, s| {
        let arr = Decimal128Array::from(vals).with_precision_and_scale(p, s);
        Arc::new(arr.expect("decimal")) as ArrayRef
    };
    let price: Vec<_> = (ids.iter())
        .map(|&i| Some(i128::from(i - 20) * 1_234_567_891))
        .collect();
    let notional = (ids.iter())
        .map(|&i| (i % 5 != 0).then(|| i128::from(i) * 987_654_321_012_345_678))
        .collect();
    let bid = price.iter().map(|p| p.map(|p| p - 10_000)).collect();
    let venue = ids
        .iter()
        .map(|&i| (i % 4 != 0).then(|| format!("venue-{}", i % 2)));
    let DataType::Struct(book_fields) = schema.field(6).data_type().clone() else {
        panic!("book is a struct")
    };
    let book = StructArray::new(
        book_fields,
        vec![dec(bid, 18, 6), Arc::new(StringArray::from_iter(venue))],
        None,
    );
    let symbol = ids.iter().map(|&i| SYMBOLS[(i % 3) as usize]);
    let cols: Vec<ArrayRef> = vec![
        Arc::new(Int64Array::from(ids.clone())),
        Arc::new(StringArray::from_iter_values(symbol)),
        ts(0),
        ts(90_000_000),
        dec(price, 18, 6),
        dec(notional, 24, 12),
        Arc::new(book),
    ];
    RecordBatch::try_new(schema, cols).expect("decimal batch")
}

/// Per-column SHA-256 of flattened, id-sorted rows; mirrors `digest` in `DEC_READER_PY`.
fn arrow_digest(batches: &[RecordBatch]) -> serde_json::Value {
    let all = concat_batches(&batches[0].schema(), batches).expect("concat");
    let all = all.normalize(".", None).expect("flatten");
    let order = sort_to_indices(all.column_by_name("id").expect("id"), None, None).expect("sort");
    let sorted = take_record_batch(&all, &order).expect("take");
    let opts = FormatOptions::default().with_null("");
    let mut hashes = serde_json::Map::new();
    for (f, col) in sorted.schema().fields().iter().zip(sorted.columns()) {
        let col = match f.data_type() {
            DataType::Timestamp(..) => cast(col, &DataType::Int64).expect("ts"),
            _ => col.clone(),
        };
        let fmt = ArrayFormatter::try_new(col.as_ref(), &opts).expect("formatter");
        let joined = (0..col.len()).map(|i| fmt.value(i).to_string());
        let joined = joined.collect::<Vec<_>>().join("\n");
        hashes.insert(
            f.name().clone(),
            json!(format!("{:x}", Sha256::digest(joined))),
        );
    }
    json!({ "rows": sorted.num_rows(), "hashes": hashes })
}

const DEC_READER_PY: &str = r#"
import decimal, hashlib, json, os, sys
import duckdb, pyarrow as pa
from pyiceberg.table import StaticTable

meta_uri, props = sys.argv[1], {}
con = duckdb.connect()
con.execute("SET enable_progress_bar = false; INSTALL iceberg; LOAD iceberg;")
if meta_uri.startswith("s3://"):
    ep, key, secret, region = (os.environ[k] for k in (
        "QDP_TEST_S3_ENDPOINT", "AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_DEFAULT_REGION"))
    props = {"s3.endpoint": ep, "s3.access-key-id": key, "s3.secret-access-key": secret, "s3.region": region}
    con.execute("INSTALL httpfs; LOAD httpfs;")
    con.execute(f"CREATE SECRET (TYPE s3, KEY_ID '{key}', SECRET '{secret}', REGION '{region}', "
                f"ENDPOINT '{ep.split('://')[1]}', URL_STYLE 'path', USE_SSL false)")

def digest(t):
    t = t.flatten().sort_by("id")
    hashes = {}
    for name in t.column_names:
        col = t.column(name)
        if pa.types.is_timestamp(col.type):
            col = col.cast(pa.int64())
        fmt = lambda v: f"{v:f}" if isinstance(v, decimal.Decimal) else str(v)
        joined = "\n".join("" if v is None else fmt(v) for v in col.to_pylist())
        hashes[name] = hashlib.sha256(joined.encode()).hexdigest()
    return {"rows": t.num_rows, "hashes": hashes}

local = meta_uri.removeprefix("file://")
print(json.dumps({
    "pyiceberg": digest(StaticTable.from_metadata(meta_uri, props).scan().to_arrow()),
    "duckdb": digest(con.execute(f"SELECT * FROM iceberg_scan('{local}')").to_arrow_table()),
}))
"#;

#[tokio::test]
async fn decimal_and_hidden_partition_transforms_roundtrip_three_engines() {
    let lake = lake().await;
    let partition = [
        ("event_time", Transform::Month),
        ("available_at", Transform::Day),
        ("symbol", Transform::Bucket(4)),
        ("id", Transform::Truncate(10)),
    ];
    (lake.committer)
        .create_table(
            WriterRole::Runner,
            DEC_TABLE,
            dec_schema(),
            &partition,
            BTreeMap::new(),
        )
        .await
        .expect("create");
    let meta = lake.committer.load_table(DEC_TABLE).await.expect("load").1;
    let names: Vec<_> = (meta.default_partition_spec().fields().iter())
        .map(|f| f.name.as_str())
        .collect();
    let want = [
        "event_time_month",
        "available_at_day",
        "symbol_bucket_4",
        "id_trunc_10",
    ];
    assert_eq!(names, want);

    let source = vec![dec_batch(0..13), dec_batch(13..27), dec_batch(27..40)];
    let opts = ParquetWriteOptions {
        bitemporal: Some(("event_time".to_owned(), "available_at".to_owned())),
        ..Default::default()
    };
    let registry = ObjectStoreRegistry::shared();
    let mut writer = RollingPartitionedWriter::try_new(&registry, &meta, &opts).expect("writer");
    let stream = futures::stream::iter(source.clone().into_iter().map(Ok::<_, LakeError>));
    writer.write_stream(stream).await.expect("stream write");
    let files = writer.close().await.expect("close");
    assert!(files.len() > 4, "hidden partitions fan out to many files");
    let pointer = (lake.committer)
        .commit(WriterRole::Runner, DEC_TABLE, append(files, &[]))
        .await
        .expect("append")
        .metadata_location;

    // iceberg-rust reads back through its own local FileIO, independent of the object_store pool.
    let ident = TableIdent::from_strs(["stream_bronze", "perp_kline_1m"]).expect("ident");
    let table = StaticTable::from_metadata_file(&pointer, ident, FileIO::new_with_fs())
        .await
        .expect("static table");
    let scan = table
        .scan()
        .build()
        .expect("scan")
        .to_arrow()
        .await
        .expect("arrow");
    let rust: Vec<RecordBatch> = scan.try_collect().await.expect("batches");
    let want = arrow_digest(&source);
    assert_eq!(want["rows"], 40);
    assert_eq!(arrow_digest(&rust), want, "iceberg-rust");
    let got = run_py(DEC_READER_PY, &[&pointer]);
    assert_eq!(got["pyiceberg"], want, "pyiceberg");
    assert_eq!(got["duckdb"], want, "duckdb");

    // Write boundary: decimal scale mismatch and precision overflow are typed errors.
    let mut writer = RollingPartitionedWriter::try_new(&registry, &meta, &opts).expect("writer");
    let good = dec_batch(0..1);
    let replace = |dt: DataType, col: ArrayRef| {
        let mut fields: Vec<Field> = (good.schema().fields().iter())
            .map(|f| f.as_ref().clone())
            .collect();
        fields[4] = fields[4].clone().with_data_type(dt);
        let mut cols = good.columns().to_vec();
        cols[4] = col;
        RecordBatch::try_new(Arc::new(Schema::new(fields)), cols).expect("patched batch")
    };
    let rescaled = cast(good.column(4), &DataType::Decimal128(18, 4)).expect("rescale");
    let bad_scale = replace(DataType::Decimal128(18, 4), rescaled);
    let err = writer.write(&bad_scale).await;
    assert!(matches!(err, Err(LakeError::InvalidDecimal(_))), "{err:?}");
    let huge = Decimal128Array::from(vec![10_i128.pow(18)]).with_precision_and_scale(18, 6);
    let overflow = replace(
        DataType::Decimal128(18, 6),
        Arc::new(huge.expect("decimal")),
    );
    let err = writer.write(&overflow).await;
    assert!(matches!(err, Err(LakeError::InvalidDecimal(_))), "{err:?}");
    assert!(
        writer.close().await.expect("close").is_empty(),
        "nothing written"
    );

    let wide = IcebergSchema::builder()
        .with_fields([field(
            1,
            "px",
            PrimitiveType::Decimal {
                precision: 40,
                scale: 2,
            },
            true,
        )])
        .build()
        .expect("schema");
    let loc = format!("{}/adhoc/wide", lake.warehouse);
    let err = table_metadata(loc, wide, &[], BTreeMap::new());
    assert!(matches!(err, Err(LakeError::InvalidDecimal(_))));
}

#[tokio::test]
async fn rolling_stream_writer_splits_files_and_reuses_object_store() {
    let lake = lake().await;
    let meta = create(&lake).await;
    let opts = ParquetWriteOptions {
        target_file_size_bytes: 16 * 1024,
        bloom_filter_columns: vec!["id".to_owned()],
        sort_columns: vec!["id".to_owned()],
        ..write_opts()
    };
    let registry = ObjectStoreRegistry::default();
    let mut writer = RollingPartitionedWriter::try_new(&registry, &meta, &opts).expect("writer");
    let batches = (0..6).map(|k: i64| {
        let day = if k % 2 == 0 { D1 } else { D2 };
        Ok::<_, LakeError>(batch(&rows(day, k * 1000..(k + 1) * 1000, 1.0)))
    });
    writer
        .write_stream(futures::stream::iter(batches))
        .await
        .expect("stream write");
    let files = writer.close().await.expect("close");
    let d1_files = files
        .iter()
        .filter(|f| f.lower_bounds()[&3] == Datum::date(D1))
        .count();
    assert!(
        d1_files >= 2,
        "D1 rolled at the 16 KiB target: {d1_files} file(s)"
    );
    assert!(files.len() > d1_files, "D2 written separately");
    assert_eq!(files.iter().map(|f| f.record_count()).sum::<u64>(), 6000);

    for f in &files {
        let file = std::fs::File::open(local(f.file_path())).expect("open parquet");
        let read_opts = ReadOptionsBuilder::new().with_page_index().build();
        let reader = SerializedFileReader::new_with_options(file, read_opts).expect("reader");
        let md = reader.metadata();
        assert!(
            md.column_index().is_some() && md.offset_index().is_some(),
            "page index"
        );
        for rg in md.row_groups() {
            assert_eq!(
                rg.column(0).compression(),
                Compression::ZSTD(Default::default())
            );
            assert!(
                rg.column(0).bloom_filter_offset().is_some(),
                "bloom filter on id"
            );
            let sorting = rg.sorting_columns().expect("sorting columns");
            assert_eq!((sorting[0].column_idx, sorting[0].descending), (0, false));
        }
    }

    // One pooled client per scheme/authority, shared across every file and later resolves.
    assert_eq!(registry.store_count(), 1);
    let a = registry.resolve(files[0].file_path()).expect("resolve").0;
    let b = registry
        .resolve(&format!("{}/other", lake.warehouse))
        .expect("resolve")
        .0;
    assert!(Arc::ptr_eq(&a, &b));
    lake.committer
        .commit(WriterRole::Worker, TABLE, append(files, &[]))
        .await
        .expect("append");
    let meta = lake.committer.load_table(TABLE).await.expect("load").1;
    assert_eq!(summary(&meta, "total-records"), "6000");
}

fn version(pointer: &str) -> u32 {
    let name = pointer.rsplit('/').next().expect("file name");
    name.split('-')
        .next()
        .and_then(|v| v.parse().ok())
        .expect("version prefix")
}

#[tokio::test]
async fn metadata_preserves_unknown_v2_fields_and_compact_json() {
    let lake = lake().await;
    let meta = create(&lake).await;
    let f = write(&meta, &rows(D1, 0..3, 1.0)).await;
    let first = (lake.committer)
        .commit(WriterRole::Worker, TABLE, append(vec![f], &[]))
        .await
        .expect("append");
    let (base_loc, base) = lake.committer.load_table(TABLE).await.expect("load");
    let snap = base.current_snapshot_id().expect("snapshot");

    // An external engine evolves schema + spec, attaches a Puffin statistics file and caps the log.
    let mut evolved_fields: Vec<_> = table_schema().as_struct().fields().to_vec();
    evolved_fields.push(field(8, "venue", PrimitiveType::String, false));
    let evolved = IcebergSchema::builder()
        .with_schema_id(1)
        .with_fields(evolved_fields)
        .build()
        .expect("schema v1");
    let monthly = UnboundPartitionSpec::builder()
        .add_partition_field(4, "event_time_month", Transform::Month)
        .expect("month")
        .build();
    let stats = StatisticsFile {
        snapshot_id: snap,
        statistics_path: format!("{}/metadata/stats-{snap}.puffin", base.location()),
        file_size_in_bytes: 1024,
        file_footer_size_in_bytes: 64,
        key_metadata: None,
        blob_metadata: vec![BlobMetadata {
            r#type: "apache-datasketches-theta-v1".to_owned(),
            snapshot_id: snap,
            sequence_number: 1,
            fields: vec![1],
            properties: Default::default(),
        }],
    };
    let retention = SnapshotRetention::branch(Some(5), Some(86_400_000), None);
    let cap = [(
        "write.metadata.previous-versions-max".to_owned(),
        "1".to_owned(),
    )];
    let external = (base.clone().into_builder(Some(base_loc.clone())))
        .set_properties(cap.into_iter().collect())
        .and_then(|b| b.add_schema(evolved))
        .and_then(|b| b.add_partition_spec(monthly))
        .and_then(|b| b.set_ref(MAIN_BRANCH, SnapshotReference::new(snap, retention.clone())))
        .map(|b| b.set_statistics(stats))
        .and_then(|b| b.build())
        .expect("external metadata")
        .metadata;
    let ext_loc = (base_loc.parse::<MetadataLocation>())
        .and_then(|l| l.try_with_new_metadata(&external))
        .expect("location")
        .with_next_version();
    let io = lake.committer.file_io();
    external
        .write_to(io, &ext_loc)
        .await
        .expect("write external");
    let ext_loc = ext_loc.to_string();
    let moved = sqlx::query(
        "UPDATE iceberg_tables SET metadata_location = $1, previous_metadata_location = $2 \
         WHERE table_name = 'equity_bar_1d' AND metadata_location = $2",
    )
    .bind(&ext_loc)
    .bind(&base_loc)
    .execute(lake.committer.pool())
    .await
    .expect("external swing");
    assert_eq!(moved.rows_affected(), 1);

    let mut pointers = vec![first.metadata_location.clone(), ext_loc];
    for (k, day) in [(10_i64, D1), (20, D2)] {
        let f = write(&meta, &rows(day, k..k + 2, 1.0)).await;
        let done = (lake.committer)
            .commit(WriterRole::Worker, TABLE, append(vec![f], &[]))
            .await
            .expect("qdp append");
        pointers.push(done.metadata_location);
    }
    let versions: Vec<u32> = pointers.iter().map(|p| version(p)).collect();
    assert!(
        versions.windows(2).all(|w| w[0] < w[1]),
        "monotonic: {versions:?}"
    );

    let (head_loc, head) = lake.committer.load_table(TABLE).await.expect("load");
    assert_eq!(head_loc, pointers[3]);
    let raw = std::fs::read(local(&head_loc)).expect("read metadata json");
    assert!(!raw.contains(&b'\n'), "compact single-line JSON");
    let json: serde_json::Value = serde_json::from_slice(&raw).expect("json");
    assert_eq!(json["statistics"][0]["snapshot-id"], snap);
    assert_eq!(
        json["statistics"][0]["blob-metadata"][0]["type"],
        "apache-datasketches-theta-v1"
    );
    assert_eq!(
        head.statistics_for_snapshot(snap)
            .map(|s| s.file_size_in_bytes),
        Some(1024)
    );
    assert_eq!(head.schemas_iter().count(), 2, "evolved schema kept");
    assert_eq!(head.partition_specs_iter().count(), 2, "evolved spec kept");
    assert_eq!(head.current_schema_id(), 0);
    assert!(
        head.metadata_log().len() <= 1,
        "log trimmed: {}",
        head.metadata_log().len()
    );
    assert_eq!(summary(&head, "total-records"), "7");

    // Appends and rollbacks keep the externally configured main-branch retention.
    let retention_of =
        |m: &TableMetadata| serde_json::from_value::<SnapshotReference>(refs(m)["main"].clone());
    assert_eq!(retention_of(&head).expect("main ref").retention, retention);
    let rollback = CommitOp::RollbackMainToSnapshot {
        expected_current_snapshot_id: head.current_snapshot_id().expect("head"),
        target_snapshot_id: snap,
    };
    run(&lake.committer, rollback).await.expect("rollback");
    let rolled = lake.committer.load_table(TABLE).await.expect("load").1;
    assert_eq!(
        retention_of(&rolled).expect("main ref"),
        SnapshotReference::new(snap, retention)
    );
}

async fn run(c: &SqlLakeCommitter, op: CommitOp) -> Result<CommittedSnapshot, LakeError> {
    c.commit(WriterRole::Worker, TABLE, op).await
}

fn overwrite(day: i32, base: Option<i64>, files: Vec<DataFile>) -> CommitOp {
    CommitOp::OverwritePartitions {
        branch: MAIN_BRANCH.to_owned(),
        partition_filter: day_filter(day),
        validation: OverwriteValidation::Since(base),
        replacement_files: files,
        properties_patch: BTreeMap::new(),
    }
}

/// Files under the table's `metadata/` directory, to prove a rejected commit wrote nothing.
fn metadata_files(meta: &TableMetadata) -> usize {
    let dir = format!("{}/metadata", local(meta.location()));
    std::fs::read_dir(dir).expect("metadata dir").count()
}

/// Live (non-deleted) data files on `branch`'s head: path -> record count.
async fn live(lake: &Lake, branch: &str) -> BTreeMap<String, u64> {
    let meta = lake.committer.load_table(TABLE).await.expect("load").1;
    let (io, mut out) = (lake.committer.file_io(), BTreeMap::new());
    let snap = meta.snapshot_for_ref(branch).expect("branch head");
    for mf in manifest_files(io, snap).await.expect("manifest list") {
        for e in manifest_entries(io, &mf).await.expect("manifest") {
            if e.status != ManifestStatus::Deleted {
                out.insert(
                    e.data_file.file_path().to_owned(),
                    e.data_file.record_count(),
                );
            }
        }
    }
    out
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_same_partition_overwrite_rejects_stale_writer_without_data_loss() {
    let lake = lake().await;
    let (meta, c) = (create(&lake).await, &lake.committer);

    // Empty base: the overwriter read an empty table, then a first D1 snapshot landed concurrently.
    let first = write(&meta, &rows(D1, 60..62, 0.5)).await;
    run(c, append(vec![first.clone()], &[]))
        .await
        .expect("first snapshot");
    let pointer = c.load_table(TABLE).await.expect("load").0;
    let blind = write(&meta, &rows(D1, 70..71, 0.5)).await;
    let err = run(c, overwrite(D1, None, vec![blind.clone()])).await;
    assert!(
        matches!(err, Err(LakeError::SemanticConflict(_))),
        "{err:?}"
    );
    assert_eq!(c.load_table(TABLE).await.expect("load").0, pointer);
    let fresh = write(&meta, &rows(D2, 80..81, 0.5)).await;
    run(c, overwrite(D2, None, vec![fresh.clone()]))
        .await
        .expect("disjoint empty-base overwrite");
    let now = live(&lake, MAIN_BRANCH).await;
    assert!(now.contains_key(first.file_path()) && now.contains_key(fresh.file_path()));
    assert!(!now.contains_key(blind.file_path()));

    // Expired history cannot prove an empty base: S1 (D1) expires while its manifest lives on in S2.
    let other = lake_at(None, None).await;
    let (m, oc) = (create(&other).await, &other.committer);
    let d1 = write(&m, &rows(D1, 0..2, 1.0)).await;
    let s1 = run(oc, append(vec![d1.clone()], &[])).await.expect("s1");
    let d2 = write(&m, &rows(D2, 2..4, 1.0)).await;
    run(oc, append(vec![d2], &[])).await.expect("s2");
    let (loc, head) = oc.load_table(TABLE).await.expect("load");
    let expired = (head.clone().into_builder(Some(loc.clone())))
        .remove_snapshots(&[s1.snapshot_id.expect("s1 id")])
        .build()
        .expect("expire s1")
        .metadata;
    let next = (loc.parse::<MetadataLocation>())
        .and_then(|l| l.try_with_new_metadata(&expired))
        .expect("location")
        .with_next_version();
    expired.write_to(oc.file_io(), &next).await.expect("write");
    sqlx::query("UPDATE iceberg_tables SET metadata_location = $1 WHERE metadata_location = $2")
        .bind(next.to_string())
        .bind(&loc)
        .execute(oc.pool())
        .await
        .expect("swing");
    let err = run(oc, overwrite(D1, None, vec![])).await;
    assert!(
        matches!(err, Err(LakeError::SemanticConflict(_))),
        "{err:?}"
    );
    assert!(live(&other, MAIN_BRANCH).await.contains_key(d1.file_path()));

    let seed = vec![
        write(&meta, &rows(D1, 0..4, 1.0)).await,
        write(&meta, &rows(D2, 4..8, 2.0)).await,
    ];
    let s0 = run(c, append(seed, &[])).await.expect("seed").snapshot_id;

    // A late D1 file lands after the overwriter read S0: its overwrite must fail fast, not clobber it.
    let late = write(&meta, &rows(D1, 8..10, 3.0)).await;
    run(c, append(vec![late.clone()], &[]))
        .await
        .expect("late append");
    let pointer = c.load_table(TABLE).await.expect("load").0;
    let stale = write(&meta, &rows(D1, 20..21, 4.0)).await;
    let err = run(c, overwrite(D1, s0, vec![stale.clone()])).await;
    assert!(
        matches!(err, Err(LakeError::SemanticConflict(_))),
        "{err:?}"
    );
    assert_eq!(
        c.load_table(TABLE).await.expect("load").0,
        pointer,
        "pointer untouched"
    );
    let now = live(&lake, MAIN_BRANCH).await;
    assert!(now.contains_key(late.file_path()) && !now.contains_key(stale.file_path()));

    // The same stale base merges into an untouched partition; an unknown base is a conflict.
    let d2 = write(&meta, &rows(D2, 30..33, 5.0)).await;
    run(c, overwrite(D2, s0, vec![d2.clone()]))
        .await
        .expect("disjoint overwrite");
    let bogus = run(c, overwrite(D2, Some(i64::MAX - 3), vec![])).await;
    assert!(
        matches!(bogus, Err(LakeError::SemanticConflict(_))),
        "{bogus:?}"
    );

    // Racing append vs. overwrite on one partition from the same base: the append is never lost.
    for round in 0..6_i64 {
        let head = c
            .load_table(TABLE)
            .await
            .expect("load")
            .1
            .current_snapshot_id();
        let id = 100 + round * 10;
        let a = write(&meta, &rows(D1, id..id + 2, 6.0)).await;
        let o = write(&meta, &rows(D1, id + 5..id + 8, 7.0)).await;
        let (ra, ro) = tokio::join!(
            run(c, append(vec![a.clone()], &[])),
            run(c, overwrite(D1, head, vec![o.clone()])),
        );
        ra.expect("append never conflicts semantically");
        let now = live(&lake, MAIN_BRANCH).await;
        assert!(
            now.contains_key(a.file_path()),
            "round {round}: append survived"
        );
        match ro {
            Ok(_) => assert!(now.contains_key(o.file_path())),
            Err(LakeError::SemanticConflict(_)) => assert!(!now.contains_key(o.file_path())),
            Err(e) => panic!("round {round}: {e:?}"),
        }
    }
    let now = live(&lake, MAIN_BRANCH).await;
    assert!(now.contains_key(d2.file_path()));
    let head = c.load_table(TABLE).await.expect("load").1;
    let total: u64 = now.values().sum();
    assert_eq!(summary(&head, "total-records"), total.to_string());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn sixteen_disjoint_partition_writers_converge_under_cas_contention() {
    // Full jitter is a pure function of the draw: replayable, capped, and spread over the window.
    assert_eq!(full_jitter_backoff(42, 3), full_jitter_backoff(42, 3));
    assert!((0..1_000).all(|d| full_jitter_backoff(d, 0).as_millis() <= 25));
    assert!((0..1_000).all(|d| full_jitter_backoff(d, 40).as_millis() <= 2_000));
    let spread: HashSet<_> = (0..64).map(|d| full_jitter_backoff(d, 6)).collect();
    assert!(spread.len() > 32, "draws spread: {}", spread.len());

    let pg = pg_database("sixteen_writers").await;
    let legs = std::iter::once(None).chain(pg.as_ref().map(|(_, url)| Some(url.clone())));
    for url in legs {
        let lake = lake_at(url.as_deref(), None).await;
        let meta = create(&lake).await;
        let days: Vec<(i64, i32)> = (0..16).map(|k| (k, D1 - 15 + k as i32)).collect();
        let mut seed = Vec::new();
        for &(k, day) in &days {
            seed.push(write(&meta, &rows(day, k * 100..k * 100 + 2, 1.0)).await);
        }
        let s0 = run(&lake.committer, append(seed, &[]))
            .await
            .expect("seed")
            .snapshot_id;
        let mut writers = Vec::new();
        for &(k, day) in &days {
            let file = write(&meta, &rows(day, 10_000 + k * 10..10_005 + k * 10, 2.0)).await;
            let op = match k % 2 {
                0 => overwrite(day, s0, vec![file]),
                _ => append(vec![file], &[]),
            };
            let c = lake.committer.clone().with_backoff_seed(k as u64);
            writers.push(tokio::spawn(async move { run(&c, op).await }));
        }
        let mut attempts = Vec::new();
        for w in writers {
            attempts.push(
                w.await
                    .expect("join")
                    .expect("disjoint writer converges")
                    .attempts,
            );
        }
        assert!(
            attempts.iter().any(|&a| a > 1),
            "contention exercised: {attempts:?}"
        );
        let head = lake.committer.load_table(TABLE).await.expect("load").1;
        assert_eq!(head.snapshots().count(), 17);
        // 16 seeds x 2 rows, minus 8 overwritten seeds, plus 16 writers x 5 rows.
        assert_eq!(summary(&head, "total-records"), "96");
        assert_eq!(live(&lake, MAIN_BRANCH).await.values().sum::<u64>(), 96);
        lake.committer.pool().close().await;
    }
    if let Some((admin, _)) = pg {
        drop_pg(admin, "sixteen_writers").await;
    }
}

#[tokio::test]
async fn replace_files_validates_live_set_and_branch_wap_fast_forwards_atomically() {
    let lake = lake().await;
    let (meta, c) = (create(&lake).await, &lake.committer);
    let (ra, rb, rc) = (
        rows(D1, 0..3, 1.0),
        rows(D1, 3..6, 2.0),
        rows(D2, 6..10, 3.0),
    );
    let (a, b) = (write(&meta, &ra).await, write(&meta, &rb).await);
    let files = vec![a.clone(), b.clone(), write(&meta, &rc).await];
    let s1 = run(c, append(files, &[("qdp.compaction", "d1-rewritten")])).await;
    let s1 = s1.expect("append").snapshot_id.expect("s1");
    let tag = CommitOp::SetSnapshotTag {
        tag_name: "pre-overwrite".to_owned(),
        snapshot_id: s1,
        max_ref_age_ms: 86_400_000,
    };
    run(c, tag).await.expect("tag");

    let audit = "audit/run_1";
    let branch = |name: &str, snapshot_id| CommitOp::CreateBranch {
        branch: name.to_owned(),
        snapshot_id,
    };
    run(c, branch(audit, s1)).await.expect("create branch");
    for name in [audit, MAIN_BRANCH, "pre-overwrite", ""] {
        let r = run(c, branch(name, s1)).await;
        assert!(
            matches!(r, Err(LakeError::InvalidRefName(_))),
            "{name}: {r:?}"
        );
    }
    let dangling = run(c, branch("audit/x", i64::MAX - 1)).await;
    assert!(matches!(dangling, Err(LakeError::SnapshotNotFound(_))));

    // Branches and tags never overwrite each other; data ops need a named, non-tag branch.
    let (pointer, m) = c.load_table(TABLE).await.expect("load");
    let files_before = metadata_files(&m);
    let retag = CommitOp::SetSnapshotTag {
        tag_name: audit.to_owned(),
        snapshot_id: s1,
        max_ref_age_ms: 1,
    };
    let mut refused = vec![retag];
    for name in ["", "pre-overwrite"] {
        refused.push(CommitOp::FastAppend {
            branch: name.to_owned(),
            added_files: vec![a.clone()],
            properties_patch: BTreeMap::new(),
        });
        refused.push(CommitOp::OverwritePartitions {
            branch: name.to_owned(),
            partition_filter: day_filter(D1),
            validation: OverwriteValidation::Unchecked,
            replacement_files: vec![a.clone()],
            properties_patch: BTreeMap::new(),
        });
        refused.push(CommitOp::ReplaceFiles {
            branch: name.to_owned(),
            files_to_delete: vec![a.file_path().to_owned()],
            files_to_add: vec![b.clone()],
        });
    }
    for op in refused {
        let r = run(c, op).await;
        assert!(matches!(r, Err(LakeError::InvalidRefName(_))), "{r:?}");
    }
    let (now, m) = c.load_table(TABLE).await.expect("load");
    assert_eq!((now, metadata_files(&m)), (pointer, files_before));

    // Write: staged rows land on the audit branch only.
    let staged = rows(D1, 50..54, 4.0);
    let stage = CommitOp::FastAppend {
        branch: audit.to_owned(),
        added_files: vec![write(&meta, &staged).await],
        properties_patch: BTreeMap::new(),
    };
    run(c, stage).await.expect("staged append");
    let main_head = c
        .load_table(TABLE)
        .await
        .expect("load")
        .1
        .current_snapshot_id();
    assert_eq!(main_head, Some(s1), "main untouched by the branch write");

    // Audit-side compaction: a + b -> one file, validated against the branch's live set.
    let merged = write(&meta, &[ra.clone(), rb.clone()].concat()).await;
    let replace = |doomed: &[&str], add: Vec<DataFile>| CommitOp::ReplaceFiles {
        branch: audit.to_owned(),
        files_to_delete: doomed.iter().map(|p| (*p).to_owned()).collect(),
        files_to_add: add,
    };
    let compacted = run(
        c,
        replace(&[a.file_path(), b.file_path()], vec![merged.clone()]),
    )
    .await;
    let compacted = compacted.expect("replace").snapshot_id.expect("compacted");
    let (pointer, m) = c.load_table(TABLE).await.expect("load");
    let s = m.snapshot_by_id(compacted).expect("snapshot").summary();
    assert_eq!(s.operation.as_str(), "replace");
    for (k, v) in [
        ("total-records", "14"),
        ("total-data-files", "3"),
        ("deleted-data-files", "2"),
        ("added-data-files", "1"),
    ] {
        assert_eq!(
            s.additional_properties.get(k).map(String::as_str),
            Some(v),
            "{k}"
        );
    }
    let branch_live = live(&lake, audit).await;
    assert!(
        branch_live.contains_key(merged.file_path()) && !branch_live.contains_key(a.file_path())
    );
    // Stale, empty or duplicate delete sets fail before any rewritten manifest is written.
    let files_before = metadata_files(&m);
    for doomed in [
        vec![a.file_path()],
        vec![merged.file_path(), "file:///nowhere.parquet"],
        vec![],
        vec![merged.file_path(), merged.file_path()],
    ] {
        let r = run(c, replace(&doomed, vec![])).await;
        assert!(matches!(r, Err(LakeError::SemanticConflict(_))), "{r:?}");
    }
    assert_eq!(c.load_table(TABLE).await.expect("load").0, pointer);
    assert_eq!(metadata_files(&m), files_before, "zero orphan manifests");

    // Audit: external readers still see only the published main.
    let before: Vec<Row> = [ra, rb, rc.clone()].concat();
    assert_external_view(&lake, &digest(&before), &digest(&before), s1, rc.len()).await;

    // Publish: only a fast-forward moves main, and it copies nothing.
    let ff = |target: &str, source: &str| CommitOp::FastForwardBranch {
        target: target.to_owned(),
        source: source.to_owned(),
    };
    let behind = run(c, ff(audit, MAIN_BRANCH)).await;
    assert!(
        matches!(behind, Err(LakeError::NotFastForward { .. })),
        "{behind:?}"
    );
    let missing = run(c, ff(MAIN_BRANCH, "audit/missing")).await;
    assert!(
        matches!(missing, Err(LakeError::RefNotFound(_))),
        "{missing:?}"
    );
    let published = run(c, ff(MAIN_BRANCH, audit)).await.expect("publish");
    assert_eq!(published.snapshot_id, Some(compacted));
    let m2 = c.load_table(TABLE).await.expect("load").1;
    assert_eq!(
        m2.snapshots().count(),
        m.snapshots().count(),
        "zero-copy publish"
    );
    assert_eq!(m2.current_snapshot_id(), Some(compacted));
    let after: Vec<Row> = [before.clone(), staged].concat();
    assert_external_view(&lake, &digest(&after), &digest(&before), s1, rc.len()).await;

    let drop = |name: &str| CommitOp::DropBranch {
        branch: name.to_owned(),
    };
    // Tags are immutable history: neither a fast-forward nor a branch drop may touch them.
    for op in [
        drop(MAIN_BRANCH),
        drop("pre-overwrite"),
        drop(""),
        ff("pre-overwrite", MAIN_BRANCH),
        ff(audit, "pre-overwrite"),
        ff("", audit),
    ] {
        let r = run(c, op).await;
        assert!(matches!(r, Err(LakeError::InvalidRefName(_))), "{r:?}");
    }
    let gone = run(c, drop("audit/missing")).await;
    assert!(matches!(gone, Err(LakeError::RefNotFound(_))), "{gone:?}");
    run(c, drop(audit)).await.expect("drop branch");
    let refs = refs(&c.load_table(TABLE).await.expect("load").1);
    let names: HashSet<&str> = refs
        .as_object()
        .expect("refs")
        .keys()
        .map(String::as_str)
        .collect();
    assert_eq!(names, HashSet::from([MAIN_BRANCH, "pre-overwrite"]));

    // An empty table's first publish: stage on a branch, then fast-forward the absent `main` to it.
    let fresh = lake_at(None, None).await;
    let (meta, c) = (create(&fresh).await, &fresh.committer);
    let first = CommitOp::FastAppend {
        branch: audit.to_owned(),
        added_files: vec![write(&meta, &rows(D1, 0..2, 1.0)).await],
        properties_patch: BTreeMap::new(),
    };
    let staged = run(c, first).await.expect("first staged snapshot");
    let head = staged.snapshot_id.expect("audit head");
    let r = run(c, branch(MAIN_BRANCH, head)).await;
    assert!(matches!(r, Err(LakeError::InvalidRefName(_))), "{r:?}");
    let published = run(c, ff(MAIN_BRANCH, audit)).await.expect("first publish");
    assert_eq!(published.snapshot_id, Some(head));
    let m = c.load_table(TABLE).await.expect("load").1;
    assert_eq!(m.current_snapshot_id(), Some(head));
    assert_eq!(live(&fresh, MAIN_BRANCH).await.values().sum::<u64>(), 2);
}

/// 40k rows of incompressible synthetic JSON (>10 MiB) so the writer goes multipart.
fn bulky(day: i32) -> Vec<Row> {
    let mut out = rows(day, 0..40_000, 1.0);
    for r in &mut out {
        let hex = (0..12).map(|k| format!("{:x}", Sha256::digest(format!("{}-{k}", r.id))));
        r.raw = Some(hex.collect());
    }
    out
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s3_object_store_multipart_and_idempotent_delete_roundtrip() {
    let pg = pg_database("s3_roundtrip").await;
    let mut legs = vec![(None, None)];
    if let Ok(endpoint) = std::env::var("QDP_TEST_S3_ENDPOINT") {
        let bucket = std::env::var("QDP_TEST_S3_BUCKET").expect("QDP_TEST_S3_BUCKET");
        let s3 = AmazonS3Builder::from_env()
            .with_endpoint(endpoint)
            .with_allow_http(true)
            .with_bucket_name(&bucket)
            .build()
            .expect("s3 client");
        // Upper-case scheme plus a path still normalise to the `s3://{bucket}` pool key.
        let base = format!("S3://{bucket}/ignored/path");
        ObjectStoreRegistry::shared()
            .register(&base, Arc::new(s3))
            .expect("register");
        let prefix = format!("s3://{bucket}/qdp-it-{}", uuid::Uuid::new_v4());
        legs.push((pg.as_ref().map(|(_, url)| url.clone()), Some(prefix)));
    }
    for (db, warehouse) in legs {
        let lake = lake_at(db.as_deref(), warehouse).await;
        let meta = create(&lake).await;
        let want = bulky(D1);
        let file = write(&meta, &want).await;
        let registry = ObjectStoreRegistry::shared();
        let (store, path) = registry.resolve(file.file_path()).expect("resolve");
        let head = store.head(&path).await.expect("head");
        assert!(head.size > 10 << 20, "multipart-sized: {}", head.size);
        assert_eq!(head.size, file.file_size_in_bytes());
        if lake.warehouse.starts_with("s3://") {
            let etag = head.e_tag.unwrap_or_default();
            assert!(etag.contains('-'), "multipart upload etag: {etag}");
        }
        let done = run(&lake.committer, append(vec![file.clone()], &[])).await;
        let pointer = done.expect("append").metadata_location;
        let io = lake.committer.file_io();
        let ident = TableIdent::from_strs(["t", "t"]).expect("ident");
        let table = StaticTable::from_metadata_file(&pointer, ident, io.clone()).await;
        let scan = table.expect("static table").scan().build().expect("scan");
        let got: Vec<RecordBatch> = scan
            .to_arrow()
            .await
            .expect("arrow")
            .try_collect()
            .await
            .expect("rows");
        let want = arrow_digest(&[batch(&want)]);
        assert_eq!(arrow_digest(&got), want, "iceberg-rust");
        let external = run_py(DEC_READER_PY, &[&pointer]);
        assert_eq!(
            (&external["pyiceberg"], &external["duckdb"]),
            (&want, &want)
        );

        // Deletes are idempotent: absent objects and already-emptied prefixes are no-ops.
        io.delete(file.file_path()).await.expect("delete");
        assert!(!io.exists(file.file_path()).await.expect("exists"));
        io.delete(file.file_path()).await.expect("delete absent");
        for _ in 0..2 {
            io.delete_prefix(meta.location())
                .await
                .expect("delete prefix");
        }
        let (store, root) = registry.resolve(&lake.warehouse).expect("resolve");
        let left: Vec<_> = store.list(Some(&root)).try_collect().await.expect("list");
        assert!(left.is_empty(), "zero residue: {left:?}");
        lake.committer.pool().close().await;
    }
    if let Some((admin, _)) = pg {
        drop_pg(admin, "s3_roundtrip").await;
    }
}
