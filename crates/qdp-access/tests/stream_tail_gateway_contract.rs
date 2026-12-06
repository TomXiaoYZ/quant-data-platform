//! [M1-2] `qdp-access` over a stream table: `ClipBarrierExec` PIT / holdout clipping covers hot WAL
//! rows (including a revision crossing the cold/hot boundary and a divide-by-zero probe), and
//! `ReadReceiptV2.files_digest` binds exactly the cold Parquet files and hot WAL segments scanned.

use std::collections::BTreeSet;
use std::sync::Arc;

use arrow::array::TimestampMicrosecondArray as TsArr;
use arrow::array::{AsArray, Float64Array, Int64Array, RecordBatch, StringArray};
use arrow::datatypes::{DataType as DT, Field, Int64Type, Schema, TimeUnit};
use ed25519_dalek::SigningKey;
use futures::TryStreamExt;
use qdp_access::{
    AccessGateway, AccessRequestContext, GatewayConfig, canonical_json_string, sha256_hex,
};
use qdp_catalog::{
    AccessClass, CatalogDbConfig, CatalogStore, ObjectStoreResolver, StreamTableSpec,
};
use qdp_catalog::{TableOwner, WalSegment, encode_wal_segment};
use qdp_core::LicenseClass;
use qdp_lake::{SqlLakeCommitter, StreamWalCompactor, WriterRole, create_stream_table};
use qdp_query::{QueryEngine, QueryEngineConfig};
use uuid::Uuid;

const T0: i64 = 1_704_067_200_000_000;
const MIN: i64 = 60_000_000;
const AS_OF: i64 = T0 + 50 * MIN;
const HOLDOUT: i64 = T0 + 5 * MIN + 30_000_000;
const NOW: i64 = T0 + 1_000 * MIN;
const TABLE: &str = "silver.stream_px";
const FQN: &str = "qdp.silver.stream_px";
/// `(minute, revision, close, available_at_us)`.
type Row = (i64, i64, f64, i64);

fn spec() -> StreamTableSpec {
    StreamTableSpec {
        primary_key: vec!["symbol".into(), "event_time_us".into()],
        revision_col: "revision_seq".into(),
        event_time_col: "event_time_us".into(),
        available_at_col: "available_at_us".into(),
    }
}
fn schema() -> Arc<Schema> {
    let ts = DT::Timestamp(TimeUnit::Microsecond, Some("UTC".into()));
    Arc::new(Schema::new(vec![
        Field::new("symbol", DT::Utf8, false),
        Field::new("event_time_us", ts.clone(), false),
        Field::new("available_at_us", ts, false),
        Field::new("revision_seq", DT::Int64, false),
        Field::new("close", DT::Float64, false),
    ]))
}
fn early(m: i64) -> Row {
    (m, 0, 100.0 + m as f64, T0 + (m + 1) * MIN)
}
fn late(m: i64, rev: i64) -> Row {
    (m, rev, 900.0 + m as f64, T0 + (100 + m) * MIN)
}

async fn put(cat: &CatalogStore, dir: &std::path::Path, n: usize, rows: &[Row]) -> WalSegment {
    let ts = |f: fn(&Row) -> i64| {
        Arc::new(TsArr::from_iter_values(rows.iter().map(f)).with_timezone("UTC"))
    };
    let cols: Vec<arrow::array::ArrayRef> = vec![
        Arc::new(StringArray::from_iter_values(rows.iter().map(|_| "AAA"))),
        ts(|r| T0 + r.0 * MIN),
        ts(|r| r.3),
        Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.1))),
        Arc::new(Float64Array::from_iter_values(rows.iter().map(|r| r.2))),
    ];
    let enc = encode_wal_segment(&[RecordBatch::try_new(schema(), cols).expect("b")], &spec())
        .expect("enc");
    let file = dir.join(format!("seg-{n}.arrow"));
    std::fs::write(&file, &enc.bytes).expect("write wal");
    let seg = WalSegment {
        table_fqn: TABLE.into(),
        shard: 0,
        seq: 0,
        uri: format!("file://{}", file.display()),
        row_count: enc.row_count,
        byte_size: enc.bytes.len() as i64,
        sha256: enc.sha256,
        idempotency_key: format!("seg-{n}"),
        event_time_us: enc.event_time_us,
        available_at_us: enc.available_at_us,
        compacted: false,
        committed_snapshot_id: None,
        compacted_at_us: None,
    };
    cat.register_wal_segment(&seg).await.expect("register")
}

async fn rows(
    gw: &AccessGateway,
    req: &AccessRequestContext,
    sql: &str,
) -> (qdp_access::ReadReceiptV2, Vec<(i64, i64)>) {
    let (rcpt, st) = gw.query_stream(req, sql).await.expect("guarded query");
    (rcpt, collect(st).await)
}
async fn collect(st: datafusion::execution::SendableRecordBatchStream) -> Vec<(i64, i64)> {
    let bs: Vec<RecordBatch> = st.try_collect().await.expect("collect");
    let mut out: Vec<(i64, i64)> = Vec::new();
    for b in bs {
        let (e, r) = (
            b.column(0).as_primitive::<Int64Type>(),
            b.column(1).as_primitive::<Int64Type>(),
        );
        out.extend((0..b.num_rows()).map(|i| ((e.value(i) - T0) / MIN, r.value(i))));
    }
    out.sort_unstable();
    out
}
fn owner(class: AccessClass) -> TableOwner {
    TableOwner {
        table_fqn: TABLE.into(),
        table_owner: "qdp-ingest".into(),
        access_class: class,
        pit_time_col: "available_at_us".into(),
        license_class: LicenseClass::SyntheticPublic,
    }
}
fn entry(path: &str) -> String {
    let len = std::fs::metadata(path.trim_start_matches("file://"))
        .expect("stat")
        .len();
    format!("{FQN}|{path}|{len}")
}

async fn run(cat: CatalogStore, tmp: &tempfile::TempDir) {
    cat.run_migrations().await.expect("mig");
    cat.register_table_owner(&owner(AccessClass::Metered))
        .await
        .expect("own");
    let wh = format!("file://{}/wh", tmp.path().display());
    let lake = SqlLakeCommitter::from_pool(cat.pool().clone(), "qdp", &wh);
    create_stream_table(&lake, WriterRole::Ingest, TABLE, &schema(), &spec())
        .await
        .expect("create");
    let comp = StreamWalCompactor::new(lake.clone(), WriterRole::Ingest);
    let wal = tmp.path().join("wal");
    std::fs::create_dir_all(&wal).expect("wal dir");
    put(&cat, &wal, 1, &[early(0), early(1), early(2), early(3)]).await;
    let cold_a = comp
        .compact_once(TABLE, NOW)
        .await
        .expect("fold")
        .expect("a")
        .data_files;
    put(&cat, &wal, 2, &[late(4, 0), late(5, 0)]).await;
    comp.compact_once(TABLE, NOW)
        .await
        .expect("fold")
        .expect("b"); // cold file entirely after AS_OF
    let rev2 = (2, 1, 902.0, T0 + 20 * MIN); // revision of cold minute 2, visible before AS_OF
    let hot_ok = put(&cat, &wal, 3, &[early(6), early(7), rev2]).await;
    put(&cat, &wal, 4, &[late(8, 0), late(1, 1)]).await; // future bar + future revision of cold minute 1

    let qc = QueryEngineConfig::with_spill_dir(tmp.path().join("spill"));
    let eng = QueryEngine::try_new(qc, ObjectStoreResolver::new()).expect("eng");
    let mut cfg = GatewayConfig::new("qdp", SigningKey::from_bytes(&[0x11; 32]), [0x42; 32]);
    cfg.holdout_cutoff_us = Some(HOLDOUT);
    let gw = AccessGateway::new(cat.clone(), eng, cfg)
        .with_clock(std::sync::Arc::new(qdp_access::FixedClock(NOW)));
    let mut req = AccessRequestContext::new("alice", Uuid::from_u128(7), "fam-stream");
    req.as_of_cutoff_us = Some(AS_OF);

    let sql = format!("SELECT CAST(event_time_us AS BIGINT), revision_seq FROM {FQN}");
    let (rcpt, got) = rows(&gw, &req, &sql).await;
    let want: Vec<(i64, i64)> = [(0, 0), (1, 0), (2, 1), (3, 0), (6, 0), (7, 0)].to_vec();
    assert_eq!(
        got, want,
        "PIT clip covers hot WAL rows; revisions resolve as of the cutoff across cold/hot"
    );
    let files: BTreeSet<String> = cold_a
        .iter()
        .map(|p| entry(p))
        .chain([entry(&hot_ok.uri)])
        .collect();
    let digest = sha256_hex(
        canonical_json_string(&serde_json::to_value(&files).expect("v"))
            .expect("c")
            .as_bytes(),
    );
    assert_eq!(
        rcpt.claim.files_digest, digest,
        "receipt binds scanned cold Parquet + hot WAL 1:1"
    );
    assert_eq!(rcpt.claim.effective_cutoff_us, Some(AS_OF));
    let (_, meta) = lake.load_table(TABLE).await.expect("load");
    assert_eq!(
        rcpt.claim.snapshot_ids.get(FQN),
        Some(&meta.current_snapshot_id())
    );

    // Earlier SQL availability bounds (canonical, mirrored > / >=, and monotone Cast / TryCast)
    // all apply before revision dedup under the clip so cold minute 2 does not vanish.
    let t10 = T0 + 10 * MIN;
    let pit_variants = [
        format!("{sql} WHERE available_at_us <= to_timestamp_micros({t10})"),
        format!("{sql} WHERE to_timestamp_micros({t10}) >= available_at_us"),
        format!(
            "{sql} WHERE to_timestamp_micros({}) > available_at_us",
            t10 + 1
        ),
        format!("{sql} WHERE CAST(available_at_us AS BIGINT) <= {t10}"),
        format!("{sql} WHERE {t10} >= TRY_CAST(available_at_us AS BIGINT)"),
        format!(
            "{sql} WHERE CAST(available_at_us AS TIMESTAMP) <= TIMESTAMP '2024-01-01 00:10:00'"
        ),
        format!(
            "{sql} WHERE TIMESTAMP '2024-01-01 00:10:00.000001' > CAST(available_at_us AS TIMESTAMP)"
        ),
        format!(
            "{sql} WHERE TRY_CAST(available_at_us AS TIMESTAMP) <= TIMESTAMP '2024-01-01 00:10:00'"
        ),
    ];
    for q in &pit_variants {
        let (_, got) = rows(&gw, &req, q).await;
        assert_eq!(got, [0, 1, 2, 3, 6, 7].map(|m| (m, 0)).to_vec(), "PIT {q}");
    }

    // Unauthorized role fails closed before any WAL index mutation or Parquet write.
    let unauth = StreamWalCompactor::new(lake.clone(), WriterRole::Control)
        .compact_once(TABLE, NOW)
        .await
        .expect_err("control role must be rejected");
    assert!(
        matches!(unauth, qdp_lake::LakeError::UnauthorizedWriter { .. }),
        "unexpected error: {unauth:?}"
    );

    // plan_scan_tasks fails closed on stream tables instead of silently skipping the WAL tail.
    let err = gw
        .plan_scan_tasks(&req, FQN, None)
        .await
        .expect_err("stream table must reject plan_scan_tasks");
    assert!(
        matches!(err, qdp_access::AccessError::InvalidArgument(ref m) if m.contains("stream table")),
        "unexpected error: {err:?}"
    );

    // Divide-by-zero probe: any row past the cutoff reaching the projection would raise an error.
    let probe = format!(
        "SELECT CAST(event_time_us AS BIGINT), CAST(1 AS BIGINT) / CASE WHEN available_at_us > \
         to_timestamp_micros({AS_OF}) THEN CAST(0 AS BIGINT) ELSE CAST(1 AS BIGINT) END FROM {FQN}"
    );
    let (_, p) = rows(&gw, &req, &probe).await;
    assert_eq!(
        p,
        [0, 1, 2, 3, 6, 7].map(|m| (m, 1)).to_vec(),
        "zero leakage to the probe"
    );

    // Replay stays pinned to the planned snapshot and WAL tail across bounded concurrent folds.
    let planned = gw.plan_query(&req, &sql).await.expect("plan");
    put(&cat, &wal, 5, &[early(9)]).await;
    let one = comp
        .clone()
        .with_fold_limits(1, u64::MAX)
        .compact_once(TABLE, NOW)
        .await
        .expect("bounded fold")
        .expect("one");
    assert_eq!(one.segments, 1, "fold limit caps materialized WAL prefix");
    comp.compact_once(TABLE, NOW)
        .await
        .expect("fold")
        .expect("c");
    let st = gw
        .execute_signed_ticket("alice", &planned.signed_ticket, Some(NOW))
        .await
        .expect("replay");
    assert_eq!(
        collect(st).await,
        want,
        "replay reads the planned files exactly"
    );
    assert_eq!(planned.receipt.claim.files_digest, digest);

    // Protected: the holdout cutoff clips hot WAL rows as well (minutes 6, 7 are past it).
    cat.register_table_owner(&owner(AccessClass::Protected))
        .await
        .expect("protect");
    req.as_of_cutoff_us = None;
    let (rcpt, got) = rows(&gw, &req, &sql).await;
    assert_eq!(
        got,
        [0, 1, 2, 3].map(|m| (m, 0)).to_vec(),
        "holdout rows intercepted"
    );
    assert_eq!(rcpt.claim.effective_cutoff_us, Some(HOLDOUT));

    // A single hot WAL segment straddling HOLDOUT (early(4) visible, early(10) in holdout) must
    // still block a PK divide-by-zero side-channel probe via ClipBarrierExec.
    let straddle = put(&cat, &wal, 6, &[early(4), early(10)]).await;
    let pk_probe = format!(
        "{sql} WHERE CAST(1 AS BIGINT) / CASE WHEN event_time_us > to_timestamp_micros({HOLDOUT}) \
         THEN CAST(0 AS BIGINT) ELSE CAST(1 AS BIGINT) END = 1"
    );
    let (rcpt, got) = rows(&gw, &req, &pk_probe).await;
    assert_eq!(
        got,
        [0, 1, 2, 3, 4].map(|m| (m, 0)).to_vec(),
        "PK divide-by-zero probe must not see holdout row in straddling WAL segment"
    );
    let files: BTreeSet<String> = cold_a
        .iter()
        .map(|p| entry(p))
        .chain([entry(&straddle.uri)])
        .collect();
    let straddle_digest = sha256_hex(
        canonical_json_string(&serde_json::to_value(&files).expect("v"))
            .expect("c")
            .as_bytes(),
    );
    assert_eq!(
        rcpt.claim.files_digest, straddle_digest,
        "receipt binds straddling WAL segment 1:1 with scanned files"
    );
    // Canonical stream table with `pit_time_col = available_at_us` supports `export_attested_bars`.
    let q_ok =
        format!("SELECT symbol, available_at_us, close FROM {TABLE} ORDER BY available_at_us");
    let (att_r, att_b) = gw.export_attested_bars(&req, &q_ok).await.expect("att");
    let cov = att_r.claim.coverage.as_ref().expect("cov");
    assert_eq!((att_b.len(), cov.delayed_availability_rows), (5, 0));
    let q_bad = format!("SELECT symbol, close FROM {TABLE}");
    assert!(gw.export_attested_bars(&req, &q_bad).await.is_err());
    cat.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn guarded_stream_tail_enforces_pit_holdout_and_binds_wal_digest() {
    let tmp = tempfile::tempdir().expect("tmp");
    let url = format!("sqlite://{}?mode=rwc", tmp.path().join("cat.db").display());
    run(CatalogStore::connect(&url).await.expect("sqlite"), &tmp).await;
    let Ok(pg) = std::env::var("QDP_TEST_PG_URL") else {
        return;
    };
    let (base, _) = pg.rsplit_once('/').expect("pg url");
    let admin = CatalogStore::connect(&pg).await.expect("admin");
    let drop = "DROP DATABASE IF EXISTS qdp_m12_gateway WITH (FORCE)";
    admin.execute_sql(drop).await.expect("drop");
    admin
        .execute_sql("CREATE DATABASE qdp_m12_gateway")
        .await
        .expect("create");
    let pool = CatalogDbConfig::new(format!("{base}/qdp_m12_gateway"))
        .connect()
        .await
        .expect("pg");
    let tmp = tempfile::tempdir().expect("tmp");
    run(CatalogStore::from_pool(pool), &tmp).await;
    admin.execute_sql(drop).await.expect("drop");
}
