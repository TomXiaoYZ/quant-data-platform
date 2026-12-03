//! [M1-2] `StreamTailProvider` exactly-once contract: high-frequency stateless tail reads race
//! repeated 15-minute `StreamWalCompactor` folds (with revisions crossing the cold/hot boundary);
//! every read sees each primary key exactly once with the right bitemporal (as-of) revision.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicUsize, Ordering::SeqCst};

use arrow::array::TimestampMicrosecondArray as TsArr;
use arrow::array::{AsArray, Float64Array, Int64Array, RecordBatch, StringArray};
use arrow::datatypes::{DataType as DT, Field, Float64Type, Int64Type, Schema, TimeUnit};
use qdp_catalog::{AccessClass, CatalogDbConfig, CatalogStore, ObjectStoreResolver};
use qdp_catalog::{StreamTableSpec, TableOwner, WalSegment, encode_wal_segment};
use qdp_core::LicenseClass;
use qdp_lake::{SqlLakeCommitter, StreamWalCompactor, WriterRole, create_stream_table};
use qdp_query::{QueryEngine, QueryEngineConfig, provider::StreamTailProvider};

const T0: i64 = 1_704_067_200_000_000;
const MIN: i64 = 60_000_000;
const TABLE: &str = "silver.tail_bars";
const N: i64 = 48;
/// `(wal seq, symbol, minute, revision, close, available_at_us)`.
type Row = (i64, &'static str, i64, i64, f64, i64);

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
/// Segment `seq` carries minute `seq-1` for AAA and BBB; every 6th also revises AAA six minutes back,
/// made available 30 minutes after the original bar.
fn plan() -> Vec<Row> {
    let mut out = Vec::new();
    for seq in 1..=N + 6 {
        let m = seq - 1;
        for (sym, px) in [("AAA", 100.0), ("BBB", 500.0)] {
            out.push((
                seq,
                sym,
                m,
                0,
                px + m as f64,
                T0 + (m + 1) * MIN + 1_000_000,
            ));
        }
        if seq % 6 == 0 {
            let r = m - 6;
            out.push((seq, "AAA", r, 1, 9_000.0 + r as f64, T0 + (r + 31) * MIN));
        }
    }
    out
}
fn expected(upto: i64, as_of: i64) -> BTreeMap<(String, i64), (i64, f64)> {
    let mut want: BTreeMap<(String, i64), (i64, f64)> = BTreeMap::new();
    for &(seq, sym, m, rev, px, av) in &plan() {
        if seq <= upto && av <= as_of {
            let e = want.entry((sym.into(), T0 + m * MIN)).or_insert((rev, px));
            if rev >= e.0 {
                *e = (rev, px);
            }
        }
    }
    want
}

async fn put_segment(cat: &CatalogStore, base: &str, seq: i64) -> WalSegment {
    let rows: Vec<Row> = plan().into_iter().filter(|r| r.0 == seq).collect();
    let ts = |f: fn(&Row) -> i64| {
        Arc::new(TsArr::from_iter_values(rows.iter().map(f)).with_timezone("UTC"))
    };
    let b = RecordBatch::try_new(
        schema(),
        vec![
            Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.1))),
            ts(|r| T0 + r.2 * MIN),
            ts(|r| r.5),
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.3))),
            Arc::new(Float64Array::from_iter_values(rows.iter().map(|r| r.4))),
        ],
    )
    .expect("batch");
    let enc = encode_wal_segment(&[b], &spec()).expect("encode");
    let uri = format!("{base}/seg-{seq}.arrow");
    let file = uri.trim_start_matches("file://");
    std::fs::create_dir_all(std::path::Path::new(file).parent().expect("dir")).expect("mkdir");
    std::fs::write(file, &enc.bytes).expect("write wal");
    let len = enc.bytes.len() as i64;
    let seg = WalSegment {
        table_fqn: TABLE.into(),
        shard: 0,
        seq: 0,
        uri,
        row_count: enc.row_count,
        byte_size: len,
        sha256: enc.sha256,
        idempotency_key: format!("seg-{seq}"),
        event_time_us: enc.event_time_us,
        available_at_us: enc.available_at_us,
        compacted: false,
        committed_snapshot_id: None,
        compacted_at_us: None,
    };
    cat.register_wal_segment(&seg).await.expect("register")
}

/// Stateless read: pointer first, then the WAL index; returns the view's `upto` and its rows.
async fn read(
    cat: &CatalogStore,
    lake: &SqlLakeCommitter,
    eng: &QueryEngine,
    filter: &str,
) -> (i64, i64, Vec<(String, i64, i64, f64)>) {
    let (loc, _) = lake.load_table(TABLE).await.expect("pointer");
    let prov = StreamTailProvider::open(eng, cat, TABLE, &loc, None)
        .await
        .expect("tail");
    let (upto, hw) = (prov.wal_upto(), prov.snapshot_wal_hw());
    let ctx = eng.new_session();
    ctx.register_table("t", Arc::new(prov)).expect("reg");
    let sql = format!(
        "SELECT symbol, CAST(event_time_us AS BIGINT), revision_seq, close FROM t {filter}"
    );
    let bs: Vec<RecordBatch> = ctx
        .sql(&sql)
        .await
        .expect("sql")
        .collect()
        .await
        .expect("collect");
    let mut out = Vec::new();
    for b in bs {
        let (s, e) = (
            b.column(0).as_string::<i32>(),
            b.column(1).as_primitive::<Int64Type>(),
        );
        let (r, c) = (
            b.column(2).as_primitive::<Int64Type>(),
            b.column(3).as_primitive::<Float64Type>(),
        );
        out.extend(
            (0..b.num_rows()).map(|i| (s.value(i).to_owned(), e.value(i), r.value(i), c.value(i))),
        );
    }
    (upto, hw, out)
}
fn check(rows: &[(String, i64, i64, f64)], want: &BTreeMap<(String, i64), (i64, f64)>, what: &str) {
    let got: BTreeMap<_, _> = rows
        .iter()
        .map(|r| ((r.0.clone(), r.1), (r.2, r.3)))
        .collect();
    assert_eq!(got.len(), rows.len(), "duplicate primary key in {what}");
    assert_eq!(&got, want, "gap or wrong revision in {what}");
}

async fn run(cat: CatalogStore, tmp: &tempfile::TempDir) {
    cat.run_migrations().await.expect("mig");
    let own = TableOwner {
        table_fqn: TABLE.into(),
        table_owner: "qdp-ingest".into(),
        access_class: AccessClass::Metered,
        pit_time_col: "available_at_us".into(),
        license_class: LicenseClass::SyntheticPublic,
    };
    cat.register_table_owner(&own).await.expect("own");
    let wh = format!("file://{}/wh", tmp.path().display());
    let lake = SqlLakeCommitter::from_pool(cat.pool().clone(), "qdp", &wh);
    create_stream_table(&lake, WriterRole::Ingest, TABLE, &schema(), &spec())
        .await
        .expect("create");
    let qc = QueryEngineConfig::with_spill_dir(tmp.path().join("spill"));
    let eng = QueryEngine::try_new(qc, ObjectStoreResolver::new()).expect("eng");
    let comp = StreamWalCompactor::new(lake.clone(), WriterRole::Ingest);
    let base = format!("file://{}/wal", tmp.path().display());
    for seq in 1..=8 {
        put_segment(&cat, &base, seq).await;
    }
    comp.compact_once(TABLE, T0)
        .await
        .expect("fold")
        .expect("pending");
    let (registered, folded, done) = (
        Arc::new(AtomicI64::new(8)),
        Arc::new(AtomicUsize::new(1)),
        Arc::new(AtomicBool::new(false)),
    );
    let writer = {
        let (cat, base, registered) = (cat.clone(), base.clone(), registered.clone());
        tokio::spawn(async move {
            for seq in 9..=N {
                put_segment(&cat, &base, seq).await;
                registered.store(seq, SeqCst);
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
    };
    let compactor = {
        let (comp, registered, folded, done) = (
            comp.clone(),
            registered.clone(),
            folded.clone(),
            done.clone(),
        );
        tokio::spawn(async move {
            loop {
                if let Some(c) = comp.compact_once(TABLE, T0).await.expect("fold") {
                    folded.fetch_add(1, SeqCst);
                    if c.wal_hw == N {
                        break done.store(true, SeqCst);
                    }
                }
                tokio::time::sleep(std::time::Duration::from_millis(
                    35 + registered.load(SeqCst) as u64 % 7,
                ))
                .await;
            }
        })
    };
    let (mut reads, mut mixed) = (0, 0);
    while !done.load(SeqCst) || reads < 10 {
        let floor = registered.load(SeqCst);
        let (upto, hw, rows) = read(&cat, &lake, &eng, "").await;
        assert!(
            upto >= floor,
            "view {upto} misses segments registered before the read ({floor})"
        );
        check(
            &rows,
            &expected(upto, i64::MAX),
            &format!("read #{reads} (hw {hw}, upto {upto})"),
        );
        mixed += usize::from(hw > 0 && upto > hw);
        reads += 1;
    }
    writer.await.expect("writer");
    compactor.await.expect("compactor");
    assert!(
        folded.load(SeqCst) >= 3,
        "several 15-minute folds raced the readers"
    );
    assert!(
        mixed >= 3,
        "reads straddled the cold/hot cutover ({mixed} of {reads})"
    );
    // Bitemporal as-of across the boundary: revision of minute r becomes visible at (r + 31) min.
    for as_of in [T0 + 20 * MIN, T0 + 36 * MIN + 1, T0 + 80 * MIN] {
        let f = format!("WHERE available_at_us <= to_timestamp_micros({as_of})");
        let (upto, _, rows) = read(&cat, &lake, &eng, &f).await;
        assert_eq!(upto, N);
        check(&rows, &expected(N, as_of), &format!("as-of {as_of}"));
    }
    for seq in N + 1..=N + 6 {
        put_segment(&cat, &base, seq).await; // hot tail (seq=54 revises cold minute 47 at +78m)
    }
    let (_, hw, rows) = read(
        &cat,
        &lake,
        &eng,
        "WHERE available_at_us <= to_timestamp_micros(9000000000000000)",
    )
    .await;
    assert_eq!(hw, N);
    check(
        &rows,
        &expected(N + 6, i64::MAX),
        "hot tail on a fully folded snapshot",
    );
    // Symmetric (> / >=) and monotone Cast / TryCast PIT forms across the cold/hot revision boundary
    // (cold minute 47 rev=0 at +48m vs hot seq=54 rev=1 at +78m) must all return rev=0.
    let pit = T0 + 60 * MIN;
    let pit_want = expected(N + 6, pit);
    for (tag, f) in [
        (
            "mirrored >=",
            format!("WHERE to_timestamp_micros({pit}) >= available_at_us"),
        ),
        (
            "mirrored >",
            format!("WHERE to_timestamp_micros({}) > available_at_us", pit + 1),
        ),
        (
            "cast <=",
            format!("WHERE CAST(available_at_us AS BIGINT) <= {pit}"),
        ),
        (
            "try_cast >=",
            format!("WHERE {pit} >= TRY_CAST(available_at_us AS BIGINT)"),
        ),
        (
            "ns cast <=",
            "WHERE CAST(available_at_us AS TIMESTAMP) <= TIMESTAMP '2024-01-01 01:00:00'".into(),
        ),
        (
            "ns mirrored >",
            "WHERE TIMESTAMP '2024-01-01 01:00:00.000001' > CAST(available_at_us AS TIMESTAMP)"
                .into(),
        ),
        (
            "ns try_cast <=",
            "WHERE TRY_CAST(available_at_us AS TIMESTAMP) <= TIMESTAMP '2024-01-01 01:00:00'"
                .into(),
        ),
    ] {
        let (_, _, rows) = read(&cat, &lake, &eng, &f).await;
        check(&rows, &pit_want, tag);
    }
    // Impure PK expression (divide-by-zero on rows past as-of) must not be pushed before PIT filter.
    let safe_cutoff = T0 + 20 * MIN;
    let probe = format!(
        "WHERE to_timestamp_micros({safe_cutoff}) >= available_at_us AND \
         CAST(1 AS BIGINT) / CASE WHEN event_time_us > to_timestamp_micros({safe_cutoff}) \
         THEN CAST(0 AS BIGINT) ELSE CAST(1 AS BIGINT) END = 1"
    );
    let (_, _, rows) = read(&cat, &lake, &eng, &probe).await;
    check(
        &rows,
        &expected(N + 6, safe_cutoff),
        "impure PK not pushed below PIT",
    );
    // Direct pit_filters check on un-simplified nanosecond casts (sub-microsecond precision).
    let (loc, _) = lake.load_table(TABLE).await.expect("pointer");
    let prov = StreamTailProvider::open(&eng, &cat, TABLE, &loc, None)
        .await
        .expect("tail");
    let ns_col = datafusion::logical_expr::cast(
        datafusion::prelude::col("available_at_us"),
        DT::Timestamp(TimeUnit::Nanosecond, None),
    );
    let ns = |x| {
        datafusion::prelude::lit(datafusion::common::ScalarValue::TimestampNanosecond(
            Some(x),
            None,
        ))
    };
    let us = |x| {
        datafusion::prelude::col("available_at_us").lt_eq(datafusion::prelude::lit(
            datafusion::common::ScalarValue::TimestampMicrosecond(Some(x), Some("UTC".into())),
        ))
    };
    assert_eq!(
        prov.pit_filters(&[ns_col.clone().lt(ns(pit * 1_000 + 500))]),
        vec![us(pit)]
    );
    assert_eq!(
        prov.pit_filters(&[ns_col.clone().lt(ns(pit * 1_000))]),
        vec![us(pit - 1)]
    );
    assert_eq!(
        prov.pit_filters(&[ns(pit * 1_000 + 500).gt_eq(ns_col)]),
        vec![us(pit)]
    );
    cat.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn concurrent_fifteen_min_compaction_cutover_preserves_exactly_once_reads() {
    let tmp = tempfile::tempdir().expect("tmp");
    let url = format!("sqlite://{}?mode=rwc", tmp.path().join("cat.db").display());
    run(CatalogStore::connect(&url).await.expect("sqlite"), &tmp).await;
    let Ok(pg) = std::env::var("QDP_TEST_PG_URL") else {
        return;
    };
    let (base, _) = pg.rsplit_once('/').expect("pg url");
    let admin = CatalogStore::connect(&pg).await.expect("admin");
    let drop = "DROP DATABASE IF EXISTS qdp_m12_tail WITH (FORCE)";
    admin.execute_sql(drop).await.expect("drop");
    admin
        .execute_sql("CREATE DATABASE qdp_m12_tail")
        .await
        .expect("create");
    let pool = CatalogDbConfig::new(format!("{base}/qdp_m12_tail"))
        .max_connections(8)
        .connect()
        .await
        .expect("pg");
    let tmp = tempfile::tempdir().expect("tmp");
    run(CatalogStore::from_pool(pool), &tmp).await;
    admin.execute_sql(drop).await.expect("drop");
}
