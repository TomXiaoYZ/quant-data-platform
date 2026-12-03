//! [M1-2] Object-storage WAL contract: host loss with RPO <= 1 minute read back by a stateless
//! `StreamTailProvider` with zero `LIST`, and a 72h 15-minute `StreamAppend` lifecycle whose
//! maintained `metadata.json` stays under 256 KiB. SQLite always; PG16 / MinIO when configured.

use std::fmt;
use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
use std::sync::{Arc, OnceLock};

use arrow::array::{AsArray, RecordBatch};
use arrow::datatypes::{Float64Type, Int64Type};
use async_trait::async_trait;
use futures::stream::BoxStream;
use object_store::aws::AmazonS3Builder;
use object_store::local::LocalFileSystem;
use object_store::{self as os, ObjectStore, ObjectStoreExt, path::Path};
use qdp_catalog::{AccessClass, CatalogStore, ObjectStoreResolver, StreamTableSpec, TableOwner};
use qdp_core::{LicenseClass, PriceDomain, TimestampUs as Ts};
use qdp_ingest::{
    AtomicClock, IngestBatch, IngestClock, IngestSink, IntervalCode, ObjectStoreWalSink,
    RawBarPayload, RevisionBatch, RevisionRecord, StreamKey, WalSinkConfig,
    compute_batch_idempotency_key, revisions_to_record_batch, sealed_bar_arrow_schema,
    sealed_bars_to_record_batch,
};
use qdp_lake::{
    ObjectStoreRegistry, SqlLakeCommitter, StreamTableMaintainer, StreamWalCompactor, WriterRole,
    create_stream_table,
};
use qdp_query::{QueryEngine, QueryEngineConfig, provider::StreamTailProvider};

const T0: i64 = 1_704_067_200_000_000;
const MIN: i64 = 60_000_000;
const TABLE: &str = "silver.stream_bars";
static LISTS: AtomicUsize = AtomicUsize::new(0);
static GETS: AtomicUsize = AtomicUsize::new(0);

/// Pass-through store counting every `LIST` and `GET` that reaches object storage.
#[derive(Debug)]
struct Counting(Arc<dyn ObjectStore>);
impl fmt::Display for Counting {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Counting({})", self.0)
    }
}
#[async_trait]
impl ObjectStore for Counting {
    async fn put_opts(
        &self,
        l: &Path,
        p: os::PutPayload,
        o: os::PutOptions,
    ) -> os::Result<os::PutResult> {
        self.0.put_opts(l, p, o).await
    }
    async fn put_multipart_opts(
        &self,
        l: &Path,
        o: os::PutMultipartOptions,
    ) -> os::Result<Box<dyn os::MultipartUpload>> {
        self.0.put_multipart_opts(l, o).await
    }
    async fn get_opts(&self, l: &Path, o: os::GetOptions) -> os::Result<os::GetResult> {
        GETS.fetch_add(1, SeqCst);
        self.0.get_opts(l, o).await
    }
    fn delete_stream(
        &self,
        l: BoxStream<'static, os::Result<Path>>,
    ) -> BoxStream<'static, os::Result<Path>> {
        self.0.delete_stream(l)
    }
    fn list(&self, p: Option<&Path>) -> BoxStream<'static, os::Result<os::ObjectMeta>> {
        LISTS.fetch_add(1, SeqCst);
        self.0.list(p)
    }
    async fn list_with_delimiter(&self, p: Option<&Path>) -> os::Result<os::ListResult> {
        LISTS.fetch_add(1, SeqCst);
        self.0.list_with_delimiter(p).await
    }
    async fn copy_opts(&self, a: &Path, b: &Path, o: os::CopyOptions) -> os::Result<()> {
        self.0.copy_opts(a, b, o).await
    }
}

/// Counting stores per `scheme://authority`, pinned once into the process-wide lake registry.
fn stores() -> &'static Vec<(String, Arc<dyn ObjectStore>)> {
    static S: OnceLock<Vec<(String, Arc<dyn ObjectStore>)>> = OnceLock::new();
    S.get_or_init(|| {
        let mut v: Vec<(String, Arc<dyn ObjectStore>)> = vec![(
            "file:///".into(),
            Arc::new(Counting(Arc::new(LocalFileSystem::new()))),
        )];
        if let Ok(ep) = std::env::var("QDP_TEST_S3_ENDPOINT") {
            let bkt = std::env::var("QDP_TEST_S3_BUCKET").expect("QDP_TEST_S3_BUCKET");
            let s3 = AmazonS3Builder::from_env()
                .with_endpoint(ep)
                .with_allow_http(true);
            let s3 = s3.with_bucket_name(&bkt).build().expect("s3");
            v.push((format!("s3://{bkt}"), Arc::new(Counting(Arc::new(s3)))));
        }
        for (b, s) in &v {
            ObjectStoreRegistry::shared()
                .register(b, s.clone())
                .expect("register");
        }
        v
    })
}

/// One catalog backend × object store leg: `(label, catalog url, warehouse uri, store)`.
struct Leg(&'static str, String, String, Arc<dyn ObjectStore>);
async fn legs(tag: &str, dir: &std::path::Path) -> Vec<Leg> {
    let st = stores();
    let sq = format!("sqlite://{}?mode=rwc", dir.join("cat.db").display());
    let file = |n: &str| format!("file://{}/{n}", dir.display());
    let mut out = vec![Leg("sqlite+file", sq, file("wh"), st[0].1.clone())];
    if let Ok(url) = std::env::var("QDP_TEST_PG_URL") {
        let (base, _) = url.rsplit_once('/').expect("pg url");
        let (admin, db) = (
            CatalogStore::connect(&url).await.expect("pg"),
            format!("qdp_m12_{tag}"),
        );
        let drop = format!("DROP DATABASE IF EXISTS {db} WITH (FORCE)");
        admin.execute_sql(&drop).await.expect("drop");
        admin
            .execute_sql(&format!("CREATE DATABASE {db}"))
            .await
            .expect("create");
        let (wh, s) = match st.get(1) {
            Some((b, s)) => (
                format!("{b}/qdp-m12-{tag}-{}", std::process::id()),
                s.clone(),
            ),
            None => (file("wh-pg"), st[0].1.clone()),
        };
        out.push(Leg("pg16", format!("{base}/{db}"), wh, s));
    }
    out
}

async fn setup(leg: &Leg) -> (CatalogStore, SqlLakeCommitter) {
    let store = CatalogStore::connect(&leg.1).await.expect("catalog");
    store.run_migrations().await.expect("migrations");
    let own = TableOwner {
        table_fqn: TABLE.into(),
        table_owner: WriterRole::Ingest.as_str().into(),
        access_class: AccessClass::Metered,
        pit_time_col: "available_at_us".into(),
        license_class: LicenseClass::SyntheticPublic,
    };
    store.register_table_owner(&own).await.expect("owner");
    let lake = SqlLakeCommitter::from_pool(store.pool().clone(), "qdp", &leg.2);
    let (schema, spec) = (sealed_bar_arrow_schema(), StreamTableSpec::sealed_bars());
    create_stream_table(&lake, WriterRole::Ingest, TABLE, &schema, &spec)
        .await
        .expect("table");
    (store, lake)
}

fn key() -> StreamKey {
    StreamKey::new("qdp-test", "SIMX", "AAA", IntervalCode::M1)
}
fn record(minute: i64, px: f64, avail: i64) -> qdp_ingest::SealedBarRecord {
    let open_time_us = T0 + minute * MIN;
    let raw = RawBarPayload {
        symbol: "AAA".into(),
        open_time_us,
        close_time_us: open_time_us + MIN,
        open: px,
        high: px,
        low: px,
        close: px,
        volume: 1.0,
        turnover: None,
        mark_close: None,
        funding_rate: None,
        seq: None,
        is_closed: true,
    };
    raw.validate_into_sealed(&key(), PriceDomain::PositiveOnly, Ts(avail))
        .expect("bar")
}
fn sealed(minute: i64, px: f64, avail: i64) -> IngestBatch {
    let r = record(minute, px, avail);
    let e = [(r.bar.open_time.0, 0, r.content_sha256.as_str())];
    IngestBatch {
        idempotency_key: compute_batch_idempotency_key("qdp.batch.sealed.v1", &key(), e),
        key: key(),
        records: sealed_bars_to_record_batch(std::slice::from_ref(&r)).expect("batch"),
        sealed_upto: Some(r.bar.close_time),
    }
}
fn revision(minute: i64, old_px: f64, px: f64, avail: i64) -> RevisionBatch {
    let (old, new) = (record(minute, old_px, avail), record(minute, px, avail));
    let rec = RevisionRecord {
        key: key(),
        revision_seq: 1,
        old_content_sha256: old.content_sha256,
        new_content_sha256: new.content_sha256.clone(),
        old_bar: old.bar,
        new_bar: new.bar,
        detected_at: Ts(avail),
    };
    let e = [(new.bar.open_time.0, 1, new.content_sha256.as_str())];
    RevisionBatch {
        idempotency_key: compute_batch_idempotency_key("qdp.batch.rev.v1", &key(), e),
        key: key(),
        detected_at: Ts(avail),
        record_batch: revisions_to_record_batch(std::slice::from_ref(&rec)).expect("rev"),
        revisions: vec![rec],
    }
}

/// A fresh, disk-less query node: new catalog pool and engine, pointer read before the WAL index.
async fn read(leg: &Leg, sql: &str) -> Vec<(i64, i64, f64, i64)> {
    let store = CatalogStore::connect(&leg.1).await.expect("node catalog");
    let lake = SqlLakeCommitter::from_pool(store.pool().clone(), "qdp", &leg.2);
    let (loc, _) = lake.load_table(TABLE).await.expect("pointer");
    let res = ObjectStoreResolver::new();
    for (b, s) in stores() {
        res.register(b, s.clone()).expect("res");
    }
    let spill = tempfile::tempdir().expect("spill");
    let eng =
        QueryEngine::try_new(QueryEngineConfig::with_spill_dir(spill.path()), res).expect("eng");
    let prov = StreamTailProvider::open(&eng, &store, TABLE, &loc, None)
        .await
        .expect("tail");
    let ctx = eng.new_session();
    ctx.register_table("t", Arc::new(prov)).expect("register");
    let bs: Vec<RecordBatch> = ctx
        .sql(sql)
        .await
        .expect("sql")
        .collect()
        .await
        .expect("collect");
    store.close().await;
    let mut out = Vec::new();
    for b in bs {
        let i = |c: usize| b.column(c).as_primitive::<Int64Type>().clone();
        let (e, r, a, c) = (
            i(0),
            i(1),
            i(3),
            b.column(2).as_primitive::<Float64Type>().clone(),
        );
        out.extend((0..b.num_rows()).map(|k| (e.value(k), r.value(k), c.value(k), a.value(k))));
    }
    out
}
const SQL: &str = "SELECT CAST(event_time_us AS BIGINT), revision_seq, close, \
    CAST(available_at_us AS BIGINT) FROM t ORDER BY 1";

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stream_wal_host_loss_rpo_bounded_and_stateless_tail_zero_list_calls() {
    let tmp = tempfile::tempdir().expect("tmp");
    for leg in legs("host_loss", tmp.path()).await {
        let (store, lake) = setup(&leg).await;
        let host = tempfile::tempdir().expect("host disk");
        let clock = Arc::new(AtomicClock::new(Ts(T0)));
        let cfg = WalSinkConfig::new(TABLE, format!("{}/_wal", leg.2));
        let sink = ObjectStoreWalSink::new(cfg, leg.3.clone(), store.clone(), clock.clone());
        let comp = StreamWalCompactor::new(lake.clone(), WriterRole::Ingest);
        for m in 0..10 {
            let t = T0 + (m + 1) * MIN + 1_000_000;
            clock.set(Ts(t));
            sink.write_sealed_batch(sealed(m, 100.0 + m as f64, t))
                .await
                .expect("wal write");
            if m == 5 {
                let c = comp
                    .compact_once(TABLE, t)
                    .await
                    .expect("fold")
                    .expect("pending");
                assert_eq!((c.prev_wal_hw, c.wal_hw, c.rows), (0, 5, 5), "{}", leg.0);
            }
        }
        let segs = store
            .wal_segments_after(TABLE, 0, None)
            .await
            .expect("segs");
        assert_eq!(
            segs.len(),
            9,
            "one segment per elapsed 1-minute window ({})",
            leg.0
        );
        let again = store
            .register_wal_segment(&segs[0])
            .await
            .expect("idempotent");
        assert_eq!(again.seq, segs[0].seq);
        assert_eq!(
            store
                .wal_segments_after(TABLE, 0, None)
                .await
                .expect("segs")
                .len(),
            9
        );
        // Host loss: the ingest process and its whole local disk vanish without a final flush.
        let crash_us = clock.now_us().0;
        drop(sink);
        std::fs::remove_dir_all(host.path()).expect("destroy host disk");
        store.close().await;
        let gets = GETS.load(SeqCst);
        let rows = read(&leg, SQL).await;
        let want: Vec<(i64, i64, f64)> = (0..9)
            .map(|m| (T0 + m * MIN, 0, 100.0 + m as f64))
            .collect();
        let got: Vec<(i64, i64, f64)> = rows.iter().map(|r| (r.0, r.1, r.2)).collect();
        assert_eq!(
            got, want,
            "flushed rows survive host loss exactly once ({})",
            leg.0
        );
        let durable = rows.iter().map(|r| r.3).max().expect("rows");
        assert!(
            crash_us - durable <= MIN,
            "RPO {}us > 1 minute ({})",
            crash_us - durable,
            leg.0
        );
        assert!(GETS.load(SeqCst) > gets, "tail is read by point GETs");
        assert_eq!(
            LISTS.load(SeqCst),
            0,
            "zero LIST on WAL write, fold and tail read ({})",
            leg.0
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn seventy_two_hour_stream_lifecycle_keeps_metadata_under_256_kib() {
    let tmp = tempfile::tempdir().expect("tmp");
    for leg in legs("lifecycle_72h", tmp.path()).await {
        let (store, lake) = setup(&leg).await;
        let clock = Arc::new(AtomicClock::new(Ts(T0)));
        let cfg = WalSinkConfig::new(TABLE, format!("{}/_wal", leg.2));
        let sink = ObjectStoreWalSink::new(cfg, leg.3.clone(), store.clone(), clock.clone());
        let comp = StreamWalCompactor::new(lake.clone(), WriterRole::Ingest);
        let maint =
            StreamTableMaintainer::new(lake.clone(), WriterRole::Ingest, Default::default());
        let (mut revised, mut now, mut gc) = (Vec::new(), T0, 0);
        let first_uri = std::cell::OnceCell::new();
        for cycle in 0..288_i64 {
            for i in 0..15 {
                let m = cycle * 15 + i;
                now = T0 + (m + 1) * MIN + 1_000_000;
                clock.set(Ts(now));
                sink.write_sealed_batch(sealed(m, 100.0 + m as f64, now))
                    .await
                    .expect("wal");
            }
            if cycle % 24 == 23 {
                let m = cycle * 15 - 30; // folded an earlier cycle: the revision crosses cold/hot
                sink.write_revision_batch(revision(m, 100.0 + m as f64, 1.0 + m as f64, now))
                    .await
                    .expect("rev");
                revised.push(m);
            }
            sink.flush().await.expect("graceful flush");
            let c = comp
                .compact_once(TABLE, now)
                .await
                .expect("fold")
                .expect("pending");
            assert_eq!(c.segments, 15, "15 one-minute segments per 15-minute fold");
            if first_uri.get().is_none() {
                let s = store
                    .wal_segments_after(TABLE, 0, Some(1))
                    .await
                    .expect("seg");
                first_uri.set(s[0].uri.clone()).expect("once");
            }
            if cycle % 4 == 3 {
                let rep = maint
                    .run(TABLE, now, cycle % 96 == 95)
                    .await
                    .expect("maintain");
                gc += rep.deleted_wal_segments;
            }
        }
        let (loc, meta) = lake.load_table(TABLE).await.expect("load");
        let (os, path) = ObjectStoreRegistry::shared()
            .resolve(&loc)
            .expect("resolve");
        let size = os.head(&path).await.expect("head").size;
        eprintln!(
            "[{}] metadata.json {size} B, {} snapshots, {gc} WAL segments GC'd",
            leg.0,
            meta.snapshots().count()
        );
        assert!(
            size < 262_144,
            "metadata.json {size} B >= 256 KiB ({})",
            leg.0
        );
        assert!(meta.metadata_log().len() <= 16);
        assert!(
            meta.snapshots().count() >= 288,
            "72h retention keeps every 15-minute snapshot"
        );
        let left = store
            .wal_segments_after(TABLE, 0, None)
            .await
            .expect("left")
            .len();
        assert!(
            gc >= 4000 && left + gc == 288 * 15,
            "WAL GC: {gc} deleted, {left} left"
        );
        let (os, p) = ObjectStoreRegistry::shared()
            .resolve(first_uri.get().expect("uri"))
            .expect("r");
        assert!(
            matches!(os.head(&p).await, Err(os::Error::NotFound { .. })),
            "GC'd WAL object removed"
        );
        let rows = read(&leg, SQL).await;
        assert_eq!(
            rows.len(),
            288 * 15,
            "zero row loss across 288 folds + maintenance ({})",
            leg.0
        );
        for (k, r) in rows.iter().enumerate() {
            let m = k as i64;
            let px = if revised.contains(&m) {
                1.0 + m as f64
            } else {
                100.0 + m as f64
            };
            assert_eq!(
                (r.0, r.1, r.2),
                (T0 + m * MIN, i64::from(revised.contains(&m)), px)
            );
        }
        let total: u64 = meta
            .current_snapshot()
            .expect("snap")
            .summary()
            .additional_properties["total-records"]
            .parse()
            .expect("n");
        assert_eq!(
            total,
            (288 * 15 + revised.len()) as u64,
            "bitemporal history kept in the lake"
        );
        store.close().await;
        assert_eq!(
            LISTS.load(SeqCst),
            0,
            "zero LIST through 72h of folds and maintenance"
        );
    }
}
