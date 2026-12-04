//! Contract: stateless multi-replica Flight `DoGet` sharded by Rendezvous hash under the PIT/holdout
//! clip barrier, and zero-credential Flight `DoPut` with all-or-nothing bitemporal validation.

use arrow::array::TimestampMicrosecondArray as TsArray;
use arrow::array::{AsArray, Float64Array, Int64Array, RecordBatch, StringArray};
use arrow::datatypes::{DataType, Field, Int64Type, Schema as ArrowSchema, TimeUnit};
use arrow_flight::{
    FlightData, FlightDescriptor, FlightInfo, PutResult, Ticket, decode::FlightRecordBatchStream,
    encode::FlightDataEncoderBuilder, error::FlightError,
    flight_service_client::FlightServiceClient,
};
use async_trait::async_trait;
use base64::{Engine as _, engine::general_purpose::STANDARD as B64};
use ed25519_dalek::SigningKey;
use futures::{TryStreamExt, stream::BoxStream};
use iceberg::spec::{NestedField, PrimitiveType, Schema as IceSchema, SortOrder, Type};
use object_store::{
    self as os, MultipartUpload, ObjectStore, PutMultipartOptions, path::Path as P,
};
use object_store::{Result as R, local::LocalFileSystem};
use qdp_access::{
    AccessError, AccessGateway, AccessRequestContext, FlightServerHandle, GatewayConfig,
    ReadReceiptV2, SignedTicket, TicketKind, TicketPayload, canonical_json_string,
    rendezvous_owner, sha256_hex, spawn_flight_server,
};
use qdp_catalog::{AccessClass, CatalogDbConfig, CatalogStore, ObjectStoreResolver, TableOwner};
use qdp_core::LicenseClass;
use qdp_lake::{
    CommitOp, LakeCommitter, ParquetWriteOptions, SqlLakeCommitter, WriterRole, arrow_schema,
    write_data_file,
};
use qdp_query::{QueryEngine, QueryEngineConfig};
use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tempfile::TempDir;
use tonic::{Code, Request, Status, metadata::MetadataValue, transport::Channel};
use uuid::Uuid;

const WS: Uuid = Uuid::from_u128(0x0195_a5b6_c7d8_7e9f_8a0b_1c2d_3e4f_5062);
const BASE_US: i64 = 1_704_067_200_000_000;
const DAY_US: i64 = 86_400_000_000;
const HOLDOUT_US: i64 = BASE_US + 2 * DAY_US;
const FILES: i64 = 24;
const ROWS_PER_FILE: i64 = 40;
/// Injected per-GET object-store latency; replicas read files serially (`target_partitions = 1`).
const GET_LATENCY: Duration = Duration::from_millis(30);

async fn on_every_backend(test: &str, check: impl AsyncFn(&CatalogStore)) {
    let dir = TempDir::new().expect("tmp");
    let url = format!(
        "sqlite://{}?mode=rwc",
        dir.path().join("access.db").display()
    );
    let sq = CatalogStore::connect(&url).await.expect("sqlite");
    sq.run_migrations().await.expect("sqlite mig");
    check(&sq).await;
    sq.close().await;
    let Ok(pg_url) = std::env::var("QDP_TEST_PG_URL") else {
        assert!(
            std::env::var_os("CI").is_none(),
            "QDP_TEST_PG_URL must be set in CI"
        );
        eprintln!("QDP_TEST_PG_URL unset: PG16 leg of `{test}` skipped");
        return;
    };
    let db = format!("qdp_access_it_{test}");
    let (base, _) = pg_url.rsplit_once('/').expect("pg db");
    let admin = CatalogStore::connect(&pg_url).await.expect("pg admin");
    let drop_sql = format!("DROP DATABASE IF EXISTS {db} WITH (FORCE)");
    admin.execute_sql(&drop_sql).await.expect("drop stale");
    admin
        .execute_sql(&format!("CREATE DATABASE {db}"))
        .await
        .expect("create db");
    let pool = CatalogDbConfig::new(format!("{base}/{db}"))
        .max_connections(16)
        .acquire_timeout(Duration::from_secs(10))
        .connect()
        .await
        .expect("pg pool");
    let pg = CatalogStore::from_pool(pool);
    pg.run_migrations().await.expect("pg mig");
    check(&pg).await;
    pg.close().await;
    admin.execute_sql(&drop_sql).await.expect("drop db");
    admin.close().await;
}

fn cfg() -> GatewayConfig {
    let mut c = GatewayConfig::new("qdp", SigningKey::from_bytes(&[0x11; 32]), [0x42; 32])
        .with_basic_credential("analyst", "secret", "alice", "tok-alice")
        .with_basic_credential("bob", "secret2", "bob", "tok-bob");
    c.holdout_cutoff_us = Some(HOLDOUT_US);
    c
}
fn engine(tmp: &Path, res: ObjectStoreResolver, parts: usize) -> QueryEngine {
    let mut q = QueryEngineConfig::with_spill_dir(tmp.join(format!("spill-{}", Uuid::new_v4())));
    q.target_partitions = parts;
    QueryEngine::try_new(q, res).expect("engine")
}
async fn serve(gw: &AccessGateway) -> FlightServerHandle {
    spawn_flight_server(gw.clone(), SocketAddr::from(([127, 0, 0, 1], 0)))
        .await
        .expect("srv")
}
async fn client(uri: &str) -> FlightServiceClient<Channel> {
    let ch = Channel::from_shared(uri.replacen("grpc://", "http://", 1)).expect("uri");
    FlightServiceClient::new(ch.connect().await.expect("connect"))
        .max_decoding_message_size(64 << 20)
}
fn authed<T>(msg: T, tok: &str) -> Request<T> {
    let mut r = Request::new(msg);
    if !tok.is_empty() {
        let v = MetadataValue::try_from(format!("Bearer {tok}")).expect("hdr");
        r.metadata_mut().insert("authorization", v);
    }
    r
}

/// Remote object store stand-in: fixed latency per `.parquet` GET; records which data files it served.
#[derive(Debug)]
struct SlowStore {
    inner: LocalFileSystem,
    gets: AtomicU64,
    served: Mutex<BTreeSet<String>>,
}
impl std::fmt::Display for SlowStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("SlowStore")
    }
}
impl SlowStore {
    fn take_served(&self) -> BTreeSet<String> {
        std::mem::take(&mut *self.served.lock().expect("lock"))
    }
}
#[async_trait]
impl ObjectStore for SlowStore {
    async fn put_opts(&self, l: &P, p: os::PutPayload, o: os::PutOptions) -> R<os::PutResult> {
        self.inner.put_opts(l, p, o).await
    }
    async fn put_multipart_opts(
        &self,
        l: &P,
        o: PutMultipartOptions,
    ) -> R<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(l, o).await
    }
    async fn get_opts(&self, l: &P, o: os::GetOptions) -> R<os::GetResult> {
        if !o.head && l.as_ref().ends_with(".parquet") {
            tokio::time::sleep(GET_LATENCY).await;
            self.gets.fetch_add(1, Relaxed);
            self.served.lock().expect("lock").insert(format!("/{l}"));
        }
        self.inner.get_opts(l, o).await
    }
    fn delete_stream(&self, l: BoxStream<'static, R<P>>) -> BoxStream<'static, R<P>> {
        self.inner.delete_stream(l)
    }
    fn list(&self, p: Option<&P>) -> BoxStream<'static, R<os::ObjectMeta>> {
        self.inner.list(p)
    }
    async fn list_with_delimiter(&self, p: Option<&P>) -> R<os::ListResult> {
        self.inner.list_with_delimiter(p).await
    }
    async fn copy_opts(&self, a: &P, b: &P, o: os::CopyOptions) -> R<()> {
        self.inner.copy_opts(a, b, o).await
    }
}

fn opt(id: i32, n: &str, t: PrimitiveType) -> Arc<NestedField> {
    Arc::new(NestedField::optional(id, n, Type::Primitive(t)))
}
fn dist_schema() -> IceSchema {
    use PrimitiveType::{Double, Long, Timestamptz};
    IceSchema::builder()
        .with_fields([
            opt(1, "id", Long),
            opt(2, "available_at", Timestamptz),
            opt(3, "close", Double),
        ])
        .build()
        .expect("schema")
}
/// Rows with `id % 4 == 3` become available after the holdout cutoff and must never be observable.
fn hidden(id: i64) -> bool {
    id % 4 == 3
}
fn dist_batch(f: i64) -> RecordBatch {
    let ids: Vec<i64> = (f * ROWS_PER_FILE..(f + 1) * ROWS_PER_FILE).collect();
    let at = ids
        .iter()
        .map(|&i| BASE_US + if hidden(i) { 3 * DAY_US } else { DAY_US });
    RecordBatch::try_new(
        arrow_schema(&dist_schema()).expect("arrow"),
        vec![
            Arc::new(Int64Array::from(ids.clone())),
            Arc::new(TsArray::from_iter_values(at).with_timezone("+00:00")),
            Arc::new(Float64Array::from_iter_values(
                ids.iter().map(|&i| i as f64),
            )),
        ],
    )
    .expect("batch")
}
/// Registers `fqn` (owner `qdp-worker`, PIT column `available_at`) and creates it in a `file://` lake.
async fn create(
    store: &CatalogStore,
    root: &Path,
    fqn: &str,
    sc: IceSchema,
    protected: bool,
) -> SqlLakeCommitter {
    let (access_class, license_class) = match protected {
        true => (AccessClass::Protected, LicenseClass::InternalResearchOnly),
        false => (AccessClass::Open, LicenseClass::SyntheticPublic),
    };
    let (table_fqn, table_owner, pit_time_col) =
        (fqn.into(), "qdp-worker".into(), "available_at".into());
    let o = TableOwner {
        table_fqn,
        table_owner,
        access_class,
        pit_time_col,
        license_class,
    };
    store.register_table_owner(&o).await.expect("owner");
    let wh = format!("file://{}/wh", root.display());
    let c = SqlLakeCommitter::from_pool(store.pool().clone(), "qdp", &wh);
    let (so, props) = (SortOrder::unsorted_order(), BTreeMap::new());
    let r = c
        .create_table_with_sort_order(WriterRole::Worker, fqn, sc, &[], so, props)
        .await;
    r.expect("create");
    c
}
fn ids(bs: &[RecordBatch]) -> Vec<i64> {
    let mut out = Vec::new();
    for b in bs {
        out.extend(b.column(0).as_primitive::<Int64Type>().values());
    }
    out.sort_unstable();
    out
}
type Rbs = Result<Vec<RecordBatch>, Status>;
async fn flight_info(uri: &str, cmd: &str, tok: &str) -> Result<FlightInfo, Status> {
    let (d, mut c) = (FlightDescriptor::new_cmd(cmd.to_owned()), client(uri).await);
    Ok(c.get_flight_info(authed(d, tok)).await?.into_inner())
}
async fn finfo(uri: &str, cmd: &str) -> FlightInfo {
    flight_info(uri, cmd, "tok-alice")
        .await
        .expect("flight info")
}
async fn do_get(uri: &str, t: Ticket, tok: &str) -> Rbs {
    let st = client(uri).await.do_get(authed(t, tok)).await?.into_inner();
    let st = FlightRecordBatchStream::new_from_flight_data(st.map_err(FlightError::from));
    Ok(st.try_collect().await.expect("decode"))
}
/// Fetches every endpoint concurrently from its pinned location (or `dflt`).
async fn fetch(info: &FlightInfo, dflt: &str) -> Rbs {
    let futs = info.endpoint.iter().map(|ep| {
        let uri = ep.location.first().map_or(dflt, |l| &l.uri).to_owned();
        let t = ep.ticket.clone().expect("ticket");
        async move { do_get(&uri, t, "tok-alice").await }
    });
    Ok(futures::future::try_join_all(futs).await?.concat())
}
fn decode_ticket(raw: &[u8]) -> TicketPayload {
    let env: SignedTicket = serde_json::from_slice(raw).expect("env");
    serde_json::from_slice(&B64.decode(env.payload_b64).expect("b64")).expect("payload")
}
fn receipt(info: &FlightInfo) -> ReadReceiptV2 {
    ReadReceiptV2::from_json_bytes(&info.app_metadata).expect("receipt")
}

struct Fleet {
    reps: Vec<(AccessGateway, FlightServerHandle, Arc<SlowStore>)>,
    coord: FlightServerHandle,
    locs: Vec<String>,
}
impl Fleet {
    async fn spawn(store: &CatalogStore, tmp: &Path, n: usize) -> Self {
        let mut replicas = Vec::new();
        for _ in 0..n {
            let slow = Arc::new(SlowStore {
                inner: LocalFileSystem::new(),
                gets: AtomicU64::new(0),
                served: Mutex::new(BTreeSet::new()),
            });
            let res = ObjectStoreResolver::new();
            res.register("file:///", slow.clone()).expect("register");
            let gw = AccessGateway::new(store.clone(), engine(tmp, res, 1), cfg());
            let srv = serve(&gw).await;
            replicas.push((gw, srv, slow));
        }
        let locs: Vec<String> = replicas.iter().map(|r| r.1.flight_uri()).collect();
        let c = cfg().with_replicas(locs.clone());
        let coord_gw =
            AccessGateway::new(store.clone(), engine(tmp, ObjectStoreResolver::new(), 4), c);
        let coord = serve(&coord_gw).await;
        Self {
            reps: replicas,
            coord,
            locs,
        }
    }
    async fn shutdown(self) {
        for (_, s, _) in self.reps {
            s.shutdown().await;
        }
        self.coord.shutdown().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn multi_replica_parallel_doget_scales_throughput_with_rendezvous_affinity_and_clip_barrier()
{
    on_every_backend("dist_doget", async |store| {
        let tmp = TempDir::new().expect("tmp");
        let root = tmp.path().canonicalize().expect("canon");
        let c = create(store, &root, "silver.dist", dist_schema(), true).await;
        let (_, meta) = c.load_table("silver.dist").await.expect("load");
        let (mut added_files, wo) = (Vec::new(), ParquetWriteOptions::default());
        for f in 0..FILES {
            added_files.push(
                write_data_file(&meta, &dist_batch(f), &wo)
                    .await
                    .expect("df"),
            );
        }
        let (branch, properties_patch) = ("main".into(), BTreeMap::new());
        let op = CommitOp::FastAppend {
            branch,
            added_files,
            properties_patch,
        };
        c.commit(WriterRole::Worker, "silver.dist", op)
            .await
            .expect("commit");
        let visible: Vec<i64> = (0..FILES * ROWS_PER_FILE).filter(|&i| !hidden(i)).collect();

        // 1 -> 2 -> 4 replicas, each on a fresh fleet (no warm caches): same rows, shorter wall time.
        let cmd = r#"{"scan":"silver.dist","columns":["id","close"]}"#;
        let mut times = Vec::new();
        for n in [1, 2, 4] {
            let fl = Fleet::spawn(store, &root, n).await;
            let info = finfo(&fl.coord.grpc_uri(), cmd).await;
            assert_eq!(info.endpoint.len(), n, "one shard per replica");
            let t0 = Instant::now();
            let got = fetch(&info, "").await.expect("fetch");
            times.push(t0.elapsed().as_secs_f64());
            assert_eq!(
                ids(&got),
                visible,
                "{n} replicas must return exactly the clipped table"
            );
            let loads: Vec<u64> = fl.reps.iter().map(|r| r.2.gets.load(Relaxed)).collect();
            assert!(
                loads.iter().all(|&g| g > 0),
                "every replica serves its shard: {loads:?}"
            );
            fl.shutdown().await;
        }
        eprintln!("sharded DoGet wall time 1/2/4 replicas: {times:?}");
        let faster = times[1] < 0.85 * times[0] && times[2] < 0.70 * times[0];
        assert!(faster, "sharding must cut wall time: {times:?}");

        let fl = Fleet::spawn(store, &root, 4).await;
        let coord = fl.coord.grpc_uri();
        let info = finfo(&coord, cmd).await;
        let rc = receipt(&info);
        rc.verify_offline(&SigningKey::from_bytes(&[0x11; 32]).verifying_key())
            .expect("receipt sig");
        assert_eq!(rc.claim.effective_cutoff_us, Some(HOLDOUT_US));

        // Each shard is pinned to its HRW owner; the shard union is exactly the receipt's file set.
        let mut union = BTreeSet::new();
        let mut pinned: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
        for ep in &info.endpoint {
            let p = decode_ticket(&ep.ticket.as_ref().expect("t").ticket);
            let (who, cut) = (p.principal.as_str(), p.effective_cutoff_us);
            assert_eq!((who, cut), ("alice", Some(HOLDOUT_US)));
            let TicketKind::ScanTask(s) = &p.kind else {
                panic!("kind")
            };
            let clip = (s.holdout_cutoff_us, s.pit_col.as_deref());
            assert_eq!(clip, (Some(HOLDOUT_US), Some("available_at")));
            let loc = &ep.location.first().expect("location").uri;
            for t in &s.tasks {
                let (f, sz) = (&t.file_path, t.file_size_bytes);
                assert_eq!(
                    &fl.locs[rendezvous_owner(f, &fl.locs)],
                    loc,
                    "{f} off its HRW owner"
                );
                let local = f.trim_start_matches("file://").to_owned();
                pinned.entry(loc.clone()).or_default().insert(local);
                let fresh = union.insert(format!("qdp.silver.dist|{f}|{sz}"));
                assert!(fresh, "{f} in two shards");
            }
        }
        assert_eq!(union.len(), FILES as usize);
        let canon = canonical_json_string(&serde_json::to_value(&union).expect("v")).expect("c");
        let dig = sha256_hex(canon.as_bytes());
        assert_eq!(
            dig, rc.claim.files_digest,
            "files_digest == union of shard files"
        );

        // Affinity: repeated fetches hit the same replica for the same file; replica fetches record no receipts.
        for _ in 0..2 {
            assert_eq!(ids(&fetch(&info, "").await.expect("fetch")), visible);
            for (r, loc) in fl.reps.iter().zip(&fl.locs) {
                let want = pinned.get(loc).cloned().unwrap_or_default();
                assert_eq!(r.2.take_served(), want, "replica {loc} read foreign files");
            }
        }
        let rc2 = receipt(&finfo(&coord, cmd).await);
        assert_eq!(
            rc2.seq,
            rc.seq + 1,
            "exactly one ReadReceiptV2 per sharded scan"
        );

        // Division-by-zero side channel: id 7 is past the holdout; the predicate only sees clipped rows.
        let trap = r#"{"scan":"silver.dist","columns":["id"],"predicates":["id / (id - 7) >= 0"]}"#;
        let got = fetch(&finfo(&coord, trap).await, "")
            .await
            .expect("barrier holds, no error");
        let want: Vec<i64> = visible
            .iter()
            .copied()
            .filter(|&i| i / (i - 7) >= 0)
            .collect();
        assert_eq!(ids(&got), want);
        for bad in [
            r#"{"scan":"silver.dist","predicates":["id + 1"]}"#,
            r#"{"scan":"silver.dist","predicates":["id > 0; DROP TABLE x"]}"#,
            r#"{"scan":"silver.dist","predicates":["nope > 1"]}"#,
            r#"{"scan":"silver.dist","predicates":["available_at <= now()"]}"#,
            r#"{"scan":"silver.dist","limit":1}"#,
        ] {
            let e = flight_info(&coord, bad, "tok-alice").await.expect_err(bad);
            assert_eq!(e.code(), Code::InvalidArgument, "{bad}: {e}");
        }

        // Tickets are bound to principal, MAC and expiry, on every replica.
        let ep = &info.endpoint[0];
        let (loc, t) = (ep.location[0].uri.clone(), ep.ticket.clone().expect("t"));
        let e = do_get(&loc, t.clone(), "tok-bob")
            .await
            .expect_err("wrong principal");
        assert_eq!(e.code(), Code::PermissionDenied);
        let mut env: SignedTicket = serde_json::from_slice(&t.ticket).expect("env");
        let mut body: serde_json::Value =
            serde_json::from_slice(&B64.decode(&env.payload_b64).expect("b64")).expect("j");
        body["effective_cutoff_us"] = serde_json::json!(BASE_US + 9 * DAY_US);
        env.payload_b64 = B64.encode(serde_json::to_vec(&body).expect("ser"));
        let forged = Ticket::new(serde_json::to_vec(&env).expect("ser"));
        let e = do_get(&loc, forged, "tok-alice")
            .await
            .expect_err("tampered");
        assert_eq!(e.code(), Code::PermissionDenied);
        let late = Some(chrono::Utc::now().timestamp_micros() + 600_000_000);
        let e = fl.reps[0]
            .0
            .execute_signed_ticket("alice", &t.ticket, late)
            .await
            .err();
        assert!(
            matches!(e, Some(AccessError::InvalidTicket(_))),
            "expired ticket accepted"
        );
        let e = do_get(&loc, t, "").await.expect_err("anon");
        assert_eq!(e.code(), Code::Unauthenticated);

        // The single-node SQL path is unchanged: one location-less endpoint served by the coordinator.
        let si = finfo(&coord, "SELECT id FROM silver.dist").await;
        assert!(si.endpoint.len() == 1 && si.endpoint[0].location.is_empty());
        assert_eq!(ids(&fetch(&si, &coord).await.expect("sql get")), visible);
        fl.shutdown().await;

        // Rendezvous membership changes move only the files won or lost by the changed replica.
        let keys: Vec<String> = (0..2000)
            .map(|i| format!("s3://lake/d/{i:05}.parquet"))
            .collect();
        let reps: Vec<String> = (0..4).map(|i| format!("grpc://10.0.0.{i}:50051")).collect();
        let owner = |k: &str, r: &[String]| r[rendezvous_owner(k, r)].clone();
        let (mut grown, mut shrunk) = (reps.clone(), reps.clone());
        grown.push("grpc://10.0.0.9:50051".into());
        let gone = shrunk.remove(1);
        let (mut moved_in, mut moved_out) = (0, 0);
        for k in &keys {
            let (o4, o5, o3) = (owner(k, &reps), owner(k, &grown), owner(k, &shrunk));
            if o5 != o4 {
                assert_eq!(o5, grown[4], "add moved {k} between surviving replicas");
                moved_in += 1;
            }
            if o4 != gone {
                assert_eq!(o3, o4, "remove moved {k} off a surviving replica");
            } else {
                moved_out += 1;
            }
        }
        let n = keys.len();
        let added_ok = moved_in > n / 8 && moved_in < n * 3 / 10;
        assert!(added_ok, "add moved {moved_in}/{n} (~1/5 expected)");
        let removed_ok = moved_out > n / 6 && moved_out < n / 3;
        assert!(removed_ok, "remove moved {moved_out}/{n} (~1/4 expected)");
    })
    .await;
}

fn tick_schema() -> IceSchema {
    use PrimitiveType::{Double, Long, String as Str, Timestamptz};
    IceSchema::builder()
        .with_fields([
            opt(1, "id", Long),
            opt(2, "symbol", Str),
            opt(3, "event_time", Timestamptz),
            opt(4, "available_at", Timestamptz),
            opt(5, "close", Double),
        ])
        .build()
        .expect("schema")
}
/// Batch as an external client would build it: no Iceberg field ids, `UTC` zone, its own column order.
fn ext_batch(rows: &[(i64, Option<i64>, i64, f64)]) -> RecordBatch {
    let ts = |n| {
        Field::new(
            n,
            DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            true,
        )
    };
    let sc = ArrowSchema::new(vec![
        Field::new("close", DataType::Float64, true),
        Field::new("id", DataType::Int64, true),
        Field::new("symbol", DataType::Utf8, true),
        ts("event_time"),
        ts("available_at"),
    ]);
    let tcol = |v: Vec<Option<i64>>| Arc::new(TsArray::from(v).with_timezone("UTC"));
    RecordBatch::try_new(
        Arc::new(sc),
        vec![
            Arc::new(Float64Array::from_iter_values(rows.iter().map(|r| r.3))),
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.0))),
            Arc::new(StringArray::from_iter_values(rows.iter().map(|_| "SYN"))),
            tcol(rows.iter().map(|r| r.1).collect()),
            tcol(rows.iter().map(|r| Some(r.2)).collect()),
        ],
    )
    .expect("batch")
}
fn good(from: i64, n: i64) -> RecordBatch {
    let rows: Vec<_> = (from..from + n)
        .map(|i| (i, Some(BASE_US + i), BASE_US + i + 9, 1.0))
        .collect();
    ext_batch(&rows)
}
type Put = Result<serde_json::Value, Status>;
async fn put(
    uri: &str,
    tok: &str,
    path: &[&str],
    bs: Vec<RecordBatch>,
    tail: Option<FlightData>,
) -> Put {
    let desc = FlightDescriptor::new_path(path.iter().map(|s| (*s).to_owned()).collect());
    let enc = FlightDataEncoderBuilder::new().with_flight_descriptor(Some(desc));
    let enc = enc.build(futures::stream::iter(bs.into_iter().map(Ok)));
    let mut msgs: Vec<FlightData> = enc.try_collect().await.expect("encode");
    msgs.extend(tail);
    let req = authed(futures::stream::iter(msgs), tok);
    let mut out = client(uri).await.do_put(req).await?.into_inner();
    let r: PutResult = out.message().await?.expect("put result");
    Ok(serde_json::from_slice(&r.app_metadata).expect("outcome"))
}
fn parquet_files(dir: &Path) -> usize {
    let n = |p: std::path::PathBuf| match p.is_dir() {
        true => parquet_files(&p),
        false => usize::from(p.extension().is_some_and(|x| x == "parquet")),
    };
    std::fs::read_dir(dir).map_or(0, |rd| rd.map(|e| n(e.expect("entry").path())).sum())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn flight_doput_streams_valid_batches_and_atomically_rejects_bitemporal_violations() {
    on_every_backend("dist_doput", async |store| {
        let tmp = TempDir::new().expect("tmp");
        let root = tmp.path().canonicalize().expect("canon");
        let c = create(store, &root, "silver.ticks", tick_schema(), false).await;
        let mut gc = cfg().with_writer("alice", "silver.ticks");
        gc.put_target_file_bytes = 64 << 10;
        let gw = AccessGateway::new(
            store.clone(),
            engine(&root, ObjectStoreResolver::new(), 4),
            gc,
        );
        let srv = serve(&gw).await;
        let uri = srv.grpc_uri();
        // (main head, wap head, parquet files on disk)
        let state = async || {
            let (_, m) = c.load_table("silver.ticks").await.expect("load");
            let s = |r: &str| m.snapshot_for_ref(r).map(|s| s.snapshot_id());
            (
                s("main"),
                s("wap/ext/run_1"),
                parquet_files(&root.join("wh")),
            )
        };

        // Valid multi-batch stream to `main`: rolled into several bounded files, one atomic snapshot.
        let batches: Vec<_> = (0..6).map(|k| good(k * 5_000, 5_000)).collect();
        let out = put(&uri, "tok-alice", &["qdp.silver.ticks"], batches, None)
            .await
            .expect("main");
        let (rows, branch) = (out["rows"].as_u64(), out["branch"].as_str());
        assert_eq!((rows, branch), (Some(30_000), Some("main")));
        assert!(
            out["files"].as_u64().expect("files") > 1,
            "rolling writer must split: {out}"
        );
        let req = AccessRequestContext::new("alice", WS, "fam-put");
        let sql = "SELECT id FROM silver.ticks";
        let (_, st) = gw.query_stream(&req, sql).await.expect("read back");
        let bs: Vec<RecordBatch> = st.try_collect().await.expect("collect");
        assert_eq!(ids(&bs), (0..30_000).collect::<Vec<_>>());

        // A `wap/ext/*` audit branch receives writes without moving `main`.
        let (main0, _, _) = state().await;
        assert_eq!(main0, out["snapshot_id"].as_i64());
        let wap = &["silver.ticks", "wap/ext/run_1"][..];
        let w = put(&uri, "tok-alice", wap, vec![good(90_000, 10)], None)
            .await
            .expect("wap");
        assert_eq!(w["branch"], "wap/ext/run_1");
        let s0 = state().await;
        assert_eq!((s0.0, s0.1), (main0, w["snapshot_id"].as_i64()));

        // Every violation after a valid prefix: InvalidArgument, staged files deleted, nothing committed.
        let g = good(0, 3);
        let mut fields: Vec<Field> = g.schema().fields().iter().map(|f| (**f).clone()).collect();
        fields[0] = Field::new("close", DataType::Int64, true);
        let mut cols = g.columns().to_vec();
        cols[0] = Arc::new(Int64Array::from(vec![1, 2, 3]));
        let bad_type = RecordBatch::try_new(Arc::new(ArrowSchema::new(fields)), cols).expect("bt");
        let garbage = FlightData {
            data_header: vec![9, 9, 9].into(),
            ..FlightData::default()
        };
        let row =
            |ev, av, x| ext_batch(&[(1, Some(BASE_US + 3), BASE_US + 3, 1.0), (2, ev, av, x)]);
        let cases: Vec<(&str, RecordBatch, Option<FlightData>)> = vec![
            (
                "available_at < event_time",
                row(Some(BASE_US + 9), BASE_US + 5, 1.0),
                None,
            ),
            ("null event_time", row(None, BASE_US, 1.0), None),
            ("NaN", row(Some(BASE_US), BASE_US, f64::NAN), None),
            ("+inf", row(Some(BASE_US), BASE_US, f64::INFINITY), None),
            (
                "missing column",
                g.project(&[0, 1, 2, 3]).expect("proj"),
                None,
            ),
            ("wrong type", bad_type, None),
            ("aborted stream", g.clone(), Some(garbage)),
        ];
        for path in [&["silver.ticks"][..], wap] {
            for (name, bad, tail) in &cases {
                // A schema-incompatible stream is rejected from its first (schema) message.
                let bs = if bad.schema() == good(0, 1).schema() {
                    vec![good(50_000, 20_000), bad.clone()]
                } else {
                    vec![bad.clone()]
                };
                let e = put(&uri, "tok-alice", path, bs, tail.clone())
                    .await
                    .expect_err(name);
                assert_eq!(e.code(), Code::InvalidArgument, "{name}: {e}");
                assert_eq!(
                    state().await,
                    s0,
                    "{name} on {path:?} committed or left staged files"
                );
            }
        }
        let abort = futures::stream::iter([
            Ok(good(0, 10)),
            Err(AccessError::InvalidArgument("client went away".into())),
        ]);
        let e = gw
            .put_stream("alice", &["silver.ticks".into()], abort)
            .await
            .expect_err("abort");
        assert!(matches!(e, AccessError::InvalidArgument(_)));
        assert_eq!(state().await, s0);

        // Authorization and target boundaries.
        let one = || vec![good(0, 1)];
        let code = async |tok, p: &[&str]| {
            put(&uri, tok, p, one(), None)
                .await
                .expect_err("deny")
                .code()
        };
        assert_eq!(
            code("tok-bob", &["silver.ticks"]).await,
            Code::PermissionDenied
        );
        assert_eq!(code("", &["silver.ticks"]).await, Code::Unauthenticated);
        for p in [
            &["silver.ticks", "dev"][..],
            &["silver.ticks", "wap/ext/../main"],
            &["silver.ticks", "a", "b"],
            &["silver.ticks;drop"],
        ] {
            assert_eq!(code("tok-alice", p).await, Code::InvalidArgument, "{p:?}");
        }
        assert_eq!(state().await, s0);
        srv.shutdown().await;
    })
    .await;
}
