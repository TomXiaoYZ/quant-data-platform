//! M0-5 contract tests: SQLite + PG16 holdout/unowned policy, Ed25519 receipts & MAC tickets,
//! concurrent SQL hash-chain ledger + Python JSONL check, and Arrow Flight SQL + PyArrow >= 10M rows/s.

use arrow::array::{
    Array, BinaryArray, Float64Array, Int64Array, RecordBatch, StringArray,
    TimestampMicrosecondArray,
};
use arrow::datatypes::{DataType, Field, Schema as ArrowSchema, SchemaRef, TimeUnit};
use arrow_flight::{
    Ticket,
    decode::FlightRecordBatchStream,
    flight_service_client::FlightServiceClient,
    sql::{CommandGetTables, client::FlightSqlServiceClient},
};
use base64::{Engine as _, engine::general_purpose::STANDARD as B64};
use datafusion::datasource::MemTable;
use ed25519_dalek::SigningKey;
use futures::TryStreamExt;
use iceberg::spec::{NestedField, PrimitiveType, Schema as IceSchema, SortOrder, Type};
use qdp_access::{
    AccessError, AccessGateway, AccessRequestContext, FixedClock, GatewayConfig,
    HEADER_ALLOWED_LICENSES, HEADER_FAMILY_ID, HEADER_WORKSPACE_ID, HoldoutUnlockToken,
    ReadReceiptV2, SignedTicket, canonical_json_string, normalize_predicate_sha256, sha256_hex,
    spawn_flight_server,
};
use qdp_catalog::{AccessClass, CatalogDbConfig, CatalogStore, ObjectStoreResolver, TableOwner};
use qdp_core::LicenseClass;
use qdp_lake::{
    CommitOp, LakeCommitter, ParquetWriteOptions, SqlLakeCommitter, WriterRole, arrow_schema,
    write_data_file,
};
use qdp_query::{QueryEngine, QueryEngineConfig};
use std::{
    collections::BTreeMap,
    net::SocketAddr,
    process::Command,
    sync::Arc,
    time::{Duration, Instant},
};
use tempfile::TempDir;
use tonic::{Code, Request, metadata::MetadataValue, transport::Channel};
use uuid::Uuid;

const WS: Uuid = Uuid::from_u128(0x0195_a5b6_c7d8_7e9f_8a0b_1c2d_3e4f_5061);
const BASE_US: i64 = 1_704_067_200_000_000;
const DAY_US: i64 = 86_400_000_000;
const HOLDOUT_US: i64 = BASE_US + 2 * DAY_US;
const NOW_US: i64 = BASE_US + 10 * DAY_US;

fn key(seed: u8) -> SigningKey {
    SigningKey::from_bytes(&[seed; 32])
}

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
    assert_eq!(pg.backend_name(), "postgres");
    pg.run_migrations().await.expect("pg mig");
    check(&pg).await;
    pg.close().await;
    admin.execute_sql(&drop_sql).await.expect("drop db");
    admin.close().await;
}

fn bar_schema() -> IceSchema {
    use PrimitiveType::{Double, Long, String as Str, Timestamptz};
    let f = |id, n, t| Arc::new(NestedField::optional(id, n, Type::Primitive(t)));
    IceSchema::builder()
        .with_fields([
            f(1, "id", Long),
            f(2, "symbol", Str),
            f(3, "available_at", Timestamptz),
            f(4, "close", Double),
        ])
        .build()
        .expect("schema")
}

fn bar_batch(rows: &[(i64, &str, Option<i64>, f64)]) -> RecordBatch {
    let ts = TimestampMicrosecondArray::from(rows.iter().map(|r| r.2).collect::<Vec<_>>())
        .with_timezone("+00:00");
    RecordBatch::try_new(
        arrow_schema(&bar_schema()).expect("arrow"),
        vec![
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.0))),
            Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.1))),
            Arc::new(ts),
            Arc::new(Float64Array::from_iter_values(rows.iter().map(|r| r.3))),
        ],
    )
    .expect("batch")
}

async fn seed_table(
    store: &CatalogStore,
    c: &SqlLakeCommitter,
    fqn: &str,
    owner: Option<(AccessClass, LicenseClass)>,
    sc: IceSchema,
    batch: &RecordBatch,
) {
    let (acc, lic) = owner.unwrap_or((AccessClass::Open, LicenseClass::SyntheticPublic));
    let own = TableOwner {
        table_fqn: fqn.into(),
        table_owner: "qdp-worker".into(),
        access_class: acc,
        pit_time_col: "available_at".into(),
        license_class: lic,
    };
    store.register_table_owner(&own).await.expect("owner");
    c.create_table_with_sort_order(
        WriterRole::Worker,
        fqn,
        sc,
        &[],
        SortOrder::unsorted_order(),
        BTreeMap::new(),
    )
    .await
    .expect("create");
    let (_, meta) = c.load_table(fqn).await.expect("load");
    let df = write_data_file(&meta, batch, &ParquetWriteOptions::default())
        .await
        .expect("df");
    let op = CommitOp::FastAppend {
        branch: "main".into(),
        added_files: vec![df],
        properties_patch: BTreeMap::new(),
    };
    c.commit(WriterRole::Worker, fqn, op).await.expect("commit");
    if owner.is_none() {
        store
            .execute_sql(&format!(
                "DELETE FROM catalog_table_owners WHERE table_fqn = '{fqn}'"
            ))
            .await
            .expect("del");
    }
}

fn gateway(store: &CatalogStore, tmp: &TempDir) -> AccessGateway {
    let mut qcfg = QueryEngineConfig::with_spill_dir(tmp.path().join("spill"));
    qcfg.batch_size = 131_072;
    let eng = QueryEngine::try_new(qcfg, ObjectStoreResolver::new()).expect("eng");
    let mut cfg = GatewayConfig::new("qdp", key(0x11), [0x42; 32])
        .with_basic_credential("analyst", "secret", "alice", "tok-alice")
        .with_basic_credential("bob", "secret2", "bob", "tok-bob");
    cfg.holdout_cutoff_us = Some(HOLDOUT_US);
    AccessGateway::new(store.clone(), eng, cfg).with_clock(Arc::new(FixedClock(NOW_US)))
}

async fn ids(
    gw: &AccessGateway,
    req: &AccessRequestContext,
    sql: &str,
) -> (ReadReceiptV2, Vec<i64>) {
    let (r, st) = gw.query_stream(req, sql).await.expect("query");
    let bs: Vec<RecordBatch> = st.try_collect().await.expect("col");
    let mut out = Vec::new();
    for b in bs {
        let a = b
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("i64");
        out.extend((0..a.len()).map(|i| a.value(i)));
    }
    (r, out)
}

async fn chan(uri: &str) -> Channel {
    Channel::from_shared(uri.to_owned())
        .expect("uri")
        .tcp_nodelay(true)
        .http2_adaptive_window(true)
        .initial_connection_window_size(Some(16 << 20))
        .initial_stream_window_size(Some(16 << 20))
        .connect()
        .await
        .expect("connect")
}

#[tokio::test]
async fn protected_holdout_clipping_and_unowned_table_fail_closed() {
    on_every_backend("holdout_clip", async |store| {
        let tmp = TempDir::new().expect("tmp");
        let wh = format!("file://{}/wh", tmp.path().canonicalize().expect("c").display());
        let c = SqlLakeCommitter::from_pool(store.pool().clone(), "qdp", &wh);
        let open_b = bar_batch(&[
            (1, "AAPL", Some(BASE_US), 100.0), (2, "AAPL", Some(BASE_US + DAY_US), 101.0),
            (3, "AAPL", Some(BASE_US + 3 * DAY_US), 103.0), (4, "AAPL", Some(BASE_US + 4 * DAY_US), 104.0),
            (5, "AAPL", None, 105.0),
        ]);
        let prot_b = bar_batch(&[
            (1, "AAPL", Some(BASE_US + DAY_US), 10.0), (2, "AAPL", Some(HOLDOUT_US), 20.0),
            (3, "AAPL", Some(HOLDOUT_US + 1), 30.0), (4, "AAPL", Some(BASE_US + 5 * DAY_US), 40.0),
            (5, "AAPL", None, 50.0),
        ]);
        let nopit_sc = IceSchema::builder()
            .with_fields([
                Arc::new(NestedField::optional(1, "id", Type::Primitive(PrimitiveType::Long))),
                Arc::new(NestedField::optional(2, "close", Type::Primitive(PrimitiveType::Double))),
            ]).build().expect("nopit");
        let nopit_b = RecordBatch::try_new(
            arrow_schema(&nopit_sc).expect("ar"),
            vec![Arc::new(Int64Array::from(vec![1, 2])), Arc::new(Float64Array::from(vec![1.0, 2.0]))],
        ).expect("nopit_b");

        seed_table(store, &c, "silver.unowned_bars", None, bar_schema(), &open_b).await;
        seed_table(store, &c, "silver.open_ref", Some((AccessClass::Open, LicenseClass::SyntheticPublic)), bar_schema(), &open_b).await;
        seed_table(store, &c, "silver.unknown_lic", Some((AccessClass::Open, LicenseClass::Unknown)), bar_schema(), &open_b).await;
        seed_table(store, &c, "silver.protected_bars", Some((AccessClass::Protected, LicenseClass::InternalResearchOnly)), bar_schema(), &prot_b).await;
        seed_table(store, &c, "silver.protected_no_pit", Some((AccessClass::Protected, LicenseClass::InternalResearchOnly)), nopit_sc, &nopit_b).await;

        let gw = gateway(store, &tmp);
        let req = AccessRequestContext::new("alice", WS, "fam-holdout");

        // Unowned table, out-of-policy license (no privilege escalation!), EXPLAIN, and missing PIT fail closed.
        let e = gw.plan_query(&req, "SELECT id FROM silver.unowned_bars").await.expect_err("unowned");
        assert!(matches!(e, AccessError::UnownedTable(_)) && e.to_grpc_status().code() == Code::PermissionDenied);
        let ee = gw.plan_query(&req, "EXPLAIN SELECT id FROM silver.open_ref").await.expect_err("explain");
        assert!(matches!(ee, AccessError::InvalidArgument(_)) && ee.to_grpc_status().code() == Code::InvalidArgument);
        assert!(matches!(gw.plan_query(&req, "EXPLAIN ANALYZE SELECT id FROM silver.open_ref").await, Err(AccessError::InvalidArgument(_))));

        let mut r_lic = req.clone();
        r_lic.allowed_licenses = Some(vec![LicenseClass::SyntheticPublic]);
        assert_eq!(ids(&gw, &r_lic, "SELECT id FROM silver.open_ref ORDER BY id").await.1, vec![1, 2, 3, 4, 5]);
        assert!(matches!(gw.plan_query(&r_lic, "SELECT id FROM silver.protected_bars").await, Err(AccessError::LicenseDenied { .. })));
        let mut r_unk = req.clone();
        r_unk.allowed_licenses = Some(vec![LicenseClass::Unknown, LicenseClass::InternalResearchOnly]);
        assert!(matches!(gw.plan_query(&r_unk, "SELECT id FROM silver.unknown_lic").await, Err(AccessError::LicenseDenied { .. })));

        let mut rcfg = GatewayConfig::new("qdp", key(0x11), [0x42; 32])
            .with_basic_credential("analyst", "secret", "alice", "tok-alice");
        (rcfg.default_allowed_licenses, rcfg.holdout_cutoff_us) = (vec![LicenseClass::SyntheticPublic], Some(HOLDOUT_US));
        let rgw = AccessGateway::new(store.clone(), QueryEngine::try_new(QueryEngineConfig::with_spill_dir(tmp.path().join("sp2")), ObjectStoreResolver::new()).expect("e"), rcfg).with_clock(Arc::new(FixedClock(NOW_US)));
        assert!(matches!(rgw.plan_query(&req, "SELECT id FROM silver.protected_bars").await, Err(AccessError::LicenseDenied { .. })));
        assert!(matches!(rgw.plan_query(&r_unk, "SELECT id FROM silver.protected_bars").await, Err(AccessError::LicenseDenied { .. })));

        // Flight SQL gRPC adversarial check: x-qdp-allowed-licenses cannot widen default_allowed_licenses, subset narrowing works.
        let fsrv = spawn_flight_server(rgw.clone(), "127.0.0.1:0".parse::<SocketAddr>().expect("a")).await.expect("fsrv");
        let mut fcli = FlightSqlServiceClient::new(chan(&fsrv.grpc_uri()).await);
        fcli.handshake("analyst", "secret").await.expect("hs");
        fcli.set_header(HEADER_WORKSPACE_ID, WS.to_string());
        fcli.set_header(HEADER_FAMILY_ID, "fam-lic-grpc");
        fcli.set_header(HEADER_ALLOWED_LICENSES, "unknown, internal_research_only");
        assert!(matches!(fcli.execute("SELECT id FROM silver.protected_bars".into(), None).await, Err(arrow_flight::error::FlightError::Tonic(s)) if s.code() == Code::PermissionDenied));
        fcli.set_header(HEADER_ALLOWED_LICENSES, "synthetic_public");
        assert!(fcli.execute("SELECT id FROM silver.open_ref".into(), None).await.is_ok());
        assert!(matches!(fcli.execute("SELECT id FROM silver.protected_bars".into(), None).await, Err(arrow_flight::error::FlightError::Tonic(s)) if s.code() == Code::PermissionDenied));
        assert!(matches!(fcli.execute("EXPLAIN SELECT id FROM silver.open_ref".into(), None).await, Err(arrow_flight::error::FlightError::Tonic(s)) if s.code() == Code::InvalidArgument));
        fsrv.shutdown().await;
        assert!(matches!(gw.plan_query(&req, "SELECT id FROM silver.protected_no_pit").await, Err(AccessError::MissingPitColumn { .. })));

        // Unbypassable holdout + NULL clipping across direct, COUNT(*), hostile WHERE, div-by-zero side channel, CTE, JOIN, subquery, ScanTask.
        let (r1, got) = ids(&gw, &req, "SELECT id FROM silver.protected_bars ORDER BY id").await;
        assert_eq!(got, vec![1, 2]);
        assert!(!r1.claim.holdout_unlocked && r1.ledger_entry_sha256.is_some());
        assert_eq!(ids(&gw, &req, "SELECT COUNT(*) FROM silver.protected_bars").await.1, vec![2]);
        assert!(ids(&gw, &req, "SELECT id FROM silver.protected_bars WHERE available_at > TIMESTAMP '2024-01-03T00:00:00Z' OR available_at IS NULL").await.1.is_empty());
        assert_eq!(ids(&gw, &req, "SELECT id FROM silver.protected_bars WHERE 1 / (CASE WHEN available_at > TIMESTAMP '2024-01-03T00:00:00Z' THEN 0 ELSE 1 END) = 1 ORDER BY id").await.1, vec![1, 2]);
        assert_eq!(ids(&gw, &req, "SELECT id FROM silver.protected_bars WHERE 1 / (CASE WHEN close > 25.0 THEN 0 ELSE 1 END) = 1 ORDER BY id").await.1, vec![1, 2]);
        assert_eq!(ids(&gw, &req, "SELECT id FROM silver.protected_bars WHERE 1 / (CASE WHEN available_at IS NULL THEN 0 ELSE 1 END) = 1 ORDER BY id").await.1, vec![1, 2]);
        assert_eq!(ids(&gw, &req, "SELECT id, 1 / (CASE WHEN available_at > TIMESTAMP '2024-01-03T00:00:00Z' THEN 0 ELSE 1 END) AS ok FROM silver.protected_bars ORDER BY id").await.1, vec![1, 2]);
        assert_eq!(ids(&gw, &req, "WITH p AS (SELECT id, close FROM silver.protected_bars) SELECT id FROM p ORDER BY id").await.1, vec![1, 2]);
        assert_eq!(ids(&gw, &req, "SELECT r.id FROM silver.open_ref r JOIN silver.protected_bars p ON r.id = p.id ORDER BY r.id").await.1, vec![1, 2]);
        assert_eq!(ids(&gw, &req, "SELECT id FROM silver.open_ref WHERE id IN (SELECT id FROM silver.protected_bars) ORDER BY id").await.1, vec![1, 2]);
        let stp = gw.plan_scan_tasks(&req, "silver.protected_bars", Some(&[0, 3])).await.expect("prot scan");
        let sbs: Vec<RecordBatch> = gw.execute_signed_ticket("alice", &stp.signed_tickets[0], Some(NOW_US)).await.expect("exec").try_collect().await.expect("c");
        assert_eq!((sbs[0].num_columns(), sbs.iter().map(RecordBatch::num_rows).sum::<usize>()), (2, 2));

        // Unlocked ScanTask ticket is clamped to unlock token expiry (shorter than ticket_ttl).
        let mut short_u = req.clone();
        short_u.unlock_token = Some(HoldoutUnlockToken::issue(&key(0x11), "alice", WS, vec!["qdp.silver.protected_bars".into()], (BASE_US, NOW_US + 10_000), "short").expect("t"));
        let usp = gw.plan_scan_tasks(&short_u, "silver.protected_bars", Some(&[0, 3])).await.expect("usp");
        let ubs: Vec<RecordBatch> = gw.execute_signed_ticket("alice", &usp.signed_tickets[0], Some(NOW_US + 5_000)).await.expect("ok").try_collect().await.expect("c");
        assert_eq!(ubs.iter().map(RecordBatch::num_rows).sum::<usize>(), 5);
        assert!(matches!(gw.execute_signed_ticket("alice", &usp.signed_tickets[0], Some(NOW_US + 20_000)).await, Err(AccessError::InvalidTicket(_))));

        // Empty-snapshot pin preserves 0 rows even after a concurrent FastAppend commits new data.
        store.register_table_owner(&TableOwner { table_fqn: "silver.empty_t".into(), table_owner: "qdp-worker".into(), access_class: AccessClass::Metered, pit_time_col: "available_at".into(), license_class: LicenseClass::SyntheticPublic }).await.expect("own");
        c.create_table_with_sort_order(WriterRole::Worker, "silver.empty_t", bar_schema(), &[], SortOrder::unsorted_order(), BTreeMap::new()).await.expect("ce");
        let pe = gw.plan_query(&req, "SELECT id FROM silver.empty_t").await.expect("pe");
        assert_eq!(pe.receipt.claim.snapshot_ids.get("qdp.silver.empty_t"), Some(&None));
        let (_, emeta) = c.load_table("silver.empty_t").await.expect("le");
        let edf = write_data_file(&emeta, &open_b, &ParquetWriteOptions::default()).await.expect("df");
        c.commit(WriterRole::Worker, "silver.empty_t", CommitOp::FastAppend { branch: "main".into(), added_files: vec![edf], properties_patch: BTreeMap::new() }).await.expect("cm");
        let ebs: Vec<RecordBatch> = gw.execute_signed_ticket("alice", &pe.signed_ticket, Some(NOW_US)).await.expect("ex").try_collect().await.expect("c");
        assert_eq!(ebs.iter().map(RecordBatch::num_rows).sum::<usize>(), 0);

        // Upgrading Open -> Metered or loosening Protected -> Metered fails closed for Query & ScanTask.
        let po = gw.plan_query(&req, "SELECT id FROM silver.open_ref").await.expect("po");
        let ps = gw.plan_scan_tasks(&req, "silver.open_ref", Some(&[0])).await.expect("ps");
        assert!(po.receipt.ledger_entry_sha256.is_none());
        store.register_table_owner(&TableOwner { table_fqn: "silver.open_ref".into(), table_owner: "qdp-worker".into(), access_class: AccessClass::Metered, pit_time_col: "available_at".into(), license_class: LicenseClass::SyntheticPublic }).await.expect("upg");
        assert!(matches!(gw.execute_signed_ticket("alice", &po.signed_ticket, Some(NOW_US)).await, Err(AccessError::PermissionDenied(_))));
        assert!(matches!(gw.execute_signed_ticket("alice", &ps.signed_tickets[0], Some(NOW_US)).await, Err(AccessError::PermissionDenied(_))));
        let pp = gw.plan_query(&req, "SELECT id FROM silver.protected_bars").await.expect("pp");
        store.register_table_owner(&TableOwner { table_fqn: "silver.protected_bars".into(), table_owner: "qdp-worker".into(), access_class: AccessClass::Metered, pit_time_col: "available_at".into(), license_class: LicenseClass::InternalResearchOnly }).await.expect("dn");
        assert!(matches!(gw.execute_signed_ticket("alice", &pp.signed_ticket, Some(NOW_US)).await, Err(AccessError::PermissionDenied(_))));
        store.register_table_owner(&TableOwner { table_fqn: "silver.protected_bars".into(), table_owner: "qdp-worker".into(), access_class: AccessClass::Protected, pit_time_col: "available_at".into(), license_class: LicenseClass::InternalResearchOnly }).await.expect("rs");

        // as_of_cutoff cannot exceed holdout, but can tighten it.
        let (mut late, mut early) = (req.clone(), req.clone());
        late.as_of_cutoff_us = Some(BASE_US + 9 * DAY_US);
        early.as_of_cutoff_us = Some(BASE_US + DAY_US);
        assert_eq!(ids(&gw, &late, "SELECT id FROM silver.protected_bars ORDER BY id").await.1, vec![1, 2]);
        assert_eq!(ids(&gw, &early, "SELECT id FROM silver.protected_bars ORDER BY id").await.1, vec![1]);

        // Bad / expired / not-yet-valid / short-FQN / wrong-scope unlock tokens rejected fail-closed.
        for bad_tok in [
            HoldoutUnlockToken::issue(&key(0x99), "alice", WS, vec!["qdp.silver.protected_bars".into()], (BASE_US, NOW_US + DAY_US), "bad-key").expect("t"),
            HoldoutUnlockToken::issue(&key(0x11), "alice", WS, vec!["qdp.silver.protected_bars".into()], (BASE_US, NOW_US - 1), "expired").expect("t"),
            HoldoutUnlockToken::issue(&key(0x11), "alice", WS, vec!["qdp.silver.protected_bars".into()], (NOW_US + 1, NOW_US + DAY_US), "not-before").expect("t"),
            HoldoutUnlockToken::issue(&key(0x11), "alice", WS, vec!["silver.protected_bars".into()], (BASE_US, NOW_US + DAY_US), "short-fqn").expect("t"),
            HoldoutUnlockToken::issue(&key(0x11), "alice", WS, vec!["qdp.silver.other".into()], (BASE_US, NOW_US + DAY_US), "wrong-tbl").expect("t"),
        ] {
            let mut br = req.clone();
            br.unlock_token = Some(bad_tok);
            assert!(matches!(gw.plan_query(&br, "SELECT id FROM silver.protected_bars").await, Err(AccessError::InvalidUnlockToken(_))));
        }

        // Valid Ed25519 unlock token unlocks protected rows (still rejects partial-unlock JOIN with another protected table).
        let mut unl = req.clone();
        unl.unlock_token = Some(
            HoldoutUnlockToken::issue(&key(0x11), "alice", WS, vec!["qdp.silver.protected_bars".into()], (BASE_US, NOW_US + DAY_US), "oos-eval").expect("t"),
        );
        assert!(matches!(gw.plan_query(&unl, "SELECT p.id FROM silver.protected_bars p JOIN silver.protected_no_pit n ON p.id = n.id").await, Err(AccessError::InvalidUnlockToken(_))));
        let (ru, all) = ids(&gw, &unl, "SELECT id FROM silver.protected_bars ORDER BY id").await;
        assert_eq!(all, vec![1, 2, 3, 4, 5]);
        assert!(ru.claim.holdout_unlocked);
        ru.verify_offline(&gw.verifying_key()).expect("verify");
        let chain = gw.ledger().verify_ledger_chain(WS, "fam-holdout").await.expect("chain");
        let last = chain.last().expect("last");
        assert_eq!(last.entry_sha256, ru.ledger_entry_sha256.expect("sha"));
        assert_eq!(last.payload["holdout_unlocked"], serde_json::json!(true));

        // Multi-file protected table (under percent-encoded %20 warehouse URI): 1:1 alignment between files_digest and physical files read.
        let wh_sp = format!("file://{}/wh%20space", tmp.path().canonicalize().expect("cs").display());
        let c_sp = SqlLakeCommitter::from_pool(store.pool().clone(), "qdp", &wh_sp);
        store.register_table_owner(&TableOwner { table_fqn: "silver.protected_multi".into(), table_owner: "qdp-worker".into(), access_class: AccessClass::Protected, pit_time_col: "available_at".into(), license_class: LicenseClass::InternalResearchOnly }).await.expect("own m");
        c_sp.create_table_with_sort_order(WriterRole::Worker, "silver.protected_multi", bar_schema(), &[], SortOrder::unsorted_order(), BTreeMap::new()).await.expect("cm");
        let aapl_b = bar_batch(&[(1, "AAPL", Some(BASE_US + DAY_US), 10.0), (2, "AAPL", Some(HOLDOUT_US), 20.0), (3, "AAPL", Some(HOLDOUT_US + 1), 30.0), (4, "AAPL", None, 40.0)]);
        let msft_rows: Vec<_> = (0..4_000i64).map(|i| (100 + i, "MSFT", Some(BASE_US + DAY_US + i), 100.0 + (i as f64) * 0.13)).collect();
        let msft_b = bar_batch(&msft_rows);
        let (_, mm1) = c_sp.load_table("silver.protected_multi").await.expect("lm1");
        let aapl_df = write_data_file(&mm1, &aapl_b, &ParquetWriteOptions::default()).await.expect("adf");
        assert!(aapl_df.file_path().contains("wh%20space"));
        c_sp.commit(WriterRole::Worker, "silver.protected_multi", CommitOp::FastAppend { branch: "main".into(), added_files: vec![aapl_df.clone()], properties_patch: BTreeMap::new() }).await.expect("ca");
        let (_, mm2) = c_sp.load_table("silver.protected_multi").await.expect("lm2");
        let msft_df = write_data_file(&mm2, &msft_b, &ParquetWriteOptions::default()).await.expect("mdf");
        assert!(msft_df.file_size_in_bytes() > aapl_df.file_size_in_bytes() * 4);
        c_sp.commit(WriterRole::Worker, "silver.protected_multi", CommitOp::FastAppend { branch: "main".into(), added_files: vec![msft_df.clone()], properties_patch: BTreeMap::new() }).await.expect("cms");
        let q_sel = "SELECT symbol, 1 / (CASE WHEN close > 25.0 THEN 0 ELSE 1 END) AS ok FROM silver.protected_multi WHERE symbol = 'AAPL'";
        let pm = gw.plan_query(&req, q_sel).await.expect("pm");
        let exp_files = serde_json::json!([format!("qdp.silver.protected_multi|{}|{}", aapl_df.file_path(), aapl_df.file_size_in_bytes())]);
        assert_eq!(pm.receipt.claim.files_digest, sha256_hex(canonical_json_string(&exp_files).expect("cj").as_bytes()));
        let m0 = gw.query_engine().metrics_snapshot();
        let pbs: Vec<RecordBatch> = gw.execute_signed_ticket("alice", &pm.signed_ticket, Some(NOW_US)).await.expect("exm").try_collect().await.expect("cm");
        let d_aapl = gw.query_engine().metrics_snapshot().delta_since(&m0);
        assert_eq!(pbs.iter().map(RecordBatch::num_rows).sum::<usize>(), 2);
        assert!(d_aapl.object_store_reads > 0 && d_aapl.object_store_bytes_read < msft_df.file_size_in_bytes());
        // Physical proof: removing pruned MSFT file never breaks AAPL query, COUNT(*), or empty NVDA prune.
        std::fs::remove_file(msft_df.file_path().strip_prefix("file://").expect("uri").replace("%20", " ")).expect("rm msft");
        let (_, st2) = gw.query_stream(&req, q_sel).await.expect("q2");
        let bs2: Vec<RecordBatch> = st2.try_collect().await.expect("c2");
        assert_eq!(bs2.iter().map(RecordBatch::num_rows).sum::<usize>(), 2);
        assert_eq!(ids(&gw, &req, "SELECT COUNT(*) FROM silver.protected_multi WHERE symbol = 'AAPL'").await.1, vec![2]);
        let p_nvda = gw.plan_query(&req, "SELECT id FROM silver.protected_multi WHERE symbol = 'NVDA'").await.expect("nvda");
        let m1 = gw.query_engine().metrics_snapshot();
        let nbs: Vec<RecordBatch> = gw.execute_signed_ticket("alice", &p_nvda.signed_ticket, Some(NOW_US)).await.expect("exn").try_collect().await.expect("cn");
        let d_nvda = gw.query_engine().metrics_snapshot().delta_since(&m1);
        assert_eq!((nbs.iter().map(RecordBatch::num_rows).sum::<usize>(), d_nvda.object_store_reads, d_nvda.object_store_bytes_read), (0, 0, 0));

        // Replacing a registered extra provider between plan_query and replay fails closed.
        store.register_table_owner(&TableOwner { table_fqn: "qdp.silver.extra_pin".into(), table_owner: "qdp-worker".into(), access_class: AccessClass::Metered, pit_time_col: "available_at".into(), license_class: LicenseClass::SyntheticPublic }).await.expect("own ex");
        let em1 = Arc::new(MemTable::try_new(open_b.schema(), vec![vec![open_b.clone()]]).expect("m1"));
        let em2 = Arc::new(MemTable::try_new(open_b.schema(), vec![vec![aapl_b.clone()]]).expect("m2"));
        gw.register_extra_table("qdp.silver.extra_pin", em1);
        let px = gw.plan_query(&req, "SELECT id FROM silver.extra_pin").await.expect("px");
        gw.register_extra_table("qdp.silver.extra_pin", em2);
        assert!(matches!(gw.execute_signed_ticket("alice", &px.signed_ticket, Some(NOW_US)).await, Err(AccessError::PermissionDenied(_))));

        // Time-dependent now() replay stays pinned to plan_query timestamp; hierarchical ScanTask namespace works.
        let gw_now = gw.clone().with_clock(Arc::new(FixedClock(BASE_US + DAY_US)));
        let pn = gw_now.plan_query(&req, "SELECT id FROM silver.protected_bars WHERE available_at <= now() ORDER BY id").await.expect("pn");
        let nbs: Vec<RecordBatch> = gw.execute_signed_ticket("alice", &pn.signed_ticket, Some(BASE_US + DAY_US + 60_000_000)).await.expect("exnow").try_collect().await.expect("cn");
        assert_eq!(nbs.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
        seed_table(store, &c, "reference.us.calendars", Some((AccessClass::Metered, LicenseClass::SyntheticPublic)), bar_schema(), &open_b).await;
        store.register_table_owner(&TableOwner { table_fqn: "qdp.reference.us.calendars".into(), table_owner: "qdp-worker".into(), access_class: AccessClass::Metered, pit_time_col: "available_at".into(), license_class: LicenseClass::SyntheticPublic }).await.expect("own h");
        for fqn in ["qdp.reference.us.calendars", "reference.us.calendars"] {
            let sp = gw.plan_scan_tasks(&req, fqn, Some(&[0])).await.expect("hier");
            let bs: Vec<RecordBatch> = gw.execute_signed_ticket("alice", &sp.signed_tickets[0], Some(NOW_US)).await.expect("exh").try_collect().await.expect("ch");
            assert_eq!(bs.iter().map(RecordBatch::num_rows).sum::<usize>(), 5);
        }
    }).await;
}

#[tokio::test]
async fn tampered_or_expired_ticket_rejected_and_receipt_v2_verifies() {
    let tmp = TempDir::new().expect("tmp");
    let root = tmp.path().canonicalize().expect("c");
    let store = CatalogStore::connect(&format!(
        "sqlite://{}?mode=rwc",
        root.join("t.db").display()
    ))
    .await
    .expect("s");
    store.run_migrations().await.expect("m");
    let c = SqlLakeCommitter::from_pool(
        store.pool().clone(),
        "qdp",
        &format!("file://{}/wh", root.display()),
    );
    let b = bar_batch(&[
        (1, "AAPL", Some(BASE_US + DAY_US), 150.0),
        (2, "MSFT", Some(BASE_US + 2 * DAY_US), 250.0),
    ]);
    seed_table(
        &store,
        &c,
        "silver.open_t",
        Some((AccessClass::Open, LicenseClass::SyntheticPublic)),
        bar_schema(),
        &b,
    )
    .await;
    seed_table(
        &store,
        &c,
        "silver.metered_t",
        Some((AccessClass::Metered, LicenseClass::InternalResearchOnly)),
        bar_schema(),
        &b,
    )
    .await;
    seed_table(
        &store,
        &c,
        "silver.protected_t",
        Some((AccessClass::Protected, LicenseClass::InternalResearchOnly)),
        bar_schema(),
        &b,
    )
    .await;
    seed_table(&store, &c, "silver.unowned_t", None, bar_schema(), &b).await;

    let gw = gateway(&store, &tmp);
    let srv = spawn_flight_server(gw.clone(), SocketAddr::from(([127, 0, 0, 1], 0)))
        .await
        .expect("srv");

    let mut alice = FlightSqlServiceClient::new(chan(&srv.grpc_uri()).await);
    alice.handshake("analyst", "secret").await.expect("hs");
    alice.set_header(HEADER_WORKSPACE_ID, WS.to_string());
    alice.set_header(HEADER_FAMILY_ID, "fam-tkt");
    let info = alice
        .execute(
            "SELECT id, close FROM silver.metered_t ORDER BY id".into(),
            None,
        )
        .await
        .expect("exec");
    let rcpt = ReadReceiptV2::from_json_bytes(&info.app_metadata).expect("rcpt");
    rcpt.verify_offline(&gw.verifying_key())
        .expect("offline verify");
    assert_eq!(
        (
            rcpt.claim.principal.as_str(),
            rcpt.seq,
            rcpt.claim.table_fqns.as_slice()
        ),
        ("alice", 1, &["qdp.silver.metered_t".to_owned()][..])
    );
    let mut forged = rcpt.clone();
    forged.claim.holdout_unlocked = true;
    assert!(forged.verify_offline(&gw.verifying_key()).is_err());

    // GetTables hides protected & unowned tables and returns real table schemas when include_schema=true.
    let ti = alice
        .get_tables(CommandGetTables {
            include_schema: true,
            ..Default::default()
        })
        .await
        .expect("get_tables");
    let tbs: Vec<RecordBatch> = alice
        .do_get(ti.endpoint[0].ticket.clone().expect("t"))
        .await
        .expect("dg")
        .try_collect()
        .await
        .expect("c");
    let mut listed = Vec::new();
    for tb in tbs {
        let a = tb
            .column_by_name("table_name")
            .expect("col")
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("s");
        let sb = tb
            .column_by_name("table_schema")
            .expect("sc")
            .as_any()
            .downcast_ref::<BinaryArray>()
            .expect("bin");
        for i in 0..a.len() {
            listed.push(a.value(i).to_owned());
            let sc = arrow::ipc::convert::try_schema_from_ipc_buffer(sb.value(i))
                .or_else(|_| {
                    arrow::ipc::reader::StreamReader::try_new(
                        std::io::Cursor::new(sb.value(i)),
                        None,
                    )
                    .map(|r| (*r.schema()).clone())
                })
                .expect("decode table_schema");
            assert_eq!(sc.fields().len(), 4);
        }
    }
    assert_eq!(listed, vec!["metered_t", "open_t"]);
    assert_ne!(
        normalize_predicate_sha256("SELECT id FROM t WHERE symbol = 'A  B'"),
        normalize_predicate_sha256("SELECT id FROM t WHERE symbol = 'A B'")
    );
    assert_eq!(
        normalize_predicate_sha256("SELECT  id\nFROM t -- c\nWHERE symbol = 'A  B'"),
        normalize_predicate_sha256("SELECT id FROM t WHERE symbol = 'A  B'")
    );

    // Bit-flipped query ticket, tampered payload, cross-principal impersonation, expired & tampered ScanTask.
    let valid_tkt = info.endpoint[0].ticket.clone().expect("tkt");
    let mut flip = valid_tkt.ticket.to_vec();
    *flip.last_mut().expect("b") ^= 0x01;
    assert!(alice.do_get(Ticket::new(flip)).await.is_err());

    let planned = gw
        .plan_query(
            &AccessRequestContext::new("alice", WS, "fam-tkt"),
            "SELECT id FROM silver.metered_t",
        )
        .await
        .expect("p");
    let mut env: SignedTicket = serde_json::from_slice(&planned.signed_ticket).expect("env");
    let mut raw = B64.decode(&env.payload_b64).expect("b64");
    raw[0] ^= 0x01;
    env.payload_b64 = B64.encode(&raw);
    assert!(matches!(
        gw.execute_signed_ticket("alice", &serde_json::to_vec(&env).expect("j"), None)
            .await,
        Err(AccessError::InvalidTicket(_))
    ));

    let mut bob = FlightSqlServiceClient::new(chan(&srv.grpc_uri()).await);
    bob.handshake("bob", "secret2").await.expect("bob");
    assert!(bob.do_get(valid_tkt.clone()).await.is_err());

    let sreq = AccessRequestContext::new("alice", WS, "fam-tkt");
    let sp = gw
        .plan_scan_tasks(&sreq, "silver.metered_t", Some(&[0, 3]))
        .await
        .expect("sp");
    let st_tkt = &sp.signed_tickets[0];
    let ok_bs: Vec<RecordBatch> = gw
        .execute_signed_ticket("alice", st_tkt, Some(NOW_US + 1_000))
        .await
        .expect("ok")
        .try_collect()
        .await
        .expect("c");
    assert_eq!(ok_bs.iter().map(RecordBatch::num_rows).sum::<usize>(), 2);
    assert!(matches!(
        gw.execute_signed_ticket("alice", st_tkt, Some(NOW_US + 400_000_000))
            .await,
        Err(AccessError::InvalidTicket(_))
    ));

    let mut bad_st = st_tkt.clone();
    bad_st[10] ^= 0x04;
    let mut raw_cli = FlightServiceClient::new(chan(&srv.grpc_uri()).await);
    let mut g_req = Request::new(Ticket::new(bad_st));
    g_req.metadata_mut().insert(
        "authorization",
        MetadataValue::from_static("Bearer tok-alice"),
    );
    assert_eq!(
        raw_cli.do_get(g_req).await.expect_err("tampered").code(),
        Code::PermissionDenied
    );
    assert_eq!(
        raw_cli
            .do_get(Request::new(valid_tkt))
            .await
            .expect_err("unauth")
            .code(),
        Code::Unauthenticated
    );
    assert!(
        alice
            .execute("DROP TABLE silver.metered_t".into(), None)
            .await
            .is_err()
    );

    // Error redaction: corrupted local metadata path never leaks in gRPC Status.
    let fake = format!("file://{}/no-such-dir/meta.json", root.display());
    store
        .execute_sql(&format!(
            "UPDATE iceberg_tables SET metadata_location = '{fake}' WHERE table_name = 'open_t'"
        ))
        .await
        .expect("upd");
    let msg = alice
        .execute("SELECT * FROM silver.open_t".into(), None)
        .await
        .expect_err("int")
        .to_string();
    let root_s = root.display().to_string();
    assert!(
        !msg.contains(&root_s) && !msg.contains("no-such-dir") && !msg.contains("os error"),
        "leaked: {msg}"
    );

    srv.shutdown().await;
    store.close().await;
}

#[tokio::test]
async fn concurrent_sql_hash_chain_ledger_integrity_and_pycompat_jsonl_export() {
    on_every_backend("concurrent_ledger", async |store| {
        let tmp = TempDir::new().expect("tmp");
        let wh = format!("file://{}/wh", tmp.path().canonicalize().expect("c").display());
        let c = SqlLakeCommitter::from_pool(store.pool().clone(), "qdp", &wh);
        let b = bar_batch(&[(1, "AAPL", Some(BASE_US + DAY_US), 123.45)]);
        seed_table(store, &c, "silver.metered_conc", Some((AccessClass::Metered, LicenseClass::InternalResearchOnly)), bar_schema(), &b).await;

        let gw = Arc::new(gateway(store, &tmp));
        let mut hs = Vec::new();
        for i in 0..16usize {
            let gwc = Arc::clone(&gw);
            hs.push(tokio::spawn(async move {
                let r = AccessRequestContext::new(format!("研究员-{i}"), WS, "fam-conc");
                let gwc = (*gwc).clone().with_clock(Arc::new(FixedClock(NOW_US + i as i64 * 1_000)));
                gwc.plan_query(&r, "SELECT id, close FROM silver.metered_conc").await
            }));
        }
        for h in hs {
            let p = h.await.expect("join").expect("concurrent plan");
            p.receipt.verify_offline(&gw.verifying_key()).expect("sig");
            assert!(p.receipt.ledger_entry_sha256.is_some());
        }

        let entries = gw.ledger().verify_ledger_chain(WS, "fam-conc").await.expect("chain");
        assert_eq!(entries.len(), 16);
        // Append floating-point golden vectors (scientific/boundary/neg-zero) and verify Python hash parity.
        gw.ledger().append((WS, "fam-conc", "read_receipt"), serde_json::json!({"floats": [-0.0, 0.0, 1.0, 1e-4, 9.999e-5, 1e-6, 1.23e-6, 1e15, 1e16, 1e20, -1e-6, -1e20]}), vec![], None).await.expect("flt");
        let entries = gw.ledger().verify_ledger_chain(WS, "fam-conc").await.expect("chain17");
        assert_eq!(entries.len(), 17);
        assert!(entries[0].seq == 1 && entries[0].prev_sha256.is_none());
        for w in entries.windows(2) {
            assert_eq!((w[1].seq, w[1].prev_sha256.as_deref()), (w[0].seq + 1, Some(w[0].entry_sha256.as_str())));
        }

        let jsonl = gw.ledger().export_jsonl(WS, "fam-conc").await.expect("export");
        let path = tmp.path().join("ledger.jsonl");
        std::fs::write(&path, &jsonl).expect("write");
        let py = r#"
import hashlib, json, sys
lines = [l for l in open(sys.argv[1], encoding="utf-8").read().splitlines() if l.strip()]
assert len(lines) == 17
prev = None
for idx, raw in enumerate(lines, 1):
    obj = json.loads(raw)
    assert raw == json.dumps(obj, sort_keys=True, separators=(",", ":"))
    assert obj["seq"] == idx and obj["prev_sha256"] == prev
    payload = obj.pop("payload")
    obj["payload_sha256"] = hashlib.sha256(json.dumps(payload, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
    eh = obj.pop("entry_sha256")
    assert hashlib.sha256(json.dumps(obj, sort_keys=True, separators=(",", ":")).encode()).hexdigest() == eh
    prev = eh
print("PY_LEDGER_OK")
"#;
        let out = Command::new("python3").args(["-c", py, path.to_str().expect("p")]).output().expect("py");
        assert!(out.status.success(), "py failed: {}", String::from_utf8_lossy(&out.stderr));

        // Legacy v1 persisted ledger hash backwards compatibility + mixed v1->v2 chain + tamper check.
        let leg_ts = qdp_core::TimestampUs::from_micros(1_735_689_600_000_000);
        let leg_rec = "2025-01-01T00:00:00.000000Z".to_owned();
        let mut leg = qdp_access::LedgerEntry {
            entry_sha256: String::new(),
            prev_sha256: None,
            workspace_id: WS,
            family_id: "fam-legacy-v1".into(),
            seq: 1,
            kind: "evaluation".into(),
            candidate_id: None,
            verdict: None,
            payload: serde_json::json!({"legacy": true, "score": 1.25}),
            receipt_digests: vec!["a".repeat(64)],
            recorded_at: leg_rec,
        };
        leg.entry_sha256 = leg.compute_legacy_entry_sha256().expect("legacy sha");
        assert_ne!(leg.entry_sha256, leg.compute_entry_sha256().expect("v2 sha"));
        let ins_legacy = format!(
            "INSERT INTO access_trial_ledger \
             (entry_sha256, prev_sha256, workspace_id, family_id, seq, kind, candidate_id, verdict, payload_json, receipt_digests_json, recorded_at) \
             VALUES ('{}', NULL, '{}', 'fam-legacy-v1', 1, 'evaluation', NULL, NULL, '{{\"legacy\":true,\"score\":1.25}}', '[\"{}\"]', '{}')",
            leg.entry_sha256, WS, "a".repeat(64), leg.recorded_at
        );
        store.execute_sql(&ins_legacy).await.expect("insert legacy v1 entry");
        let v1_only = gw.ledger().verify_ledger_chain(WS, "fam-legacy-v1").await.expect("legacy v1 entry must verify");
        assert_eq!(v1_only.len(), 1);
        let v2_next = gw.ledger().append((WS, "fam-legacy-v1", "evaluation"), serde_json::json!({"v": 2}), vec![], Some(leg_ts)).await.expect("append v2 on v1");
        assert_eq!(v2_next.prev_sha256.as_deref(), Some(leg.entry_sha256.as_str()));
        assert_eq!(gw.ledger().verify_ledger_chain(WS, "fam-legacy-v1").await.expect("mixed v1->v2 chain verifies").len(), 2);
        let mut bad_leg = leg.clone();
        bad_leg.family_id = "fam-legacy-tampered".into();
        let bad_sha = bad_leg.compute_legacy_entry_sha256().expect("bad legacy sha");
        let ins_tampered = format!(
            "INSERT INTO access_trial_ledger \
             (entry_sha256, prev_sha256, workspace_id, family_id, seq, kind, candidate_id, verdict, payload_json, receipt_digests_json, recorded_at) \
             VALUES ('{}', NULL, '{}', 'fam-legacy-tampered', 1, 'evaluation', NULL, NULL, '{{\"legacy\":true,\"score\":9.99}}', '[\"{}\"]', '{}')",
            bad_sha, WS, "a".repeat(64), leg.recorded_at
        );
        store.execute_sql(&ins_tampered).await.expect("insert tampered legacy row");
        assert!(gw.ledger().verify_ledger_chain(WS, "fam-legacy-tampered").await.is_err(), "tampered legacy row must fail verification");
        // Reserved LORD++ controller namespace must be rejected at gateway & ledger write boundaries.
        let res_fam = qdp_access::RESERVED_LORD_CONTROLLER_FAMILY_ID;
        assert!(matches!(
            gw.plan_query(&AccessRequestContext::new("alice", WS, res_fam), "SELECT id, close FROM silver.metered_conc").await,
            Err(qdp_access::AccessError::InvalidArgument(_))
        ));
        assert!(matches!(
            gw.ledger().append((WS, res_fam, "read_receipt"), serde_json::json!({"x": 1}), vec![], None).await,
            Err(qdp_access::AccessError::InvalidArgument(_))
        ));
        // export_attested_bars MUST meter into access_trial_ledger even when source table is AccessClass::Open.
        seed_table(store, &c, "silver.open_bars", Some((AccessClass::Open, LicenseClass::SyntheticPublic)), bar_schema(), &b).await;
        let r_open = AccessRequestContext::new("alice", WS, "fam-open-export");
        let (open_rcpt, open_bars) = gw.export_attested_bars(&r_open, "SELECT id, symbol, available_at, close FROM silver.open_bars ORDER BY id").await.expect("open export");
        assert_eq!(open_bars.len(), 1);
        assert!(open_rcpt.seq >= 1 && open_rcpt.ledger_entry_sha256.is_some(), "attested export on Open table must be metered");
        assert_eq!(gw.ledger().verify_ledger_chain(WS, "fam-open-export").await.expect("open chain").len(), 1);
        // Legacy parent-revision ReadReceiptV2 (11 claim fields signed under `qdp.read_receipt.v2:`) must still verify offline.
        use ed25519_dalek::Signer as _;
        let leg_sk = SigningKey::from_bytes(&[19u8; 32]);
        let mut leg_obj = serde_json::json!({
            "principal": "alice", "workspace_id": WS, "family_id": "fam-legacy-rcpt",
            "table_fqns": ["qdp.silver.t"], "snapshot_ids": {"qdp.silver.t": 1},
            "files_digest": "b".repeat(64), "projected_columns": {"qdp.silver.t": ["id"]},
            "normalized_predicate_sha256": "c".repeat(64), "effective_cutoff_us": null,
            "holdout_unlocked": false, "policy_version": "v1", "seq": 1, "ledger_entry_sha256": "d".repeat(64)
        });
        let leg_msg = [b"qdp.read_receipt.v2:".as_slice(), qdp_access::canonical_json_string(&leg_obj).expect("c").as_bytes()].concat();
        leg_obj["signature_hex"] = serde_json::Value::String(hex::encode(leg_sk.sign(&leg_msg).to_bytes()));
        let leg_rcpt = qdp_access::ReadReceiptV2::from_json_bytes(&serde_json::to_vec(&leg_obj).expect("ser")).expect("parse legacy rcpt");
        leg_rcpt.verify_offline(&leg_sk.verifying_key()).expect("legacy ReadReceiptV2 must verify");
        let mut bad_leg_rcpt = leg_rcpt.clone();
        bad_leg_rcpt.claim.policy_version = "v2".into();
        assert!(bad_leg_rcpt.verify_offline(&leg_sk.verifying_key()).is_err(), "tampered legacy receipt must fail");

        // Ledger-first fail-closed: ledger failure blocks receipt & ticket issuance.
        let bd = TempDir::new().expect("bd");
        let bs = CatalogStore::connect(&format!("sqlite://{}?mode=rwc", bd.path().join("b.db").display())).await.expect("s");
        bs.run_migrations().await.expect("m");
        let bg = gateway(&bs, &bd);
        bs.register_table_owner(&TableOwner {
            table_fqn: "qdp.silver.closed_tbl".into(), table_owner: "qdp-worker".into(),
            access_class: AccessClass::Metered, pit_time_col: "available_at".into(), license_class: LicenseClass::SyntheticPublic,
        }).await.expect("own");
        bg.register_extra_table("qdp.silver.closed_tbl", Arc::new(MemTable::try_new(b.schema(), vec![vec![b.clone()]]).expect("m")));
        bs.execute_sql("DROP TABLE access_trial_ledger").await.expect("drop");
        assert!(bg.plan_query(&AccessRequestContext::new("alice", WS, "fam-fail"), "SELECT id FROM silver.closed_tbl").await.is_err());
        bs.close().await;
    }).await;
}

/// Release builds keep the ADR-0002 S7 hard gate (>= 10M rows/s); unoptimized debug builds on
/// shared 2-vCPU CI runners only guard against order-of-magnitude regressions. The release-mode
/// gate is enforced by `qdp bench --profile scale` (S7) and its committed evidence artifact.
const MIN_FLIGHT_RPS: f64 = if cfg!(debug_assertions) {
    2_000_000.0
} else {
    10_000_000.0
};

#[tokio::test]
async fn flight_sql_pyarrow_interop_and_ten_million_rows_per_sec_throughput() {
    let tmp = TempDir::new().expect("tmp");
    let root = tmp.path().canonicalize().expect("c");
    let store = CatalogStore::connect(&format!(
        "sqlite://{}?mode=rwc",
        root.join("fl.db").display()
    ))
    .await
    .expect("s");
    store.run_migrations().await.expect("m");
    let c = SqlLakeCommitter::from_pool(
        store.pool().clone(),
        "qdp",
        &format!("file://{}/wh", root.display()),
    );

    let ice_rows: Vec<_> = (0..1_200i64)
        .map(|i| {
            (
                i + 1,
                "AAPL",
                Some(BASE_US + i * 60_000_000),
                100.0 + i as f64 * 0.25,
            )
        })
        .collect();
    seed_table(
        &store,
        &c,
        "silver.metered_bars",
        Some((AccessClass::Metered, LicenseClass::InternalResearchOnly)),
        bar_schema(),
        &bar_batch(&ice_rows),
    )
    .await;

    let gw = gateway(&store, &tmp);
    store
        .register_table_owner(&TableOwner {
            table_fqn: "qdp.silver.stream_10m".into(),
            table_owner: "qdp-worker".into(),
            access_class: AccessClass::Metered,
            pit_time_col: "available_at".into(),
            license_class: LicenseClass::SyntheticPublic,
        })
        .await
        .expect("own");
    let (batch_rows, num_batches) = (131_072usize, 80usize);
    let expected_rows = (batch_rows * num_batches) as u64;
    let sc: SchemaRef = Arc::new(ArrowSchema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new(
            "available_at",
            DataType::Timestamp(TimeUnit::Microsecond, Some("+00:00".into())),
            false,
        ),
        Field::new("close", DataType::Float64, false),
    ]));
    let one = RecordBatch::try_new(
        Arc::clone(&sc),
        vec![
            Arc::new(Int64Array::from(
                (1..=batch_rows as i64).collect::<Vec<_>>(),
            )),
            Arc::new(
                TimestampMicrosecondArray::from(vec![BASE_US; batch_rows]).with_timezone("+00:00"),
            ),
            Arc::new(Float64Array::from(vec![42.5; batch_rows])),
        ],
    )
    .expect("one");
    let expected_sum: i64 = (batch_rows as i64 * (batch_rows as i64 + 1) / 2) * num_batches as i64;
    gw.register_extra_table(
        "qdp.silver.stream_10m",
        Arc::new(MemTable::try_new(sc, vec![vec![one; num_batches]]).expect("mem")),
    );

    let srv = spawn_flight_server(gw.clone(), SocketAddr::from(([127, 0, 0, 1], 0)))
        .await
        .expect("srv");
    let mut cli = FlightSqlServiceClient::new(chan(&srv.grpc_uri()).await);
    cli.handshake("analyst", "secret").await.expect("hs");
    cli.set_header(HEADER_WORKSPACE_ID, WS.to_string());
    cli.set_header(HEADER_FAMILY_ID, "fam-flight");

    // Rust Flight SQL: real Iceberg table + 10.48M-row throughput.
    let ice_i = cli
        .execute(
            "SELECT id, symbol, close FROM silver.metered_bars ORDER BY id".into(),
            None,
        )
        .await
        .expect("ice");
    ReadReceiptV2::from_json_bytes(&ice_i.app_metadata)
        .expect("r")
        .verify_offline(&gw.verifying_key())
        .expect("sig");
    let ice_bs: Vec<RecordBatch> = cli
        .do_get(ice_i.endpoint[0].ticket.clone().expect("t"))
        .await
        .expect("dg")
        .try_collect()
        .await
        .expect("c");
    assert_eq!(
        ice_bs.iter().map(RecordBatch::num_rows).sum::<usize>(),
        1_200
    );

    let big_i = cli
        .execute("SELECT id, close FROM silver.stream_10m".into(), None)
        .await
        .expect("big");
    ReadReceiptV2::from_json_bytes(&big_i.app_metadata)
        .expect("r")
        .verify_offline(&gw.verifying_key())
        .expect("sig");
    let t0 = Instant::now();
    let mut st = cli
        .do_get(big_i.endpoint[0].ticket.clone().expect("t"))
        .await
        .expect("dg10m");
    let mut rust_rows = 0u64;
    while let Some(b) = st.try_next().await.expect("next") {
        let a = b
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("i64");
        assert!(a.value(0) >= 1 && a.value(a.len() - 1) <= batch_rows as i64);
        assert_eq!(a.value(a.len() - 1) - a.value(0), (a.len() - 1) as i64);
        rust_rows += b.num_rows() as u64;
    }
    let rust_rps = rust_rows as f64 / t0.elapsed().as_secs_f64();
    eprintln!("Rust Flight SQL throughput: {rust_rows} rows ({rust_rps:.0} rows/s)");
    assert_eq!(rust_rows, expected_rows);
    assert!(
        rust_rps >= MIN_FLIGHT_RPS,
        "Rust {rust_rps:.0} < {MIN_FLIGHT_RPS} rows/s"
    );

    // Direct signed ScanTask DoGet over real TCP.
    let sp = gw
        .plan_scan_tasks(
            &AccessRequestContext::new("alice", WS, "fam-flight"),
            "silver.metered_bars",
            Some(&[0, 3]),
        )
        .await
        .expect("sp");
    let mut raw_cli =
        FlightServiceClient::new(chan(&srv.grpc_uri()).await).max_decoding_message_size(64 << 20);
    let mut sreq = Request::new(Ticket::new(sp.signed_tickets[0].clone()));
    sreq.metadata_mut().insert(
        "authorization",
        MetadataValue::from_static("Bearer tok-alice"),
    );
    let sbs: Vec<RecordBatch> = FlightRecordBatchStream::new_from_flight_data(
        raw_cli
            .do_get(sreq)
            .await
            .expect("sdg")
            .into_inner()
            .map_err(Into::into),
    )
    .try_collect()
    .await
    .expect("dec");
    assert_eq!(sbs.iter().map(RecordBatch::num_rows).sum::<usize>(), 1_200);

    // Python pyarrow.flight interop & >= 10M rows/s streaming.
    let py = r#"
import json, sys, time, pyarrow.compute as pc, pyarrow.flight as pf
c = pf.FlightClient(sys.argv[1])
b = c.authenticate_basic_token("analyst", "secret")
o = pf.FlightCallOptions(headers=[b, (b"x-qdp-workspace-id", sys.argv[2].encode()), (b"x-qdp-family-id", b"fam-flight")])
i = c.get_flight_info(pf.FlightDescriptor.for_command(b"SELECT id, symbol, close FROM silver.metered_bars ORDER BY id"), o)
assert json.loads(i.app_metadata.decode())["ledger_entry_sha256"]
t = c.do_get(i.endpoints[0].ticket, o).read_all()
assert t.num_rows == 1200 and t.column("id")[1199].as_py() == 1200 and abs(t.column("close")[1199].as_py() - (100.0 + 1199 * 0.25)) < 1e-9
bi = c.get_flight_info(pf.FlightDescriptor.for_command(b"SELECT id, available_at, close FROM silver.stream_10m"), o)
t0 = time.perf_counter()
rows = id_sum = 0
for ch in c.do_get(bi.endpoints[0].ticket, o):
    rows += ch.data.num_rows
    id_sum += pc.sum(ch.data.column(0)).as_py()
print(json.dumps({"rows": rows, "id_sum": id_sum, "rps": rows / (time.perf_counter() - t0)}))
"#;
    let (uri, ws_s) = (srv.flight_uri(), WS.to_string());
    let out = tokio::task::spawn_blocking(move || {
        Command::new("uv")
            .args([
                "run",
                "--no-project",
                "--quiet",
                "--managed-python",
                "--python",
                "3.12",
                "--with",
                "pyarrow==26.0.1",
                "python",
                "-c",
                py,
                &uri,
                &ws_s,
            ])
            .output()
            .expect("uv")
    })
    .await
    .expect("join");
    assert!(
        out.status.success(),
        "pyarrow failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let v: serde_json::Value = serde_json::from_slice(&out.stdout).expect("json");
    let (pr, ps, rps) = (
        v["rows"].as_u64().expect("r"),
        v["id_sum"].as_i64().expect("s"),
        v["rps"].as_f64().expect("rps"),
    );
    eprintln!("PyArrow Flight throughput: {pr} rows ({rps:.0} rows/s)");
    assert_eq!((pr, ps), (expected_rows, expected_sum));
    assert!(
        rps >= MIN_FLIGHT_RPS,
        "PyArrow {rps:.0} < {MIN_FLIGHT_RPS} rows/s"
    );

    assert_eq!(
        gw.ledger()
            .verify_ledger_chain(WS, "fam-flight")
            .await
            .expect("ledger")
            .len(),
        5
    );
    srv.shutdown().await;
    store.close().await;
}
