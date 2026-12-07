//! [M1-3] Platform API, native MCP JSON-RPC 2.0, and RouteExtension contract tests (SQLite + PG16).

use arrow::array::{Float64Array, Int64Array, RecordBatch, StringArray, TimestampMicrosecondArray};
use arrow::datatypes::{DataType as DT, Field, Schema as ArrowSchema, TimeUnit};
use axum::routing::get;
use axum::{Json, Router};
use ed25519_dalek::SigningKey;
use qdp_access::{AccessGateway, GatewayConfig};
use qdp_api::{
    ApiError, ExtensionHealth, McpToolError, McpToolExtension, McpToolSpec, PlatformApiBuilder,
    PlatformApiConfig, RouteExtension, spawn_platform_server,
};
use qdp_catalog::iceberg::spec::{
    NestedField, PrimitiveType, Schema as IceSchema, SortOrder, Type,
};
use qdp_catalog::{
    AccessClass, CatalogDbConfig, CatalogStore, LineageEdge, LineageNode, ObjectStoreResolver,
    StreamTableSpec, TableOwner, WalSegment, encode_wal_segment,
};
use qdp_core::{LicenseClass, TimestampUs};
use qdp_ingest::{IntervalCode, StreamHealthState, StreamKey, WatermarkStore};
use qdp_lake::{
    CommitOp, LakeCommitter, ParquetWriteOptions, SqlLakeCommitter, StreamWalCompactor, WriterRole,
    arrow_schema, create_stream_table, write_data_file,
};
use qdp_query::{QueryEngine, QueryEngineConfig};
use reqwest::{Client, StatusCode};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};
use std::time::Duration;
use tempfile::TempDir;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

const WS: Uuid = Uuid::from_u128(0x0195_b1c2_d3e4_7f01_9a0b_1c2d_3e4f_5062);
const T0: i64 = 1_704_067_200_000_000;
const DAY: i64 = 86_400_000_000;
const HOLDOUT: i64 = T0 + 2 * DAY;
const TOKEN: &str = "qdp-test-bearer-alice";

async fn on_every_backend(test: &str, check: impl AsyncFn(&CatalogStore)) {
    let dir = TempDir::new().expect("tmp");
    let url = format!("sqlite://{}?mode=rwc", dir.path().join("api.db").display());
    let sq = CatalogStore::connect(&url).await.expect("sqlite");
    sq.run_migrations().await.expect("sqlite mig");
    check(&sq).await;
    sq.close().await;
    let Ok(pg_url) = std::env::var("QDP_TEST_PG_URL") else {
        eprintln!("QDP_TEST_PG_URL unset: PG16 leg of `{test}` skipped");
        return;
    };
    let db = format!("qdp_api_it_{test}");
    let (base, _) = pg_url.rsplit_once('/').expect("pg db");
    let admin = CatalogStore::connect(&pg_url).await.expect("pg admin");
    let drop_sql = format!("DROP DATABASE IF EXISTS {db} WITH (FORCE)");
    admin.execute_sql(&drop_sql).await.expect("drop stale");
    admin
        .execute_sql(&format!("CREATE DATABASE {db}"))
        .await
        .expect("create db");
    let pool = CatalogDbConfig::new(format!("{base}/{db}"))
        .max_connections(8)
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

fn bar_batch(rows: &[(i64, &str, i64, f64)]) -> RecordBatch {
    let ts = TimestampMicrosecondArray::from_iter_values(rows.iter().map(|r| r.2))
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
    acc: Option<AccessClass>,
    rows: &[(i64, &str, i64, f64)],
) {
    let own = TableOwner {
        table_fqn: fqn.into(),
        table_owner: "qdp-worker".into(),
        access_class: acc.unwrap_or(AccessClass::Open),
        pit_time_col: "available_at".into(),
        license_class: LicenseClass::SyntheticPublic,
    };
    store.register_table_owner(&own).await.expect("owner");
    c.create_table_with_sort_order(
        WriterRole::Worker,
        fqn,
        bar_schema(),
        &[],
        SortOrder::unsorted_order(),
        BTreeMap::new(),
    )
    .await
    .expect("create");
    let (_, meta) = c.load_table(fqn).await.expect("load");
    let df = write_data_file(&meta, &bar_batch(rows), &ParquetWriteOptions::default())
        .await
        .expect("df");
    let op = CommitOp::FastAppend {
        branch: "main".into(),
        added_files: vec![df],
        properties_patch: BTreeMap::new(),
    };
    c.commit(WriterRole::Worker, fqn, op).await.expect("commit");
    if acc.is_none() {
        store
            .execute_sql(&format!(
                "DELETE FROM catalog_table_owners WHERE table_fqn = '{fqn}'"
            ))
            .await
            .expect("del unowned");
    }
}

fn stream_spec() -> StreamTableSpec {
    StreamTableSpec {
        primary_key: vec!["symbol".into(), "event_time_us".into()],
        revision_col: "revision_seq".into(),
        event_time_col: "event_time_us".into(),
        available_at_col: "available_at_us".into(),
    }
}

fn stream_arrow_schema() -> Arc<ArrowSchema> {
    let ts_dt = DT::Timestamp(TimeUnit::Microsecond, Some("UTC".into()));
    Arc::new(ArrowSchema::new(vec![
        Field::new("symbol", DT::Utf8, false),
        Field::new("event_time_us", ts_dt.clone(), false),
        Field::new("available_at_us", ts_dt, false),
        Field::new("revision_seq", DT::Int64, false),
        Field::new("close", DT::Float64, false),
    ]))
}

async fn put_wal(store: &CatalogStore, dir: &std::path::Path, tbl: &str, key: &str, m: i64) {
    let ts_arr = Arc::new(
        TimestampMicrosecondArray::from_iter_values([T0 + m * 60_000_000]).with_timezone("UTC"),
    );
    let batch = RecordBatch::try_new(
        stream_arrow_schema(),
        vec![
            Arc::new(StringArray::from_iter_values(["BTCUSDT"])),
            ts_arr.clone(),
            ts_arr,
            Arc::new(Int64Array::from_iter_values([0])),
            Arc::new(Float64Array::from_iter_values([100.0 + m as f64])),
        ],
    )
    .expect("wal batch");
    let enc = encode_wal_segment(&[batch], &stream_spec()).expect("enc wal");
    let file = dir.join(format!("{key}.arrow"));
    std::fs::write(&file, &enc.bytes).expect("write wal");
    let seg = WalSegment {
        table_fqn: tbl.into(),
        shard: 0,
        seq: 0,
        uri: format!("file://{}", file.display()),
        row_count: enc.row_count,
        byte_size: enc.bytes.len() as i64,
        sha256: enc.sha256,
        idempotency_key: key.into(),
        event_time_us: enc.event_time_us,
        available_at_us: enc.available_at_us,
        compacted: false,
        committed_snapshot_id: None,
        compacted_at_us: None,
    };
    store.register_wal_segment(&seg).await.expect("reg wal");
}

fn make_gateway(
    store: &CatalogStore,
    spill: &std::path::Path,
    holdout: Option<i64>,
) -> (ObjectStoreResolver, AccessGateway) {
    let res = ObjectStoreResolver::new();
    let eng =
        QueryEngine::try_new(QueryEngineConfig::with_spill_dir(spill), res.clone()).expect("eng");
    let mut cfg = GatewayConfig::new("qdp", SigningKey::from_bytes(&[7u8; 32]), [9u8; 32])
        .with_basic_credential("alice", "pw", "alice", TOKEN);
    cfg.holdout_cutoff_us = holdout;
    (res, AccessGateway::new(store.clone(), eng, cfg))
}

#[tokio::test]
async fn control_plane_exposes_catalog_lineage_stream_lag_and_hides_protected_tables() {
    on_every_backend("control_plane", async |store| {
        let tmp = TempDir::new().expect("tmp");
        let wh = format!("file://{}/wh", tmp.path().display());
        let comm = SqlLakeCommitter::from_pool(store.pool().clone(), "qdp", &wh);

        // 1. Seed stream open table (1 compacted snapshot + 1 active WAL segment)
        store
            .register_table_owner(&TableOwner {
                table_fqn: "silver.public_bars".into(),
                table_owner: "qdp-ingest".into(),
                access_class: AccessClass::Open,
                pit_time_col: "available_at_us".into(),
                license_class: LicenseClass::SyntheticPublic,
            })
            .await
            .expect("open owner");
        create_stream_table(
            &comm,
            WriterRole::Ingest,
            "silver.public_bars",
            &stream_arrow_schema(),
            &stream_spec(),
        )
        .await
        .expect("create stream");
        put_wal(store, tmp.path(), "silver.public_bars", "pub-1", 1).await;
        let comp = StreamWalCompactor::new(comm.clone(), WriterRole::Ingest);
        comp.compact_once("silver.public_bars", T0 + DAY)
            .await
            .expect("compact");
        put_wal(store, tmp.path(), "silver.public_bars", "pub-2", 2).await;

        // 2. Seed metered, protected (+ active WAL), unowned, open_after_secret, and open_leaf tables
        let sample = [(1, "BTC", T0 + DAY, 10.0)];
        seed_table(store, &comm, "silver.metered_bars", Some(AccessClass::Metered), &sample).await;
        seed_table(store, &comm, "secret.alpha_signals", Some(AccessClass::Protected), &sample).await;
        put_wal(store, tmp.path(), "secret.alpha_signals", "sec-1", 3).await;
        seed_table(store, &comm, "silver.unowned_bars", None, &sample).await;
        seed_table(store, &comm, "silver.open_after_secret", Some(AccessClass::Open), &sample).await;
        seed_table(store, &comm, "silver.open_leaf", Some(AccessClass::Open), &sample).await;

        // 3. Lineage: feed -> public_bars -> metered_bars -> alpha_signals (protected) -> open_after_secret (open)
        for (s_k, s_id, d_k, d_id) in [
            ("connector", "feed_a", "table", "qdp.silver.public_bars"),
            ("table", "qdp.silver.public_bars", "table", "qdp.silver.metered_bars"),
            ("table", "qdp.silver.metered_bars", "table", "qdp.secret.alpha_signals"),
            ("table", "qdp.secret.alpha_signals", "table", "qdp.silver.open_after_secret"),
        ] {
            store
                .record_lineage_edge(&LineageEdge {
                    workspace_id: WS,
                    src: LineageNode::new(s_k, s_id),
                    dst: LineageNode::new(d_k, d_id),
                    relation: "derived_from".into(),
                    run_id: Some("run-1".into()),
                    metadata_json: json!({}),
                })
                .await
                .expect("lineage");
        }

        // 4. Stream watermarks (1 HEALTHY, 1 DATA_DEGRADED with 2 open gaps)
        let wms = WatermarkStore::new(store.clone());
        wms.update_health_state(
            &StreamKey::new("binance-ws", "binance", "BTCUSDT", IntervalCode::M1),
            StreamHealthState::Healthy,
            TimestampUs(T0 + DAY),
            0,
            0,
            None,
        )
        .await
        .expect("wm1");
        wms.update_health_state(
            &StreamKey::new("binance-ws", "binance", "ETHUSDT", IntervalCode::M1),
            StreamHealthState::DataDegraded,
            TimestampUs(T0 + DAY),
            2,
            1,
            Some("gap detected"),
        )
        .await
        .expect("wm2");

        let (res, gw) = make_gateway(store, &tmp.path().join("spill"), None);
        let mut cfg = PlatformApiConfig::new("qdp", &wh, "grpc://127.0.0.1:8815");
        cfg.default_workspace_id = WS;
        let router = PlatformApiBuilder::new(store.clone(), res, gw, cfg)
            .build()
            .expect("build router");
        let bind: SocketAddr = ([127, 0, 0, 1], 0).into();
        let srv = spawn_platform_server(router, bind, CancellationToken::new())
            .await
            .expect("spawn");
        let base = srv.base_url();
        let http = Client::new();

        // Probes & Iceberg REST catalog mount
        let hz: Value = http.get(format!("{base}/healthz")).send().await.expect("hz").json().await.expect("j");
        assert_eq!(hz["status"], "ok");
        let rz = http.get(format!("{base}/readyz")).send().await.expect("rz");
        assert_eq!(rz.status(), StatusCode::OK);
        let ice = http.get(format!("{base}/iceberg/v1/config")).send().await.expect("ice");
        assert_eq!(ice.status(), StatusCode::OK);

        // Unauthenticated catalog visibility: hides protected & unowned tables + protected-only namespace
        let nss: Value = http.get(format!("{base}/api/v1/catalog/namespaces")).send().await.expect("ns").json().await.expect("j");
        let ns_list: Vec<&str> = nss["namespaces"].as_array().expect("a").iter().filter_map(Value::as_str).collect();
        assert!(ns_list.contains(&"silver") && !ns_list.contains(&"secret"), "ns={ns_list:?}");

        let tbls: Value = http.get(format!("{base}/api/v1/catalog/tables")).send().await.expect("t").json().await.expect("j");
        let names: Vec<&str> = tbls["tables"].as_array().expect("a").iter().filter_map(|v| v["table_fqn"].as_str()).collect();
        assert_eq!(
            names,
            vec![
                "qdp.silver.metered_bars",
                "qdp.silver.open_after_secret",
                "qdp.silver.open_leaf",
                "qdp.silver.public_bars",
            ]
        );

        let srch: Value = http.get(format!("{base}/api/v1/catalog/search?q=alpha")).send().await.expect("s").json().await.expect("j");
        assert_eq!(srch["total"], 0);
        assert_eq!(http.get(format!("{base}/api/v1/catalog/tables/secret.alpha_signals")).send().await.expect("404").status(), StatusCode::NOT_FOUND);
        assert_eq!(http.get(format!("{base}/api/v1/catalog/tables/silver.unowned_bars")).send().await.expect("404").status(), StatusCode::NOT_FOUND);

        // Open stream table detail & snapshots
        let det: Value = http.get(format!("{base}/api/v1/catalog/tables/silver.public_bars")).send().await.expect("d").json().await.expect("j");
        assert_eq!(det["is_stream_table"], true);
        assert!(det["snapshot_count"].as_u64().expect("sc") >= 1);
        let snaps: Value = http.get(format!("{base}/api/v1/catalog/tables/silver.public_bars/snapshots")).send().await.expect("sn").json().await.expect("j");
        assert!(!snaps["snapshots"].as_array().expect("a").is_empty());

        // Lineage hides protected table, blocks open_A -> protected_B -> open_C traversal,
        // and matches round_trips/truncated with an edge-free open table (zero side-channel)
        let lin: Value = http.get(format!("{base}/api/v1/lineage?node_kind=table&node_id=qdp.silver.public_bars&direction=both")).send().await.expect("l").json().await.expect("j");
        let down: Vec<&str> = lin["downstream"]["hops"].as_array().expect("a").iter().filter_map(|h| h["id"].as_str()).collect();
        assert_eq!(down, vec!["qdp.silver.metered_bars"]);
        let lin_before_sec: Value = http.get(format!("{base}/api/v1/lineage?node_kind=table&node_id=qdp.silver.metered_bars&direction=downstream&max_depth=5")).send().await.expect("ls").json().await.expect("j");
        let lin_leaf: Value = http.get(format!("{base}/api/v1/lineage?node_kind=table&node_id=qdp.silver.open_leaf&direction=downstream&max_depth=5")).send().await.expect("ll").json().await.expect("j");
        assert_eq!(lin_before_sec["downstream"]["hops"].as_array().expect("a").len(), 0);
        assert_eq!(lin_before_sec["downstream"]["round_trips"], lin_leaf["downstream"]["round_trips"]);
        assert_eq!(lin_before_sec["downstream"]["truncated"], lin_leaf["downstream"]["truncated"]);
        assert_eq!(http.get(format!("{base}/api/v1/lineage?node_kind=table&node_id=qdp.secret.alpha_signals")).send().await.expect("404").status(), StatusCode::NOT_FOUND);

        // Streams + WAL lag + commit events hide protected table
        let strms: Value = http.get(format!("{base}/api/v1/streams")).send().await.expect("st").json().await.expect("j");
        assert_eq!(strms["summary"]["total_streams"], 2);
        assert_eq!(strms["summary"]["open_gap_count"], 2);
        assert_eq!(strms["summary"]["total_active_wal_segments"], 1);
        let wal_tbls: Vec<&str> = strms["wal_backlog"].as_array().expect("a").iter().filter_map(|w| w["table_fqn"].as_str()).collect();
        assert_eq!(wal_tbls, vec!["silver.public_bars"]);

        let cmts: Value = http.get(format!("{base}/api/v1/maintenance/commits")).send().await.expect("c").json().await.expect("j");
        let cmt_tbls: Vec<&str> = cmts["events"].as_array().expect("a").iter().filter_map(|e| e["table_fqn"].as_str()).collect();
        assert!(cmt_tbls.iter().all(|t| !t.contains("alpha_signals") && !t.contains("unowned")));
        assert!(cmts["summary"]["total_commits"].as_u64().expect("tc") >= 2);

        // Real /metrics grounded in DB + hides protected table names
        let m_resp = http.get(format!("{base}/metrics")).send().await.expect("m");
        assert_eq!(m_resp.status(), StatusCode::OK);
        let metrics = m_resp.text().await.expect("txt");
        for needle in [
            "qdp_role_active{role=\"serve\"} 1",
            "qdp_stream_health_total{state=\"HEALTHY\"} 1",
            "qdp_stream_health_total{state=\"DATA_DEGRADED\"} 1",
            "qdp_stream_open_gaps_total 2",
            "qdp_stream_wal_uncompacted_segments 1",
            "qdp_table_wal_uncompacted_segments{table=\"silver.public_bars\"} 1",
            "qdp_catalog_tables_total{access_class=\"open\"} 3",
            "qdp_catalog_tables_total{access_class=\"metered\"} 1",
            "qdp_table_snapshots{table=\"qdp.silver.public_bars\"} 1",
            "qdp_query_l1_cache_hits_total 0",
        ] {
            assert!(metrics.contains(needle), "missing `{needle}` in:\n{metrics}");
        }
        assert!(!metrics.contains("alpha_signals"), "protected leaked in metrics");
        let sum_metric = |pfx: &str| -> u64 {
            metrics
                .lines()
                .filter_map(|l| l.strip_prefix(pfx).and_then(|r| r.split_whitespace().last()))
                .filter_map(|v| v.parse::<u64>().ok())
                .sum()
        };
        assert_eq!(sum_metric("qdp_lake_commit_events_total "), sum_metric("qdp_table_commit_events_total{"));
        assert_eq!(sum_metric("qdp_stream_wal_uncompacted_bytes "), sum_metric("qdp_table_wal_uncompacted_bytes{"));

        // Authenticated caller sees protected table & full lineage through protected node
        let auth_hdr = format!("Bearer {TOKEN}");
        let auth_tbls: Value = http.get(format!("{base}/api/v1/catalog/tables")).header("Authorization", &auth_hdr).send().await.expect("at").json().await.expect("j");
        assert_eq!(auth_tbls["total"], 5);
        let auth_lin: Value = http.get(format!("{base}/api/v1/lineage?node_kind=table&node_id=qdp.silver.public_bars&direction=downstream")).header("Authorization", &auth_hdr).send().await.expect("al").json().await.expect("j");
        let down_auth: Vec<&str> = auth_lin["downstream"]["hops"].as_array().expect("a").iter().filter_map(|h| h["id"].as_str()).collect();
        assert!(down_auth.contains(&"qdp.secret.alpha_signals") && down_auth.contains(&"qdp.silver.open_after_secret"));

        assert_eq!(http.get(format!("{base}/api/v1/catalog/tables")).header("Authorization", "Bearer bad-tok").send().await.expect("401").status(), StatusCode::UNAUTHORIZED);
        assert_eq!(http.get(format!("{base}/api/v1/catalog/tables?limit=0")).send().await.expect("400").status(), StatusCode::BAD_REQUEST);
        assert_eq!(http.get(format!("{base}/api/v1/catalog/tables/badfqn")).send().await.expect("400").status(), StatusCode::BAD_REQUEST);

        srv.shutdown().await;
    })
    .await;
}

#[tokio::test]
async fn mcp_tools_enforce_access_gateway_clipping_and_record_trial_ledger() {
    on_every_backend("mcp_gateway", async |store| {
        let tmp = TempDir::new().expect("tmp");
        let wh = format!("file://{}/wh", tmp.path().display());
        let comm = SqlLakeCommitter::from_pool(store.pool().clone(), "qdp", &wh);

        seed_table(store, &comm, "silver.pub_bars", Some(AccessClass::Open), &[(1, "BTC", T0 + DAY, 15.0)]).await;
        // Protected table with 2 pre-holdout rows (close=10, 20) and 1 post-holdout row (close=99 > 25)
        seed_table(
            store,
            &comm,
            "secret.prices",
            Some(AccessClass::Protected),
            &[
                (1, "BTC", T0 + DAY, 10.0),
                (2, "BTC", T0 + 2 * DAY, 20.0),
                (3, "BTC", T0 + 3 * DAY, 99.0),
            ],
        )
        .await;
        store
            .record_lineage_edge(&LineageEdge {
                workspace_id: WS,
                src: LineageNode::new("table", "qdp.silver.pub_bars"),
                dst: LineageNode::new("table", "qdp.secret.prices"),
                relation: "feeds".into(),
                run_id: None,
                metadata_json: json!({}),
            })
            .await
            .expect("lin");

        let (res, gw) = make_gateway(store, &tmp.path().join("spill"), Some(HOLDOUT));
        let mut cfg = PlatformApiConfig::new("qdp", &wh, "grpc://127.0.0.1:8815");
        cfg.default_workspace_id = WS;
        let router = PlatformApiBuilder::new(store.clone(), res, gw.clone(), cfg)
            .build()
            .expect("build");
        let srv = spawn_platform_server(router, ([127, 0, 0, 1], 0).into(), CancellationToken::new())
            .await
            .expect("spawn");
        let mcp_url = format!("{}/mcp", srv.base_url());
        let http = Client::new();

        // initialize & tools/list
        let init: Value = http.post(&mcp_url).json(&json!({"jsonrpc":"2.0","id":1,"method":"initialize","params":{}})).send().await.expect("i").json().await.expect("j");
        assert_eq!(init["result"]["serverInfo"]["name"], "qdp-platform-mcp");
        let list: Value = http.post(&mcp_url).json(&json!({"jsonrpc":"2.0","id":2,"method":"tools/list"})).send().await.expect("l").json().await.expect("j");
        let tnames: Vec<&str> = list["result"]["tools"].as_array().expect("a").iter().filter_map(|t| t["name"].as_str()).collect();
        assert_eq!(tnames, vec!["list_tables", "describe_table", "trace_lineage", "check_stream_health", "preview_query"]);

        // Unauthenticated MCP: list_tables hides secret.prices, describe_table & preview_query blocked
        let unauth_list: Value = http.post(&mcp_url).json(&json!({"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"list_tables","arguments":{}}})).send().await.expect("ul").json().await.expect("j");
        assert_eq!(unauth_list["result"]["structuredContent"]["total"], 1);
        let unauth_desc: Value = http.post(&mcp_url).json(&json!({"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"describe_table","arguments":{"table_fqn":"secret.prices"}}})).send().await.expect("ud").json().await.expect("j");
        assert_eq!(unauth_desc["result"]["isError"], true);
        let unauth_prev: Value = http.post(&mcp_url).json(&json!({"jsonrpc":"2.0","id":5,"method":"tools/call","params":{"name":"preview_query","arguments":{"sql":"SELECT 1"}}})).send().await.expect("up").json().await.expect("j");
        assert_eq!(unauth_prev["result"]["isError"], true);
        let bad_auth = http.post(&mcp_url).header("Authorization", "Bearer invalid").json(&json!({"jsonrpc":"2.0","id":6,"method":"tools/list"})).send().await.expect("ba");
        assert_eq!(bad_auth.status(), StatusCode::UNAUTHORIZED);

        // Authenticated MCP: preview_query enforces ClipBarrierExec against divide-by-zero holdout probe + records ReadReceiptV2
        let auth = format!("Bearer {TOKEN}");
        let dml: Value = http.post(&mcp_url).header("Authorization", &auth).json(&json!({"jsonrpc":"2.0","id":7,"method":"tools/call","params":{"name":"preview_query","arguments":{"sql":"DROP TABLE qdp.secret.prices"}}})).send().await.expect("dml").json().await.expect("j");
        assert_eq!(dml["result"]["isError"], true);

        let probe = "SELECT id, close FROM qdp.secret.prices WHERE 1 / (CASE WHEN close > 25.0 THEN 0 ELSE 1 END) = 1 ORDER BY id";
        let prev: Value = http.post(&mcp_url).header("Authorization", &auth).json(&json!({"jsonrpc":"2.0","id":8,"method":"tools/call","params":{"name":"preview_query","arguments":{"sql":probe,"family_id":"mcp-test"}}})).send().await.expect("pv").json().await.expect("j");
        assert_eq!(prev["result"]["isError"], false, "unexpected err: {prev}");
        let sc = &prev["result"]["structuredContent"];
        assert_eq!(sc["row_count"], 2);
        let closes: Vec<&str> = sc["rows"].as_array().expect("r").iter().filter_map(|r| r["close"].as_str()).collect();
        assert_eq!(closes, vec!["10.0", "20.0"]);
        assert_eq!(sc["receipt"]["holdout_unlocked"], false);
        assert_eq!(sc["receipt"]["effective_cutoff_us"], HOLDOUT);
        assert!(sc["receipt"]["ledger_seq"].as_i64().expect("seq") >= 1);
        assert!(!sc["receipt"]["signature_hex"].as_str().expect("sig").is_empty());

        // Verify immutable hash chain in MeteredTrialLedger
        let verified = gw
            .ledger()
            .verify_ledger_chain(WS, "mcp-test")
            .await
            .expect("verify chain");
        assert!(!verified.is_empty());

        // Verify describe_table, trace_lineage, check_stream_health, and real MCP counter on /metrics
        let desc: Value = http.post(&mcp_url).header("Authorization", &auth).json(&json!({"jsonrpc":"2.0","id":9,"method":"tools/call","params":{"name":"describe_table","arguments":{"table_fqn":"secret.prices"}}})).send().await.expect("ds").json().await.expect("j");
        assert_eq!(desc["result"]["isError"], false);
        let lin: Value = http.post(&mcp_url).header("Authorization", &auth).json(&json!({"jsonrpc":"2.0","id":10,"method":"tools/call","params":{"name":"trace_lineage","arguments":{"node_kind":"table","node_id":"qdp.silver.pub_bars","direction":"downstream"}}})).send().await.expect("ln").json().await.expect("j");
        assert_eq!(lin["result"]["structuredContent"]["downstream"]["hops"][0]["id"], "qdp.secret.prices");
        let sh: Value = http.post(&mcp_url).header("Authorization", &auth).json(&json!({"jsonrpc":"2.0","id":11,"method":"tools/call","params":{"name":"check_stream_health","arguments":{}}})).send().await.expect("sh").json().await.expect("j");
        assert_eq!(sh["result"]["isError"], false);

        let metrics = http.get(format!("{}/metrics", srv.base_url())).send().await.expect("m").text().await.expect("t");
        assert!(metrics.contains("qdp_api_mcp_tool_calls_total 8"), "metrics={metrics}");

        srv.shutdown().await;
    })
    .await;
}

#[tokio::test]
async fn mcp_preview_query_enforces_research_holdout_cutoff_and_blocks_metered_analytics() {
    on_every_backend("mcp_guard", async |store| {
        let tmp = TempDir::new().expect("tmp");
        let wh = format!("file://{}/wh", tmp.path().display());
        let comm = SqlLakeCommitter::from_pool(store.pool().clone(), "qdp", &wh);
        let rows = [(1, "BTC", T0 + DAY, 10.0), (2, "BTC", T0 + 2 * DAY, 20.0), (3, "BTC", T0 + 3 * DAY, 9999.0)];
        seed_table(store, &comm, "silver.open_bars", Some(AccessClass::Open), &rows).await;
        seed_table(store, &comm, "silver.metered_bars", Some(AccessClass::Metered), &rows).await;
        // Gateway has NO holdout cutoff, but PlatformApiConfig enforces research_holdout_cutoff_us
        let (res, gw) = make_gateway(store, &tmp.path().join("spill"), None);
        let mut cfg = PlatformApiConfig::new("qdp", &wh, "grpc://127.0.0.1:8815")
            .with_research_holdout_cutoff_us(HOLDOUT);
        cfg.default_workspace_id = WS;
        let router = PlatformApiBuilder::new(store.clone(), res, gw, cfg).build().expect("build");
        let srv = spawn_platform_server(router, ([127, 0, 0, 1], 0).into(), CancellationToken::new()).await.expect("spawn");
        let (mcp_url, http, auth) = (format!("{}/mcp", srv.base_url()), Client::new(), format!("Bearer {TOKEN}"));
        let call = |id: u64, sql: &str, cut: Option<i64>| {
            let mut args = json!({ "sql": sql, "family_id": "mcp-guard" });
            if let Some(c) = cut { args["as_of_cutoff_us"] = json!(c); }
            let req = http.post(&mcp_url).header("Authorization", &auth).json(&json!({"jsonrpc":"2.0","id":id,"method":"tools/call","params":{"name":"preview_query","arguments":args}}));
            async move { req.send().await.expect("s").json::<Value>().await.expect("j") }
        };

        // 1. Metered raw row sampling clipped to HOLDOUT even when request asks for a later cutoff
        let raw = call(1, "SELECT id, close FROM qdp.silver.metered_bars ORDER BY id", Some(HOLDOUT + 10 * DAY)).await;
        assert_eq!(raw["result"]["isError"], false, "{raw}");
        assert_eq!(raw["result"]["structuredContent"]["row_count"], 2);
        assert_eq!(raw["result"]["structuredContent"]["receipt"]["effective_cutoff_us"], HOLDOUT);
        assert!(!raw.to_string().contains("9999"));

        // 2. Metered analytics / window / GROUP BY / subquery / self-join MUST be blocked (HIGH 8)
        for (i, bad_sql) in [
            "SELECT AVG(close) FROM qdp.silver.metered_bars",
            "SELECT SUM(close) FROM qdp.silver.metered_bars GROUP BY symbol",
            "SELECT LAG(close) OVER (ORDER BY id) FROM qdp.silver.metered_bars",
            "SELECT * FROM (SELECT close FROM qdp.silver.metered_bars) t",
            "SELECT a.close FROM qdp.silver.metered_bars a JOIN qdp.silver.metered_bars b ON a.id = b.id",
        ].into_iter().enumerate() {
            let r = call(10 + i as u64, bad_sql, None).await;
            assert_eq!(r["result"]["isError"], true, "must block `{bad_sql}`: {r}");
        }

        // 3. Open table aggregates allowed AND clipped by research_holdout_cutoff_us (AVG(10, 20) == 15.0)
        let open_agg = call(20, "SELECT AVG(close) AS avg_c FROM qdp.silver.open_bars", None).await;
        assert_eq!(open_agg["result"]["isError"], false, "{open_agg}");
        assert_eq!(open_agg["result"]["structuredContent"]["rows"][0]["avg_c"], "15.0");

        srv.shutdown().await;
    })
    .await;
}

struct MockExt {
    name: String,
    prefix: String,
    healthy: Arc<AtomicBool>,
}

#[async_trait::async_trait]
impl RouteExtension for MockExt {
    fn name(&self) -> &str {
        &self.name
    }
    fn prefix(&self) -> &str {
        &self.prefix
    }
    fn router(&self) -> Router {
        Router::new().route("/ping", get(|| async { Json(json!({ "ok": true })) }))
    }
    async fn health_check(&self) -> ExtensionHealth {
        let healthy = self.healthy.load(Ordering::Relaxed);
        ExtensionHealth {
            healthy,
            detail: (!healthy).then(|| "degraded".into()),
        }
    }
}

#[tokio::test]
async fn route_extension_mounts_cleanly_and_rejects_reserved_prefix_collision() {
    let tmp = TempDir::new().expect("tmp");
    let url = format!("sqlite://{}?mode=rwc", tmp.path().join("ext.db").display());
    let store = CatalogStore::connect(&url).await.expect("sq");
    store.run_migrations().await.expect("mig");
    let wh = format!("file://{}/wh", tmp.path().display());
    let (res, gw) = make_gateway(&store, &tmp.path().join("spill"), None);
    let cfg = PlatformApiConfig::new("qdp", &wh, "grpc://127.0.0.1:8815");

    // 1. Reserved prefix collisions, parent/child overlaps, invalid prefixes, duplicate names
    for bad in [
        "/api/v1",
        "/api/v1/extra",
        "/Api/v1",
        "/api",
        "/iceberg",
        "/iceberg/v1",
        "/ICEBERG/v1",
        "/mcp",
        "/MCP",
        "/healthz",
        "/HealthZ",
        "/readyz",
        "/metrics",
    ] {
        let ext = Arc::new(MockExt {
            name: "bad".into(),
            prefix: bad.into(),
            healthy: Arc::new(AtomicBool::new(true)),
        });
        let err = PlatformApiBuilder::new(store.clone(), res.clone(), gw.clone(), cfg.clone())
            .with_extension(ext)
            .build()
            .expect_err("must reject reserved prefix");
        assert!(
            matches!(err, ApiError::ExtensionConflict(_)),
            "prefix `{bad}` -> {err}"
        );
    }
    for invalid in [
        "",
        "/",
        "no-slash",
        "/ext/../bad",
        "/ext?x=1",
        "/{*catchall}",
        "/ext/{a}",
        "/ext/*",
        "/ext/:id",
        "/ext/a;b",
        "/ext/a,b",
    ] {
        let ext = Arc::new(MockExt {
            name: "inv".into(),
            prefix: invalid.into(),
            healthy: Arc::new(AtomicBool::new(true)),
        });
        let err = PlatformApiBuilder::new(store.clone(), res.clone(), gw.clone(), cfg.clone())
            .with_extension(ext)
            .build()
            .expect_err("must reject invalid prefix");
        assert!(
            matches!(err, ApiError::InvalidExtension(_)),
            "invalid `{invalid}` -> {err}"
        );
    }
    let e1 = Arc::new(MockExt {
        name: "a".into(),
        prefix: "/ext/a".into(),
        healthy: Arc::new(AtomicBool::new(true)),
    });
    let e2 = Arc::new(MockExt {
        name: "b".into(),
        prefix: "/ext/A/sub".into(),
        healthy: Arc::new(AtomicBool::new(true)),
    });
    let overlap = PlatformApiBuilder::new(store.clone(), res.clone(), gw.clone(), cfg.clone())
        .with_extension(e1.clone())
        .with_extension(e2)
        .build()
        .expect_err("must reject case-insensitive sibling overlap");
    assert!(matches!(overlap, ApiError::ExtensionConflict(_)));
    let dup = PlatformApiBuilder::new(store.clone(), res.clone(), gw.clone(), cfg.clone())
        .with_extension(e1.clone())
        .with_extension(Arc::new(MockExt {
            name: "a".into(),
            prefix: "/ext/other".into(),
            healthy: Arc::new(AtomicBool::new(true)),
        }))
        .build()
        .expect_err("must reject duplicate name");
    assert!(matches!(dup, ApiError::ExtensionConflict(_)));

    // 2. Valid extension mounts cleanly and propagates health into /readyz
    let flag = Arc::new(AtomicBool::new(true));
    let ext = Arc::new(MockExt {
        name: "custom".into(),
        prefix: "/ext/custom/".into(),
        healthy: flag.clone(),
    });
    let router = PlatformApiBuilder::new(store.clone(), res, gw, cfg)
        .with_extension(ext)
        .build()
        .expect("valid build");
    let srv = spawn_platform_server(router, ([127, 0, 0, 1], 0).into(), CancellationToken::new())
        .await
        .expect("spawn");
    let base = srv.base_url();
    let http = Client::new();

    let ping: Value = http
        .get(format!("{base}/ext/custom/ping"))
        .send()
        .await
        .expect("p")
        .json()
        .await
        .expect("j");
    assert_eq!(ping["ok"], true);
    let rz1 = http.get(format!("{base}/readyz")).send().await.expect("r1");
    assert_eq!(rz1.status(), StatusCode::OK);
    let body1: Value = rz1.json().await.expect("j");
    assert_eq!(body1["extensions"]["custom"]["healthy"], true);

    flag.store(false, Ordering::Relaxed);
    let rz2 = http.get(format!("{base}/readyz")).send().await.expect("r2");
    assert_eq!(rz2.status(), StatusCode::SERVICE_UNAVAILABLE);
    let body2: Value = rz2.json().await.expect("j");
    assert_eq!(body2["status"], "not_ready");
    assert_eq!(body2["extensions"]["custom"]["healthy"], false);

    srv.shutdown().await;
    store.close().await;
}

struct MockMcpExt {
    name: String,
    tool_name: String,
}

#[async_trait::async_trait]
impl McpToolExtension for MockMcpExt {
    fn name(&self) -> &str {
        &self.name
    }
    fn tools(&self) -> Vec<McpToolSpec> {
        vec![McpToolSpec {
            name: self.tool_name.clone(),
            description: "echo test tool".into(),
            input_schema: json!({"type": "object", "properties": {"query": {"type": "string"}}}),
        }]
    }
    async fn call_tool(
        &self,
        tool_name: &str,
        principal: Option<&str>,
        arguments: Value,
    ) -> Option<Result<Value, McpToolError>> {
        if tool_name != self.tool_name {
            return None;
        }
        if arguments.get("fail").and_then(Value::as_bool) == Some(true) {
            return Some(Err(McpToolError::ToolError(
                "simulated tool failure".into(),
            )));
        }
        Some(Ok(json!({ "echo": arguments, "principal": principal })))
    }
}

#[tokio::test]
async fn mcp_tool_extension_merges_tools_dispatches_calls_and_rejects_collisions() {
    let dir = TempDir::new().expect("tmp");
    let url = format!("sqlite://{}?mode=rwc", dir.path().join("mcp.db").display());
    let store = CatalogStore::connect(&url).await.expect("sqlite");
    store.run_migrations().await.expect("mig");
    let res = ObjectStoreResolver::new();
    let eng = QueryEngine::try_new(QueryEngineConfig::with_spill_dir(dir.path()), res.clone())
        .expect("eng");
    let gw = AccessGateway::new(
        store.clone(),
        eng,
        GatewayConfig::new("qdp", SigningKey::from_bytes(&[8u8; 32]), [4u8; 32]),
    );
    let cfg = PlatformApiConfig::new("qdp", "file:///tmp/wh", "grpc://127.0.0.1:50051");

    let clash = PlatformApiBuilder::new(store.clone(), res.clone(), gw.clone(), cfg.clone())
        .with_mcp_extension(Arc::new(MockMcpExt {
            name: "bad".into(),
            tool_name: "list_tables".into(),
        }))
        .build()
        .expect_err("must reject builtin MCP tool collision");
    assert!(matches!(clash, ApiError::ExtensionConflict(_)));

    let router = PlatformApiBuilder::new(store.clone(), res, gw, cfg)
        .with_mcp_extension(Arc::new(MockMcpExt {
            name: "ext-echo".into(),
            tool_name: "custom.echo".into(),
        }))
        .build()
        .expect("build");
    let srv = spawn_platform_server(router, ([127, 0, 0, 1], 0).into(), CancellationToken::new())
        .await
        .expect("spawn");
    let cli = Client::new();
    let list: Value = cli
        .post(format!("{}/mcp", srv.base_url()))
        .json(&json!({"jsonrpc": "2.0", "id": 1, "method": "tools/list"}))
        .send()
        .await
        .expect("list")
        .json()
        .await
        .expect("json");
    let tools = list["result"]["tools"].as_array().expect("tools");
    assert!(tools.iter().any(|t| t["name"] == "custom.echo"));
    assert!(tools.iter().any(|t| t["name"] == "preview_query"));

    let ok: Value = cli
        .post(format!("{}/mcp", srv.base_url()))
        .json(&json!({"jsonrpc": "2.0", "id": 2, "method": "tools/call", "params": {"name": "custom.echo", "arguments": {"query": "preserved"}}}))
        .send()
        .await
        .expect("call")
        .json()
        .await
        .expect("json");
    assert_eq!(ok["result"]["isError"], false);
    assert_eq!(
        ok["result"]["structuredContent"]["echo"]["query"],
        "preserved"
    );

    let err_r: Value = cli
        .post(format!("{}/mcp", srv.base_url()))
        .json(&json!({"jsonrpc": "2.0", "id": 3, "method": "tools/call", "params": {"name": "custom.echo", "arguments": {"fail": true}}}))
        .send()
        .await
        .expect("err")
        .json()
        .await
        .expect("json");
    assert_eq!(err_r["result"]["isError"], true);
    srv.shutdown().await;
    store.close().await;
}
