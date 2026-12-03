//! [M1-3] Multi-role `qdp --roles ...` assembly & zero `apps/*` dependency contract test (SQLite + PG16).

use arrow::array::{Float64Array, Int64Array, RecordBatch, StringArray, TimestampMicrosecondArray};
use arrow_flight::sql::client::FlightSqlServiceClient;
use futures::TryStreamExt;
use qdp::{CliAction, NodeConfig, QdpRuntime, Role, RuntimeError};
use qdp_catalog::iceberg::spec::{
    NestedField, PrimitiveType, Schema as IceSchema, SortOrder, Type,
};
use qdp_catalog::{AccessClass, CatalogDbConfig, CatalogStore, TableOwner};
use qdp_core::LicenseClass;
use qdp_lake::{
    CommitOp, LakeCommitter, ParquetWriteOptions, SqlLakeCommitter, WriterRole, arrow_schema,
    write_data_file,
};
use reqwest::{Client, StatusCode};
use serde_json::Value;
use std::collections::BTreeMap;
use std::process::Command;
use std::sync::Arc;
use std::time::Duration;
use tempfile::TempDir;
use tokio_util::sync::CancellationToken;
use tonic::transport::Channel;

const T0: i64 = 1_704_067_200_000_000;

async fn flight_query_rows(grpc_uri: &str, sql: &str) -> usize {
    let ch = Channel::from_shared(grpc_uri.to_owned())
        .expect("uri")
        .connect()
        .await
        .expect("connect");
    let mut cli = FlightSqlServiceClient::new(ch);
    cli.handshake("alice", "pw").await.expect("handshake");
    let info = cli.execute(sql.to_owned(), None).await.expect("execute");
    let mut total = 0usize;
    for ep in info.endpoint {
        let ticket = ep.ticket.expect("ticket");
        let stream = cli.do_get(ticket).await.expect("do_get");
        let batches: Vec<RecordBatch> = stream.try_collect().await.expect("collect");
        total += batches.iter().map(RecordBatch::num_rows).sum::<usize>();
    }
    total
}

async fn seed_table(store: &CatalogStore, wh: &str, fqn: &str, acc: AccessClass) {
    use PrimitiveType::{Double, Long, String as Str, Timestamptz};
    let f = |id, n, t| Arc::new(NestedField::optional(id, n, Type::Primitive(t)));
    let sc = IceSchema::builder()
        .with_fields([
            f(1, "id", Long),
            f(2, "symbol", Str),
            f(3, "available_at", Timestamptz),
            f(4, "close", Double),
        ])
        .build()
        .expect("schema");
    let comm = SqlLakeCommitter::from_pool(store.pool().clone(), "qdp", wh);
    store
        .register_table_owner(&TableOwner {
            table_fqn: fqn.into(),
            table_owner: "qdp-worker".into(),
            access_class: acc,
            pit_time_col: "available_at".into(),
            license_class: LicenseClass::SyntheticPublic,
        })
        .await
        .expect("owner");
    comm.create_table_with_sort_order(
        WriterRole::Worker,
        fqn,
        sc.clone(),
        &[],
        SortOrder::unsorted_order(),
        BTreeMap::new(),
    )
    .await
    .expect("create");
    let ts =
        TimestampMicrosecondArray::from_iter_values([T0, T0 + 60_000_000]).with_timezone("+00:00");
    let batch = RecordBatch::try_new(
        arrow_schema(&sc).expect("arrow"),
        vec![
            Arc::new(Int64Array::from_iter_values([1, 2])),
            Arc::new(StringArray::from_iter_values(["BTC", "BTC"])),
            Arc::new(ts),
            Arc::new(Float64Array::from_iter_values([100.0, 101.0])),
        ],
    )
    .expect("batch");
    let (_, meta) = comm.load_table(fqn).await.expect("load");
    let df = write_data_file(&meta, &batch, &ParquetWriteOptions::default())
        .await
        .expect("df");
    comm.commit(
        WriterRole::Worker,
        fqn,
        CommitOp::FastAppend {
            branch: "main".into(),
            added_files: vec![df],
            properties_patch: BTreeMap::new(),
        },
    )
    .await
    .expect("commit");
}

async fn run_role_suite(catalog_url: &str, tmp: &TempDir) {
    let wh = format!("file://{}/wh", tmp.path().display());
    let spill = tmp.path().join("spill");
    let http = Client::new();
    let cred = (
        "alice".into(),
        "pw".into(),
        "alice".into(),
        "tok-alice".into(),
    );
    let (sk, mk) = (Some([0x11; 32]), Some([0x42; 32]));

    // 0. Reject missing provisioned keys for serve/query
    let bare = NodeConfig::for_roles(
        Role::parse_list("serve").expect("r"),
        catalog_url,
        &wh,
        &spill,
    );
    assert!(
        QdpRuntime::start(bare, Vec::new(), CancellationToken::new())
            .await
            .is_err()
    );

    // 1. Independent `serve` role
    let mut cfg1 = NodeConfig::for_roles(
        Role::parse_list("serve").expect("r"),
        catalog_url,
        &wh,
        &spill,
    );
    cfg1.http_bind = ([127, 0, 0, 1], 0).into();
    (cfg1.signing_key_bytes, cfg1.ticket_mac_key) = (sk, mk);
    cfg1.basic_credentials.push(cred.clone());
    let rt1 = QdpRuntime::start(cfg1, Vec::new(), CancellationToken::new())
        .await
        .expect("serve start");
    assert!(rt1.http_addr().is_some() && rt1.flight_addr().is_none());
    let base1 = rt1.http_base_url().expect("url");
    let hz1: Value = http
        .get(format!("{base1}/healthz"))
        .send()
        .await
        .expect("hz")
        .json()
        .await
        .expect("j");
    assert_eq!(hz1["roles"], serde_json::json!(["serve"]));
    assert_eq!(
        http.get(format!("{base1}/readyz"))
            .send()
            .await
            .expect("rz")
            .status(),
        StatusCode::OK
    );
    seed_table(&rt1.store, &wh, "silver.demo", AccessClass::Open).await;
    seed_table(&rt1.store, &wh, "silver.metered", AccessClass::Metered).await;
    rt1.shutdown().await;

    // 2. Independent `query` role (Flight SQL only, no HTTP)
    let mut cfg2 = NodeConfig::for_roles(
        Role::parse_list("query").expect("r"),
        catalog_url,
        &wh,
        &spill,
    );
    cfg2.flight_bind = ([127, 0, 0, 1], 0).into();
    (cfg2.signing_key_bytes, cfg2.ticket_mac_key) = (sk, mk);
    cfg2.basic_credentials.push(cred.clone());
    let rt2 = QdpRuntime::start(cfg2, Vec::new(), CancellationToken::new())
        .await
        .expect("query start");
    assert!(rt2.http_addr().is_none() && rt2.flight_addr().is_some());
    let rows = flight_query_rows(
        &rt2.flight_grpc_uri().expect("uri"),
        "SELECT id, close FROM qdp.silver.demo",
    )
    .await;
    assert_eq!(rows, 2);
    rt2.shutdown().await;

    // 3. Combined `serve,query,maintainer` role sharing dynamic ports & QueryEngine L1 cache
    let mut cfg3 = NodeConfig::for_roles(
        Role::parse_list("serve,query,maintainer").expect("r"),
        catalog_url,
        &wh,
        &spill,
    );
    cfg3.http_bind = ([127, 0, 0, 1], 0).into();
    cfg3.flight_bind = ([127, 0, 0, 1], 0).into();
    (cfg3.signing_key_bytes, cfg3.ticket_mac_key) = (sk, mk);
    cfg3.basic_credentials.push(cred);
    let rt3 = QdpRuntime::start(cfg3, Vec::new(), CancellationToken::new())
        .await
        .expect("combo start");
    let (h_addr, f_addr) = (rt3.http_addr().expect("h"), rt3.flight_addr().expect("f"));
    assert_ne!(h_addr.port(), f_addr.port());
    let base3 = rt3.http_base_url().expect("b");
    let ice_cfg = http
        .get(format!("{base3}/iceberg/v1/config"))
        .send()
        .await
        .expect("ic");
    assert_eq!(ice_cfg.status(), StatusCode::OK);
    let gated = http
        .get(format!(
            "{base3}/iceberg/v1/qdp/namespaces/silver/tables/metered"
        ))
        .send()
        .await
        .expect("gated");
    assert_eq!(gated.status(), StatusCode::FORBIDDEN);
    assert_eq!(
        gated
            .headers()
            .get("x-qdp-flight-sql-endpoint")
            .and_then(|v| v.to_str().ok()),
        Some(format!("grpc://{f_addr}").as_str())
    );
    let hz3: Value = http
        .get(format!("{base3}/healthz"))
        .send()
        .await
        .expect("hz")
        .json()
        .await
        .expect("j");
    assert_eq!(
        hz3["roles"],
        serde_json::json!(["maintainer", "query", "serve"])
    );
    assert_eq!(
        http.get(format!("{base3}/readyz"))
            .send()
            .await
            .expect("rz")
            .status(),
        StatusCode::OK
    );

    // Execute same query twice over Flight SQL to exercise shared QueryEngine L1 cache, then read /metrics
    let f_uri = rt3.flight_grpc_uri().expect("uri");
    assert_eq!(
        flight_query_rows(&f_uri, "SELECT id FROM qdp.silver.demo").await,
        2
    );
    assert_eq!(
        flight_query_rows(&f_uri, "SELECT id FROM qdp.silver.demo").await,
        2
    );
    let metrics = http
        .get(format!("{base3}/metrics"))
        .send()
        .await
        .expect("m")
        .text()
        .await
        .expect("t");
    for needle in [
        "qdp_role_active{role=\"serve\"} 1",
        "qdp_role_active{role=\"query\"} 1",
        "qdp_role_active{role=\"maintainer\"} 1",
        "qdp_query_l1_cache_hits_total ",
    ] {
        assert!(
            metrics.contains(needle),
            "missing `{needle}` in:\n{metrics}"
        );
    }
    let hits: u64 = metrics
        .lines()
        .find_map(|l| l.strip_prefix("qdp_query_l1_cache_hits_total "))
        .expect("l1 hits line")
        .trim()
        .parse()
        .expect("u64");
    assert!(hits >= 1, "expected shared L1 cache hit >= 1, got {hits}");
    rt3.shutdown().await;
}

#[tokio::test]
async fn qdp_roles_compose_independent_and_combined_runtimes_with_zero_apps_deps() {
    // 1. CLI boundary validation (missing, empty, unknown roles, `all`, real binary exit code)
    assert!(NodeConfig::from_args_and_env(["qdp"], |_| None).is_err());
    assert!(NodeConfig::from_args_and_env(["qdp", "--roles", ""], |_| None).is_err());
    assert!(NodeConfig::from_args_and_env(["qdp", "--roles", "serve,bogus"], |_| None).is_err());
    let all = match NodeConfig::from_args_and_env(["qdp", "--roles", "all"], |k| match k {
        "QDP_SIGNING_KEY_HEX" => Some("11".repeat(32)),
        "QDP_TICKET_MAC_KEY_HEX" => Some("42".repeat(32)),
        "QDP_BASIC_CREDENTIALS" => Some("alice:pw:alice:tok".into()),
        _ => None,
    })
    .expect("all")
    {
        CliAction::Run(c) => *c,
        CliAction::PrintAndExit(_) => panic!("expected Run"),
    };
    assert_eq!(all.roles.len(), Role::ALL.len());
    assert_eq!(all.signing_key_bytes, Some([0x11; 32]));
    assert_eq!(all.ticket_mac_key, Some([0x42; 32]));
    assert_eq!(all.basic_credentials.len(), 1);
    let bad_bin = Command::new(env!("CARGO_BIN_EXE_qdp"))
        .args(["--roles", "unknown_role"])
        .output()
        .expect("spawn qdp bin");
    assert!(!bad_bin.status.success());

    // 2. Zero `apps/*` dependency invariant on `qdp --no-default-features`
    let tree = Command::new("cargo")
        .args(["tree", "-p", "qdp", "--no-default-features"])
        .output()
        .expect("cargo tree");
    assert!(
        tree.status.success(),
        "cargo tree failed: {}",
        String::from_utf8_lossy(&tree.stderr)
    );
    let out = String::from_utf8_lossy(&tree.stdout);
    assert!(
        !out.contains("/apps/") && !out.contains("qdp-control") && !out.contains("qdp-exec"),
        "forbidden apps/* dep:\n{out}"
    );

    // 3. SQLite backend leg
    let sq_tmp = TempDir::new().expect("sq tmp");
    let sq_url = format!(
        "sqlite://{}?mode=rwc",
        sq_tmp.path().join("qdp.db").display()
    );
    run_role_suite(&sq_url, &sq_tmp).await;

    // 4. PG16 backend leg (when QDP_TEST_PG_URL is set)
    let Ok(pg_url) = std::env::var("QDP_TEST_PG_URL") else {
        eprintln!("QDP_TEST_PG_URL unset: PG16 leg of multi_role_runtime skipped");
        return;
    };
    let db = "qdp_bin_it_multi_role";
    let (base, _) = pg_url.rsplit_once('/').expect("pg db");
    let admin = CatalogStore::connect(&pg_url).await.expect("pg admin");
    let drop_sql = format!("DROP DATABASE IF EXISTS {db} WITH (FORCE)");
    admin.execute_sql(&drop_sql).await.expect("drop stale");
    admin
        .execute_sql(&format!("CREATE DATABASE {db}"))
        .await
        .expect("create db");
    let pg_tmp = TempDir::new().expect("pg tmp");
    let pg_db_url = format!("{base}/{db}");
    let _probe = CatalogDbConfig::new(&pg_db_url)
        .max_connections(4)
        .acquire_timeout(Duration::from_secs(10));
    run_role_suite(&pg_db_url, &pg_tmp).await;
    admin.execute_sql(&drop_sql).await.expect("drop db");
    admin.close().await;
}

#[tokio::test]
async fn supervised_runtime_propagates_role_panic_degrades_health_and_drains_cleanly() {
    use std::sync::atomic::{AtomicBool, Ordering};
    let tmp = TempDir::new().expect("tmp");
    let url = format!("sqlite://{}?mode=rwc", tmp.path().join("sup.db").display());
    let wh = format!("file://{}/wh", tmp.path().display());
    let spill = tmp.path().join("spill");
    let http = Client::new();

    // 1. Role panic triggers health degradation, global cancellation, sibling drain, and Err
    let mut cfg = NodeConfig::for_roles(
        Role::parse_list("serve,query,etl,maintainer").expect("roles"),
        &url,
        &wh,
        &spill,
    );
    cfg.http_bind = ([127, 0, 0, 1], 0).into();
    cfg.flight_bind = ([127, 0, 0, 1], 0).into();
    cfg.signing_key_bytes = Some([0x11; 32]);
    cfg.ticket_mac_key = Some([0x42; 32]);
    let mut rt = QdpRuntime::start(cfg.clone(), Vec::new(), CancellationToken::new())
        .await
        .expect("start");
    let base = rt.http_base_url().expect("url");
    let rz: Value = http
        .get(format!("{base}/readyz"))
        .send()
        .await
        .expect("rz")
        .json()
        .await
        .expect("j");
    assert_eq!(rz["status"], "ready");
    assert_eq!(
        rz["roles"]["etl"]["note"],
        "standby: awaiting batch job scheduler"
    );

    // Live /readyz degrades immediately to 503 when a role is marked unhealthy
    rt.health.set_role("maintainer", true, false);
    assert_eq!(
        http.get(format!("{base}/readyz"))
            .send()
            .await
            .expect("rz503")
            .status(),
        StatusCode::SERVICE_UNAVAILABLE
    );
    rt.health.set_role("maintainer", true, true);

    let health = rt.health.clone();
    let cancel = rt.cancel_token();
    let drained = Arc::new(AtomicBool::new(false));
    let (drained_c, cancel_c) = (drained.clone(), cancel.clone());
    rt.spawn_supervised_task("ingest", async move {
        cancel_c.cancelled().await;
        drained_c.store(true, Ordering::SeqCst);
        Ok(())
    });
    rt.spawn_supervised_task("maintainer", async move {
        tokio::time::sleep(Duration::from_millis(40)).await;
        panic!("injected maintainer crash");
    });

    let err = rt
        .run_until_shutdown(std::future::pending())
        .await
        .expect_err("must return RoleFailed on task panic");
    assert!(
        matches!(err, RuntimeError::RoleFailed { ref role, .. } if role == "maintainer"),
        "unexpected error: {err}"
    );
    assert!(cancel.is_cancelled(), "global cancel must be triggered");
    assert!(drained.load(Ordering::SeqCst), "sibling task must drain");
    assert!(!health.snapshot()["maintainer"].healthy);

    // 2. Clean external shutdown signal returns Ok(())
    let rt2 = QdpRuntime::start(cfg, Vec::new(), CancellationToken::new())
        .await
        .expect("start2");
    rt2.run_until_shutdown(async { tokio::time::sleep(Duration::from_millis(20)).await })
        .await
        .expect("clean shutdown");
}
