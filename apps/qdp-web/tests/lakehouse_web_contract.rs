//! [M1-4] Unified Lakehouse Operations & Pipelines web shell contract tests (SQLite + PG16).

use arrow::array::{Float64Array, Int64Array, RecordBatch, StringArray, TimestampMicrosecondArray};
use arrow::datatypes::{DataType as DT, Field, Schema as ArrowSchema, TimeUnit};
use chrono::{NaiveDate, Utc};
use ed25519_dalek::SigningKey;
use qdp_access::{AccessGateway, GatewayConfig};
use qdp_api::{PlatformApiBuilder, PlatformApiConfig, RuntimeHealth, spawn_platform_server};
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
use qdp_quality::{
    AuditAssertion, BranchWapCoordinator, HealthMonitor, HealthPolicy, QualityMetrics, WapConfig,
    WapOutcome,
};
use qdp_query::{QueryEngine, QueryEngineConfig};
use qdp_scheduler::{
    AssetDag, DagNodeSpec, DependencyRule, MarketCalendar, PartitionOutcome, SchedulerStore,
};
use qdp_web::{
    WebOpsConfig, WebOpsExtension, attach_web_shell, embedded_asset_paths, read_embedded_utf8,
};
use reqwest::{Client, StatusCode};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;
use std::path::Path;
use std::process::Command;
use std::sync::Arc;
use std::time::Duration;
use tempfile::TempDir;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

const WS: Uuid = Uuid::from_u128(0x0195_b1c2_d3e4_7f01_9a0b_1c2d_3e4f_6099);
const T0: i64 = 1_764_700_000_000_000;
const TOKEN: &str = "qdp-web-test-bearer";
const PROTECTED_TABLE: &str = "gold.secret_holdout_panel";
const LONG_TABLE: &str = "gold.us_equities_intraday_consolidated_microstructure_features_v2";

async fn on_every_backend(test: &str, check: impl AsyncFn(&CatalogStore)) {
    let dir = TempDir::new().expect("tmp");
    let url = format!("sqlite://{}?mode=rwc", dir.path().join("web.db").display());
    let sq = CatalogStore::connect(&url).await.expect("sqlite");
    sq.run_migrations().await.expect("sqlite mig");
    check(&sq).await;
    sq.close().await;
    let Ok(pg_url) = std::env::var("QDP_TEST_PG_URL") else {
        eprintln!("QDP_TEST_PG_URL unset: PG16 leg of `{test}` skipped");
        return;
    };
    let db = format!("qdp_web_it_{test}");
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

async fn seed_table_commits(
    store: &CatalogStore,
    c: &SqlLakeCommitter,
    fqn: &str,
    owner: &str,
    acc: AccessClass,
    batches: usize,
) {
    store
        .register_table_owner(&TableOwner {
            table_fqn: fqn.into(),
            table_owner: owner.into(),
            access_class: acc,
            pit_time_col: "available_at".into(),
            license_class: LicenseClass::SyntheticPublic,
        })
        .await
        .expect("owner");
    let role = match owner {
        "qdp-etl" => WriterRole::Etl,
        _ => WriterRole::Worker,
    };
    c.create_table_with_sort_order(
        role,
        fqn,
        bar_schema(),
        &[],
        SortOrder::unsorted_order(),
        BTreeMap::new(),
    )
    .await
    .expect("create");
    for i in 0..batches {
        let (_, meta) = c.load_table(fqn).await.expect("load");
        let df = write_data_file(
            &meta,
            &bar_batch(&[(i as i64 + 1, "AAPL", T0 + i as i64 * 60_000_000, 192.5)]),
            &ParquetWriteOptions::default(),
        )
        .await
        .expect("df");
        let op = CommitOp::FastAppend {
            branch: "main".into(),
            added_files: vec![df],
            properties_patch: BTreeMap::new(),
        };
        c.commit(role, fqn, op).await.expect("commit");
    }
}

async fn put_wal(store: &CatalogStore, dir: &Path, tbl: &str, key: &str, m: i64) {
    let ts = Arc::new(
        TimestampMicrosecondArray::from_iter_values([T0 + m * 60_000_000]).with_timezone("UTC"),
    );
    let batch = RecordBatch::try_new(
        stream_arrow_schema(),
        vec![
            Arc::new(StringArray::from_iter_values(["BTCUSDT"])),
            ts.clone(),
            ts,
            Arc::new(Int64Array::from_iter_values([0])),
            Arc::new(Float64Array::from_iter_values([96_400.0 + m as f64])),
        ],
    )
    .expect("wal batch");
    let enc = encode_wal_segment(&[batch], &stream_spec()).expect("enc wal");
    let file = dir.join(format!("{key}.arrow"));
    std::fs::write(&file, &enc.bytes).expect("write wal");
    store
        .register_wal_segment(&WalSegment {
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
        })
        .await
        .expect("reg wal");
}

async fn seed_lakehouse_and_scheduler(
    store: &CatalogStore,
    dir: &Path,
    large_dag: bool,
) -> (ObjectStoreResolver, AccessGateway, RuntimeHealth) {
    let wh = format!("file://{}/wh", dir.display());
    let comm = SqlLakeCommitter::from_pool(store.pool().clone(), "qdp", &wh);

    // 1. Stream table (1 compacted snapshot + 2 active uncompacted WAL segments)
    store
        .register_table_owner(&TableOwner {
            table_fqn: "silver.crypto_bars_1m".into(),
            table_owner: "qdp-ingest".into(),
            access_class: AccessClass::Open,
            pit_time_col: "available_at_us".into(),
            license_class: LicenseClass::SyntheticPublic,
        })
        .await
        .expect("stream owner");
    create_stream_table(
        &comm,
        WriterRole::Ingest,
        "silver.crypto_bars_1m",
        &stream_arrow_schema(),
        &stream_spec(),
    )
    .await
    .expect("create stream");
    let wal_dir = dir.join("wal");
    std::fs::create_dir_all(&wal_dir).expect("wal dir");
    put_wal(store, &wal_dir, "silver.crypto_bars_1m", "w0", 0).await;
    let res = ObjectStoreResolver::new();
    StreamWalCompactor::new(comm.clone(), WriterRole::Ingest)
        .compact_once("silver.crypto_bars_1m", T0 + 86_400_000_000)
        .await
        .expect("compact w0");
    put_wal(store, &wal_dir, "silver.crypto_bars_1m", "w1", 1).await;
    put_wal(store, &wal_dir, "silver.crypto_bars_1m", "w2", 2).await;

    // 2. Open, metered (with small-file lag & long FQN), and protected tables
    seed_table_commits(
        store,
        &comm,
        "reference.nyse_trading_calendar",
        "qdp-worker",
        AccessClass::Open,
        1,
    )
    .await;
    seed_table_commits(store, &comm, LONG_TABLE, "qdp-etl", AccessClass::Metered, 4).await;
    seed_table_commits(
        store,
        &comm,
        PROTECTED_TABLE,
        "qdp-worker",
        AccessClass::Protected,
        1,
    )
    .await;

    // Simulate realistic CAS contention on LONG_TABLE
    store
        .execute_sql(&format!(
            "UPDATE table_commit_events SET cas_attempts = 3 WHERE table_fqn IN ('{LONG_TABLE}', 'qdp.{LONG_TABLE}') \
             AND event_id = (SELECT MAX(event_id) FROM table_commit_events WHERE table_fqn IN ('{LONG_TABLE}', 'qdp.{LONG_TABLE}'))"
        ))
        .await
        .expect("bump cas");

    // 3. Lineage: visible chain + edge to protected table (must stay hidden when unauthenticated)
    let long_fqn = format!("qdp.{LONG_TABLE}");
    let prot_fqn = format!("qdp.{PROTECTED_TABLE}");
    for (s, d) in [
        ("qdp.silver.crypto_bars_1m", long_fqn.as_str()),
        ("qdp.reference.nyse_trading_calendar", long_fqn.as_str()),
        (long_fqn.as_str(), prot_fqn.as_str()),
    ] {
        store
            .record_lineage_edge(&LineageEdge {
                workspace_id: WS,
                src: LineageNode::new("table", s),
                dst: LineageNode::new("table", d),
                relation: "derived_from".into(),
                run_id: Some("run-web-1".into()),
                metadata_json: json!({}),
            })
            .await
            .expect("lineage");
    }

    // 4. Stream watermarks: Healthy + CatchingUp/Backfilling + DataDegraded
    let wms = WatermarkStore::new(store.clone());
    let now = TimestampUs::from_datetime_utc(Utc::now());
    for (src, venue, sym, iv, st, lag_us, gaps, recon, err) in [
        (
            "binance-ws",
            "binance",
            "BTCUSDT",
            IntervalCode::M1,
            StreamHealthState::Healthy,
            45_000_000,
            0,
            0,
            None,
        ),
        (
            "coinbase-ws",
            "coinbase",
            "SOLUSDT",
            IntervalCode::M1,
            StreamHealthState::CatchingUp,
            240_000_000,
            1,
            2,
            Some("REST 历史补数进行中"),
        ),
        (
            "binance-ws",
            "binance",
            "ETHUSDT",
            IntervalCode::M1,
            StreamHealthState::DataDegraded,
            920_000_000,
            3,
            5,
            Some("WS 校验偏差超阈值，等待权威 REST 重放"),
        ),
    ] {
        let key = StreamKey::new(src, venue, sym, iv);
        wms.update_health_state(&key, st, now, gaps, recon, err)
            .await
            .expect("upsert wm");
        qdp_catalog::with_backend!(store, |p, c| {
            sqlx::query(
                "UPDATE stream_watermarks SET sealed_upto = $1 WHERE venue = $2 AND symbol = $3",
            )
            .bind(c::ts(TimestampUs(now.0 - lag_us)).expect("ts"))
            .bind(venue)
            .bind(sym)
            .execute(p)
            .await
            .expect("set sealed_upto");
        });
    }

    // 5. Scheduler DAG, partitions (RUNNING, RETRY_WAIT, SUCCEEDED, DEAD_LETTER, PENDING), maintenance leases
    let sched = SchedulerStore::from_pool(store.pool().clone());
    sched.init_schema().await.expect("sched schema");
    let mut n1 = DagNodeSpec::new("raw_equity_bars", MarketCalendar::nyse_daily());
    n1.table_fqn = Some("qdp.silver.crypto_bars_1m".into());
    let mut n2 = DagNodeSpec::new("microstructure_features", MarketCalendar::nyse_daily())
        .depends_on("raw_equity_bars", DependencyRule::Aligned);
    n2.table_fqn = Some(long_fqn);
    let mut n3 = DagNodeSpec::new("holdout_quality_audit", MarketCalendar::nyse_daily())
        .depends_on("microstructure_features", DependencyRule::Aligned);
    n3.table_fqn = Some(prot_fqn);

    let dag = AssetDag::new("nyse_daily_lakehouse", vec![n1, n2, n3]).expect("dag");
    sched.register_dag(&dag, now).await.expect("reg dag");
    let (start_d, end_d) = if large_dag {
        // ~840 trading days * 3 nodes = ~2,520 partitions for realistic dense visual check
        (
            NaiveDate::from_ymd_opt(2022, 1, 3).expect("d"),
            NaiveDate::from_ymd_opt(2025, 5, 16).expect("d"),
        )
    } else {
        (
            NaiveDate::from_ymd_opt(2025, 1, 2).expect("d"),
            NaiveDate::from_ymd_opt(2025, 1, 15).expect("d"),
        )
    };
    let plan = dag
        .plan_run("backfill-2025q4", start_d, end_d)
        .expect("plan");
    sched.register_run(&plan, now).await.expect("reg run");

    let claimed = sched
        .claim_partitions(
            "nyse_daily_lakehouse",
            "backfill-2025q4",
            "worker-us-east-01",
            Duration::from_secs(300),
            6,
            now,
        )
        .await
        .expect("claim");
    // 1 DEAD_LETTER on earliest partition claimed[0] so reclaim always targets it deterministically
    if let Some(mut lease) = claimed.first().cloned() {
        for _ in 0..3 {
            let st = sched
                .mark_failed(
                    &lease,
                    "schema drift: unexpected null in price_close",
                    Some(now),
                    now,
                )
                .await
                .expect("fail");
            if st == qdp_scheduler::PartitionStatus::DeadLetter {
                break;
            }
            let again = sched
                .claim_partitions(
                    "nyse_daily_lakehouse",
                    "backfill-2025q4",
                    "worker-us-east-02",
                    Duration::from_secs(300),
                    1,
                    now,
                )
                .await
                .expect("reclaim");
            lease = again.into_iter().next().expect("reclaimed dead-letter");
        }
    }
    // 2 SUCCEEDED -> unlocks downstream aligned partitions
    for lease in claimed.iter().skip(1).take(2) {
        sched
            .mark_succeeded(
                lease,
                &PartitionOutcome {
                    checkpoint: Some(json!({"rows": 14820, "stage": "committed"})),
                    output_snapshot_id: Some(90123),
                    rows_written: Some(14820),
                },
                now,
            )
            .await
            .expect("ok");
    }
    // 1 RETRY_WAIT
    if let Some(lease) = claimed.get(3) {
        sched
            .mark_failed(
                lease,
                "object_store 503 transient write timeout",
                Some(TimestampUs(now.0 + 60_000_000)),
                now,
            )
            .await
            .expect("retry");
    }
    // Remaining claimed[4..6] stay RUNNING with live checkpoint
    if let Some(lease) = claimed.get(4) {
        sched
            .save_checkpoint(lease, &json!({"batch": 12, "pct": 68, "symbols": 410}), now)
            .await
            .expect("cp");
    }

    // Active maintenance lease on visible table + protected table + unowned table (only visible may appear unauth; unowned always fail-closed!)
    sched
        .try_acquire_maintenance_lease(
            &format!("qdp.{LONG_TABLE}"),
            "maintainer-01",
            Duration::from_secs(240),
            now,
        )
        .await
        .expect("maint vis");
    sched
        .try_acquire_maintenance_lease(
            &format!("qdp.{PROTECTED_TABLE}"),
            "maintainer-02",
            Duration::from_secs(240),
            now,
        )
        .await
        .expect("maint prot");
    sched
        .try_acquire_maintenance_lease(
            "qdp.unowned.rogue_lease_tbl",
            "maintainer-03",
            Duration::from_secs(240),
            now,
        )
        .await
        .expect("maint unowned");

    let eng = QueryEngine::try_new(QueryEngineConfig::with_spill_dir(dir), res.clone())
        .expect("query engine");
    let cfg = GatewayConfig::new("qdp", SigningKey::from_bytes(&[7u8; 32]), [9u8; 32])
        .with_basic_credential("ops", "pw", "ops", TOKEN);
    let gw = AccessGateway::new(store.clone(), eng, cfg);
    let health = RuntimeHealth::default();
    health.set_role("serve", true, true);
    health.set_role("ingest", true, true);
    health.set_role("scheduler", true, true);
    health.set_role("maintainer", true, true);
    (res, gw, health)
}

/// 质量门报告（WAP 审计结论）+ 经无主表的旁路血缘：用于验证服务端零泄露裁剪。
async fn seed_quality(store: &CatalogStore) {
    let long_fqn = format!("qdp.{LONG_TABLE}");
    let gate = |table: &str, verdict: &str, failed: &[&str]| {
        let results: Vec<Value> = failed
            .iter()
            .map(|r| json!({"rule_name": r, "status": "failed", "severity": "blocking"}))
            .chain([json!({"rule_name": "row_count_positive", "status": "passed"})])
            .collect();
        LineageEdge {
            workspace_id: WS,
            src: LineageNode::new("snapshot", &format!("qdp.{table}@audit/run-{verdict}")),
            dst: LineageNode::new("table", &format!("qdp.{table}")),
            relation: qdp_quality::QUALITY_GATE_RELATION.into(),
            run_id: Some(format!("run-{verdict}")),
            metadata_json: json!({
                "verdict": verdict, "table_fqn": format!("qdp.{table}"),
                "run_id": format!("run-{verdict}"), "branch": format!("audit/run-{verdict}"),
                "snapshot_id": 7, "fast_forward_us": 840, "results": results,
            }),
        }
    };
    let edges = [
        gate(LONG_TABLE, "published", &[]),
        gate(
            PROTECTED_TABLE,
            "rejected",
            &["pk_not_null", "ohlc_consistency"],
        ),
        LineageEdge {
            workspace_id: WS,
            src: LineageNode::new("table", long_fqn.as_str()),
            dst: LineageNode::new("table", "qdp.unowned.shadow_tbl"),
            relation: "derived_from".into(),
            run_id: None,
            metadata_json: json!({}),
        },
        LineageEdge {
            workspace_id: WS,
            src: LineageNode::new("table", "qdp.unowned.shadow_tbl"),
            dst: LineageNode::new("table", "qdp.reference.nyse_trading_calendar"),
            relation: "derived_from".into(),
            run_id: None,
            metadata_json: json!({}),
        },
    ];
    for e in &edges {
        store.record_lineage_edge(e).await.expect("quality lineage");
    }
}

#[tokio::test]
async fn interactive_lineage_and_quality_endpoints_hide_protected_tables() {
    on_every_backend("web_lineage_quality", async |store| {
        let tmp = TempDir::new().expect("tmp");
        let (res, gw, health) = seed_lakehouse_and_scheduler(store, tmp.path(), false).await;
        seed_quality(store).await;
        // 后台真实触发受保护表的 WAP 拒绝（一条断言失败、一条断言出错）与健康告警，写进程级计数。
        let wh = format!("file://{}/wh", tmp.path().display());
        let lake = SqlLakeCommitter::from_pool(store.pool().clone(), "qdp", &wh);
        let cfg = WapConfig {
            workspace_id: WS,
            catalog_name: "qdp".into(),
            role: WriterRole::Worker,
            table_fqn: PROTECTED_TABLE.into(),
        };
        let wap = BranchWapCoordinator::new(lake.clone(), gw.query_engine().clone(), cfg);
        let run = wap.begin("prot-reject").await.expect("begin");
        let checks = [
            AuditAssertion::custom("audit_seeded_violation", "SELECT 1"),
            AuditAssertion::custom("audit_broken_sql", "SELECT * FROM no_such_table"),
        ];
        let out = wap.publish(run, &checks).await.expect("publish");
        assert!(matches!(out, WapOutcome::Rejected(_)), "{out:?}");
        let sla = Duration::from_micros(1);
        let prot_alerts = HealthMonitor::new(store.clone(), None)
            .evaluate(
                &HealthPolicy::new(PROTECTED_TABLE, sla),
                Utc::now().timestamp_micros(),
                None,
            )
            .await
            .expect("evaluate");
        assert!(!prot_alerts.is_empty(), "protected freshness alert");
        // 匿名可见的长表再追加 10 行：行数激增 + 取值跨度漂移，告警携带真实 63 位 snapshot_id。
        let (_, meta) = lake.load_table(LONG_TABLE).await.expect("load");
        let rows: Vec<_> = (10..20)
            .map(|i| (i, "MSFT", T0 + i * 60_000_000, 400.0 + i as f64))
            .collect();
        let df = write_data_file(&meta, &bar_batch(&rows), &ParquetWriteOptions::default())
            .await
            .expect("df");
        let op = CommitOp::FastAppend {
            branch: "main".into(),
            added_files: vec![df],
            properties_patch: BTreeMap::new(),
        };
        let committed = lake.commit(WriterRole::Etl, LONG_TABLE, op).await;
        let drift_snap = committed.expect("commit").snapshot_id.expect("snapshot");
        let before = QualityMetrics::global().snapshot();
        let mut api_cfg = PlatformApiConfig::new(
            "qdp",
            format!("file://{}/wh", tmp.path().display()),
            "http://127.0.0.1:50051",
        );
        api_cfg.default_workspace_id = WS;
        let ext = Arc::new(WebOpsExtension::new(
            store.clone(),
            res.clone(),
            gw.clone(),
            WebOpsConfig::new("qdp"),
        ));
        let api = PlatformApiBuilder::new(store.clone(), res, gw, api_cfg)
            .with_health(health)
            .with_extension(ext)
            .build()
            .expect("build api");
        let srv = spawn_platform_server(
            attach_web_shell(api),
            SocketAddr::from(([127, 0, 0, 1], 0)),
            CancellationToken::new(),
        )
        .await
        .expect("spawn");
        let base = srv.base_url();
        let cli = Client::new();
        let long_fqn = format!("qdp.{LONG_TABLE}");
        let prot_fqn = format!("qdp.{PROTECTED_TABLE}");
        let get = async |path: &str, auth: bool| {
            let mut rq = cli.get(format!("{base}/ext/web-ops{path}"));
            if auth {
                rq = rq.bearer_auth(TOKEN);
            }
            let r = rq.send().await.expect("send");
            let code = r.status();
            (code, r.text().await.expect("body"))
        };
        let ids = |v: &Value, key: &str| -> BTreeSet<String> {
            v[key]
                .as_array()
                .expect("array")
                .iter()
                .map(|n| n["id"].as_str().expect("id").to_owned())
                .collect()
        };
        let edge_set = |v: &Value| -> BTreeSet<(String, String)> {
            v["edges"]
                .as_array()
                .expect("edges")
                .iter()
                .map(|e| {
                    (
                        e["src"].as_str().expect("s").into(),
                        e["dst"].as_str().expect("d").into(),
                    )
                })
                .collect()
        };

        // 1. 匿名：只剩 3 张 Open/Metered 表；经受保护表/无主表的边与计数全部剔除
        let (code, body) = get("/lineage/graph", false).await;
        assert_eq!(code, StatusCode::OK, "{body}");
        for leak in [
            "secret_holdout_panel",
            "unowned",
            "shadow_tbl",
            "rogue",
            "pk_not_null",
        ] {
            assert!(
                !body.contains(leak),
                "anonymous lineage leaked {leak}: {body}"
            );
        }
        let g: Value = serde_json::from_str(&body).expect("graph json");
        let expect_nodes: BTreeSet<String> = [
            "qdp.silver.crypto_bars_1m",
            "qdp.reference.nyse_trading_calendar",
            long_fqn.as_str(),
        ]
        .into_iter()
        .map(str::to_owned)
        .collect();
        assert_eq!(ids(&g, "nodes"), expect_nodes);
        assert_eq!(g["node_count"], 3);
        let expect_edges: BTreeSet<(String, String)> = [
            ("qdp.silver.crypto_bars_1m".to_owned(), long_fqn.clone()),
            (
                "qdp.reference.nyse_trading_calendar".to_owned(),
                long_fqn.clone(),
            ),
        ]
        .into();
        assert_eq!(
            edge_set(&g),
            expect_edges,
            "edge via unowned/protected must vanish"
        );
        assert_eq!(g["edge_count"], 2);
        let long = g["nodes"]
            .as_array()
            .expect("nodes")
            .iter()
            .find(|n| n["id"] == long_fqn.as_str())
            .expect("long node");
        assert_eq!(long["quality_gate"]["verdict"], "published");
        assert_eq!(long["quality_gate"]["fast_forward_us"], 840);
        assert_eq!(long["access_class"], "metered");
        assert_ne!(long["status"], "blocked");
        // 64 位 snapshot_id 以十进制字符串无损下发（与 /lakehouse 契约一致）。
        let snap_ids: Vec<&Value> = long["alerts"]
            .as_array()
            .expect("alerts")
            .iter()
            .filter_map(|a| a.get("snapshot_id"))
            .collect();
        assert!(snap_ids.len() >= 2, "volume + drift alerts: {long}");
        for id in snap_ids {
            assert_eq!(id.as_str(), Some(drift_snap.to_string().as_str()));
        }

        let (code, body) = get("/quality/health", false).await;
        assert_eq!(code, StatusCode::OK, "{body}");
        assert!(!body.contains("secret_holdout_panel") && !body.contains("unowned"));
        let h: Value = serde_json::from_str(&body).expect("health json");
        assert_eq!(h["table_count"], 3);
        assert_eq!(h["sla_hours"], 26);
        assert_eq!(ids(&h, "tables"), expect_nodes);
        // 计数只按可见表汇总：受保护表的拒绝与告警不经进程级计数旁路泄露。
        let m = &h["metrics"];
        let kind_count = |kind: &str| {
            let tables = h["tables"].as_array().expect("tables").iter();
            let alerts = tables.flat_map(|t| t["alerts"].as_array().expect("alerts"));
            alerts.filter(|a| a["kind"] == kind).count()
        };
        assert_eq!(m["qdp_quality_wap_published_total"], 1, "{m}");
        assert_eq!(m["qdp_quality_wap_rejected_total"], 0, "{m}");
        assert_eq!(m["qdp_quality_last_fast_forward_us"], 840, "{m}");
        for (key, kind) in [
            ("qdp_quality_freshness_breach_total", "FreshnessBreach"),
            ("qdp_quality_volume_anomaly_total", "VolumeAnomaly"),
            ("qdp_quality_drift_alert_total", "DistributionDrift"),
        ] {
            assert_eq!(m[key], kind_count(kind), "{key}: {m}");
        }
        assert!(kind_count("VolumeAnomaly") >= 1 && kind_count("DistributionDrift") >= 1);
        for bad in ["?sla_hours=0", "?sla_hours=721", "?sla_hours=abc"] {
            let (code, _) = get(&format!("/quality/health{bad}"), false).await;
            assert_eq!(code, StatusCode::BAD_REQUEST, "{bad}");
            let (code, _) = get(&format!("/lineage/graph{bad}"), false).await;
            assert_eq!(code, StatusCode::BAD_REQUEST, "{bad}");
        }

        // 2. 持凭据：受保护表出现并被质量门阻断；无主表仍零泄露
        let (code, body) = get("/lineage/graph?sla_hours=48", true).await;
        assert_eq!(code, StatusCode::OK, "{body}");
        assert!(
            !body.contains("unowned") && !body.contains("shadow_tbl") && !body.contains("rogue")
        );
        let g: Value = serde_json::from_str(&body).expect("auth graph");
        assert_eq!(g["node_count"], 4);
        assert!(edge_set(&g).contains(&(long_fqn.clone(), prot_fqn.clone())));
        assert_eq!(g["edge_count"], 3);
        let prot = g["nodes"]
            .as_array()
            .expect("nodes")
            .iter()
            .find(|n| n["id"] == prot_fqn.as_str())
            .expect("protected visible with auth");
        assert_eq!(prot["status"], "blocked");
        assert_eq!(prot["access_class"], "protected");
        assert_eq!(prot["quality_gate"]["verdict"], "rejected");
        // 断言出错（status = "error"）与断言失败同样计入阻断。
        assert_eq!(
            prot["quality_gate"]["failed_rules"],
            json!(["audit_seeded_violation", "audit_broken_sql"])
        );
        let (_, body) = get("/quality/health", true).await;
        let h: Value = serde_json::from_str(&body).expect("auth health");
        assert_eq!(h["metrics"]["qdp_quality_wap_rejected_total"], 2, "{body}");
        // 只读 GET 反复刷新不累加进程级 OTel 计数。
        for _ in 0..3 {
            for path in ["/quality/health", "/lineage/graph"] {
                for auth in [false, true] {
                    assert_eq!(get(path, auth).await.0, StatusCode::OK);
                }
            }
        }
        assert_eq!(QualityMetrics::global().snapshot(), before);

        // 3. 坏凭据 fail-closed，不降级为匿名视图
        let r = cli
            .get(format!("{base}/ext/web-ops/lineage/graph"))
            .bearer_auth("not-a-real-bearer")
            .send()
            .await
            .expect("bad auth");
        assert_eq!(r.status(), StatusCode::UNAUTHORIZED);

        // 4. 单表元数据不可读只降级该表，整页仍 200
        store
            .execute_sql(
                "UPDATE iceberg_tables SET metadata_location = 'file:///nonexistent/qdp/m.json' \
                 WHERE table_name = 'nyse_trading_calendar'",
            )
            .await
            .expect("break metadata");
        let (code, body) = get("/lineage/graph", false).await;
        assert_eq!(code, StatusCode::OK, "{body}");
        let g: Value = serde_json::from_str(&body).expect("graph");
        let mut nodes = g["nodes"].as_array().expect("nodes").iter();
        let cal = nodes.find(|n| n["id"] == "qdp.reference.nyse_trading_calendar");
        let cal = cal.expect("calendar node");
        assert_eq!(cal["inspection_error"], "metadata_unavailable");
        assert_eq!(cal["status"], "degraded");
        assert_eq!(g["node_count"], 3);

        srv.shutdown().await;
    })
    .await;
}

#[tokio::test]
async fn web_shell_and_ops_endpoints_serve_live_lakehouse_and_pipeline_telemetry() {
    on_every_backend("web_ops_contract", async |store| {
        let tmp = TempDir::new().expect("tmp");
        let (res, gw, health) = seed_lakehouse_and_scheduler(store, tmp.path(), false).await;
        let mut api_cfg = PlatformApiConfig::new(
            "qdp",
            format!("file://{}/wh", tmp.path().display()),
            "http://127.0.0.1:50051",
        );
        api_cfg.default_workspace_id = WS;
        let ext = Arc::new(WebOpsExtension::new(
            store.clone(),
            res.clone(),
            gw.clone(),
            WebOpsConfig::new("qdp"),
        ));
        let api = PlatformApiBuilder::new(store.clone(), res, gw, api_cfg)
            .with_health(health)
            .with_extension(ext)
            .build()
            .expect("build api");
        let app = attach_web_shell(api);
        let cancel = CancellationToken::new();
        let srv = spawn_platform_server(app, SocketAddr::from(([127, 0, 0, 1], 0)), cancel)
            .await
            .expect("spawn");
        let base = srv.base_url();
        let cli = Client::new();

        // 1. Embedded static shell HTML / CSS / JS with CSP & nosniff
        for (path, expected_ct) in [
            ("/", "text/html"),
            ("/assets/styles.css", "text/css"),
            ("/assets/app.js", "text/javascript"),
            ("/assets/views/lakehouse.js", "text/javascript"),
            ("/assets/views/pipelines.js", "text/javascript"),
            ("/assets/views/lineage.js", "text/javascript"),
        ] {
            let r = cli.get(format!("{base}{path}")).send().await.expect("asset");
            assert_eq!(r.status(), StatusCode::OK, "asset {path}");
            let ct = r.headers()["content-type"].to_str().expect("ct");
            assert!(ct.contains(expected_ct), "{path} ct={ct}");
            assert!(r.headers().contains_key("content-security-policy"));
            assert_eq!(r.headers()["x-content-type-options"], "nosniff");
        }
        let bad_asset = cli
            .get(format!("{base}/assets/..%2fCargo.toml"))
            .send()
            .await
            .expect("traversal");
        assert!(
            bad_asset.status() == StatusCode::BAD_REQUEST
                || bad_asset.status() == StatusCode::NOT_FOUND
        );

        // 2. /readyz includes healthy qdp-web-ops extension
        let rdy: Value = cli
            .get(format!("{base}/readyz"))
            .send()
            .await
            .expect("readyz")
            .json()
            .await
            .expect("json");
        assert_eq!(rdy["extensions"]["qdp-web-ops"]["healthy"], true);

        // 3. Lakehouse tables telemetry + zero protected-table leakage when unauthenticated
        let lh: Value = cli
            .get(format!("{base}/ext/web-ops/lakehouse/tables"))
            .send()
            .await
            .expect("lh")
            .json()
            .await
            .expect("lh json");
        assert_eq!(lh["authenticated"], false);
        let tbls = lh["tables"].as_array().expect("tables");
        assert_eq!(tbls.len(), 3, "only open+metered visible unauthenticated");
        assert!(
            !tbls
                .iter()
                .any(|t| t["table_fqn"].as_str().unwrap_or("").contains("secret")),
            "protected table must not leak"
        );
        let long_t = tbls
            .iter()
            .find(|t| t["table_fqn"] == format!("qdp.{LONG_TABLE}"))
            .expect("long table");
        assert_eq!(long_t["snapshot_count"], 4);
        assert!(
            long_t["current_snapshot_id"].is_string(),
            "64-bit snapshot_id serialized as exact string"
        );
        assert_eq!(long_t["small_file_count"], 4);
        assert_eq!(long_t["needs_compaction"], true);
        assert_eq!(long_t["cas_conflicts"], 2);

        // Table detail endpoint returns exact string 64-bit snapshot_ids and hides protected tables when unauth
        let td: Value = cli
            .get(format!(
                "{base}/ext/web-ops/lakehouse/table-detail?table_fqn=qdp.{LONG_TABLE}"
            ))
            .send()
            .await
            .expect("td")
            .json()
            .await
            .expect("td json");
        assert!(td["current_snapshot_id"].is_string());
        let td_snaps = td["snapshots"].as_array().expect("td snaps");
        assert_eq!(td_snaps.len(), 4);
        assert!(td_snaps.iter().all(|s| s["snapshot_id"].is_string()));
        let prot_td = cli
            .get(format!(
                "{base}/ext/web-ops/lakehouse/table-detail?table_fqn=qdp.{PROTECTED_TABLE}"
            ))
            .send()
            .await
            .expect("prot td");
        assert_eq!(prot_td.status(), StatusCode::NOT_FOUND);
        let prot_td_auth = cli
            .get(format!(
                "{base}/ext/web-ops/lakehouse/table-detail?table_fqn=qdp.{PROTECTED_TABLE}"
            ))
            .bearer_auth(TOKEN)
            .send()
            .await
            .expect("prot td auth");
        assert_eq!(prot_td_auth.status(), StatusCode::OK);

        let stream_t = tbls
            .iter()
            .find(|t| t["table_fqn"] == "qdp.silver.crypto_bars_1m")
            .expect("stream table");
        assert_eq!(stream_t["wal_active_segments"], 2);
        assert!(stream_t["wal_active_bytes"].as_i64().unwrap_or(0) > 0);

        // Authenticated request sees protected table too
        let lh_auth: Value = cli
            .get(format!("{base}/ext/web-ops/lakehouse/tables"))
            .bearer_auth(TOKEN)
            .send()
            .await
            .expect("lh auth")
            .json()
            .await
            .expect("lh auth json");
        assert_eq!(lh_auth["authenticated"], true);
        assert_eq!(lh_auth["tables"].as_array().expect("t").len(), 4);

        // 4. Pipelines overview & partition lease matrix + strict protected & unowned fail-closed filtering (H1/M1)
        let pipe: Value = cli
            .get(format!("{base}/ext/web-ops/pipelines/overview"))
            .send()
            .await
            .expect("pipe")
            .json()
            .await
            .expect("pipe json");
        assert_eq!(pipe["scheduler_ready"], true);
        assert_eq!(pipe["selected"]["dag_id"], "nyse_daily_lakehouse");
        assert_eq!(pipe["status_counts"]["succeeded"], 2);
        assert_eq!(pipe["status_counts"]["retry_wait"], 1);
        assert_eq!(pipe["status_counts"]["dead_letter"], 1);
        assert!(pipe["status_counts"]["running"].as_i64().unwrap_or(0) >= 1);
        let vis_nodes = pipe["nodes"].as_array().expect("vis nodes");
        assert_eq!(vis_nodes.len(), 2, "protected node must be hidden from anonymous overview");
        assert!(!vis_nodes.iter().any(|n| n["node_id"] == "holdout_quality_audit"));
        assert!(vis_nodes.iter().all(|n| !n["upstreams"].as_array().expect("ups").iter().any(|u| u == "holdout_quality_audit")));
        let vis_edges = pipe["edges"].as_array().expect("vis edges");
        assert_eq!(vis_edges.len(), 1, "edges touching hidden node must be omitted");
        assert!(!vis_edges.iter().any(|e| e["upstream_node"] == "holdout_quality_audit" || e["downstream_node"] == "holdout_quality_audit"));
        let sum_vis_node_parts: i64 = vis_nodes
            .iter()
            .map(|n| n["counts"]["total"].as_i64().expect("node total"))
            .sum();
        assert_eq!(pipe["status_counts"]["total"].as_i64().expect("tot"), sum_vis_node_parts);
        assert_eq!(
            pipe["dags"][0]["runs"][0]["counts"]["total"].as_i64().expect("run tot"),
            sum_vis_node_parts
        );
        let pipe_str = pipe.to_string();
        assert!(
            !pipe_str.contains("secret_holdout_panel")
                && !pipe_str.contains("holdout_quality_audit")
                && !pipe_str.contains("rogue_lease_tbl"),
            "protected/unowned tables and hidden nodes must not leak in anonymous pipeline overview"
        );
        let pipe_auth: Value = cli
            .get(format!("{base}/ext/web-ops/pipelines/overview"))
            .bearer_auth(TOKEN)
            .send()
            .await
            .expect("pipe auth")
            .json()
            .await
            .expect("pipe auth json");
        assert_eq!(pipe_auth["nodes"].as_array().expect("auth nodes").len(), 3);
        assert_eq!(pipe_auth["edges"].as_array().expect("auth edges").len(), 2);
        assert!(
            pipe_auth["status_counts"]["total"].as_i64().expect("auth tot") > sum_vis_node_parts
        );
        assert!(
            !pipe_auth.to_string().contains("rogue_lease_tbl"),
            "unowned table maintenance lease must remain fail-closed even when authenticated"
        );

        let parts: Value = cli
            .get(format!(
                "{base}/ext/web-ops/pipelines/partitions?dag_id=nyse_daily_lakehouse&run_id=backfill-2025q4&limit=10"
            ))
            .send()
            .await
            .expect("parts")
            .json()
            .await
            .expect("parts json");
        let p_arr = parts["partitions"].as_array().expect("p_arr");
        assert!(!p_arr.is_empty());
        assert_eq!(p_arr[0]["status"], "DEAD_LETTER");
        assert!(p_arr[0]["lease_epoch"].as_i64().unwrap_or(0) >= 1);

        // Protected DAG node partitions must be hidden from unauthenticated callers, visible when authenticated
        let hidden_p: Value = cli
            .get(format!(
                "{base}/ext/web-ops/pipelines/partitions?dag_id=nyse_daily_lakehouse&run_id=backfill-2025q4&node_id=holdout_quality_audit"
            ))
            .send()
            .await
            .expect("hidden p")
            .json()
            .await
            .expect("hidden p json");
        assert_eq!(hidden_p["total"], 0);
        let auth_p: Value = cli
            .get(format!(
                "{base}/ext/web-ops/pipelines/partitions?dag_id=nyse_daily_lakehouse&run_id=backfill-2025q4&node_id=holdout_quality_audit"
            ))
            .bearer_auth(TOKEN)
            .send()
            .await
            .expect("auth p")
            .json()
            .await
            .expect("auth p json");
        assert!(auth_p["total"].as_u64().unwrap_or(0) > 0);

        // Boundary validation ① checks
        for bad_qs in [
            "dag_id=%20&run_id=r1",
            "dag_id=nyse_daily_lakehouse&run_id=backfill-2025q4&status=UNKNOWN",
            "dag_id=nyse_daily_lakehouse&run_id=backfill-2025q4&limit=0",
            "dag_id=nyse_daily_lakehouse&run_id=backfill-2025q4&limit=501",
        ] {
            let r = cli
                .get(format!("{base}/ext/web-ops/pipelines/partitions?{bad_qs}"))
                .send()
                .await
                .expect("bad qs");
            assert_eq!(r.status(), StatusCode::BAD_REQUEST, "expected 400 for {bad_qs}");
        }

        // L3 & L13: unparseable checkpoint & expired RUNNING lease are explicitly reported
        store
            .execute_sql(
                "UPDATE qdp_scheduler_partitions SET checkpoint_json = '{broken', lease_until_us = 1 WHERE status = 'RUNNING'",
            )
            .await
            .expect("inject broken cp and expired lease");
        let run_p: Value = cli
            .get(format!(
                "{base}/ext/web-ops/pipelines/partitions?dag_id=nyse_daily_lakehouse&run_id=backfill-2025q4&status=RUNNING"
            ))
            .send()
            .await
            .expect("run p")
            .json()
            .await
            .expect("run p json");
        let rp0 = &run_p["partitions"].as_array().expect("rp")[0];
        assert!(rp0["checkpoint"].is_null());
        assert_eq!(rp0["checkpoint_error"], "unparseable");
        assert_eq!(rp0["lease_expired"], true);
        assert_eq!(rp0["lease_remaining_ms"], 0);

        srv.shutdown().await;
    })
    .await;
}

#[test]
fn zero_trading_coupling_and_layer_gate_preserved() {
    let manifest_dir = Path::new(env!("CARGO_MANIFEST_DIR"));
    let root = manifest_dir.join("../..").canonicalize().expect("root");
    let cargo_toml = std::fs::read_to_string(manifest_dir.join("Cargo.toml")).expect("Cargo.toml");
    for always_forbidden in ["qdp-strategy", "qdp-sim", "qdp-exec"] {
        assert!(
            !cargo_toml.contains(always_forbidden),
            "apps/qdp-web must never depend on execution/strategy crate `{always_forbidden}`"
        );
    }
    // Pure lakehouse mode (--no-default-features) must have zero quant-suite crate dependencies and compile cleanly.
    let tree = Command::new("cargo")
        .args([
            "tree",
            "-p",
            "qdp-web",
            "--no-default-features",
            "--edges",
            "normal",
        ])
        .current_dir(&root)
        .output()
        .expect("run cargo tree --no-default-features");
    assert!(
        tree.status.success(),
        "cargo tree failed: {}",
        String::from_utf8_lossy(&tree.stderr)
    );
    let tree_out = String::from_utf8_lossy(&tree.stdout);
    for opt_quant in [
        "qdp-bt",
        "qdp-indicators",
        "qdp-causal-ir",
        "qdp-trial-judge",
        "qdp-strategy",
        "qdp-sim",
        "qdp-exec",
    ] {
        assert!(
            !tree_out.contains(opt_quant),
            "--no-default-features pure lakehouse tree must not include `{opt_quant}`:\n{tree_out}"
        );
    }

    let assets = embedded_asset_paths();
    assert!(assets.iter().any(|p| p == "index.html"));
    assert!(assets.iter().any(|p| p == "styles.css"));
    assert!(assets.iter().any(|p| p == "app.js"));
    for path in &assets {
        let body = read_embedded_utf8(path).expect("utf8 asset");
        for banned in [
            "innerHTML",
            "transition: all",
            "fonts.googleapis.com",
            "cdn.jsdelivr.net",
            "unpkg.com",
            "qdp-exec",
            "qdp-strategy",
            "portfolio_pnl",
            "kill_switch",
        ] {
            assert!(
                !body.contains(banned),
                "asset `{path}` must not contain `{banned}`"
            );
        }
    }

    let out = Command::new("python3")
        .arg(root.join("scripts/check_layer_deps.py"))
        .current_dir(&root)
        .output()
        .expect("run check_layer_deps.py");
    assert!(
        out.status.success(),
        "layer gate failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(stdout.contains("0 crates->apps edges"), "stdout={stdout}");
}

/// Visual 2x browser verification helper (no-op unless `QDP_WEB_DEMO_MODE` is set).
#[tokio::test]
async fn serve_visual_demo() {
    let Ok(mode) = std::env::var("QDP_WEB_DEMO_MODE") else {
        return;
    };
    let dir = TempDir::new().expect("tmp");
    let url = format!("sqlite://{}?mode=rwc", dir.path().join("demo.db").display());
    let store = CatalogStore::connect(&url).await.expect("sqlite");
    store.run_migrations().await.expect("mig");
    let (res, gw, health) = if mode == "empty" {
        let res = ObjectStoreResolver::new();
        let eng = QueryEngine::try_new(QueryEngineConfig::with_spill_dir(dir.path()), res.clone())
            .expect("eng");
        let cfg = GatewayConfig::new("qdp", SigningKey::from_bytes(&[7u8; 32]), [9u8; 32]);
        let gw = AccessGateway::new(store.clone(), eng, cfg);
        let h = RuntimeHealth::default();
        h.set_role("serve", true, true);
        (res, gw, h)
    } else {
        let seeded = seed_lakehouse_and_scheduler(&store, dir.path(), true).await;
        seed_quality(&store).await;
        seeded
    };
    let mut api_cfg = PlatformApiConfig::new(
        "qdp",
        format!("file://{}/wh", dir.path().display()),
        "http://127.0.0.1:50051",
    );
    api_cfg.default_workspace_id = WS;
    let ext = Arc::new(WebOpsExtension::new(
        store.clone(),
        res.clone(),
        gw.clone(),
        WebOpsConfig::new("qdp"),
    ));
    let api = PlatformApiBuilder::new(store, res, gw, api_cfg)
        .with_health(health)
        .with_extension(ext)
        .build()
        .expect("api");
    let port: u16 = std::env::var("QDP_WEB_DEMO_PORT")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(0);
    let cancel = CancellationToken::new();
    let srv = spawn_platform_server(
        attach_web_shell(api),
        SocketAddr::from(([127, 0, 0, 1], port)),
        cancel,
    )
    .await
    .expect("spawn");
    println!("QDP_WEB_DEMO_URL={}", srv.base_url());
    let _ = tokio::signal::ctrl_c().await;
    srv.shutdown().await;
}
