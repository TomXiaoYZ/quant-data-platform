//! [M3-4] Dual-backend (SQLite + PG16) contract tests for Query & Indicator IDE, Strategy Lab,
//! physical holdout masking, unified auth & SQL preview guard, field coverage, 1-bar causal lag,
//! authoritative provenance & active-portfolio orthogonal gate, concurrency, and quant MCP tools.
#![cfg(feature = "quant-suite")]

use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use arrow::array::{Float64Array, Int64Array, RecordBatch, StringArray, TimestampMicrosecondArray};
use ed25519_dalek::SigningKey;
use qdp_access::{AccessError, AccessGateway, AccessRequestContext, GatewayConfig};
use qdp_api::{PlatformApiBuilder, PlatformApiConfig, RuntimeHealth, spawn_platform_server};
use qdp_bt::{
    AssetMode, BacktestConfig, BacktestEngine, BacktestRequest, InstrumentSpec, MarginTier,
    MarketTick, ReceiptEnvelope, SleeveTarget,
};
use qdp_catalog::iceberg::spec::{
    NestedField, PrimitiveType, Schema as IceSchema, SortOrder, Type,
};
use qdp_catalog::{AccessClass, CatalogDbConfig, CatalogStore, ObjectStoreResolver, TableOwner};
use qdp_core::LicenseClass;
use qdp_lake::{
    CommitOp, LakeCommitter, ParquetWriteOptions, SqlLakeCommitter, WriterRole, arrow_schema,
    write_data_file,
};
use qdp_query::{QueryEngine, QueryEngineConfig};
use qdp_trial_judge::{JudgeConfig, LordPlusPlus};
use qdp_web::{
    QUANT_APPS_MIGRATIONS, QuantLabConfig, QuantLabExtension, QuantLabState, QuantMcpExtension,
    WebOpsConfig, WebOpsExtension, attach_web_shell,
};
use reqwest::{Client, StatusCode};
use serde_json::{Value, json};
use tempfile::TempDir;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

const WS: Uuid = Uuid::from_u128(0x0195_d100_0001_7002_8003_0004_0005_0006);
const BASE_US: i64 = 1_704_067_200_000_000;
const BAR_US: i64 = 8 * 3_600_000_000;
const PRE_BARS: usize = 120;
const HOLDOUT_US: i64 = BASE_US + (PRE_BARS as i64) * BAR_US;
const TOKEN: &str = "qdp-m3-4-bearer-researcher";
const TOKEN2: &str = "qdp-m3-4-bearer-other";
const VALID_DSL: &str = "let fast = ema(close, 8);\nlet slow = ema(close, 21);\nlet z = rolling_zscore(close, 20);\nlet regime = if_else(fast > slow, \"BULL_TREND\", if_else(z < -0.5, \"BEAR_TREND\", \"RANGE\"));\nemit { ema_fast: fast, ema_slow: slow, zscore: z, regime: regime };";
const FULL_FIELDS_DSL: &str = "let s = (close - open) * 0.0 + volume * 0.0 + mark_close * 0.0 + funding_rate * 0.0 + ema(close, 5);\nemit { sig: s };";

async fn on_every_backend(test: &str, check: impl AsyncFn(&CatalogStore)) {
    let dir = TempDir::new().expect("tmp");
    let url = format!(
        "sqlite://{}?mode=rwc",
        dir.path().join("quant.db").display()
    );
    let sq = CatalogStore::connect(&url).await.expect("sqlite");
    sq.run_migrations().await.expect("sqlite platform mig");
    sq.apply_migrations(&QUANT_APPS_MIGRATIONS)
        .await
        .expect("sqlite quant mig");
    check(&sq).await;
    sq.close().await;

    let Ok(pg_url) = std::env::var("QDP_TEST_PG_URL") else {
        eprintln!("QDP_TEST_PG_URL unset: PG16 leg of `{test}` skipped");
        return;
    };
    let db = format!("qdp_m34_it_{test}");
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
    pg.run_migrations().await.expect("pg platform mig");
    pg.apply_migrations(&QUANT_APPS_MIGRATIONS)
        .await
        .expect("pg quant mig");
    check(&pg).await;
    pg.close().await;
    admin.execute_sql(&drop_sql).await.expect("drop db");
    admin.close().await;
}

async fn seed_table_with_opts(
    store: &CatalogStore,
    dir: &Path,
    fqn: &str,
    access: AccessClass,
    tamper_funding_bar: Option<(usize, f64)>,
    canary_px: f64,
) {
    let wh = format!("file://{}/wh", dir.canonicalize().expect("canon").display());
    let comm = SqlLakeCommitter::from_pool(store.pool().clone(), "qdp", &wh);
    let f = |id, n, t| Arc::new(NestedField::optional(id, n, Type::Primitive(t)));
    let schema = IceSchema::builder()
        .with_fields([
            f(1, "id", PrimitiveType::Long),
            f(2, "symbol", PrimitiveType::String),
            f(3, "available_at", PrimitiveType::Timestamptz),
            f(4, "timestamp_us", PrimitiveType::Timestamptz),
            f(5, "open", PrimitiveType::Double),
            f(6, "high", PrimitiveType::Double),
            f(7, "low", PrimitiveType::Double),
            f(8, "close", PrimitiveType::Double),
            f(9, "volume", PrimitiveType::Double),
            f(10, "mark_close", PrimitiveType::Double),
            f(11, "mark_high", PrimitiveType::Double),
            f(12, "mark_low", PrimitiveType::Double),
            f(13, "funding_rate", PrimitiveType::Double),
        ])
        .build()
        .expect("schema");
    store
        .register_table_owner(&TableOwner {
            table_fqn: fqn.into(),
            table_owner: "qdp-worker".into(),
            access_class: access,
            pit_time_col: "available_at".into(),
            license_class: LicenseClass::SyntheticPublic,
        })
        .await
        .expect("owner");
    comm.create_table_with_sort_order(
        WriterRole::Worker,
        fqn,
        schema.clone(),
        &[],
        SortOrder::unsorted_order(),
        BTreeMap::new(),
    )
    .await
    .expect("create table");
    let (_, meta) = comm.load_table(fqn).await.expect("load");
    let (mut ids, mut syms, mut avs, mut tss) = (Vec::new(), Vec::new(), Vec::new(), Vec::new());
    let (mut opens, mut highs, mut lows, mut closes, mut vols) =
        (Vec::new(), Vec::new(), Vec::new(), Vec::new(), Vec::new());
    let (mut m_closes, mut m_highs, mut m_lows, mut fundings) =
        (Vec::new(), Vec::new(), Vec::new(), Vec::new());
    for (sym, base_px, drift, phase, pre_cnt) in [
        ("BTC-PERP", 62_000.0_f64, 0.0045_f64, 0.0_f64, PRE_BARS),
        ("ETH-PERP", 3_200.0_f64, 0.0032_f64, 1.1_f64, PRE_BARS - 20),
    ] {
        let mut px = base_px;
        for i in 0..pre_cnt {
            let open = px;
            let cyc = (2.0 * std::f64::consts::PI * (i as f64) / 28.0 + phase).sin();
            px = (px * (1.0 + drift + 0.007 * cyc)).max(1.0);
            let ts = BASE_US + ((i + 1) as i64) * BAR_US;
            let (hi, lo) = (open.max(px) * 1.006, open.min(px) * 0.994);
            let mut fr = 0.0001 * cyc;
            if sym == "BTC-PERP" && tamper_funding_bar.is_some_and(|(idx, _)| idx == i) {
                fr = tamper_funding_bar.expect("t").1;
            }
            ids.push((ids.len() + 1) as i64);
            syms.push(sym);
            avs.push(Some(ts));
            tss.push(Some(ts));
            opens.push(open);
            highs.push(hi);
            lows.push(lo);
            closes.push(px);
            vols.push(1_200.0 + 350.0 * cyc.abs());
            m_closes.push(px);
            m_highs.push(hi);
            m_lows.push(lo);
            fundings.push(fr);
        }
        for j in 1..=12 {
            let ts = HOLDOUT_US + (j as i64) * BAR_US;
            ids.push((ids.len() + 1) as i64);
            syms.push(sym);
            avs.push(Some(ts));
            tss.push(Some(ts));
            opens.push(canary_px);
            highs.push(canary_px + 0.5);
            lows.push(canary_px - 0.5);
            closes.push(canary_px);
            vols.push(canary_px);
            m_closes.push(canary_px);
            m_highs.push(canary_px + 0.5);
            m_lows.push(canary_px - 0.5);
            fundings.push(0.005);
        }
    }
    let batch = RecordBatch::try_new(
        arrow_schema(&schema).expect("arrow"),
        vec![
            Arc::new(Int64Array::from(ids)),
            Arc::new(StringArray::from(syms)),
            Arc::new(TimestampMicrosecondArray::from(avs).with_timezone("+00:00")),
            Arc::new(TimestampMicrosecondArray::from(tss).with_timezone("+00:00")),
            Arc::new(Float64Array::from(opens)),
            Arc::new(Float64Array::from(highs)),
            Arc::new(Float64Array::from(lows)),
            Arc::new(Float64Array::from(closes)),
            Arc::new(Float64Array::from(vols)),
            Arc::new(Float64Array::from(m_closes)),
            Arc::new(Float64Array::from(m_highs)),
            Arc::new(Float64Array::from(m_lows)),
            Arc::new(Float64Array::from(fundings)),
        ],
    )
    .expect("batch");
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

async fn seed_xnys_ingest_table(store: &CatalogStore, dir: &Path, fqn: &str) {
    let wh = format!("file://{}/wh", dir.canonicalize().expect("canon").display());
    let comm = SqlLakeCommitter::from_pool(store.pool().clone(), "qdp", &wh);
    let f = |id, n, t| Arc::new(NestedField::optional(id, n, Type::Primitive(t)));
    let schema = IceSchema::builder()
        .with_fields([
            f(1, "symbol", PrimitiveType::String),
            f(2, "event_time_us", PrimitiveType::Timestamptz),
            f(3, "close_time_us", PrimitiveType::Timestamptz),
            f(4, "available_at_us", PrimitiveType::Timestamptz),
            f(5, "open", PrimitiveType::Double),
            f(6, "high", PrimitiveType::Double),
            f(7, "low", PrimitiveType::Double),
            f(8, "close", PrimitiveType::Double),
            f(9, "volume", PrimitiveType::Double),
        ])
        .build()
        .expect("xnys schema");
    store
        .register_table_owner(&TableOwner {
            table_fqn: fqn.into(),
            table_owner: "qdp-worker".into(),
            access_class: AccessClass::Metered,
            pit_time_col: "available_at_us".into(),
            license_class: LicenseClass::SyntheticPublic,
        })
        .await
        .expect("owner");
    comm.create_table_with_sort_order(
        WriterRole::Worker,
        fqn,
        schema.clone(),
        &[],
        SortOrder::unsorted_order(),
        BTreeMap::new(),
    )
    .await
    .expect("create");
    let (_, meta) = comm.load_table(fqn).await.expect("load");
    // 2024-01-02..05 & 08..09 XNYS EST sessions: 09:30 EST = 14:30 UTC, 16:00 EST = 21:00 UTC
    let days: [i64; 6] = [1, 2, 3, 4, 7, 8];
    let day_us = 86_400_000_000_i64;
    let opens: Vec<Option<i64>> = days
        .iter()
        .map(|&d| Some(BASE_US + d * day_us + 52_200_000_000))
        .collect();
    let closes_ts: Vec<Option<i64>> = days
        .iter()
        .map(|&d| Some(BASE_US + d * day_us + 75_600_000_000))
        .collect();
    let pxs: Vec<f64> = (0..6).map(|i| 100.0 + (i as f64) * 5.0).collect();
    let batch = RecordBatch::try_new(
        arrow_schema(&schema).expect("arrow"),
        vec![
            Arc::new(StringArray::from(vec!["AAPL"; 6])),
            Arc::new(TimestampMicrosecondArray::from(opens).with_timezone("+00:00")),
            Arc::new(TimestampMicrosecondArray::from(closes_ts.clone()).with_timezone("+00:00")),
            Arc::new(TimestampMicrosecondArray::from(closes_ts).with_timezone("+00:00")),
            Arc::new(Float64Array::from(pxs.clone())),
            Arc::new(Float64Array::from(
                pxs.iter().map(|p| p + 1.0).collect::<Vec<_>>(),
            )),
            Arc::new(Float64Array::from(
                pxs.iter().map(|p| p - 1.0).collect::<Vec<_>>(),
            )),
            Arc::new(Float64Array::from(pxs)),
            Arc::new(Float64Array::from(vec![1000.0; 6])),
        ],
    )
    .expect("xnys batch");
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

async fn seed_partial_spot_table(store: &CatalogStore, dir: &Path, fqn: &str) {
    let wh = format!("file://{}/wh", dir.canonicalize().expect("canon").display());
    let comm = SqlLakeCommitter::from_pool(store.pool().clone(), "qdp", &wh);
    let f = |id, n, t| Arc::new(NestedField::optional(id, n, Type::Primitive(t)));
    let schema = IceSchema::builder()
        .with_fields([
            f(1, "id", PrimitiveType::Long),
            f(2, "symbol", PrimitiveType::String),
            f(3, "available_at", PrimitiveType::Timestamptz),
            f(4, "timestamp_us", PrimitiveType::Timestamptz),
            f(5, "close", PrimitiveType::Double),
        ])
        .build()
        .expect("spot schema");
    store
        .register_table_owner(&TableOwner {
            table_fqn: fqn.into(),
            table_owner: "qdp-worker".into(),
            access_class: AccessClass::Metered,
            pit_time_col: "available_at".into(),
            license_class: LicenseClass::SyntheticPublic,
        })
        .await
        .expect("owner");
    comm.create_table_with_sort_order(
        WriterRole::Worker,
        fqn,
        schema.clone(),
        &[],
        SortOrder::unsorted_order(),
        BTreeMap::new(),
    )
    .await
    .expect("create spot");
    let (_, meta) = comm.load_table(fqn).await.expect("load");
    let (mut ids, mut syms, mut avs, mut tss, mut closes) =
        (Vec::new(), Vec::new(), Vec::new(), Vec::new(), Vec::new());
    let mut px = 100.0_f64;
    for i in 0..40 {
        px *= 1.003;
        let ts = BASE_US + ((i + 1) as i64) * BAR_US;
        ids.push((i + 1) as i64);
        syms.push("SPOT-BTC");
        avs.push(Some(ts));
        tss.push(Some(ts));
        closes.push(px);
    }
    let batch = RecordBatch::try_new(
        arrow_schema(&schema).expect("arrow"),
        vec![
            Arc::new(Int64Array::from(ids)),
            Arc::new(StringArray::from(syms)),
            Arc::new(TimestampMicrosecondArray::from(avs).with_timezone("+00:00")),
            Arc::new(TimestampMicrosecondArray::from(tss).with_timezone("+00:00")),
            Arc::new(Float64Array::from(closes)),
        ],
    )
    .expect("spot batch");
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

fn make_gw(
    store: &CatalogStore,
    dir: &Path,
    gw_cutoff: Option<i64>,
) -> (ObjectStoreResolver, AccessGateway) {
    let res = ObjectStoreResolver::new();
    let eng =
        QueryEngine::try_new(QueryEngineConfig::with_spill_dir(dir), res.clone()).expect("eng");
    let mut cfg = GatewayConfig::new("qdp", SigningKey::from_bytes(&[7u8; 32]), [9u8; 32])
        .with_basic_credential("research", "pw", "researcher", TOKEN)
        .with_basic_credential("other", "pw", "other_researcher", TOKEN2);
    cfg.holdout_cutoff_us = gw_cutoff;
    (res, AccessGateway::new(store.clone(), eng, cfg))
}

async fn seed_market_table(
    store: &CatalogStore,
    dir: &Path,
    fqn: &str,
    access: AccessClass,
) -> (ObjectStoreResolver, AccessGateway) {
    seed_table_with_opts(store, dir, fqn, access, None, 999_999.0).await;
    make_gw(store, dir, Some(HOLDOUT_US))
}

async fn spawn_quant_server(
    store: &CatalogStore,
    dir: &Path,
    res: ObjectStoreResolver,
    gw: AccessGateway,
    port: u16,
    cutoff_us: i64,
) -> qdp_api::PlatformServerHandle {
    let jcfg = JudgeConfig {
        dsr_threshold: 0.50,
        ..Default::default()
    };
    spawn_quant_server_with_judge(store, dir, res, gw, port, cutoff_us, jcfg).await
}

async fn spawn_quant_server_with_judge(
    store: &CatalogStore,
    dir: &Path,
    res: ObjectStoreResolver,
    gw: AccessGateway,
    port: u16,
    cutoff_us: i64,
    jcfg: JudgeConfig,
) -> qdp_api::PlatformServerHandle {
    let mut api_cfg = PlatformApiConfig::new(
        "qdp",
        format!("file://{}/wh", dir.display()),
        "http://127.0.0.1:50051",
    )
    .with_research_holdout_cutoff_us(cutoff_us);
    api_cfg.default_workspace_id = WS;
    let ops = Arc::new(WebOpsExtension::new(
        store.clone(),
        res.clone(),
        gw.clone(),
        WebOpsConfig::new("qdp"),
    ));
    let qcfg = QuantLabConfig::new("qdp", WS, SigningKey::from_bytes(&[11u8; 32]))
        .with_holdout_cutoff_us(cutoff_us)
        .with_judge_config(jcfg);
    let qstate = QuantLabState::new(store.clone(), res.clone(), gw.clone(), qcfg);
    let qext = Arc::new(QuantLabExtension::new(qstate.clone()));
    let qmcp = Arc::new(QuantMcpExtension::new(qstate));
    let health = RuntimeHealth::default();
    health.set_role("serve", true, true);
    health.set_role("query", true, true);
    let api = PlatformApiBuilder::new(store.clone(), res, gw, api_cfg)
        .with_health(health)
        .with_extension(ops)
        .with_extension(qext)
        .with_mcp_extension(qmcp)
        .build()
        .expect("build api");
    spawn_platform_server(
        attach_web_shell(api),
        SocketAddr::from(([127, 0, 0, 1], port)),
        CancellationToken::new(),
    )
    .await
    .expect("spawn")
}

#[tokio::test]
async fn draft_holdout_auth_and_sql_preview_guard_parity() {
    on_every_backend("draft_holdout_auth", async |store| {
        let tmp = TempDir::new().expect("tmp");
        seed_table_with_opts(store, tmp.path(), "market.bars_m3", AccessClass::Metered, None, 999_999.0).await;
        seed_table_with_opts(store, tmp.path(), "secret.alpha_bars", AccessClass::Protected, None, 888_888.0).await;
        seed_table_with_opts(store, tmp.path(), "public.open_bars", AccessClass::Open, None, 777_777.0).await;
        // Gateway holdout None -> proves server-side research_holdout_cutoff_us clips REST + MCP identically (HIGH 2)
        let (res, gw) = make_gw(store, tmp.path(), None);
        let srv = spawn_quant_server(store, tmp.path(), res, gw, 0, HOLDOUT_US).await;
        let base = srv.base_url();
        let cli = Client::new();

        // 1. HIGH 3: Anonymous requests MUST be rejected (401) on all research endpoints & MCP write/trial tools
        assert_eq!(cli.post(format!("{base}/ext/quant-lab/sql/execute")).json(&json!({"sql":"SELECT 1"})).send().await.expect("a").status(), StatusCode::UNAUTHORIZED);
        assert_eq!(cli.get(format!("{base}/ext/quant-lab/market/candles?table_fqn=qdp.market.bars_m3&symbol=BTC-PERP")).send().await.expect("a").status(), StatusCode::UNAUTHORIZED);
        assert_eq!(cli.post(format!("{base}/ext/quant-lab/indicators/nl-draft")).json(&json!({"dsl_source":VALID_DSL,"table_fqn":"qdp.market.bars_m3","symbol":"BTC-PERP"})).send().await.expect("a").status(), StatusCode::UNAUTHORIZED);
        assert_eq!(cli.post(format!("{base}/ext/quant-lab/indicators/register")).json(&json!({"indicator_id":"x","dsl_source":VALID_DSL,"nl_session_id":Uuid::new_v4()})).send().await.expect("a").status(), StatusCode::UNAUTHORIZED);
        assert_eq!(cli.post(format!("{base}/ext/quant-lab/backtests/run")).json(&json!({"candidate_id":"x","table_fqn":"qdp.market.bars_m3","symbol":"BTC-PERP"})).send().await.expect("a").status(), StatusCode::UNAUTHORIZED);
        let anon_mcp_bt: Value = cli.post(format!("{base}/mcp")).json(&json!({"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"backtest.evaluate_trial","arguments":{"candidate_id":"x","table_fqn":"qdp.market.bars_m3","symbol":"BTC-PERP"}}})).send().await.expect("a").json().await.expect("j");
        assert_eq!(anon_mcp_bt["result"]["isError"], true);
        let anon_mcp_reg: Value = cli.post(format!("{base}/mcp")).json(&json!({"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"indicator.compile_and_audit","arguments":{"dsl_source":VALID_DSL,"nl_session_id":Uuid::new_v4(),"register":true}}})).send().await.expect("a").json().await.expect("j");
        assert_eq!(anon_mcp_reg["result"]["isError"], true);
        // Anonymous /catalog hides protected table; authenticated sees it
        let anon_cat: Value = cli.get(format!("{base}/ext/quant-lab/catalog")).send().await.expect("c").json().await.expect("j");
        assert!(!anon_cat["tables"].to_string().contains("alpha_bars"));
        let auth_cat: Value = cli.get(format!("{base}/ext/quant-lab/catalog")).bearer_auth(TOKEN).send().await.expect("c").json().await.expect("j");
        assert!(auth_cat["tables"].to_string().contains("alpha_bars"));

        // 2. HIGH 2 + HIGH 8: Unified REST & MCP holdout cutoff + SQL analytics guard
        let raw_sql = "SELECT symbol, available_at, close FROM qdp.market.bars_m3 WHERE symbol = 'BTC-PERP' ORDER BY available_at DESC LIMIT 10";
        let rest_sql: Value = cli.post(format!("{base}/ext/quant-lab/sql/execute")).bearer_auth(TOKEN).json(&json!({ "sql": raw_sql, "as_of_cutoff_us": HOLDOUT_US + 99 * BAR_US })).send().await.expect("sql").json().await.expect("j");
        let mcp_sql: Value = cli.post(format!("{base}/mcp")).bearer_auth(TOKEN).json(&json!({"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"preview_query","arguments":{"sql":raw_sql,"as_of_cutoff_us":HOLDOUT_US + 99 * BAR_US,"limit":10}}})).send().await.expect("m").json().await.expect("j");
        assert_eq!(rest_sql["receipt"]["verified"], true);
        assert_eq!(rest_sql["receipt"]["effective_cutoff_us"], HOLDOUT_US);
        assert_eq!(mcp_sql["result"]["isError"], false, "{mcp_sql}");
        assert_eq!(mcp_sql["result"]["structuredContent"]["receipt"]["effective_cutoff_us"], HOLDOUT_US);
        assert_eq!(rest_sql["rows"], mcp_sql["result"]["structuredContent"]["rows"]);
        assert!(!rest_sql["rows"].to_string().contains("999999"));

        // Both REST and MCP block aggregates / window / GROUP BY / subquery / JOIN on metered & protected tables
        for bad_sql in [
            "SELECT AVG(close) FROM qdp.market.bars_m3",
            "SELECT AVG(close) FROM `qdp`.`market`.`bars_m3`",
            "SELECT `AVG`(close) FROM qdp.market.bars_m3",
            "SELECT approx_percentile_cont_with_weight(close, volume, 0.5) FROM qdp.market.bars_m3",
            "SELECT \"ABS\"(close) FROM qdp.market.bars_m3",
            "SELECT SUM(close) FROM qdp.secret.alpha_bars GROUP BY symbol",
            "SELECT LAG(close) OVER (ORDER BY available_at) FROM qdp.market.bars_m3",
            "SELECT * FROM (SELECT close FROM qdp.market.bars_m3) t",
            "SELECT a.close FROM qdp.market.bars_m3 a JOIN qdp.market.bars_m3 b ON a.id = b.id",
        ] {
            let r1 = cli.post(format!("{base}/ext/quant-lab/sql/execute")).bearer_auth(TOKEN).json(&json!({ "sql": bad_sql })).send().await.expect("r1");
            assert_eq!(r1.status(), StatusCode::FORBIDDEN, "REST must block `{bad_sql}`");
            let r2: Value = cli.post(format!("{base}/mcp")).bearer_auth(TOKEN).json(&json!({"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"preview_query","arguments":{"sql":bad_sql}}})).send().await.expect("r2").json().await.expect("j");
            assert_eq!(r2["result"]["isError"], true, "MCP must block `{bad_sql}`");
        }
        // Fail-closed allowlist still permits pure single-row scalar inspection + IN/AND/ORDER BY
        let ok_scalar = cli.post(format!("{base}/ext/quant-lab/sql/execute")).bearer_auth(TOKEN).json(&json!({"sql":"SELECT timestamp_us, ABS(close - open) AS spread FROM qdp.market.bars_m3 WHERE symbol IN ('BTC-PERP') AND (close > 0) ORDER BY timestamp_us DESC LIMIT 5"})).send().await.expect("sc");
        assert_eq!(ok_scalar.status(), StatusCode::OK);
        // Open table aggregate is permitted AND still clipped to HOLDOUT_US (no 777777 canary)
        let open_agg: Value = cli.post(format!("{base}/ext/quant-lab/sql/execute")).bearer_auth(TOKEN).json(&json!({"sql":"SELECT MAX(close) AS max_c FROM qdp.public.open_bars WHERE symbol='BTC-PERP'"})).send().await.expect("oa").json().await.expect("j");
        let max_c: f64 = open_agg["rows"][0]["max_c"].as_str().expect("s").parse().expect("f");
        assert!(max_c < 700_000.0, "post-holdout canary leaked into open agg: {max_c}");
        // Multi-table query referencing unowned table is rejected
        let unowned = cli.post(format!("{base}/ext/quant-lab/sql/execute")).bearer_auth(TOKEN).json(&json!({"sql":"SELECT a.id FROM qdp.public.open_bars a JOIN qdp.ghost.unowned b ON a.id = b.id"})).send().await.expect("u");
        assert_eq!(unowned.status(), StatusCode::FORBIDDEN);

        // 3. MEDIUM 5: Omitted nl_session_id/family_id generates distinct fresh UUID sessions
        let c1: Value = cli.get(format!("{base}/ext/quant-lab/market/candles?table_fqn=qdp.market.bars_m3&symbol=BTC-PERP")).bearer_auth(TOKEN).send().await.expect("c1").json().await.expect("j");
        let c2: Value = cli.get(format!("{base}/ext/quant-lab/market/candles?table_fqn=qdp.market.bars_m3&symbol=BTC-PERP")).bearer_auth(TOKEN).send().await.expect("c2").json().await.expect("j");
        assert_ne!(c1["nl_session_id"], c2["nl_session_id"]);
        assert_ne!(c1["family_id"], c2["family_id"]);
        assert_eq!(c1["visible_count"], PRE_BARS);
        assert!(c1["holdout_masked_count"].as_u64().unwrap_or(0) > 0);
        assert!(!c1["candles"].to_string().contains("999999"));
        assert!(c1["candles"].as_array().expect("a").iter().filter(|c| c["holdout_masked"] == true).all(|c| c["open"].is_null() && c["close"].is_null()));

        // 4. Draft in-memory fold < 300ms, zero DB writes, physically masked holdout points + E_T_* diagnostics
        let draft: Value = cli.post(format!("{base}/ext/quant-lab/indicators/nl-draft")).bearer_auth(TOKEN).json(&json!({"name":"trend_regime_draft","dsl_source":VALID_DSL,"table_fqn":"qdp.market.bars_m3","symbol":"BTC-PERP"})).send().await.expect("d").json().await.expect("j");
        assert_eq!(draft["lifecycle_state"], "draft");
        assert_eq!(draft["holdout_masked"], true);
        assert!(draft["fold_elapsed_ms"].as_f64().expect("ms") < 300.0);
        let pts = draft["points"].as_array().expect("pts");
        assert!(pts.iter().filter(|p| p["holdout_masked"] == true).all(|p| p["values"].is_null()));
        assert!(pts.iter().any(|p| p["values"]["regime"].is_string()));
        assert_eq!(store.query_i64("SELECT COUNT(*) FROM indicator_specs").await.expect("cnt"), 0);
        for (bad_dsl, code) in [
            ("emit { x: lead(close, 1) };", "E_T_LAG"),
            ("emit { x: lag(close, -2) };", "E_T_LAG"),
            ("emit { x: mean(close) };", "E_T_NO_GLOBAL"),
        ] {
            let r = cli.post(format!("{base}/ext/quant-lab/indicators/nl-draft")).bearer_auth(TOKEN).json(&json!({"dsl_source":bad_dsl,"table_fqn":"qdp.market.bars_m3","symbol":"BTC-PERP"})).send().await.expect("bd");
            assert_eq!(r.status(), StatusCode::BAD_REQUEST);
            let b: Value = r.json().await.expect("j");
            assert_eq!(b["error"]["diagnostic_code"], code, "{b}");
        }
        srv.shutdown().await;
    })
    .await;
}

#[tokio::test]
async fn active_portfolio_orthogonal_gate_session_binding_and_exact_lord_math() {
    on_every_backend("session_lord_ortho", async |store| {
        let tmp = TempDir::new().expect("tmp");
        let (res, gw) = seed_market_table(store, tmp.path(), "market.bars_m3", AccessClass::Metered).await;
        let srv = spawn_quant_server(store, tmp.path(), res, gw, 0, HOLDOUT_US).await;
        let base = srv.base_url();
        let cli = Client::new();
        let sid = "0195b200-1111-7222-8333-444455556666";
        let expected_fam = format!("nl-session-{sid}");

        // 1. Register indicator under nl_session_id & reject family hijack / cross-session re-register
        let reg1: Value = cli.post(format!("{base}/ext/quant-lab/indicators/register")).bearer_auth(TOKEN).json(&json!({"indicator_id":"trend_regime_v1","dsl_source":VALID_DSL,"nl_session_id":sid})).send().await.expect("r1").json().await.expect("j");
        assert_eq!(reg1["lifecycle_state"], "registered");
        assert_eq!(reg1["family_id"], expected_fam);
        assert_eq!(reg1["causal_audit"]["checkpoint_equivalence_passed"], true);
        let spec_hash = reg1["spec_hash"].as_str().expect("sh").to_owned();
        assert_eq!(cli.post(format!("{base}/ext/quant-lab/indicators/register")).bearer_auth(TOKEN).json(&json!({"indicator_id":"x","dsl_source":VALID_DSL,"nl_session_id":sid,"family_id":"other"})).send().await.expect("h").status(), StatusCode::BAD_REQUEST);
        assert_eq!(cli.post(format!("{base}/ext/quant-lab/indicators/register")).bearer_auth(TOKEN).json(&json!({"indicator_id":"trend_regime_v1","dsl_source":VALID_DSL,"nl_session_id":Uuid::new_v4()})).send().await.expect("d").status(), StatusCode::FORBIDDEN);

        // 2. HIGH 1 + HIGH 7 Step 1: Built-in buy_and_hold omitting incumbent_returns -> bootstrap_empty_active_portfolio -> SURVIVOR
        let bt1: Value = cli.post(format!("{base}/ext/quant-lab/backtests/run")).bearer_auth(TOKEN).json(&json!({"nl_session_id":sid,"candidate_id":"cand-buy-hold","table_fqn":"qdp.market.bars_m3","symbol":"BTC-PERP","strategy_preset":"buy_and_hold"})).send().await.expect("bt1").json().await.expect("j");
        assert_eq!(bt1["family_id"], expected_fam);
        assert_eq!(bt1["orthogonal_basis"]["basis_mode"], "bootstrap_empty_active_portfolio");
        assert_eq!(bt1["indicator_hashes"], json!([]));
        assert_eq!(bt1["verdict"], "SURVIVOR", "bt1={bt1}");
        // Pre-freeze competing bootstrap SURVIVOR in a separate family (must be rejected at freeze after bt1 freezes!)
        let bt_stale: Value = cli.post(format!("{base}/ext/quant-lab/backtests/run")).bearer_auth(TOKEN).json(&json!({"candidate_id":"cand-stale-boot","table_fqn":"qdp.market.bars_m3","symbol":"BTC-PERP","strategy_preset":"buy_and_hold"})).send().await.expect("bs").json().await.expect("j");
        assert_eq!(bt_stale["orthogonal_basis"]["basis_mode"], "bootstrap_empty_active_portfolio");
        assert_eq!(bt_stale["verdict"], "SURVIVOR");

        // HIGH 1: Preset trial MUST reject freezing with unrelated indicator [spec_hash] (409)
        let bad_frz = cli.post(format!("{base}/ext/quant-lab/promotions/freeze")).bearer_auth(TOKEN).json(&json!({"strategy_id":"cand-buy-hold","indicator_spec_hashes":[&spec_hash],"proof_bundle":bt1["proof_bundle"]})).send().await.expect("bf");
        assert_eq!(bad_frz.status(), StatusCode::CONFLICT);
        // Freezing preset with empty [] succeeds, and cannot promote unrelated spec_hash (403)
        let frz1: Value = cli.post(format!("{base}/ext/quant-lab/promotions/freeze")).bearer_auth(TOKEN).json(&json!({"strategy_id":"cand-buy-hold","indicator_spec_hashes":[],"proof_bundle":bt1["proof_bundle"]})).send().await.expect("f1").json().await.expect("j");
        assert_eq!(frz1["indicator_hashes"], json!([]));
        let pkg1_sha = frz1["package_sha256"].as_str().expect("p1").to_owned();
        assert_eq!(cli.post(format!("{base}/ext/quant-lab/indicators/{spec_hash}/promote")).bearer_auth(TOKEN).json(&json!({"package_sha256":&pkg1_sha})).send().await.expect("pr").status(), StatusCode::FORBIDDEN);
        // Stale bootstrap SURVIVOR evaluated before pkg1 froze MUST be rejected at freeze (409)
        assert_eq!(cli.post(format!("{base}/ext/quant-lab/promotions/freeze")).bearer_auth(TOKEN).json(&json!({"strategy_id":"cand-stale-boot","indicator_spec_hashes":[],"proof_bundle":bt_stale["proof_bundle"]})).send().await.expect("fs").status(), StatusCode::CONFLICT);

        // 3. HIGH 7 Step 2: Cloned buy_and_hold via MCP omitting incumbent_returns -> server auto-loads Package #1 -> REDUNDANT_WITH_INCUMBENT!
        let mcp_clone: Value = cli.post(format!("{base}/mcp")).bearer_auth(TOKEN).json(&json!({"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"backtest.evaluate_trial","arguments":{"nl_session_id":sid,"candidate_id":"cand-buy-hold-clone","table_fqn":"qdp.market.bars_m3","symbol":"BTC-PERP","strategy_preset":"buy_and_hold"}}})).send().await.expect("m").json().await.expect("j");
        assert_eq!(mcp_clone["result"]["isError"], false, "{mcp_clone}");
        let bt2 = &mcp_clone["result"]["structuredContent"];
        assert_eq!(bt2["orthogonal_basis"]["basis_mode"], "active_portfolio_incumbents");
        assert_eq!(bt2["orthogonal_basis"]["incumbent_package_shas"], json!([pkg1_sha]));
        assert_eq!(bt2["orthogonal"]["exact_orthogonality_verified"], true);
        assert_eq!(bt2["orthogonal"]["redundant"], true);
        assert_eq!(bt2["verdict"], "REDUNDANT_WITH_INCUMBENT", "bt2={bt2}");

        // 4. MEDIUM 5: Distinct uncorrelated trial in same family increases N_eff > 1.0 & matches LordPlusPlus::new(0.025, 0.05) exactly (< 1e-12)
        let bt3: Value = cli.post(format!("{base}/ext/quant-lab/backtests/run")).bearer_auth(TOKEN).json(&json!({"nl_session_id":sid,"candidate_id":"cand-mr","table_fqn":"qdp.market.bars_m3","symbol":"BTC-PERP","strategy_preset":"mean_reversion"})).send().await.expect("bt3").json().await.expect("j");
        assert_eq!(bt3["stats"]["trials_in_family"], 3);
        assert!(bt3["stats"]["n_eff"].as_f64().expect("neff") > 1.0, "distinct trials must raise N_eff > 1.0: {}", bt3["stats"]);
        let mut ref_lord = LordPlusPlus::new(0.025, 0.05).expect("lord");
        for b in [&bt1, &bt_stale, bt2, &bt3] {
            let pv = b["lord"]["p_value"].as_f64().expect("pv");
            let dec = ref_lord.test(pv).expect("test");
            assert!((dec.alpha_t - b["lord"]["alpha_t"].as_f64().expect("at")).abs() < 1e-12);
            assert!((dec.wealth_after - b["lord"]["wealth_after"].as_f64().expect("wa")).abs() < 1e-12);
            assert_eq!(dec.discovery, b["lord"]["discovery"].as_bool().expect("d"));
        }
        // Attempting to override server active portfolio incumbents with empty [] is rejected (409)
        let ovr = cli.post(format!("{base}/ext/quant-lab/backtests/run")).bearer_auth(TOKEN).json(&json!({"candidate_id":"cand-ovr","table_fqn":"qdp.market.bars_m3","symbol":"BTC-PERP","strategy_preset":"buy_and_hold","incumbent_returns":[]})).send().await.expect("o");
        assert_eq!(ovr.status(), StatusCode::CONFLICT);

        // 5. MCP tools/list & cleanroom.verify_proof valid + tampered + lookahead rejection
        let list: Value = cli.post(format!("{base}/mcp")).json(&json!({"jsonrpc":"2.0","id":3,"method":"tools/list"})).send().await.expect("l").json().await.expect("j");
        let names: Vec<&str> = list["result"]["tools"].as_array().expect("a").iter().filter_map(|t| t["name"].as_str()).collect();
        for req in ["indicator.compile_and_audit", "backtest.evaluate_trial", "cleanroom.verify_proof", "preview_query"] {
            assert!(names.contains(&req));
        }
        let vok: Value = cli.post(format!("{base}/mcp")).json(&json!({"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"cleanroom.verify_proof","arguments":{"proof_bundle":bt1["proof_bundle"]}}})).send().await.expect("v").json().await.expect("j");
        assert_eq!(vok["result"]["structuredContent"]["valid"], true);
        let mut tamp = bt1["proof_bundle"].clone();
        tamp["verdict"] = json!("REJECTED");
        let vbad: Value = cli.post(format!("{base}/mcp")).json(&json!({"jsonrpc":"2.0","id":5,"method":"tools/call","params":{"name":"cleanroom.verify_proof","arguments":{"proof_bundle":tamp}}})).send().await.expect("vb").json().await.expect("j");
        assert_eq!(vbad["result"]["structuredContent"]["valid"], false);
        let bad_ir: Value = cli.post(format!("{base}/mcp")).json(&json!({"jsonrpc":"2.0","id":6,"method":"tools/call","params":{"name":"indicator.compile_and_audit","arguments":{"dsl_source":"emit { x: lead(close, 1) };"}}})).send().await.expect("bi").json().await.expect("j");
        assert_eq!(bad_ir["result"]["isError"], true);
        assert!(bad_ir["result"]["content"][0]["text"].as_str().unwrap_or("").contains("E_T_LAG"));

        // Indicator session lock + mixed-length ETH-PERP run + external asof rejection
        assert_eq!(cli.post(format!("{base}/ext/quant-lab/backtests/run")).bearer_auth(TOKEN).json(&json!({"family_id":"forged","candidate_id":"f","table_fqn":"qdp.market.bars_m3","symbol":"BTC-PERP","indicator_spec_hash":&spec_hash})).send().await.expect("ff").status(), StatusCode::FORBIDDEN);
        assert_eq!(cli.post(format!("{base}/ext/quant-lab/backtests/run")).bearer_auth(TOKEN).json(&json!({"nl_session_id":sid,"candidate_id":"ext","table_fqn":"qdp.market.bars_m3","symbol":"BTC-PERP","dsl_source":"emit { e: asof(fundamentals.eps) };"})).send().await.expect("ex").status(), StatusCode::BAD_REQUEST);
        let bt4: Value = cli.post(format!("{base}/ext/quant-lab/backtests/run")).bearer_auth(TOKEN).json(&json!({"candidate_id":"cand-eth-mixed","table_fqn":"qdp.market.bars_m3","symbol":"ETH-PERP","indicator_spec_hash":&spec_hash})).send().await.expect("bt4").json().await.expect("j");
        assert_eq!(bt4["family_id"], expected_fam);
        assert_eq!(bt4["stats"]["trials_in_family"], 4);
        assert_eq!(bt4["orthogonal_basis"]["basis_mode"], "incompatible_active_portfolio");
        assert_eq!(bt4["orthogonal_basis"]["incumbent_package_shas"], json!([pkg1_sha]));
        // Incompatible-timeline SURVIVOR (ETH-PERP vs frozen BTC-PERP) MUST NOT masquerade as bootstrap and MUST be rejected at freeze (409)
        let bt_incompat: Value = cli.post(format!("{base}/ext/quant-lab/backtests/run")).bearer_auth(TOKEN).json(&json!({"candidate_id":"cand-eth-incompat","table_fqn":"qdp.market.bars_m3","symbol":"ETH-PERP","strategy_preset":"buy_and_hold"})).send().await.expect("inc").json().await.expect("j");
        assert_eq!(bt_incompat["orthogonal_basis"]["basis_mode"], "incompatible_active_portfolio");
        assert_eq!(bt_incompat["verdict"], "SURVIVOR");
        assert_eq!(cli.post(format!("{base}/ext/quant-lab/promotions/freeze")).bearer_auth(TOKEN).json(&json!({"strategy_id":"cand-eth-incompat","indicator_spec_hashes":[],"proof_bundle":bt_incompat["proof_bundle"]})).send().await.expect("fi").status(), StatusCode::CONFLICT);

        srv.shutdown().await;
    })
    .await;
}

#[tokio::test]
async fn provenance_coverage_causal_lag_and_supplied_receipt_contracts() {
    on_every_backend("prov_cov_lag_rcpt", async |store| {
        let tmp = TempDir::new().expect("tmp");
        seed_table_with_opts(store, tmp.path(), "market.bars_m3", AccessClass::Metered, None, 999_999.0).await;
        // Identical table except ONLY bar index 24 funding_rate tampered to +0.05 (HIGH 5 proof)
        seed_table_with_opts(store, tmp.path(), "market.bars_tamper", AccessClass::Metered, Some((24, 0.05)), 999_999.0).await;
        seed_partial_spot_table(store, tmp.path(), "market.spot_close_only").await;
        seed_xnys_ingest_table(store, tmp.path(), "market.xnys_ingest").await;
        let (res, gw) = make_gw(store, tmp.path(), Some(HOLDOUT_US));
        let srv = spawn_quant_server(store, tmp.path(), res.clone(), gw.clone(), 0, HOLDOUT_US).await;
        let base = srv.base_url();
        let cli = Client::new();

        // 1. HIGH 1 + HIGH 4: Full-schema OHLCV+mark+funding indicator -> SURVIVOR -> authoritative freeze & promote
        let sid = Uuid::new_v4().to_string();
        let reg: Value = cli.post(format!("{base}/ext/quant-lab/indicators/register")).bearer_auth(TOKEN).json(&json!({"indicator_id":"full_ohlcv_sig","dsl_source":FULL_FIELDS_DSL,"nl_session_id":&sid})).send().await.expect("r").json().await.expect("j");
        let sh = reg["spec_hash"].as_str().expect("sh").to_owned();
        let other_reg: Value = cli.post(format!("{base}/ext/quant-lab/indicators/register")).bearer_auth(TOKEN).json(&json!({"indicator_id":"other_ind","dsl_source":VALID_DSL,"nl_session_id":Uuid::new_v4()})).send().await.expect("r2").json().await.expect("j");
        let other_sh = other_reg["spec_hash"].as_str().expect("sh2").to_owned();

        // Unregistered inline DSL backtest succeeds for exploration, but freeze MUST be rejected (400)
        let bt_inline: Value = cli.post(format!("{base}/ext/quant-lab/backtests/run")).bearer_auth(TOKEN).json(&json!({"candidate_id":"inline-c","table_fqn":"qdp.market.bars_m3","symbol":"BTC-PERP","dsl_source":FULL_FIELDS_DSL})).send().await.expect("bi").json().await.expect("j");
        assert_eq!(bt_inline["verdict"], "SURVIVOR", "{bt_inline}");
        assert_eq!(cli.post(format!("{base}/ext/quant-lab/promotions/freeze")).bearer_auth(TOKEN).json(&json!({"strategy_id":"inline-c","indicator_spec_hashes":[],"proof_bundle":bt_inline["proof_bundle"]})).send().await.expect("fi").status(), StatusCode::BAD_REQUEST);

        // Registered full-schema indicator backtest -> SURVIVOR
        let bt_ind: Value = cli.post(format!("{base}/ext/quant-lab/backtests/run")).bearer_auth(TOKEN).json(&json!({"nl_session_id":&sid,"candidate_id":"ind-alpha","strategy_id":"strat-ind-alpha","table_fqn":"qdp.market.bars_m3","symbol":"BTC-PERP","indicator_spec_hash":&sh})).send().await.expect("bind").json().await.expect("j");
        assert_eq!(bt_ind["verdict"], "SURVIVOR", "{bt_ind}");
        assert_eq!(bt_ind["indicator_hashes"], json!([sh]));
        // Reject missing [], extra [sh, other_sh], wrong strategy_id, wrong config_sha256
        for body in [
            json!({"strategy_id":"strat-ind-alpha","indicator_spec_hashes":[],"proof_bundle":bt_ind["proof_bundle"]}),
            json!({"strategy_id":"strat-ind-alpha","indicator_spec_hashes":[&sh,&other_sh],"proof_bundle":bt_ind["proof_bundle"]}),
            json!({"strategy_id":"wrong-strat","indicator_spec_hashes":[&sh],"proof_bundle":bt_ind["proof_bundle"]}),
            json!({"strategy_id":"strat-ind-alpha","indicator_spec_hashes":[&sh],"config_sha256":"0".repeat(64),"proof_bundle":bt_ind["proof_bundle"]}),
        ] {
            let r = cli.post(format!("{base}/ext/quant-lab/promotions/freeze")).bearer_auth(TOKEN).json(&body).send().await.expect("rf");
            assert_eq!(r.status(), StatusCode::CONFLICT, "must reject tampered freeze {body}");
        }
        // Exact authoritative freeze succeeds -> promote succeeds!
        let frz: Value = cli.post(format!("{base}/ext/quant-lab/promotions/freeze")).bearer_auth(TOKEN).json(&json!({"strategy_id":"strat-ind-alpha","indicator_spec_hashes":[&sh],"strategy_code_sha256":bt_ind["strategy_code_sha256"],"config_sha256":bt_ind["config_sha256"],"proof_bundle":bt_ind["proof_bundle"]})).send().await.expect("okf").json().await.expect("j");
        assert_eq!(frz["lifecycle_stage"], "frozen");
        assert_eq!(frz["indicator_hashes"], json!([sh]));
        let prom: Value = cli.post(format!("{base}/ext/quant-lab/indicators/{sh}/promote")).bearer_auth(TOKEN).json(&json!({"package_sha256":frz["package_sha256"]})).send().await.expect("p").json().await.expect("j");
        assert_eq!(prom["lifecycle_state"], "promoted");

        // 2. HIGH 4: Partial spot table (close-only) returns 422 InsufficientCoverage when referencing open/volume/mark_close/funding_rate
        for (dsl, field) in [
            ("emit { x: close - open };", "open"),
            ("emit { x: volume };", "volume"),
            ("emit { x: mark_close };", "mark_close"),
            ("emit { x: funding_rate };", "funding_rate"),
        ] {
            let rd = cli.post(format!("{base}/ext/quant-lab/indicators/nl-draft")).bearer_auth(TOKEN).json(&json!({"dsl_source":dsl,"table_fqn":"qdp.market.spot_close_only","symbol":"SPOT-BTC"})).send().await.expect("rd");
            assert_eq!(rd.status(), StatusCode::UNPROCESSABLE_ENTITY, "draft missing `{field}`");
            let rb = cli.post(format!("{base}/ext/quant-lab/backtests/run")).bearer_auth(TOKEN).json(&json!({"candidate_id":"spot-cov","table_fqn":"qdp.market.spot_close_only","symbol":"SPOT-BTC","asset_mode":"spot","dsl_source":dsl})).send().await.expect("rb");
            assert_eq!(rb.status(), StatusCode::UNPROCESSABLE_ENTITY, "bt missing `{field}`");
            let jb: Value = rb.json().await.expect("j");
            assert_eq!(jb["error"]["type"], "InsufficientCoverage");
            assert!(jb["error"]["missing_fields"].to_string().contains(field), "{jb}");
        }
        assert_eq!(cli.post(format!("{base}/ext/quant-lab/backtests/run")).bearer_auth(TOKEN).json(&json!({"candidate_id":"spot-fc","table_fqn":"qdp.market.spot_close_only","symbol":"SPOT-BTC","asset_mode":"spot","strategy_preset":"funding_carry"})).send().await.expect("fc").status(), StatusCode::UNPROCESSABLE_ENTITY);
        // resample_closed requires authoritative open_time (rejects tables lacking open_time with 422,
        // and succeeds with exact 0.0 daily close diff on canonical qdp-ingest event_time_us/close_time_us tables)
        let r_res = cli.post(format!("{base}/ext/quant-lab/backtests/run")).bearer_auth(TOKEN).json(&json!({"candidate_id":"no-open-ts","table_fqn":"qdp.market.bars_m3","symbol":"BTC-PERP","dsl_source":"emit { s: close - resample_closed(close, \"1D\", \"XNYS\") };"})).send().await.expect("rs");
        assert_eq!(r_res.status(), StatusCode::UNPROCESSABLE_ENTITY);
        let j_res: Value = r_res.json().await.expect("j");
        assert!(j_res["error"]["missing_fields"].to_string().contains("open_time"), "{j_res}");
        let xd: Value = cli.post(format!("{base}/ext/quant-lab/indicators/nl-draft")).bearer_auth(TOKEN).json(&json!({"name":"xnys_res","dsl_source":"emit { s: close - resample_closed(close, \"1D\", \"XNYS\") };","table_fqn":"qdp.market.xnys_ingest","symbol":"AAPL"})).send().await.expect("xd").json().await.expect("j");
        assert_eq!(xd["field_coverage"]["open_time"], true, "{xd}");
        let xpts = xd["points"].as_array().expect("pts");
        assert!(xpts.iter().filter(|p| p["holdout_masked"] == false).all(|p| p["values"]["s"].as_f64().is_some_and(|v| v.abs() < 1e-9)), "every XNYS day must seal with 0.0 diff: {xd}");
        assert_eq!(cli.post(format!("{base}/ext/quant-lab/backtests/run")).bearer_auth(TOKEN).json(&json!({"candidate_id":"spot-ok","table_fqn":"qdp.market.spot_close_only","symbol":"SPOT-BTC","asset_mode":"spot","dsl_source":"emit { m: ema(close, 5) };"})).send().await.expect("ok").status(), StatusCode::OK);

        // 3. HIGH 5: Strict 1-bar causal lag: tampering ONLY bar 24 funding_rate leaves bars 0..24 bit-identical & bar 24 pos reacts to bar 23 (long -> loses on +0.05 funding)
        let f_orig: Value = cli.post(format!("{base}/ext/quant-lab/backtests/run")).bearer_auth(TOKEN).json(&json!({"candidate_id":"fc-orig","table_fqn":"qdp.market.bars_m3","symbol":"BTC-PERP","strategy_preset":"funding_carry"})).send().await.expect("fo").json().await.expect("j");
        let f_tamp: Value = cli.post(format!("{base}/ext/quant-lab/backtests/run")).bearer_auth(TOKEN).json(&json!({"candidate_id":"fc-tamp","table_fqn":"qdp.market.bars_tamper","symbol":"BTC-PERP","strategy_preset":"funding_carry"})).send().await.expect("ft").json().await.expect("j");
        let nav_o: Vec<f64> = f_orig["backtest"]["unit_nav_series"].as_array().expect("a").iter().map(|v| v.as_f64().expect("f")).collect();
        let nav_t: Vec<f64> = f_tamp["backtest"]["unit_nav_series"].as_array().expect("a").iter().map(|v| v.as_f64().expect("f")).collect();
        assert_eq!(nav_o[..24], nav_t[..24], "pre-tamper NAVs must be bit-identical");
        assert!(nav_t[24] < nav_o[24] - 0.01, "bar 24 long pos from bar 23 must pay +0.05 funding (no same-bar lookahead): o={} t={}", nav_o[24], nav_t[24]);

        // 4. HIGH 6: Pre-supplied (receipt, ticks) enforces principal, table match, and tightened server holdout_cutoff_us
        let fam_r = format!("fam-rcpt-{}", Uuid::new_v4());
        let mut ctx = AccessRequestContext::new("researcher", WS, &fam_r);
        ctx.as_of_cutoff_us = Some(HOLDOUT_US);
        let (rcpt, bars) = gw.export_attested_bars(&ctx, "SELECT * FROM qdp.market.bars_m3 WHERE symbol = 'BTC-PERP' ORDER BY available_at ASC").await.expect("exp");
        let ticks: Vec<MarketTick> = bars.iter().map(MarketTick::from_attested_bar).collect();
        // Wrong principal (TOKEN2) -> 403
        assert_eq!(cli.post(format!("{base}/ext/quant-lab/backtests/run")).bearer_auth(TOKEN2).json(&json!({"family_id":&fam_r,"candidate_id":"r-wrong-p","table_fqn":"qdp.market.bars_m3","symbol":"BTC-PERP","strategy_preset":"buy_and_hold","receipt":&rcpt,"ticks":&ticks})).send().await.expect("wp").status(), StatusCode::FORBIDDEN);
        // Wrong table_fqn -> 403
        assert_eq!(cli.post(format!("{base}/ext/quant-lab/backtests/run")).bearer_auth(TOKEN).json(&json!({"family_id":&fam_r,"candidate_id":"r-wrong-t","table_fqn":"qdp.market.spot_close_only","symbol":"BTC-PERP","strategy_preset":"buy_and_hold","receipt":&rcpt,"ticks":&ticks})).send().await.expect("wt").status(), StatusCode::FORBIDDEN);
        // Tightened server cutoff rejects older wider receipt -> 403
        let tight_srv = spawn_quant_server(store, tmp.path(), res, gw, 0, HOLDOUT_US - 10 * BAR_US).await;
        assert_eq!(cli.post(format!("{}/ext/quant-lab/backtests/run", tight_srv.base_url())).bearer_auth(TOKEN).json(&json!({"family_id":&fam_r,"candidate_id":"r-wide","table_fqn":"qdp.market.bars_m3","symbol":"BTC-PERP","strategy_preset":"buy_and_hold","receipt":&rcpt,"ticks":&ticks})).send().await.expect("rw").status(), StatusCode::FORBIDDEN);
        tight_srv.shutdown().await;
        // Matching principal + table + cutoff -> 200 OK
        assert_eq!(cli.post(format!("{base}/ext/quant-lab/backtests/run")).bearer_auth(TOKEN).json(&json!({"family_id":&fam_r,"candidate_id":"r-ok","table_fqn":"qdp.market.bars_m3","symbol":"BTC-PERP","strategy_preset":"buy_and_hold","receipt":&rcpt,"ticks":&ticks})).send().await.expect("ok").status(), StatusCode::OK);

        srv.shutdown().await;
    })
    .await;
}

#[tokio::test]
async fn concurrent_register_freeze_and_family_adjudication_dual_backend() {
    on_every_backend("concurrency_idem", async |store| {
        let tmp = TempDir::new().expect("tmp");
        let (res, gw) = seed_market_table(store, tmp.path(), "market.bars_m3", AccessClass::Metered).await;
        let srv = spawn_quant_server(store, tmp.path(), res, gw.clone(), 0, HOLDOUT_US).await;
        let base = srv.base_url();
        let cli = Client::new();
        let sid = Uuid::new_v4().to_string();

        // 1. MEDIUM 1: 4 concurrent identical register calls -> all 200, same version=1
        let futs = (0..4).map(|_| {
            cli.post(format!("{base}/ext/quant-lab/indicators/register"))
                .bearer_auth(TOKEN)
                .json(&json!({"indicator_id":"conc_ind","dsl_source":"emit { a: ema(close, 5) };","nl_session_id":&sid}))
                .send()
        });
        let resps = futures::future::join_all(futs).await;
        let mut shs = BTreeSet::new();
        for r in resps {
            let r = r.expect("r");
            assert_eq!(r.status(), StatusCode::OK);
            let j: Value = r.json().await.expect("j");
            assert_eq!(j["version"], 1);
            shs.insert(j["spec_hash"].as_str().expect("s").to_owned());
        }
        assert_eq!(shs.len(), 1);

        // 4 concurrent distinct-DSL register calls for SAME indicator_id -> sequential versions 1..=4, zero 500s
        let sid2 = Uuid::new_v4().to_string();
        let futs2 = [3, 5, 8, 13].into_iter().map(|w| {
            cli.post(format!("{base}/ext/quant-lab/indicators/register"))
                .bearer_auth(TOKEN)
                .json(&json!({"indicator_id":"conc_ver","dsl_source":format!("emit {{ a: ema(close, {w}) }};"),"nl_session_id":&sid2}))
                .send()
        });
        let mut vers = BTreeSet::new();
        for r in futures::future::join_all(futs2).await {
            let r = r.expect("r");
            assert_eq!(r.status(), StatusCode::OK);
            let j: Value = r.json().await.expect("j");
            vers.insert(j["version"].as_i64().expect("v"));
        }
        assert_eq!(vers, BTreeSet::from([1, 2, 3, 4]));

        // 2. MEDIUM 7: 3 concurrent backtests in the SAME family -> all 200 cleanly
        let fam_c = format!("fam-conc-{}", Uuid::new_v4());
        let bt_futs = ["buy_and_hold", "momentum_trend", "mean_reversion"].into_iter().enumerate().map(|(i, p)| {
            cli.post(format!("{base}/ext/quant-lab/backtests/run"))
                .bearer_auth(TOKEN)
                .json(&json!({"family_id":&fam_c,"candidate_id":format!("c-{i}"),"table_fqn":"qdp.market.bars_m3","symbol":"BTC-PERP","strategy_preset":p}))
                .send()
        });
        let mut surv_bt = None;
        for r in futures::future::join_all(bt_futs).await {
            let r = r.expect("bt");
            assert_eq!(r.status(), StatusCode::OK);
            let j: Value = r.json().await.expect("j");
            if j["verdict"] == "SURVIVOR" && surv_bt.is_none() {
                surv_bt = Some(j);
            }
        }
        let surv = surv_bt.expect("at least one SURVIVOR");

        // 3. MEDIUM 1: 4 concurrent identical freeze calls -> all 200, same package_sha256
        let frz_futs = (0..4).map(|_| {
            cli.post(format!("{base}/ext/quant-lab/promotions/freeze"))
                .bearer_auth(TOKEN)
                .json(&json!({"strategy_id":surv["strategy_id"],"indicator_spec_hashes":[],"proof_bundle":surv["proof_bundle"]}))
                .send()
        });
        let mut pshas = BTreeSet::new();
        for r in futures::future::join_all(frz_futs).await {
            let r = r.expect("f");
            assert_eq!(r.status(), StatusCode::OK);
            let j: Value = r.json().await.expect("j");
            pshas.insert(j["package_sha256"].as_str().expect("p").to_owned());
        }
        assert_eq!(pshas.len(), 1);

        // 4. MEDIUM 7: Pre-persisted bt_result (no verdict) retried via HTTP completes idempotently (200),
        //    and re-submitting an already adjudicated trial_id returns 409 Conflict!
        let fam_r = format!("fam-retry-{}", Uuid::new_v4());
        let mut ctx = AccessRequestContext::new("researcher", WS, &fam_r);
        ctx.as_of_cutoff_us = Some(HOLDOUT_US);
        let (rcpt, bars) = gw.export_attested_bars(&ctx, "SELECT * FROM qdp.market.bars_m3 WHERE symbol = 'BTC-PERP' ORDER BY available_at ASC").await.expect("exp");
        let ticks: Vec<MarketTick> = bars.iter().map(MarketTick::from_attested_bar).collect();
        let targets: Vec<Vec<SleeveTarget>> = (0..bars.len()).map(|t| vec![SleeveTarget { sleeve_id: "preset:buy_and_hold".into(), target_qty: if t == 0 { 0.0 } else { 1.0 }, is_maker: true }]).collect();
        let pre_req = BacktestRequest {
            config: BacktestConfig { workspace_id: WS, family_id: fam_r.clone(), candidate_id: "pre-cand".into(), trial_id: Some("pre-trial-1".into()), initial_cash: 100_000.0, collateral: None, periods_per_year: 1_095.0 },
            instrument: InstrumentSpec { symbol: "BTC-PERP".into(), mode: AssetMode::LinearPerp, contract_size: 1.0, funding_interval_h: 8, margin_tiers: vec![MarginTier { max_notional: 10_000_000.0, mmr: 0.05 }], bankruptcy_fee_rate: 0.005, maker_fee_rate: 0.0002, taker_fee_rate: 0.0006, half_spread_bps: 1.5, slippage_bps: 2.0 },
            receipt: ReceiptEnvelope { receipt: rcpt.clone(), allow_holdout_ceremony: false },
            ticks: ticks.clone(),
            sleeve_targets: targets,
            protective_stops: Vec::new(),
            cash_flows: Vec::new(),
        };
        BacktestEngine::new(gw.verifying_key()).run(&pre_req, &gw.ledger(), None).await.expect("pre bt");
        let retry_ok = cli.post(format!("{base}/ext/quant-lab/backtests/run")).bearer_auth(TOKEN).json(&json!({"family_id":&fam_r,"candidate_id":"pre-cand","trial_id":"pre-trial-1","table_fqn":"qdp.market.bars_m3","symbol":"BTC-PERP","strategy_preset":"buy_and_hold","receipt":&rcpt,"ticks":&ticks})).send().await.expect("rok");
        assert_eq!(retry_ok.status(), StatusCode::OK);
        // Re-submitting already adjudicated trial_id -> 409 Conflict
        let dup_adj = cli.post(format!("{base}/ext/quant-lab/backtests/run")).bearer_auth(TOKEN).json(&json!({"family_id":&fam_r,"candidate_id":"pre-cand","trial_id":"pre-trial-1","table_fqn":"qdp.market.bars_m3","symbol":"BTC-PERP","strategy_preset":"buy_and_hold","receipt":&rcpt,"ticks":&ticks})).send().await.expect("da");
        assert_eq!(dup_adj.status(), StatusCode::CONFLICT);
        // Conflicting payload with same trial_id -> 409 Conflict
        let conf_pay = cli.post(format!("{base}/ext/quant-lab/backtests/run")).bearer_auth(TOKEN).json(&json!({"family_id":&fam_r,"candidate_id":"pre-cand","trial_id":"pre-trial-1","table_fqn":"qdp.market.bars_m3","symbol":"BTC-PERP","strategy_preset":"mean_reversion","receipt":&rcpt,"ticks":&ticks})).send().await.expect("cp");
        assert_eq!(conf_pay.status(), StatusCode::CONFLICT);

        srv.shutdown().await;
    })
    .await;
}

async fn seed_nullable_hl_table(store: &CatalogStore, dir: &Path, fqn: &str) {
    let wh = format!("file://{}/wh", dir.canonicalize().expect("canon").display());
    let comm = SqlLakeCommitter::from_pool(store.pool().clone(), "qdp", &wh);
    let f = |id, n, t| Arc::new(NestedField::optional(id, n, Type::Primitive(t)));
    let schema = IceSchema::builder()
        .with_fields([
            f(1, "id", PrimitiveType::Long),
            f(2, "symbol", PrimitiveType::String),
            f(3, "available_at", PrimitiveType::Timestamptz),
            f(4, "timestamp_us", PrimitiveType::Timestamptz),
            f(5, "open", PrimitiveType::Double),
            f(6, "high", PrimitiveType::Double),
            f(7, "low", PrimitiveType::Double),
            f(8, "close", PrimitiveType::Double),
            f(9, "volume", PrimitiveType::Double),
            f(10, "mark_close", PrimitiveType::Double),
            f(11, "mark_high", PrimitiveType::Double),
            f(12, "mark_low", PrimitiveType::Double),
            f(13, "funding_rate", PrimitiveType::Double),
        ])
        .build()
        .expect("schema");
    store
        .register_table_owner(&TableOwner {
            table_fqn: fqn.into(),
            table_owner: "qdp-worker".into(),
            access_class: AccessClass::Metered,
            pit_time_col: "available_at".into(),
            license_class: LicenseClass::SyntheticPublic,
        })
        .await
        .expect("owner");
    comm.create_table_with_sort_order(
        WriterRole::Worker,
        fqn,
        schema.clone(),
        &[],
        SortOrder::unsorted_order(),
        BTreeMap::new(),
    )
    .await
    .expect("create");
    let (_, meta) = comm.load_table(fqn).await.expect("load");
    let (mut ids, mut syms, mut avs, mut tss) = (Vec::new(), Vec::new(), Vec::new(), Vec::new());
    let (mut opens, mut highs, mut lows, mut closes, mut vols) =
        (Vec::new(), Vec::new(), Vec::new(), Vec::new(), Vec::new());
    let (mut mc, mut mh, mut ml, mut fr) = (Vec::new(), Vec::new(), Vec::new(), Vec::new());
    let mut px = 50_000.0_f64;
    for i in 0..PRE_BARS {
        let open = px;
        px = (px * (1.003 + 0.004 * ((i as f64) / 7.0).sin())).max(1.0);
        let ts = BASE_US + ((i + 1) as i64) * BAR_US;
        let (hi, lo) = (open.max(px) * 1.005, open.min(px) * 0.995);
        ids.push((i + 1) as i64);
        syms.push("BTC-PERP");
        avs.push(Some(ts));
        tss.push(Some(ts));
        opens.push(Some(open));
        highs.push((i != 10).then_some(hi));
        lows.push((i != 10).then_some(lo));
        closes.push(Some(px));
        vols.push(Some(1_000.0));
        mc.push(Some(px));
        mh.push(Some(hi));
        ml.push(Some(lo));
        fr.push(Some(0.0001));
    }
    let batch = RecordBatch::try_new(
        arrow_schema(&schema).expect("arrow"),
        vec![
            Arc::new(Int64Array::from(ids)),
            Arc::new(StringArray::from(syms)),
            Arc::new(TimestampMicrosecondArray::from(avs).with_timezone("+00:00")),
            Arc::new(TimestampMicrosecondArray::from(tss).with_timezone("+00:00")),
            Arc::new(Float64Array::from(opens)),
            Arc::new(Float64Array::from(highs)),
            Arc::new(Float64Array::from(lows)),
            Arc::new(Float64Array::from(closes)),
            Arc::new(Float64Array::from(vols)),
            Arc::new(Float64Array::from(mc)),
            Arc::new(Float64Array::from(mh)),
            Arc::new(Float64Array::from(ml)),
            Arc::new(Float64Array::from(fr)),
        ],
    )
    .expect("batch");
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

#[tokio::test]
async fn single_gateway_scan_blocks_nullable_high_low_and_cte_shadow_preview_and_anonymous_leaks() {
    on_every_backend("m34b_single_scan_plan_auth", async |store| {
        let tmp = TempDir::new().expect("tmp");
        seed_table_with_opts(store, tmp.path(), "market.bars_m3", AccessClass::Metered, None, 999_999.0).await;
        seed_table_with_opts(store, tmp.path(), "public.shadow_bars", AccessClass::Metered, None, 888_888.0).await;
        seed_table_with_opts(store, tmp.path(), "public.open_bars", AccessClass::Open, None, 777_777.0).await;
        seed_table_with_opts(store, tmp.path(), "secret.alpha_bars", AccessClass::Protected, None, 666_666.0).await;
        seed_nullable_hl_table(store, tmp.path(), "market.nullable_hl_bars").await;
        let (res, gw) = make_gw(store, tmp.path(), Some(HOLDOUT_US));
        let srv = spawn_quant_server(store, tmp.path(), res.clone(), gw.clone(), 0, HOLDOUT_US).await;
        let (base, cli) = (srv.base_url(), Client::new());

        // 1. HIGH 1 & HIGH 2: Nullable high/low rejected with 422 on BOTH server-fetch and supplied receipt+ticks;
        //    close-only succeeds with a single guarded gateway scan and ledger non_null_bar_fields proof.
        let fam_null = format!("fam-null-{}", Uuid::new_v4());
        let r_hl = cli.post(format!("{base}/ext/quant-lab/backtests/run")).bearer_auth(TOKEN).json(&json!({"family_id":&fam_null,"candidate_id":"hl-bad","table_fqn":"qdp.market.nullable_hl_bars","symbol":"BTC-PERP","dsl_source":"emit { r: high - low };"})).send().await.expect("hl");
        assert_eq!(r_hl.status(), StatusCode::UNPROCESSABLE_ENTITY);
        let j_hl: Value = r_hl.json().await.expect("j");
        assert_eq!(j_hl["error"]["type"], "InsufficientCoverage");
        let mf = j_hl["error"]["missing_fields"].to_string();
        assert!(mf.contains("high") && mf.contains("low"), "{j_hl}");

        let fam_ok = format!("fam-single-{}", Uuid::new_v4());
        let b0 = gw.query_engine().metrics_snapshot();
        let mut bctx = AccessRequestContext::new("researcher", WS, format!("base-{}", Uuid::new_v4()));
        bctx.as_of_cutoff_us = Some(HOLDOUT_US);
        let _ = gw.export_market_ohlcv_bars(&bctx, "SELECT * FROM qdp.market.nullable_hl_bars WHERE symbol = 'BTC-PERP' ORDER BY available_at ASC").await.expect("base");
        let single_kept = gw.query_engine().metrics_snapshot().delta_since(&b0).data_files_kept;
        let m0 = gw.query_engine().metrics_snapshot();
        let r_cl = cli.post(format!("{base}/ext/quant-lab/backtests/run")).bearer_auth(TOKEN).json(&json!({"family_id":&fam_ok,"candidate_id":"cl-ok","table_fqn":"qdp.market.nullable_hl_bars","symbol":"BTC-PERP","dsl_source":"emit { m: ema(close, 5) };"})).send().await.expect("cl");
        assert_eq!(r_cl.status(), StatusCode::OK);
        let dm = gw.query_engine().metrics_snapshot().delta_since(&m0);
        assert_eq!(dm.data_files_kept, single_kept, "must match single gateway scan (zero secondary scan): {dm:?}");
        let ch_ok = gw.ledger().verify_ledger_chain(WS, &fam_ok).await.expect("ch");
        let reads: Vec<_> = ch_ok.iter().filter(|e| e.kind == "read_receipt").collect();
        assert_eq!(reads.len(), 1);
        let nn_s = reads[0].payload["non_null_bar_fields"].to_string();
        assert!(nn_s.contains("close") && !nn_s.contains("high") && !nn_s.contains("low"), "{nn_s}");

        // Supplied (receipt, ticks) from nullable table MUST also reject high - low with 422, while allowing close
        let fam_sup = format!("fam-sup-{}", Uuid::new_v4());
        let mut ctx = AccessRequestContext::new("researcher", WS, &fam_sup);
        ctx.as_of_cutoff_us = Some(HOLDOUT_US);
        let (rcpt_n, bars_n) = gw.export_attested_bars(&ctx, "SELECT * FROM qdp.market.nullable_hl_bars WHERE symbol = 'BTC-PERP' ORDER BY available_at ASC").await.expect("exp");
        let ticks_n: Vec<MarketTick> = bars_n.iter().map(MarketTick::from_attested_bar).collect();
        let sup_hl = cli.post(format!("{base}/ext/quant-lab/backtests/run")).bearer_auth(TOKEN).json(&json!({"family_id":&fam_sup,"candidate_id":"sup-hl","table_fqn":"qdp.market.nullable_hl_bars","symbol":"BTC-PERP","dsl_source":"emit { r: high - low };","receipt":&rcpt_n,"ticks":&ticks_n})).send().await.expect("shl");
        assert_eq!(sup_hl.status(), StatusCode::UNPROCESSABLE_ENTITY);
        let sup_cl = cli.post(format!("{base}/ext/quant-lab/backtests/run")).bearer_auth(TOKEN).json(&json!({"family_id":&fam_sup,"candidate_id":"sup-cl","table_fqn":"qdp.market.nullable_hl_bars","symbol":"BTC-PERP","dsl_source":"emit { m: ema(close, 5) };","receipt":&rcpt_n,"ticks":&ticks_n})).send().await.expect("scl");
        assert_eq!(sup_cl.status(), StatusCode::OK);

        // Full non-null table passes high - low with exactly 1 gateway scan
        let fam_full = format!("fam-full-{}", Uuid::new_v4());
        let m1 = gw.query_engine().metrics_snapshot();
        let r_full = cli.post(format!("{base}/ext/quant-lab/backtests/run")).bearer_auth(TOKEN).json(&json!({"family_id":&fam_full,"candidate_id":"full-hl","table_fqn":"qdp.market.bars_m3","symbol":"BTC-PERP","dsl_source":"emit { r: high - low };"})).send().await.expect("rf");
        assert_eq!(r_full.status(), StatusCode::OK);
        assert_eq!(gw.query_engine().metrics_snapshot().delta_since(&m1).data_files_kept, single_kept);

        // 2. HIGH 3: Non-recursive CTE shadowing a physical metered table MUST be blocked (403 REST + isError MCP)
        for bad_sql in [
            "WITH shadow_bars AS (SELECT AVG(close) AS a FROM shadow_bars) SELECT * FROM shadow_bars",
            "WITH bars_m3 AS (SELECT AVG(close) AS a FROM qdp.market.bars_m3) SELECT * FROM bars_m3",
            "WITH c AS (SELECT close FROM shadow_bars) SELECT AVG(close) FROM c",
            "SELECT close FROM qdp.public.open_bars WHERE close > (SELECT AVG(close) FROM shadow_bars)",
        ] {
            let r1 = cli.post(format!("{base}/ext/quant-lab/sql/execute")).bearer_auth(TOKEN).json(&json!({"sql": bad_sql})).send().await.expect("r1");
            assert_eq!(r1.status(), StatusCode::FORBIDDEN, "REST must block CTE shadow `{bad_sql}`");
            let r2: Value = cli.post(format!("{base}/mcp")).bearer_auth(TOKEN).json(&json!({"jsonrpc":"2.0","id":11,"method":"tools/call","params":{"name":"preview_query","arguments":{"sql":bad_sql}}})).send().await.expect("r2").json().await.expect("j");
            assert_eq!(r2["result"]["isError"], true, "MCP must block CTE shadow `{bad_sql}`");
        }
        // Positive controls: raw sampling on shadow_bars & CTE agg on open_bars still succeed
        let ok_raw = cli.post(format!("{base}/ext/quant-lab/sql/execute")).bearer_auth(TOKEN).json(&json!({"sql":"SELECT symbol, available_at, close FROM shadow_bars ORDER BY available_at DESC LIMIT 5"})).send().await.expect("ok");
        assert_eq!(ok_raw.status(), StatusCode::OK);
        let ok_open_cte = cli.post(format!("{base}/ext/quant-lab/sql/execute")).bearer_auth(TOKEN).json(&json!({"sql":"WITH open_bars AS (SELECT AVG(close) AS a FROM open_bars) SELECT * FROM open_bars"})).send().await.expect("oc");
        assert_eq!(ok_open_cte.status(), StatusCode::OK);

        // 3. HIGH 4: Anonymous access to research artifacts returns 401 and /catalog strips all research fields
        let sid = Uuid::new_v4().to_string();
        let canary_prompt = "SECRET_ALPHA_HYPOTHESIS_CANARY_M34B";
        let reg: Value = cli.post(format!("{base}/ext/quant-lab/indicators/register")).bearer_auth(TOKEN).json(&json!({"indicator_id":"secret_ind","dsl_source":VALID_DSL,"nl_session_id":&sid,"nl_prompt_raw":canary_prompt})).send().await.expect("reg").json().await.expect("j");
        let sh = reg["spec_hash"].as_str().expect("sh").to_owned();
        let bt_s: Value = cli.post(format!("{base}/ext/quant-lab/backtests/run")).bearer_auth(TOKEN).json(&json!({"nl_session_id":&sid,"candidate_id":"cand-sec","strategy_id":"strat-sec","table_fqn":"qdp.market.bars_m3","symbol":"BTC-PERP","indicator_spec_hash":&sh})).send().await.expect("bs").json().await.expect("j");
        assert_eq!(bt_s["verdict"], "SURVIVOR");
        let fam_s = format!("nl-session-{sid}");
        for url in [
            format!("{base}/ext/quant-lab/indicators"),
            format!("{base}/ext/quant-lab/ledger/families"),
            format!("{base}/ext/quant-lab/ledger/families/{fam_s}"),
            format!("{base}/ext/quant-lab/promotions"),
        ] {
            assert_eq!(cli.get(&url).send().await.expect("u").status(), StatusCode::UNAUTHORIZED, "anon GET {url}");
            assert_eq!(cli.get(&url).bearer_auth("bad-token").send().await.expect("u2").status(), StatusCode::UNAUTHORIZED, "bad token GET {url}");
            assert_eq!(cli.get(&url).bearer_auth(TOKEN).send().await.expect("u3").status(), StatusCode::OK, "auth GET {url}");
        }
        assert_eq!(cli.post(format!("{base}/ext/quant-lab/cleanroom/verify-proof")).json(&json!({"proof_bundle":bt_s["proof_bundle"]})).send().await.expect("vp").status(), StatusCode::UNAUTHORIZED);
        let vp_ok: Value = cli.post(format!("{base}/ext/quant-lab/cleanroom/verify-proof")).bearer_auth(TOKEN).json(&json!({"proof_bundle":bt_s["proof_bundle"]})).send().await.expect("vp2").json().await.expect("j");
        assert_eq!(vp_ok["valid"], true);
        let anon_cat: Value = cli.get(format!("{base}/ext/quant-lab/catalog")).send().await.expect("ac").json().await.expect("j");
        assert_eq!(anon_cat["authenticated"], false);
        assert!(anon_cat.get("indicators").is_none(), "anon catalog must strip indicators: {anon_cat}");
        let anon_s = anon_cat.to_string();
        for leak in [canary_prompt, "rolling_zscore", &sh, &sid, "alpha_bars"] {
            assert!(!anon_s.contains(leak), "anon catalog leaked `{leak}`: {anon_s}");
        }

        // 4. HIGH 1 (Round 2): Pre-verdict immutable trial_intent + idempotent recovery across active portfolio change + 409 on identity tamper
        let sid_rec = Uuid::new_v4().to_string();
        let fam_rec = format!("nl-session-{sid_rec}");
        let reg_rec: Value = cli.post(format!("{base}/ext/quant-lab/indicators/register")).bearer_auth(TOKEN).json(&json!({"indicator_id":"rec_ind","dsl_source":VALID_DSL,"nl_session_id":&sid_rec})).send().await.expect("rrg").json().await.expect("j");
        let sh_rec = reg_rec["spec_hash"].as_str().expect("shr").to_owned();
        let mut rctx = AccessRequestContext::new("researcher", WS, &fam_rec);
        rctx.as_of_cutoff_us = Some(HOLDOUT_US);
        let (rcpt_r, bars_r) = gw.export_attested_bars(&rctx, "SELECT * FROM qdp.market.bars_m3 WHERE symbol = 'BTC-PERP' ORDER BY available_at ASC").await.expect("er");
        let ticks_r: Vec<MarketTick> = bars_r.iter().map(MarketTick::from_attested_bar).collect();
        let rec_body = json!({"nl_session_id":&sid_rec,"candidate_id":"rec-cand","strategy_id":"rec-strat","trial_id":"rec-trial-1","table_fqn":"qdp.market.bars_m3","symbol":"BTC-PERP","strategy_preset":"buy_and_hold","receipt":&rcpt_r,"ticks":&ticks_r});
        let first: Value = cli.post(format!("{base}/ext/quant-lab/backtests/run")).bearer_auth(TOKEN).json(&rec_body).send().await.expect("f1").json().await.expect("j");
        assert_eq!(first["verdict"], "SURVIVOR");
        // Run a second trial BEFORE any active package is frozen (original basis: bootstrap_empty_active_portfolio)
        let fam_rec2 = format!("fam-rec2-{}", Uuid::new_v4());
        let mut rctx2 = AccessRequestContext::new("researcher", WS, &fam_rec2);
        rctx2.as_of_cutoff_us = Some(HOLDOUT_US);
        let (rcpt_r2, bars_r2) = gw.export_attested_bars(&rctx2, "SELECT * FROM qdp.market.bars_m3 WHERE symbol = 'BTC-PERP' ORDER BY available_at ASC").await.expect("er2");
        let ticks_r2: Vec<MarketTick> = bars_r2.iter().map(MarketTick::from_attested_bar).collect();
        let rec_body2 = json!({"family_id":&fam_rec2,"candidate_id":"rec-cand-2","strategy_id":"rec-strat-2","trial_id":"rec-trial-2","table_fqn":"qdp.market.bars_m3","symbol":"BTC-PERP","strategy_preset":"buy_and_hold","receipt":&rcpt_r2,"ticks":&ticks_r2});
        let first2: Value = cli.post(format!("{base}/ext/quant-lab/backtests/run")).bearer_auth(TOKEN).json(&rec_body2).send().await.expect("f2").json().await.expect("j");
        assert_eq!(first2["verdict"], "SURVIVOR");
        assert_eq!(first2["orthogonal_basis"]["basis_mode"], "bootstrap_empty_active_portfolio");
        let ctrl_before = store.query_i64("SELECT COUNT(*) FROM access_trial_ledger WHERE family_id = '__qdp_lord_controller__'").await.expect("cb");
        let vsha = first["verdict_entry_sha256"].as_str().expect("vsha");
        let vsha2 = first2["verdict_entry_sha256"].as_str().expect("vsha2");
        store.execute_sql(&format!("DELETE FROM lineage_edges WHERE relation = 'trial_provenance' AND src_id IN ('{vsha}', '{vsha2}')")).await.expect("del prov");
        assert_eq!(cli.post(format!("{base}/ext/quant-lab/promotions/freeze")).bearer_auth(TOKEN).json(&json!({"strategy_id":"rec-strat","indicator_spec_hashes":[],"proof_bundle":first["proof_bundle"]})).send().await.expect("f409").status(), StatusCode::CONFLICT);
        // Same trial_id + same BacktestRequest with tampered strategy_id, signal_threshold (config_sha256), or indicator_spec_hash MUST return 409 Conflict
        let mut tamp_strat = rec_body.clone();
        tamp_strat["strategy_id"] = json!("hijacked-strat");
        assert_eq!(cli.post(format!("{base}/ext/quant-lab/backtests/run")).bearer_auth(TOKEN).json(&tamp_strat).send().await.expect("ts").status(), StatusCode::CONFLICT);
        let mut tamp_cfg = rec_body.clone();
        tamp_cfg["signal_threshold"] = json!(0.0001);
        assert_eq!(cli.post(format!("{base}/ext/quant-lab/backtests/run")).bearer_auth(TOKEN).json(&tamp_cfg).send().await.expect("tc").status(), StatusCode::CONFLICT);
        let mut tamp_ind = rec_body.clone();
        tamp_ind["indicator_spec_hash"] = json!(&sh_rec);
        assert_eq!(cli.post(format!("{base}/ext/quant-lab/backtests/run")).bearer_auth(TOKEN).json(&tamp_ind).send().await.expect("ti").status(), StatusCode::CONFLICT);
        // Recover rec-trial-1 and freeze it, changing workspace active portfolio from [] -> [pkg_rec1]
        let rec_resp = cli.post(format!("{base}/ext/quant-lab/backtests/run")).bearer_auth(TOKEN).json(&rec_body).send().await.expect("rr");
        assert_eq!(rec_resp.status(), StatusCode::OK, "recovery must return 200");
        let rec_j: Value = rec_resp.json().await.expect("rj");
        assert_eq!(rec_j["verdict_entry_sha256"], first["verdict_entry_sha256"]);
        assert_eq!(rec_j["lord"]["step"], first["lord"]["step"]);
        assert_eq!(rec_j["lord"]["wealth_after"], first["lord"]["wealth_after"]);
        let frz_rec = cli.post(format!("{base}/ext/quant-lab/promotions/freeze")).bearer_auth(TOKEN).json(&json!({"strategy_id":"rec-strat","indicator_spec_hashes":[],"strategy_code_sha256":rec_j["strategy_code_sha256"],"config_sha256":rec_j["config_sha256"],"proof_bundle":rec_j["proof_bundle"]})).send().await.expect("frz");
        assert_eq!(frz_rec.status(), StatusCode::OK);
        // Now recover rec-trial-2 AFTER active portfolio changed: MUST return 200 with original proof_bundle & original basis ([]), 0 LORD++ spend
        let rec2_resp = cli.post(format!("{base}/ext/quant-lab/backtests/run")).bearer_auth(TOKEN).json(&rec_body2).send().await.expect("rr2");
        assert_eq!(rec2_resp.status(), StatusCode::OK, "recovery after portfolio change must return 200");
        let rec2_j: Value = rec2_resp.json().await.expect("rj2");
        assert_eq!(rec2_j["verdict_entry_sha256"], first2["verdict_entry_sha256"]);
        assert_eq!(rec2_j["proof_bundle"], first2["proof_bundle"]);
        assert_eq!(rec2_j["orthogonal_basis"], first2["orthogonal_basis"]);
        assert!(rec2_j["orthogonal"].is_null());
        let ctrl_after = store.query_i64("SELECT COUNT(*) FROM access_trial_ledger WHERE family_id = '__qdp_lord_controller__'").await.expect("ca");
        assert_eq!(ctrl_before, ctrl_after, "LORD++ controller must not double-spend on recovery");
        // Recovered provenance faithfully kept basis [], so freezing rec-trial-2 against the newer active portfolio is properly rejected (409)
        assert_eq!(cli.post(format!("{base}/ext/quant-lab/promotions/freeze")).bearer_auth(TOKEN).json(&json!({"strategy_id":"rec-strat-2","indicator_spec_hashes":[],"strategy_code_sha256":rec2_j["strategy_code_sha256"],"config_sha256":rec2_j["config_sha256"],"proof_bundle":rec2_j["proof_bundle"]})).send().await.expect("frz2").status(), StatusCode::CONFLICT);
        // Once provenance is restored, re-submitting either completed trial_id returns 409 Conflict
        assert_eq!(cli.post(format!("{base}/ext/quant-lab/backtests/run")).bearer_auth(TOKEN).json(&rec_body).send().await.expect("d409").status(), StatusCode::CONFLICT);
        assert_eq!(cli.post(format!("{base}/ext/quant-lab/backtests/run")).bearer_auth(TOKEN).json(&rec_body2).send().await.expect("d409_2").status(), StatusCode::CONFLICT);

        // 5. MEDIUM 1 (Round 2): Tightening open_bars -> metered is immediately enforced on the exact same plan in query_preview_stream, REST, and MCP
        let fam_pv = format!("fam-pv-{}", Uuid::new_v4());
        let mut pctx = AccessRequestContext::new("researcher", WS, &fam_pv);
        pctx.as_of_cutoff_us = Some(HOLDOUT_US);
        let agg_sql = "SELECT AVG(close) AS a FROM qdp.public.open_bars";
        assert!(gw.query_preview_stream(&pctx, agg_sql).await.is_ok(), "open table agg allowed before tightening");
        store.register_table_owner(&TableOwner { table_fqn: "qdp.public.open_bars".into(), table_owner: "qdp-ingest".into(), access_class: AccessClass::Metered, pit_time_col: "available_at".into(), license_class: LicenseClass::SyntheticPublic }).await.expect("tighten");
        assert!(matches!(gw.query_preview_stream(&pctx, agg_sql).await, Err(AccessError::PermissionDenied(_))), "query_preview_stream must block agg immediately after open -> metered");
        assert_eq!(cli.post(format!("{base}/ext/quant-lab/sql/execute")).bearer_auth(TOKEN).json(&json!({"sql": agg_sql, "family_id": &fam_pv})).send().await.expect("pv_r").status(), StatusCode::FORBIDDEN);
        let pv_m: Value = cli.post(format!("{base}/mcp")).bearer_auth(TOKEN).json(&json!({"jsonrpc":"2.0","id":12,"method":"tools/call","params":{"name":"preview_query","arguments":{"sql":agg_sql,"family_id":&fam_pv}}})).send().await.expect("pv_m").json().await.expect("j");
        assert_eq!(pv_m["result"]["isError"], true);
        assert!(gw.ledger().verify_ledger_chain(WS, &fam_pv).await.expect("ch_pv").is_empty(), "blocked preview queries must not append read_receipt");
        let (pv_rcpt, _) = gw.query_preview_stream(&pctx, "SELECT symbol, available_at, close FROM qdp.public.open_bars ORDER BY available_at DESC LIMIT 3").await.expect("raw ok");
        assert!(pv_rcpt.seq >= 1 && pv_rcpt.ledger_entry_sha256.is_some());

        srv.shutdown().await;
    })
    .await;
}

#[tokio::test]
async fn pre_verdict_failure_retry_preserves_write_once_trial_intent_across_portfolio_changes() {
    on_every_backend("m34c_write_once_intent", async |store| {
        let tmp = TempDir::new().expect("tmp");
        seed_table_with_opts(store, tmp.path(), "market.bars_m3", AccessClass::Metered, None, 999_999.0).await;
        let (res, gw) = make_gw(store, tmp.path(), Some(HOLDOUT_US));
        let srv = spawn_quant_server(store, tmp.path(), res.clone(), gw.clone(), 0, HOLDOUT_US).await;
        let (base, cli, is_pg) = (srv.base_url(), Client::new(), store.backend_name() == "postgres");

        // 1. Inject pre-verdict DB failure ONLY for candidate_id = 'fail-cand' so signed empty-portfolio trial_intent persists with 0 verdict / 0 LORD++
        if is_pg {
            store.execute_sql("CREATE FUNCTION fn_fail_target_verdict() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN IF NEW.kind = 'verdict' AND NEW.candidate_id = 'fail-cand' THEN RAISE EXCEPTION 'injected pre-verdict failure'; END IF; RETURN NEW; END; $$").await.expect("pg fn");
            store.execute_sql("CREATE TRIGGER trg_fail_target_verdict BEFORE INSERT ON access_trial_ledger FOR EACH ROW EXECUTE FUNCTION fn_fail_target_verdict()").await.expect("pg trg");
        } else {
            store.execute_sql("CREATE TRIGGER trg_fail_target_verdict BEFORE INSERT ON access_trial_ledger WHEN NEW.kind = 'verdict' AND NEW.candidate_id = 'fail-cand' BEGIN SELECT RAISE(ABORT, 'injected pre-verdict failure'); END").await.expect("sq trg");
        }
        let fam_t = format!("fam-wo-{}", Uuid::new_v4());
        let mut ctx = AccessRequestContext::new("researcher", WS, &fam_t);
        ctx.as_of_cutoff_us = Some(HOLDOUT_US);
        let (rcpt, bars) = gw.export_attested_bars(&ctx, "SELECT * FROM qdp.market.bars_m3 WHERE symbol = 'BTC-PERP' ORDER BY available_at ASC").await.expect("exp");
        let ticks: Vec<MarketTick> = bars.iter().map(MarketTick::from_attested_bar).collect();
        let body = json!({"family_id":&fam_t,"candidate_id":"fail-cand","strategy_id":"fail-strat","trial_id":"fail-trial-1","table_fqn":"qdp.market.bars_m3","symbol":"BTC-PERP","strategy_preset":"buy_and_hold","receipt":&rcpt,"ticks":&ticks});
        let r_fail = cli.post(format!("{base}/ext/quant-lab/backtests/run")).bearer_auth(TOKEN).json(&body).send().await.expect("rf");
        assert_eq!(r_fail.status(), StatusCode::INTERNAL_SERVER_ERROR);
        if is_pg {
            store.execute_sql("DROP TRIGGER trg_fail_target_verdict ON access_trial_ledger").await.expect("dt");
            store.execute_sql("DROP FUNCTION fn_fail_target_verdict()").await.expect("df");
        } else {
            store.execute_sql("DROP TRIGGER trg_fail_target_verdict").await.expect("dt");
        }
        assert_eq!(store.query_i64("SELECT COUNT(*) FROM access_trial_ledger WHERE family_id = '__qdp_lord_controller__'").await.expect("c0"), 0);
        assert_eq!(store.query_i64("SELECT COUNT(*) FROM access_trial_ledger WHERE kind = 'verdict'").await.expect("v0"), 0);
        let iq_empty = format!("SELECT COUNT(*) FROM lineage_edges WHERE relation = 'trial_intent' AND src_id = '{fam_t}' AND dst_id = 'fail-trial-1' AND CAST(metadata_json AS TEXT) LIKE '%bootstrap_empty_active_portfolio%'");
        assert_eq!(store.query_i64(&iq_empty).await.expect("i1"), 1, "signed empty-portfolio trial_intent must exist before verdict");

        // 2. Tampering strategy_id or config_sha256 before verdict MUST return 409 Conflict without touching DB intent
        let mut bad_strat = body.clone();
        bad_strat["strategy_id"] = json!("tampered-strat");
        assert_eq!(cli.post(format!("{base}/ext/quant-lab/backtests/run")).bearer_auth(TOKEN).json(&bad_strat).send().await.expect("bs").status(), StatusCode::CONFLICT);
        let mut bad_cfg = body.clone();
        bad_cfg["signal_threshold"] = json!(0.0001);
        assert_eq!(cli.post(format!("{base}/ext/quant-lab/backtests/run")).bearer_auth(TOKEN).json(&bad_cfg).send().await.expect("bc").status(), StatusCode::CONFLICT);

        // 3. Another normal trial runs and freezes into active portfolio (identical buy_and_hold returns!)
        let fam_inc = format!("fam-inc-{}", Uuid::new_v4());
        let inc_bt: Value = cli.post(format!("{base}/ext/quant-lab/backtests/run")).bearer_auth(TOKEN).json(&json!({"family_id":&fam_inc,"candidate_id":"inc-cand","strategy_id":"inc-strat","table_fqn":"qdp.market.bars_m3","symbol":"BTC-PERP","strategy_preset":"buy_and_hold"})).send().await.expect("ib").json().await.expect("j");
        assert_eq!(inc_bt["verdict"], "SURVIVOR");
        let inc_frz = cli.post(format!("{base}/ext/quant-lab/promotions/freeze")).bearer_auth(TOKEN).json(&json!({"strategy_id":"inc-strat","indicator_spec_hashes":[],"strategy_code_sha256":inc_bt["strategy_code_sha256"],"config_sha256":inc_bt["config_sha256"],"proof_bundle":inc_bt["proof_bundle"]})).send().await.expect("if");
        assert_eq!(inc_frz.status(), StatusCode::OK);
        assert_eq!(store.query_i64("SELECT COUNT(*) FROM access_trial_ledger WHERE family_id = '__qdp_lord_controller__'").await.expect("c1"), 1);

        // 4. Retry exact original request: MUST return 200 using the write-once empty-portfolio intent (NOT overwritten by active incumbent!), 1 verdict, total 2 LORD++ rows
        let retry_resp = cli.post(format!("{base}/ext/quant-lab/backtests/run")).bearer_auth(TOKEN).json(&body).send().await.expect("rr");
        assert_eq!(retry_resp.status(), StatusCode::OK);
        let retried: Value = retry_resp.json().await.expect("rj");
        assert_eq!(retried["verdict"], "SURVIVOR");
        assert_eq!(retried["orthogonal_basis"]["basis_mode"], "bootstrap_empty_active_portfolio");
        assert_eq!(retried["orthogonal_basis"]["incumbent_package_shas"], json!([]));
        assert!(retried["orthogonal"].is_null() && retried["proof_bundle"]["orthogonal_summary"].is_null());
        assert_eq!(store.query_i64(&format!("SELECT COUNT(*) FROM access_trial_ledger WHERE family_id = '{fam_t}' AND kind = 'verdict'")).await.expect("vt"), 1);
        assert_eq!(store.query_i64("SELECT COUNT(*) FROM access_trial_ledger WHERE family_id = '__qdp_lord_controller__'").await.expect("c2"), 2);
        assert_eq!(store.query_i64(&iq_empty).await.expect("i1_after"), 1, "original empty-portfolio trial_intent must never be overwritten");
        assert_eq!(store.query_i64(&format!("SELECT COUNT(*) FROM lineage_edges WHERE relation = 'trial_intent' AND src_id = '{fam_t}' AND dst_id = 'fail-trial-1'")).await.expect("itot"), 1);

        // 5. Post-verdict provenance recovery still reproduces byte-for-byte identical ProofBundle & original empty basis with 0 LORD++ spend; bad signature returns 403
        let vsha = retried["verdict_entry_sha256"].as_str().expect("vsha");
        store.execute_sql(&format!("DELETE FROM lineage_edges WHERE relation = 'trial_provenance' AND src_id = '{vsha}'")).await.expect("dp");
        let rec: Value = cli.post(format!("{base}/ext/quant-lab/backtests/run")).bearer_auth(TOKEN).json(&body).send().await.expect("rec").json().await.expect("j");
        assert_eq!(rec["proof_bundle"], retried["proof_bundle"]);
        assert_eq!(rec["orthogonal_basis"], retried["orthogonal_basis"]);
        assert_eq!(store.query_i64("SELECT COUNT(*) FROM access_trial_ledger WHERE family_id = '__qdp_lord_controller__'").await.expect("c2b"), 2);
        store.execute_sql(&format!("DELETE FROM lineage_edges WHERE relation = 'trial_provenance' AND src_id = '{vsha}'")).await.expect("dp2");
        let bad_sig_sql = if is_pg {
            format!("UPDATE lineage_edges SET metadata_json = jsonb_set(metadata_json, '{{signature_hex}}', '\"00\"'::jsonb) WHERE relation = 'trial_intent' AND src_id = '{fam_t}' AND dst_id = 'fail-trial-1'")
        } else {
            format!("UPDATE lineage_edges SET metadata_json = json_set(metadata_json, '$.signature_hex', '00') WHERE relation = 'trial_intent' AND src_id = '{fam_t}' AND dst_id = 'fail-trial-1'")
        };
        store.execute_sql(&bad_sig_sql).await.expect("bsig");
        assert_eq!(cli.post(format!("{base}/ext/quant-lab/backtests/run")).bearer_auth(TOKEN).json(&body).send().await.expect("f403").status(), StatusCode::FORBIDDEN);

        // 6. Round 2 MEDIUM: With active frozen incumbent, cross-instance JudgeConfig drift (periods_per_year 252 -> 365) MUST 409 before verdict/LORD++ spend; original 252 instance succeeds and recovers byte-for-byte identical ProofBundle
        let mut jcfg_b = JudgeConfig { dsr_threshold: 0.50, ..Default::default() };
        jcfg_b.orthogonal.periods_per_year = 365.0;
        let srv_b = spawn_quant_server_with_judge(store, tmp.path(), res, gw.clone(), 0, HOLDOUT_US, jcfg_b).await;
        let base_b = srv_b.base_url();
        if is_pg {
            store.execute_sql("CREATE FUNCTION fn_fail_cfg_verdict() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN IF NEW.kind = 'verdict' AND NEW.candidate_id = 'cfg-cand' THEN RAISE EXCEPTION 'injected cfg verdict failure'; END IF; RETURN NEW; END; $$").await.expect("pg fn2");
            store.execute_sql("CREATE TRIGGER trg_fail_cfg_verdict BEFORE INSERT ON access_trial_ledger FOR EACH ROW EXECUTE FUNCTION fn_fail_cfg_verdict()").await.expect("pg trg2");
        } else {
            store.execute_sql("CREATE TRIGGER trg_fail_cfg_verdict BEFORE INSERT ON access_trial_ledger WHEN NEW.kind = 'verdict' AND NEW.candidate_id = 'cfg-cand' BEGIN SELECT RAISE(ABORT, 'injected cfg verdict failure'); END").await.expect("sq trg2");
        }
        let fam_cfg = format!("fam-cfg-{}", Uuid::new_v4());
        let mut ctx_c = AccessRequestContext::new("researcher", WS, &fam_cfg);
        ctx_c.as_of_cutoff_us = Some(HOLDOUT_US);
        let (rcpt_c, bars_c) = gw.export_attested_bars(&ctx_c, "SELECT * FROM qdp.market.bars_m3 WHERE symbol = 'BTC-PERP' ORDER BY available_at ASC").await.expect("exp_c");
        let ticks_c: Vec<MarketTick> = bars_c.iter().map(MarketTick::from_attested_bar).collect();
        let cfg_body = json!({"family_id":&fam_cfg,"candidate_id":"cfg-cand","strategy_id":"cfg-strat","trial_id":"cfg-trial-1","table_fqn":"qdp.market.bars_m3","symbol":"BTC-PERP","strategy_preset":"momentum_trend","receipt":&rcpt_c,"ticks":&ticks_c});
        assert_eq!(cli.post(format!("{base}/ext/quant-lab/backtests/run")).bearer_auth(TOKEN).json(&cfg_body).send().await.expect("cf").status(), StatusCode::INTERNAL_SERVER_ERROR);
        if is_pg {
            store.execute_sql("DROP TRIGGER trg_fail_cfg_verdict ON access_trial_ledger").await.expect("dt2");
            store.execute_sql("DROP FUNCTION fn_fail_cfg_verdict()").await.expect("df2");
        } else {
            store.execute_sql("DROP TRIGGER trg_fail_cfg_verdict").await.expect("dt2");
        }
        assert_eq!(store.query_i64(&format!("SELECT COUNT(*) FROM access_trial_ledger WHERE family_id = '{fam_cfg}' AND kind = 'verdict'")).await.expect("vc0"), 0);
        assert_eq!(store.query_i64("SELECT COUNT(*) FROM access_trial_ledger WHERE family_id = '__qdp_lord_controller__'").await.expect("c2c"), 2);
        // Instance B (365 annualization) MUST reject with 409 Conflict, 0 verdict, 0 LORD++ spend
        assert_eq!(cli.post(format!("{base_b}/ext/quant-lab/backtests/run")).bearer_auth(TOKEN).json(&cfg_body).send().await.expect("cb409").status(), StatusCode::CONFLICT);
        assert_eq!(store.query_i64(&format!("SELECT COUNT(*) FROM access_trial_ledger WHERE family_id = '{fam_cfg}' AND kind = 'verdict'")).await.expect("vc0b"), 0);
        assert_eq!(store.query_i64("SELECT COUNT(*) FROM access_trial_ledger WHERE family_id = '__qdp_lord_controller__'").await.expect("c2d"), 2);
        // Instance A (252 annualization) succeeds and post-verdict recovery matches ProofBundle byte-for-byte
        let ok_cfg: Value = cli.post(format!("{base}/ext/quant-lab/backtests/run")).bearer_auth(TOKEN).json(&cfg_body).send().await.expect("ca200").json().await.expect("cj");
        assert_eq!(ok_cfg["orthogonal_basis"]["basis_mode"], "active_portfolio_incumbents");
        assert!(ok_cfg["orthogonal"]["orthogonal_sharpe_delta"].as_f64().expect("osd").abs() > 1e-6);
        assert_eq!(ok_cfg["proof_bundle"]["orthogonal_summary"], ok_cfg["orthogonal"]);
        assert_eq!(store.query_i64(&format!("SELECT COUNT(*) FROM access_trial_ledger WHERE family_id = '{fam_cfg}' AND kind = 'verdict'")).await.expect("vc1"), 1);
        assert_eq!(store.query_i64("SELECT COUNT(*) FROM access_trial_ledger WHERE family_id = '__qdp_lord_controller__'").await.expect("c3"), 3);
        let cfg_vsha = ok_cfg["verdict_entry_sha256"].as_str().expect("cvsha");
        store.execute_sql(&format!("DELETE FROM lineage_edges WHERE relation = 'trial_provenance' AND src_id = '{cfg_vsha}'")).await.expect("dpc");
        let rec_cfg: Value = cli.post(format!("{base}/ext/quant-lab/backtests/run")).bearer_auth(TOKEN).json(&cfg_body).send().await.expect("rc200").json().await.expect("rcj");
        assert_eq!(rec_cfg["proof_bundle"], ok_cfg["proof_bundle"]);
        assert_eq!(store.query_i64("SELECT COUNT(*) FROM access_trial_ledger WHERE family_id = '__qdp_lord_controller__'").await.expect("c3b"), 3);

        srv_b.shutdown().await;
        srv.shutdown().await;
    })
    .await;
}

/// Visual 2x browser verification harness (no-op unless `QDP_QUANT_DEMO_MODE` is set).
#[tokio::test]
async fn serve_quant_visual_demo() {
    if std::env::var("QDP_QUANT_DEMO_MODE").is_err() {
        return;
    }
    let dir = TempDir::new().expect("tmp");
    let url = format!("sqlite://{}?mode=rwc", dir.path().join("demo.db").display());
    let store = CatalogStore::connect(&url).await.expect("sqlite");
    store.run_migrations().await.expect("mig");
    store
        .apply_migrations(&QUANT_APPS_MIGRATIONS)
        .await
        .expect("qmig");
    let (res, gw) =
        seed_market_table(&store, dir.path(), "market.bars_m3", AccessClass::Metered).await;
    let port: u16 = std::env::var("QDP_QUANT_DEMO_PORT")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(0);
    let srv = spawn_quant_server(&store, dir.path(), res, gw, port, HOLDOUT_US).await;
    let base = srv.base_url();
    let cli = Client::new();
    let sid = "0195b200-1111-7222-8333-444455556666";
    // Pre-seed registered indicator -> real indicator-backed SURVIVOR -> authoritative freeze & promote -> active incumbent comparison
    let reg: Value = cli.post(format!("{base}/ext/quant-lab/indicators/register")).bearer_auth(TOKEN).json(&json!({"indicator_id":"trend_regime_z","dsl_source":VALID_DSL,"nl_session_id":sid,"nl_prompt_raw":"EMA 8/21 趋势通道 + 20 周期 Z-Score + 离散体制色带"})).send().await.expect("reg").json().await.expect("j");
    let sh = reg["spec_hash"].as_str().expect("sh").to_owned();
    let bt1: Value = cli.post(format!("{base}/ext/quant-lab/backtests/run")).bearer_auth(TOKEN).json(&json!({"nl_session_id":sid,"candidate_id":"btc-trend-alpha-v1","strategy_id":"btc-trend-alpha-v1","table_fqn":"qdp.market.bars_m3","symbol":"BTC-PERP","indicator_spec_hash":&sh})).send().await.expect("bt1").json().await.expect("j");
    assert_eq!(bt1["verdict"], "SURVIVOR", "demo bt1={bt1}");
    let frz: Value = cli.post(format!("{base}/ext/quant-lab/promotions/freeze")).bearer_auth(TOKEN).json(&json!({"strategy_id":"btc-trend-alpha-v1","indicator_spec_hashes":[&sh],"strategy_code_sha256":bt1["strategy_code_sha256"],"config_sha256":bt1["config_sha256"],"proof_bundle":bt1["proof_bundle"]})).send().await.expect("frz").json().await.expect("j");
    assert_eq!(frz["lifecycle_stage"], "frozen", "demo frz={frz}");
    let _ = cli
        .post(format!("{base}/ext/quant-lab/indicators/{sh}/promote"))
        .bearer_auth(TOKEN)
        .json(&json!({"package_sha256":frz["package_sha256"]}))
        .send()
        .await
        .expect("prom");
    let _ = cli.post(format!("{base}/ext/quant-lab/backtests/run")).bearer_auth(TOKEN).json(&json!({"nl_session_id":sid,"candidate_id":"btc-momentum-v2","table_fqn":"qdp.market.bars_m3","symbol":"BTC-PERP","strategy_preset":"momentum_trend"})).send().await.expect("bt2");
    println!("QDP_QUANT_DEMO_URL={base}");
    let _ = tokio::signal::ctrl_c().await;
    srv.shutdown().await;
}
