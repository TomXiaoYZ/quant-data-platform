//! [M3-4] Dual-backend (SQLite + PG16) contract tests for Query & Indicator IDE, Strategy Lab,
//! physical holdout masking, `nl_session_id -> family_id` binding, `LORD++ / DSR / BigRational`
//! adjudication, `PromotionPackage` export, and quant MCP tools.
#![cfg(feature = "quant-suite")]

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use arrow::array::{Float64Array, Int64Array, RecordBatch, StringArray, TimestampMicrosecondArray};
use ed25519_dalek::SigningKey;
use qdp_access::{AccessGateway, GatewayConfig};
use qdp_api::{PlatformApiBuilder, PlatformApiConfig, RuntimeHealth, spawn_platform_server};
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
use qdp_trial_judge::JudgeConfig;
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
const VALID_DSL: &str = "let fast = ema(close, 8);\nlet slow = ema(close, 21);\nlet z = rolling_zscore(close, 20);\nlet regime = if_else(fast > slow, \"BULL_TREND\", if_else(z < -0.5, \"BEAR_TREND\", \"RANGE\"));\nemit { ema_fast: fast, ema_slow: slow, zscore: z, regime: regime };";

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
        .max_connections(12)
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

async fn seed_market_table(
    store: &CatalogStore,
    dir: &Path,
    fqn: &str,
    access: AccessClass,
) -> (ObjectStoreResolver, AccessGateway) {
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

    let mut ids = Vec::new();
    let mut syms = Vec::new();
    let mut avs = Vec::new();
    let mut tss = Vec::new();
    let mut opens = Vec::new();
    let mut highs = Vec::new();
    let mut lows = Vec::new();
    let mut closes = Vec::new();
    let mut vols = Vec::new();
    let mut m_closes = Vec::new();
    let mut m_highs = Vec::new();
    let mut m_lows = Vec::new();
    let mut fundings = Vec::new();

    for (sym, base_px, drift, phase, pre_cnt) in [
        ("BTC-PERP", 62_000.0_f64, 0.0045_f64, 0.0_f64, PRE_BARS),
        ("ETH-PERP", 3_200.0_f64, 0.0032_f64, 1.1_f64, PRE_BARS - 20),
    ] {
        let mut px = base_px;
        for i in 0..pre_cnt {
            let open = px;
            let cyc = (2.0 * std::f64::consts::PI * (i as f64) / 28.0 + phase).sin();
            let ret = drift + 0.007 * cyc;
            px = (px * (1.0 + ret)).max(1.0);
            let ts = BASE_US + ((i + 1) as i64) * BAR_US;
            let hi = open.max(px) * 1.006;
            let lo = open.min(px) * 0.994;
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
            fundings.push(0.0001 * cyc);
        }
        // Post-holdout canary bars (999_999.0): MUST be physically masked to null / dropped.
        for j in 1..=12 {
            let ts = HOLDOUT_US + (j as i64) * BAR_US;
            ids.push((ids.len() + 1) as i64);
            syms.push(sym);
            avs.push(Some(ts));
            tss.push(Some(ts));
            opens.push(999_999.0);
            highs.push(999_999.5);
            lows.push(999_998.5);
            closes.push(999_999.0);
            vols.push(999_999.0);
            m_closes.push(999_999.0);
            m_highs.push(999_999.5);
            m_lows.push(999_998.5);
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

    let res = ObjectStoreResolver::new();
    let eng =
        QueryEngine::try_new(QueryEngineConfig::with_spill_dir(dir), res.clone()).expect("eng");
    let mut cfg = GatewayConfig::new("qdp", SigningKey::from_bytes(&[7u8; 32]), [9u8; 32])
        .with_basic_credential("research", "pw", "researcher", TOKEN);
    cfg.holdout_cutoff_us = Some(HOLDOUT_US);
    let gw = AccessGateway::new(store.clone(), eng, cfg);
    (res, gw)
}

async fn spawn_quant_server(
    store: &CatalogStore,
    dir: &Path,
    res: ObjectStoreResolver,
    gw: AccessGateway,
    port: u16,
) -> qdp_api::PlatformServerHandle {
    let mut api_cfg = PlatformApiConfig::new(
        "qdp",
        format!("file://{}/wh", dir.display()),
        "http://127.0.0.1:50051",
    );
    api_cfg.default_workspace_id = WS;
    let ops = Arc::new(WebOpsExtension::new(
        store.clone(),
        res.clone(),
        gw.clone(),
        WebOpsConfig::new("qdp"),
    ));
    let jcfg = JudgeConfig {
        dsr_threshold: 0.50,
        ..Default::default()
    };
    let qcfg = QuantLabConfig::new("qdp", WS, SigningKey::from_bytes(&[11u8; 32]))
        .with_holdout_cutoff_us(HOLDOUT_US)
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
async fn draft_indicator_runs_under_300ms_and_physically_masks_holdout_window() {
    on_every_backend("draft_holdout", async |store| {
        let tmp = TempDir::new().expect("tmp");
        let (res, gw) = seed_market_table(store, tmp.path(), "market.bars_m3", AccessClass::Metered).await;
        let srv = spawn_quant_server(store, tmp.path(), res, gw, 0).await;
        let base = srv.base_url();
        let cli = Client::new();

        // 1. Guarded SQL returns verified ReadReceiptV2 and physically drops post-holdout 999_999.0 rows
        let sql_res: Value = cli
            .post(format!("{base}/ext/quant-lab/sql/execute"))
            .json(&json!({
                "sql": "SELECT symbol, available_at, close FROM qdp.market.bars_m3 WHERE symbol = 'BTC-PERP' ORDER BY available_at DESC LIMIT 10"
            }))
            .send()
            .await
            .expect("sql")
            .json()
            .await
            .expect("sql json");
        assert_eq!(sql_res["receipt"]["verified"], true);
        assert!(sql_res["receipt"]["ledger_entry_sha256"].is_string());
        let rows_str = sql_res["rows"].to_string();
        assert!(
            !rows_str.contains("999999"),
            "post-holdout canary leaked in SQL rows: {rows_str}"
        );

        // 2. Market candles physically mask holdout slots to null with holdout_masked: true
        let c_resp = cli
            .get(format!("{base}/ext/quant-lab/market/candles?table_fqn=qdp.market.bars_m3&symbol=BTC-PERP"))
            .send()
            .await
            .expect("candles");
        assert_eq!(c_resp.status(), StatusCode::OK);
        let c_json: Value = c_resp.json().await.expect("c json");
        assert!(
            !c_json["candles"].to_string().contains("999999"),
            "post-holdout canary leaked in candles: {}",
            c_json["candles"]
        );
        assert_eq!(c_json["visible_count"], PRE_BARS);
        assert!(c_json["holdout_masked_count"].as_u64().unwrap_or(0) > 0);
        let masked_candles: Vec<&Value> = c_json["candles"]
            .as_array()
            .expect("candles")
            .iter()
            .filter(|c| c["holdout_masked"] == true)
            .collect();
        assert!(!masked_candles.is_empty());
        assert!(masked_candles.iter().all(|c| c["open"].is_null() && c["close"].is_null()));

        // 3. Draft in-memory fold < 300ms, zero DB writes, physically masked holdout points
        let draft_resp = cli
            .post(format!("{base}/ext/quant-lab/indicators/nl-draft"))
            .json(&json!({
                "name": "trend_regime_draft",
                "dsl_source": VALID_DSL,
                "table_fqn": "qdp.market.bars_m3",
                "symbol": "BTC-PERP"
            }))
            .send()
            .await
            .expect("draft");
        assert_eq!(draft_resp.status(), StatusCode::OK);
        let draft: Value = draft_resp.json().await.expect("draft json");
        assert_eq!(draft["lifecycle_state"], "draft");
        assert_eq!(draft["holdout_masked"], true);
        let fold_ms = draft["fold_elapsed_ms"].as_f64().expect("fold_ms");
        assert!(fold_ms < 300.0, "draft fold exceeded 300ms: {fold_ms}");
        let pts = draft["points"].as_array().expect("points");
        let masked_pts: Vec<&Value> = pts.iter().filter(|p| p["holdout_masked"] == true).collect();
        assert!(!masked_pts.is_empty());
        assert!(masked_pts.iter().all(|p| p["values"].is_null()));
        assert!(pts.iter().any(|p| p["values"]["regime"].is_string()));
        assert_eq!(
            store.query_i64("SELECT COUNT(*) FROM indicator_specs").await.expect("cnt"),
            0,
            "draft must not write indicator_specs"
        );

        // 4. Static lookahead expressions return exact E_T_* diagnostic codes
        for (bad_dsl, expected_code) in [
            ("emit { x: lead(close, 1) };", "E_T_LAG"),
            ("emit { x: lag(close, -2) };", "E_T_LAG"),
            ("emit { x: mean(close) };", "E_T_NO_GLOBAL"),
        ] {
            let r = cli
                .post(format!("{base}/ext/quant-lab/indicators/nl-draft"))
                .json(&json!({
                    "dsl_source": bad_dsl,
                    "table_fqn": "qdp.market.bars_m3",
                    "symbol": "BTC-PERP"
                }))
                .send()
                .await
                .expect("bad draft");
            assert_eq!(r.status(), StatusCode::BAD_REQUEST);
            let b: Value = r.json().await.expect("err json");
            assert_eq!(b["error"]["diagnostic_code"], expected_code, "{b}");
        }

        srv.shutdown().await;
    })
    .await;
}

#[tokio::test]
async fn nl_session_binds_family_id_and_accumulates_lord_wealth_across_backtests_and_mcp() {
    on_every_backend("session_lord_mcp", async |store| {
        let tmp = TempDir::new().expect("tmp");
        let (res, gw) =
            seed_market_table(store, tmp.path(), "market.bars_m3", AccessClass::Metered).await;
        let srv = spawn_quant_server(store, tmp.path(), res, gw, 0).await;
        let base = srv.base_url();
        let cli = Client::new();
        let session_id = "0195b200-1111-7222-8333-444455556666";
        let expected_fam = format!("nl-session-{session_id}");

        // 1. Register indicator v1 under nl_session_id -> full 3-axis audit + checkpoint equivalence
        let reg1: Value = cli
            .post(format!("{base}/ext/quant-lab/indicators/register"))
            .json(&json!({
                "indicator_id": "trend_regime_v1",
                "dsl_source": VALID_DSL,
                "nl_session_id": session_id,
                "nl_prompt_raw": "EMA 8/21 trend + regime tag"
            }))
            .send()
            .await
            .expect("reg1")
            .json()
            .await
            .expect("reg1 json");
        assert_eq!(reg1["lifecycle_state"], "registered");
        assert_eq!(reg1["family_id"], expected_fam);
        assert_eq!(reg1["causal_audit"]["checkpoint_equivalence_passed"], true);
        let spec_hash = reg1["spec_hash"].as_str().expect("spec_hash").to_owned();

        // Attempting to rebind same nl_session_id to a different family_id MUST fail
        let hijack = cli
            .post(format!("{base}/ext/quant-lab/indicators/register"))
            .json(&json!({
                "indicator_id": "renamed_counter_reset",
                "dsl_source": VALID_DSL,
                "nl_session_id": session_id,
                "family_id": "fresh-clean-family"
            }))
            .send()
            .await
            .expect("hijack");
        assert_eq!(hijack.status(), StatusCode::BAD_REQUEST);

        // 2. Backtest #1 via REST with incumbent_returns -> ReadReceiptV2 + bt_attempt/bt_result + BigRational orthogonal gate
        let incumbent: Vec<f64> = (0..PRE_BARS)
            .map(|i| 0.001 * ((i as f64) * 0.37).cos())
            .collect();
        let bt1: Value = cli
            .post(format!("{base}/ext/quant-lab/backtests/run"))
            .json(&json!({
                "nl_session_id": session_id,
                "candidate_id": "cand-buy-hold",
                "table_fqn": "qdp.market.bars_m3",
                "symbol": "BTC-PERP",
                "strategy_preset": "buy_and_hold",
                "incumbent_returns": [incumbent]
            }))
            .send()
            .await
            .expect("bt1")
            .json()
            .await
            .expect("bt1 json");
        assert_eq!(bt1["family_id"], expected_fam);
        assert_eq!(bt1["stats"]["trials_in_family"], 1);
        assert_eq!(bt1["lord"]["step"], 1);
        assert_eq!(bt1["orthogonal"]["exact_orthogonality_verified"], true);
        assert_eq!(bt1["verdict"], "SURVIVOR", "bt1={bt1}");

        // 3. Verify /mcp lists all 3 quant tools + 5 core tools
        let mcp_list: Value = cli
            .post(format!("{base}/mcp"))
            .json(&json!({"jsonrpc": "2.0", "id": 1, "method": "tools/list"}))
            .send()
            .await
            .expect("mcp list")
            .json()
            .await
            .expect("mcp list json");
        let tool_names: Vec<&str> = mcp_list["result"]["tools"]
            .as_array()
            .expect("tools")
            .iter()
            .filter_map(|t| t["name"].as_str())
            .collect();
        for required in [
            "indicator.compile_and_audit",
            "backtest.evaluate_trial",
            "cleanroom.verify_proof",
            "preview_query",
        ] {
            assert!(
                tool_names.contains(&required),
                "missing MCP tool `{required}`: {tool_names:?}"
            );
        }

        // 4. Backtest #2 via /mcp under SAME nl_session_id -> accumulates trials_in_family=2, lord.step=2
        let mcp_bt2: Value = cli
            .post(format!("{base}/mcp"))
            .bearer_auth(TOKEN)
            .json(&json!({
                "jsonrpc": "2.0",
                "id": 2,
                "method": "tools/call",
                "params": {
                    "name": "backtest.evaluate_trial",
                    "arguments": {
                        "nl_session_id": session_id,
                        "candidate_id": "cand-momentum-v2",
                        "table_fqn": "qdp.market.bars_m3",
                        "symbol": "BTC-PERP",
                        "strategy_preset": "momentum_trend"
                    }
                }
            }))
            .send()
            .await
            .expect("mcp bt2")
            .json()
            .await
            .expect("mcp bt2 json");
        assert_eq!(mcp_bt2["result"]["isError"], false, "{mcp_bt2}");
        let bt2 = &mcp_bt2["result"]["structuredContent"];
        assert_eq!(bt2["family_id"], expected_fam);
        assert_eq!(bt2["stats"]["trials_in_family"], 2);
        assert!(bt2["stats"]["n_eff"].as_f64().expect("neff") >= 1.0);
        assert_eq!(bt2["lord"]["step"], 2);

        // 4b. Codex P1 regressions:
        // (a) Registered indicator enforces its stored session-family lock (rejects forged family_id / other session)
        let bad_fam = cli
            .post(format!("{base}/ext/quant-lab/backtests/run"))
            .json(&json!({
                "family_id": "forged-fresh-family",
                "candidate_id": "cand-forged-fam",
                "table_fqn": "qdp.market.bars_m3",
                "symbol": "BTC-PERP",
                "strategy_preset": "indicator_signal",
                "indicator_spec_hash": &spec_hash
            }))
            .send()
            .await
            .expect("bad fam");
        assert_eq!(bad_fam.status(), StatusCode::FORBIDDEN);

        // (b) Backtesting an indicator referencing unattested bar fields (`open` / `volume`) is rejected (400) rather than fabricated
        let unattested = cli
            .post(format!("{base}/ext/quant-lab/backtests/run"))
            .json(&json!({
                "nl_session_id": session_id,
                "candidate_id": "cand-unattested-open",
                "table_fqn": "qdp.market.bars_m3",
                "symbol": "BTC-PERP",
                "strategy_preset": "indicator_signal",
                "dsl_source": "emit { body: close - open };"
            }))
            .send()
            .await
            .expect("unattested");
        assert_eq!(unattested.status(), StatusCode::BAD_REQUEST);

        // (b2) Backtesting an external-data indicator (`asof(...)`) is rejected (400) rather than silently folded with NoAsOf
        let ext_ctx = cli
            .post(format!("{base}/ext/quant-lab/backtests/run"))
            .json(&json!({
                "nl_session_id": session_id,
                "candidate_id": "cand-unpopulated-asof",
                "table_fqn": "qdp.market.bars_m3",
                "symbol": "BTC-PERP",
                "strategy_preset": "indicator_signal",
                "dsl_source": "emit { eps_sig: asof(fundamentals.eps) };"
            }))
            .send()
            .await
            .expect("ext ctx");
        assert_eq!(ext_ctx.status(), StatusCode::BAD_REQUEST);

        // (b3) Re-registering the same indicator spec under a DIFFERENT nl_session_id is rejected (403)
        let other_session = Uuid::new_v4().to_string();
        let dup_other = cli
            .post(format!("{base}/ext/quant-lab/indicators/register"))
            .json(&json!({
                "indicator_id": "trend_regime_v1",
                "dsl_source": VALID_DSL,
                "nl_session_id": other_session,
                "audit_mode": "fast"
            }))
            .send()
            .await
            .expect("dup other");
        assert_eq!(dup_other.status(), StatusCode::FORBIDDEN);

        // (c) Backtest #3 using registered indicator (omitting session/family -> auto-bound to locked family)
        // on ETH-PERP (different return-series length than BTC-PERP) passes all committed series to judge cleanly
        let bt3_resp = cli
            .post(format!("{base}/ext/quant-lab/backtests/run"))
            .json(&json!({
                "candidate_id": "cand-eth-mixed-len",
                "table_fqn": "qdp.market.bars_m3",
                "symbol": "ETH-PERP",
                "strategy_preset": "indicator_signal",
                "indicator_spec_hash": &spec_hash
            }))
            .send()
            .await
            .expect("bt3");
        assert_eq!(bt3_resp.status(), StatusCode::OK);
        let bt3: Value = bt3_resp.json().await.expect("bt3 json");
        assert_eq!(bt3["family_id"], expected_fam);
        assert_eq!(bt3["indicator_spec_hash"], spec_hash);
        assert_eq!(bt3["stats"]["trials_in_family"], 3);
        assert_eq!(bt3["lord"]["step"], 3);

        // 5. MCP indicator.compile_and_audit rejects lookahead & accepts causal IR
        let mcp_bad_ir: Value = cli
            .post(format!("{base}/mcp"))
            .json(&json!({
                "jsonrpc": "2.0",
                "id": 3,
                "method": "tools/call",
                "params": {
                    "name": "indicator.compile_and_audit",
                    "arguments": { "dsl_source": "emit { x: lead(close, 1) };" }
                }
            }))
            .send()
            .await
            .expect("mcp bad ir")
            .json()
            .await
            .expect("json");
        assert_eq!(mcp_bad_ir["result"]["isError"], true);
        assert!(
            mcp_bad_ir["result"]["content"][0]["text"]
                .as_str()
                .unwrap_or("")
                .contains("E_T_LAG")
        );

        // 6. Freeze SURVIVOR PromotionPackage -> persisted in promotion_packages, verified via MCP cleanroom.verify_proof, unlocks promote
        let freeze: Value = cli
            .post(format!("{base}/ext/quant-lab/promotions/freeze"))
            .json(&json!({
                "strategy_id": "strat-btc-trend-alpha",
                "indicator_spec_hashes": [&spec_hash],
                "proof_bundle": bt1["proof_bundle"]
            }))
            .send()
            .await
            .expect("freeze")
            .json()
            .await
            .expect("freeze json");
        assert_eq!(freeze["lifecycle_stage"], "frozen");
        assert_eq!(freeze["proof_verified"], true);
        let pkg_sha = freeze["package_sha256"]
            .as_str()
            .expect("pkg_sha")
            .to_owned();
        assert_eq!(pkg_sha.len(), 64);

        let verify_ok: Value = cli
            .post(format!("{base}/mcp"))
            .json(&json!({
                "jsonrpc": "2.0",
                "id": 4,
                "method": "tools/call",
                "params": {
                    "name": "cleanroom.verify_proof",
                    "arguments": { "proof_bundle": bt1["proof_bundle"] }
                }
            }))
            .send()
            .await
            .expect("verify ok")
            .json()
            .await
            .expect("json");
        assert_eq!(verify_ok["result"]["structuredContent"]["valid"], true);

        let mut tampered = bt1["proof_bundle"].clone();
        tampered["verdict"] = json!("REJECTED");
        let verify_bad: Value = cli
            .post(format!("{base}/mcp"))
            .json(&json!({
                "jsonrpc": "2.0",
                "id": 5,
                "method": "tools/call",
                "params": {
                    "name": "cleanroom.verify_proof",
                    "arguments": { "proof_bundle": tampered }
                }
            }))
            .send()
            .await
            .expect("verify bad")
            .json()
            .await
            .expect("json");
        assert_eq!(verify_bad["result"]["structuredContent"]["valid"], false);

        // Promote referenced indicator after frozen PromotionPackage exists
        let prom: Value = cli
            .post(format!(
                "{base}/ext/quant-lab/indicators/{spec_hash}/promote"
            ))
            .json(&json!({ "package_sha256": pkg_sha }))
            .send()
            .await
            .expect("promote")
            .json()
            .await
            .expect("promote json");
        assert_eq!(prom["lifecycle_state"], "promoted");

        // Family ledger API returns full verified chain + LORD++ trajectory
        let fams: Value = cli
            .get(format!("{base}/ext/quant-lab/ledger/families"))
            .send()
            .await
            .expect("fams")
            .json()
            .await
            .expect("fams json");
        assert_eq!(fams["lord"]["current_step"], 3);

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
    let srv = spawn_quant_server(&store, dir.path(), res, gw, port).await;
    let base = srv.base_url();
    let cli = Client::new();
    let sid = "0195b200-1111-7222-8333-444455556666";
    // Pre-seed registered indicator + 2 backtests + 1 frozen PromotionPackage for rich visual screenshots
    let reg: Value = cli
        .post(format!("{base}/ext/quant-lab/indicators/register"))
        .json(&json!({
            "indicator_id": "trend_regime_z",
            "dsl_source": VALID_DSL,
            "nl_session_id": sid,
            "nl_prompt_raw": "EMA 8/21 趋势通道 + 20 周期 Z-Score + 离散体制色带"
        }))
        .send()
        .await
        .expect("reg")
        .json()
        .await
        .expect("json");
    let spec_hash = reg["spec_hash"].as_str().expect("sh").to_owned();
    let inc: Vec<f64> = (0..PRE_BARS)
        .map(|i| 0.001 * ((i as f64) * 0.37).cos())
        .collect();
    let bt1: Value = cli
        .post(format!("{base}/ext/quant-lab/backtests/run"))
        .json(&json!({
            "nl_session_id": sid,
            "candidate_id": "btc-trend-alpha-v1",
            "table_fqn": "qdp.market.bars_m3",
            "symbol": "BTC-PERP",
            "strategy_preset": "buy_and_hold",
            "incumbent_returns": [inc]
        }))
        .send()
        .await
        .expect("bt1")
        .json()
        .await
        .expect("json");
    let _ = cli
        .post(format!("{base}/ext/quant-lab/backtests/run"))
        .json(&json!({
            "nl_session_id": sid,
            "candidate_id": "btc-momentum-v2",
            "table_fqn": "qdp.market.bars_m3",
            "symbol": "BTC-PERP",
            "strategy_preset": "momentum_trend"
        }))
        .send()
        .await
        .expect("bt2");
    let freeze: Value = cli
        .post(format!("{base}/ext/quant-lab/promotions/freeze"))
        .json(&json!({
            "strategy_id": "btc-trend-alpha-v1",
            "indicator_spec_hashes": [&spec_hash],
            "proof_bundle": bt1["proof_bundle"]
        }))
        .send()
        .await
        .expect("freeze")
        .json()
        .await
        .expect("json");
    let _ = cli
        .post(format!(
            "{base}/ext/quant-lab/indicators/{spec_hash}/promote"
        ))
        .json(&json!({ "package_sha256": freeze["package_sha256"] }))
        .send()
        .await
        .expect("promote");
    println!("QDP_QUANT_DEMO_URL={base}");
    let _ = tokio::signal::ctrl_c().await;
    srv.shutdown().await;
}
