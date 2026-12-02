//! Unity Catalog 双后端集成测试：同一套断言先跑临时文件 SQLite，再在设置了 `QDP_TEST_PG_URL` 时
//! 跑 PostgreSQL 16（每个测试使用独立临时数据库，结束后删除）。

use std::str::FromStr;

use qdp_control::catalog_store::{
    AccessClass, ConnectorRegistration, InstrumentMapping, InstrumentVersion, KillOrder,
    LineageEdge, LineageNode, TableOwner,
};
use qdp_control::{CatalogError, QuantAppsError, UnityCatalogStore};
use qdp_core::{InstrumentId, LicenseClass, TimestampUs};
use rust_decimal::Decimal;
use serde_json::json;
use uuid::Uuid;

const WS: Uuid = Uuid::from_u128(0x0b1c_2d3e_4f50_4a6b_8c7d_9e0f_1a2b_3c4d);
const T0: i64 = 1_704_067_200_000_000; // 2024-01-01T00:00:00Z
const HOUR: i64 = 3_600_000_000;
const TS: &str = "'2024-01-01T00:00:00.000000Z'";

async fn on_every_backend(test: &str, check: impl AsyncFn(&UnityCatalogStore)) {
    let dir = tempfile::tempdir().expect("tempdir");
    let url = format!("sqlite://{}", dir.path().join("catalog.db").display());
    let sqlite = UnityCatalogStore::connect(&url)
        .await
        .expect("sqlite connect");
    sqlite.run_migrations().await.expect("sqlite migrations");
    check(&sqlite).await;
    sqlite.close().await;

    let Ok(pg_url) = std::env::var("QDP_TEST_PG_URL") else {
        eprintln!("QDP_TEST_PG_URL unset: PostgreSQL leg of `{test}` skipped");
        return;
    };
    let db = format!("qdp_it_{test}");
    let (base, _) = pg_url
        .rsplit_once('/')
        .expect("QDP_TEST_PG_URL names a database");
    let admin = UnityCatalogStore::connect(&pg_url)
        .await
        .expect("pg admin connect");
    let drop_db = format!("DROP DATABASE IF EXISTS {db} WITH (FORCE)");
    admin.execute_sql(&drop_db).await.expect("drop stale db");
    admin
        .execute_sql(&format!("CREATE DATABASE {db}"))
        .await
        .expect("create db");
    let pg = UnityCatalogStore::connect(&format!("{base}/{db}"))
        .await
        .expect("pg connect");
    assert_eq!(pg.backend_name(), "postgres");
    pg.run_migrations().await.expect("pg migrations");
    check(&pg).await;
    pg.close().await;
    admin.execute_sql(&drop_db).await.expect("drop db");
    admin.close().await;
}

async fn count(s: &UnityCatalogStore, table: &str) -> i64 {
    s.query_i64(&format!("SELECT COUNT(*) FROM {table}"))
        .await
        .expect("count")
}

fn dec(s: &str) -> Decimal {
    Decimal::from_str(s).expect("decimal literal")
}

fn aapl(id: i64, from: i64, available: i64, tick: &str) -> InstrumentVersion {
    InstrumentVersion {
        workspace_id: WS,
        instrument_id: InstrumentId(id),
        venue: "xnas".into(),
        asset_class: "equity".into(),
        symbol: "AAPL".into(),
        base_asset: None,
        quote_asset: "USD".into(),
        settle_asset: "USD".into(),
        calendar_id: "XNYS".into(),
        contract_size: dec("1"),
        tick_size: dec(tick),
        qty_step: dec("1"),
        min_order_qty: dec("1"),
        min_notional_usd: dec("0"),
        max_leverage: dec("1.0"),
        funding_interval_h: None,
        copy_trading_eligible: None,
        margin_tiers_json: json!([]),
        fee_tiers_json: json!([{"tier": 0, "taker_bps": 1.5}]),
        status: "active".into(),
        license_class: LicenseClass::SyntheticPublic,
        listed_at: Some(TimestampUs(-315_619_200_000_000)), // 1960-01-01：早于 Unix 纪元也可往返
        delisted_at: None,
        effective_from: TimestampUs(from),
        effective_to: None,
        available_at: TimestampUs(available),
        source_batch: format!("batch-{from}"),
    }
}

#[tokio::test]
async fn migrations_apply_cleanly_on_sqlite_and_postgres() {
    on_every_backend("migrations", async |s| {
        s.run_migrations().await.expect("re-running migrations is a no-op");
        assert_eq!(count(s, "_qdp_platform_migrations").await, 1);
        assert_eq!(count(s, "_qdp_quant_apps_migrations").await, 1);
        let (h, h2) = ("a".repeat(64), "b".repeat(64));
        let rows = [
            ("iceberg_tables", "(catalog_name, table_namespace, table_name, metadata_location, iceberg_type) \
              VALUES ('qdp', 'bronze', 'bars_1m', 'file:///lake/v1.metadata.json', 'TABLE')".to_owned()),
            ("iceberg_namespace_properties", "VALUES ('qdp', 'bronze', 'owner', 'qdp-runner')".to_owned()),
            ("instrument_master_scd2", format!("(workspace_id, instrument_id, venue, asset_class, symbol, \
              calendar_id, status, license_class, effective_from, available_at, source_batch) \
              VALUES ('{WS}', 42, 'xnas', 'equity', 'AAPL', 'XNYS', 'active', 'synthetic_public', {TS}, {TS}, 'b1')")),
            ("instrument_mappings", format!("(workspace_id, research_inst_id, exec_inst_id, conversion_mode, \
              fixed_multiplier, effective_from, available_at) VALUES ('{WS}', 42, 43, 'fixed_multiplier', '2.5', {TS}, {TS})")),
            ("connector_registry", format!("(connector_id, workspace_id, kind, plugin_entrypoint, license_class) \
              VALUES ('synthetic', '{WS}', 'batch', 'qdp_connectors::synthetic', 'synthetic_public')")),
            ("catalog_table_owners", "(table_fqn, table_owner) VALUES ('qdp.bronze.bars_1m', 'qdp-runner')".to_owned()),
            ("stream_watermarks", format!("(venue, symbol, interval_code, sealed_upto, health_state) \
              VALUES ('binance', 'BTCUSDT', '1m', {TS}, 'HEALTHY')")),
            ("bar_revisions", format!("(venue, symbol, interval_code, open_time, old_content_sha256, \
              new_content_sha256, old_ohlcv_json, new_ohlcv_json) \
              VALUES ('binance', 'BTCUSDT', '1m', {TS}, '{h}', '{h2}', '{{\"c\":1}}', '{{\"c\":2}}')")),
            ("indicator_specs", format!("(spec_hash, workspace_id, indicator_id, version, tier, lifecycle_state, \
              input_schema_json, output_schema_json, warmup_bars, causal_audit_json) \
              VALUES ('{h}', '{WS}', 'sma_20', 1, 'L1_DSL', 'registered', '{{}}', '{{}}', 20, '{{}}')")),
            ("lineage_edges", format!("(workspace_id, src_kind, src_id, dst_kind, dst_id, relation) \
              VALUES ('{WS}', 'table', 'qdp.bronze.bars_1m', 'indicator', '{h}', 'feeds')")),
            ("access_trial_ledger", format!("(entry_sha256, workspace_id, family_id, seq, kind, verdict, recorded_at) \
              VALUES ('{h}', '{WS}', 'fam-1', 1, 'evaluation', 'SURVIVOR', {TS})")),
            ("promotion_packages", format!("(package_sha256, workspace_id, package_id, strategy_id, \
              strategy_code_sha256, config_sha256, indicator_hashes_json, trial_verdict_sha256, lifecycle_stage, \
              package_payload_json) VALUES ('{h}', '{WS}', 'pkg-1', 's1', '{h}', '{h}', '[]', '{h}', 'frozen', '{{}}')")),
            ("kill_orders_log", format!("(nonce, workspace_id, target_scope, action, signer_method, credential_id, \
              signature_b64, issued_at, expires_at) \
              VALUES (1, '{WS}', 'account:paper', 'HALT_NEW', 'offline_cli_ed25519', 'cred-1', 'c2ln', {TS}, {TS})")),
        ];
        assert_eq!(rows.len(), 13, "2 Iceberg catalog tables + 11 governance tables");
        for (table, values) in &rows {
            s.execute_sql(&format!("INSERT INTO {table} {values}")).await.expect(table);
            assert_eq!(count(s, table).await, 1, "{table} on {}", s.backend_name());
        }

        // 外键：晋级包必须指向已存在的试验账本条目（SQLite 侧依赖 foreign_keys = ON）。
        let orphan = format!("INSERT INTO promotion_packages (package_sha256, workspace_id, package_id, \
            strategy_id, strategy_code_sha256, config_sha256, indicator_hashes_json, trial_verdict_sha256, \
            lifecycle_stage, package_payload_json) \
            VALUES ('{h2}', '{WS}', 'pkg-2', 's1', '{h}', '{h}', '[]', '{h2}', 'frozen', '{{}}')");
        assert!(s.execute_sql(&orphan).await.is_err(), "FK on {}", s.backend_name());
        // CHECK 枚举与复合主键。
        let bad_state = "INSERT INTO stream_watermarks (venue, symbol, interval_code, health_state) \
            VALUES ('binance', 'ETHUSDT', '1m', 'BROKEN')";
        assert!(s.execute_sql(bad_state).await.is_err());
        let dup_pk = "INSERT INTO stream_watermarks (venue, symbol, interval_code) VALUES ('binance', 'BTCUSDT', '1m')";
        assert!(s.execute_sql(dup_pk).await.is_err());
    })
    .await;
}

#[tokio::test]
async fn scd2_instrument_evolution_closes_prior_version_atomically() {
    on_every_backend("scd2", async |s| {
        let (t1, t2, t3) = (T0, T0 + 24 * HOUR, T0 + 72 * HOUR);
        s.upsert_instrument_version(&aapl(7, t1, t1, "0.01")).await.expect("v1");
        // v2 于 t2 生效，但到 t2 + 1h 才被系统获知：此前的时点查询看不到 v2，也看不到 v1 被关闭。
        s.upsert_instrument_version(&aapl(7, t2, t2 + HOUR, "0.005")).await.expect("v2");

        let as_of = |t: i64| s.get_instrument_as_of(WS, "xnas", "AAPL", TimestampUs(t));
        assert_eq!(as_of(t1 - 1).await.expect("query"), None);
        let unknown_yet = as_of(t2 + HOUR / 2).await.expect("query").expect("v1 still current");
        assert_eq!((unknown_yet.tick_size, unknown_yet.effective_to), (dec("0.01"), None));
        let v2 = as_of(t2 + 2 * HOUR).await.expect("query").expect("v2 visible");
        assert_eq!(v2, aapl(7, t2, t2 + HOUR, "0.005"));

        // v3 提前 12h 公告：公告后、生效前的时点能看到 v2 已在同一事务里被关闭到 t3。
        s.upsert_instrument_version(&aapl(7, t3, t3 - 12 * HOUR, "0.02")).await.expect("v3");
        let announced = as_of(t3 - 6 * HOUR).await.expect("query").expect("v2 closing");
        assert_eq!((announced.tick_size, announced.effective_to), (dec("0.005"), Some(TimestampUs(t3))));
        assert_eq!(as_of(t3).await.expect("query").map(|v| v.tick_size), Some(dec("0.02")));

        let drift = s.upsert_instrument_version(&aapl(8, t3 + HOUR, t3 + HOUR, "0.01")).await;
        assert!(matches!(drift, Err(CatalogError::InstrumentIdDrift { active: 7, proposed: 8, .. })));
        let same_point = s.upsert_instrument_version(&aapl(7, t3, t3 + HOUR, "0.01")).await;
        assert!(matches!(same_point, Err(CatalogError::Scd2Conflict(_))));
        let backdated = s.upsert_instrument_version(&aapl(7, t2 + HOUR, t3 + HOUR, "0.01")).await;
        assert!(matches!(backdated, Err(CatalogError::Scd2Conflict(_))));

        // 关闭旧版本后插入新版本失败（asset_class CHECK）时，整笔事务回滚，v3 仍是活跃版本。
        let mut bad = aapl(7, t3 + 3 * HOUR, t3 + 3 * HOUR, "0.01");
        bad.asset_class = "bond".into();
        assert!(matches!(s.upsert_instrument_version(&bad).await, Err(CatalogError::Database(_))));
        let open = "SELECT COUNT(*) FROM instrument_master_scd2 WHERE effective_to IS NULL";
        assert_eq!(s.query_i64(open).await.expect("open rows"), 1);
        let current = as_of(t3 + 4 * HOUR).await.expect("query").expect("v3");
        assert_eq!((current.tick_size, current.effective_to), (dec("0.02"), None));

        let bad_license = format!("INSERT INTO instrument_master_scd2 (workspace_id, instrument_id, venue, \
            asset_class, symbol, calendar_id, status, license_class, effective_from, available_at, source_batch) \
            VALUES ('{WS}', 9, 'xnas', 'equity', 'MSFT', 'XNYS', 'active', 'leaked_vendor', {TS}, {TS}, 'b')");
        assert!(s.execute_sql(&bad_license).await.is_err());
        // 部分唯一索引：同一标的或同一 (venue, symbol) 不允许出现第二条活跃版本（兜住首次并发写入）。
        for (id, symbol) in [(7, "AAPL.X"), (99, "AAPL")] {
            let second_active = format!("INSERT INTO instrument_master_scd2 (workspace_id, instrument_id, venue, \
                asset_class, symbol, calendar_id, status, effective_from, available_at, source_batch) \
                VALUES ('{WS}', {id}, 'xnas', 'equity', '{symbol}', 'XNYS', 'active', \
                '2030-01-01T00:00:00.000000Z', '2030-01-01T00:00:00.000000Z', 'race')");
            assert!(s.execute_sql(&second_active).await.is_err(), "{id}/{symbol}");
        }
        assert_eq!(count(s, "instrument_master_scd2").await, 3);
    })
    .await;
}

#[tokio::test]
async fn scd2_symbol_rename_hides_superseded_ticker_once_known() {
    on_every_backend("scd2_rename", async |s| {
        let perp = |symbol: &str, from: i64, available: i64| InstrumentVersion {
            venue: "binance".into(),
            asset_class: "linear_perp".into(),
            symbol: symbol.into(),
            base_asset: Some(symbol.trim_end_matches("USDT").into()),
            quote_asset: "USDT".into(),
            settle_asset: "USDT".into(),
            calendar_id: "CRYPTO_24X7".into(),
            min_notional_usd: dec("5"),
            max_leverage: dec("50"),
            funding_interval_h: Some(8),
            copy_trading_eligible: Some(true),
            margin_tiers_json: json!([{"notional_usd": 50000, "mmr": "0.01"}]),
            ..aapl(31, from, available, "0.0001")
        };
        let rename_at = T0 + 24 * HOUR;
        let matic = perp("MATICUSDT", T0, T0);
        s.upsert_instrument_version(&matic)
            .await
            .expect("MATIC listed");
        // 改代码提前 2h 公告：同一 instrument_id 从 MATICUSDT 演进为 POLUSDT。
        let pol = perp("POLUSDT", rename_at, rename_at - 2 * HOUR);
        s.upsert_instrument_version(&pol)
            .await
            .expect("rename to POL");

        let as_of = |symbol: &'static str, t: i64| {
            s.get_instrument_as_of(WS, "binance", symbol, TimestampUs(t))
        };
        let before_notice = as_of("MATICUSDT", rename_at - 3 * HOUR)
            .await
            .expect("query");
        assert_eq!(
            before_notice,
            Some(matic.clone()),
            "perp fields round-trip; closure not yet known"
        );
        let announced = as_of("MATICUSDT", rename_at - HOUR)
            .await
            .expect("query")
            .expect("MATIC still live");
        assert_eq!(announced.effective_to, Some(TimestampUs(rename_at)));
        assert_eq!(
            as_of("MATICUSDT", rename_at).await.expect("query"),
            None,
            "superseded ticker"
        );
        assert_eq!(
            as_of("MATICUSDT", rename_at + 48 * HOUR)
                .await
                .expect("query"),
            None
        );
        assert_eq!(
            as_of("POLUSDT", rename_at - HOUR).await.expect("query"),
            None,
            "not yet effective"
        );
        assert_eq!(as_of("POLUSDT", rename_at).await.expect("query"), Some(pol));
    })
    .await;
}

#[tokio::test]
async fn lineage_graph_idempotent_upsert_and_multi_hop_traversal() {
    on_every_backend("lineage", async |s| {
        let chain = [
            ("snapshot", "snap-1"),
            ("indicator", "sma-20"),
            ("receipt", "rcpt-1"),
            ("trial", "trial-1"),
            ("promotion", "pkg-1"),
            ("account", "acct-paper"),
        ];
        for pair in chain.windows(2) {
            let edge = LineageEdge {
                workspace_id: WS,
                src: LineageNode::new(pair[0].0, pair[0].1),
                dst: LineageNode::new(pair[1].0, pair[1].1),
                relation: "derives".into(),
                run_id: Some("run-1".into()),
                metadata_json: json!({"hop": pair[1].0}),
            };
            assert!(s.record_lineage_edge(&edge).await.expect("first write"));
            assert!(
                !s.record_lineage_edge(&edge)
                    .await
                    .expect("replayed write is a no-op")
            );
        }
        assert_eq!(count(s, "lineage_edges").await, 5);

        let hops = |v: Vec<qdp_control::catalog_store::LineageHop>| {
            v.into_iter()
                .map(|h| (h.node.kind, h.depth))
                .collect::<Vec<_>>()
        };
        let account = LineageNode::new("account", "acct-paper");
        let up = s.trace_upstream(WS, &account, 16).await.expect("upstream");
        let expected = [
            ("promotion", 1),
            ("trial", 2),
            ("receipt", 3),
            ("indicator", 4),
            ("snapshot", 5),
        ];
        assert_eq!(hops(up), expected.map(|(k, d)| (k.to_owned(), d)));
        let shallow = s
            .trace_upstream(WS, &account, 2)
            .await
            .expect("bounded upstream");
        assert_eq!(
            hops(shallow),
            [("promotion".to_owned(), 1), ("trial".to_owned(), 2)]
        );

        let down = s
            .trace_downstream(WS, &LineageNode::new("snapshot", "snap-1"), 16)
            .await
            .expect("down");
        assert_eq!(
            down.last().map(|h| (h.node.id.as_str(), h.depth)),
            Some(("acct-paper", 5))
        );
        // 含环图（trial -> promotion -> trial）：起点不混入结果、环上节点只出现一次、遍历在大深度下也会终止。
        let looped = LineageEdge {
            workspace_id: WS,
            src: LineageNode::new("promotion", "pkg-1"),
            dst: LineageNode::new("trial", "trial-1"),
            relation: "retrial".into(),
            run_id: None,
            metadata_json: json!({}),
        };
        assert!(s.record_lineage_edge(&looped).await.expect("cycle edge"));
        let trial = LineageNode::new("trial", "trial-1");
        let cyc_down = s
            .trace_downstream(WS, &trial, i32::MAX)
            .await
            .expect("cyclic down");
        assert_eq!(
            hops(cyc_down),
            [("promotion".to_owned(), 1), ("account".to_owned(), 2)]
        );
        let cyc_up = s
            .trace_upstream(WS, &trial, i32::MAX)
            .await
            .expect("cyclic up");
        assert_eq!(
            hops(cyc_up),
            [
                ("promotion", 1),
                ("receipt", 1),
                ("indicator", 2),
                ("snapshot", 3)
            ]
            .map(|(k, d)| (k.to_owned(), d))
        );
        for depth in [0, -1] {
            assert!(
                s.trace_upstream(WS, &account, depth)
                    .await
                    .expect("non-positive depth")
                    .is_empty()
            );
            assert!(
                s.trace_downstream(WS, &trial, depth)
                    .await
                    .expect("non-positive depth")
                    .is_empty()
            );
        }
        let other_ws = s
            .trace_upstream(Uuid::nil(), &account, 16)
            .await
            .expect("isolated workspace");
        assert!(other_ws.is_empty());
    })
    .await;
}

#[tokio::test]
async fn kill_order_log_enforces_monotonic_nonce_and_ten_minute_ttl() {
    on_every_backend("kill_orders", async |s| {
        let order = |nonce: i64, action: &str, ttl_us: i64| KillOrder {
            nonce,
            workspace_id: WS,
            target_scope: "account:paper".into(),
            action: action.into(),
            signer_method: "offline_cli_ed25519".into(),
            credential_id: "cred-1".into(),
            signature_b64: "c2lnbmF0dXJl".into(),
            issued_at: TimestampUs(T0),
            expires_at: TimestampUs(T0 + ttl_us),
        };
        let ten_min = 600_000_000;
        s.append_kill_order(&order(10, "HALT_NEW", ten_min))
            .await
            .expect("ttl exactly 10 min accepted");

        let rejected =
            |r: Result<(), QuantAppsError>| matches!(r, Err(QuantAppsError::KillOrderRejected(_)));
        assert!(
            rejected(s.append_kill_order(&order(10, "FLATTEN", 1_000)).await),
            "replayed nonce"
        );
        assert!(
            rejected(s.append_kill_order(&order(9, "FLATTEN", 1_000)).await),
            "lower nonce"
        );
        assert!(
            rejected(
                s.append_kill_order(&order(11, "FLATTEN", ten_min + 1))
                    .await
            ),
            "ttl > 10 min"
        );
        assert!(
            rejected(s.append_kill_order(&order(11, "FLATTEN", 0)).await),
            "zero ttl"
        );
        assert!(
            rejected(s.append_kill_order(&order(11, "FLATTEN", -1)).await),
            "expired before issue"
        );
        assert!(
            rejected(s.append_kill_order(&order(11, "CANCEL_ALL", 1_000)).await),
            "illegal action"
        );
        let mut bad_signer = order(11, "FLATTEN", 1_000);
        bad_signer.signer_method = "password".into();
        assert!(matches!(
            s.append_kill_order(&bad_signer).await,
            Err(QuantAppsError::Catalog(CatalogError::Database(_)))
        ));

        let mut ancient = order(11, "FLATTEN", 1_000);
        (ancient.issued_at, ancient.expires_at) =
            (TimestampUs(i64::MIN), TimestampUs(i64::MIN + 1_000));
        assert!(matches!(
            s.append_kill_order(&ancient).await,
            Err(QuantAppsError::Catalog(CatalogError::TimestampOutOfRange(
                i64::MIN
            )))
        ));
        s.append_kill_order(&order(11, "FLATTEN", 1_000))
            .await
            .expect("next nonce accepted");
        assert_eq!(count(s, "kill_orders_log").await, 2);
        assert_eq!(
            s.query_i64("SELECT MAX(nonce) FROM kill_orders_log")
                .await
                .expect("max"),
            11
        );
    })
    .await;
}

#[tokio::test]
async fn owners_connectors_and_mappings_respect_boundaries() {
    let Err(err) = UnityCatalogStore::connect("mysql://user:hunter2@db/qdp").await else {
        panic!("mysql scheme must be rejected");
    };
    assert!(matches!(&err, CatalogError::UnsupportedUrl(s) if s == "mysql"));
    assert!(!err.to_string().contains("hunter2"));

    on_every_backend("governance", async |s| {
        let owner = |who: &str| TableOwner {
            table_fqn: "qdp.silver.bars_1d".into(),
            table_owner: who.into(),
            access_class: AccessClass::Protected,
            pit_time_col: "available_at".into(),
            license_class: LicenseClass::InternalResearchOnly,
        };
        s.register_table_owner(&owner("qdp-runner")).await.expect("first owner");
        s.register_table_owner(&owner("qdp-runner")).await.expect("same owner re-registers");
        let stolen = s.register_table_owner(&owner("qdp-worker")).await;
        assert!(matches!(stolen, Err(CatalogError::OwnerConflict { owner, .. }) if owner == "qdp-runner"));
        let fetched = s.get_table_owner("qdp.silver.bars_1d").await.expect("get owner");
        assert_eq!(fetched, Some(owner("qdp-runner")));

        let connector = |config: serde_json::Value| ConnectorRegistration {
            connector_id: "binance-spot".into(),
            workspace_id: WS,
            kind: "stream".into(),
            plugin_entrypoint: "qdp_connectors::binance".into(),
            license_class: LicenseClass::PersonalNonRedistributable,
            terms_url: None,
            export_allowed: false,
            config_json: config,
            enabled: true,
        };
        let safe = json!({"region": "global", "auth": {"api_key_ref": "keychain:binance"}});
        s.register_connector(&connector(safe.clone())).await.expect("secret reference accepted");
        s.register_connector(&connector(safe)).await.expect("re-register upserts");
        let allowed = json!({"max_tokens": 4096, "tokenizer": "bpe", "auth": {"tokenRef": "k", "privateKeyRef": "k"}});
        s.register_connector(&connector(allowed)).await.expect("quota words and camelCase refs accepted");
        for (leaked, key) in [
            (json!({"api_key": "x"}), "api_key"),
            (json!({"auth": {"Client-Secret": "x"}}), "Client-Secret"),
            (json!({"l": [{"password": "x"}]}), "password"),
            (json!({"privateKey": "x"}), "privateKey"),
            (json!({"accessToken": "x"}), "accessToken"),
            (json!({"apiKey": "x"}), "apiKey"),
            (json!({"APIKey": "x"}), "APIKey"),
            (json!({"privatekey": "x"}), "privatekey"),
            (json!({"accesstoken": "x"}), "accesstoken"),
            (json!({"auth": {"bearer_token": "x"}}), "bearer_token"),
            (json!({"refresh-token": "x"}), "refresh-token"),
            (json!({"token": "x"}), "token"),
            (json!({"db": {"Passwd": "x"}}), "Passwd"),
        ] {
            let r = s.register_connector(&connector(leaked)).await;
            assert!(matches!(r, Err(CatalogError::PlaintextSecret(k)) if k == key), "{key}");
        }
        assert_eq!(count(s, "connector_registry").await, 1);

        let (spy, perp) = (InstrumentId(100), InstrumentId(200));
        let feb_1 = TimestampUs(T0 + 31 * 24 * HOUR);
        let mapping = |exec: InstrumentId, from: TimestampUs, to: Option<TimestampUs>| InstrumentMapping {
            research_inst_id: spy,
            exec_inst_id: exec,
            conversion_mode: "fixed_multiplier".into(),
            fixed_multiplier: Some(dec("0.1")),
            price_ratio_basis: None,
            effective_from: from,
            effective_to: to,
            available_at: from,
        };
        s.upsert_instrument_mapping(WS, &mapping(perp, TimestampUs(T0), None)).await.expect("m1");
        // 同键再写覆盖：补上 effective_to 关闭 1 月规则。
        s.upsert_instrument_mapping(WS, &mapping(perp, TimestampUs(T0), Some(feb_1))).await.expect("m1 closed");
        s.upsert_instrument_mapping(WS, &mapping(InstrumentId(201), feb_1, None)).await.expect("m2");
        assert_eq!(count(s, "instrument_mappings").await, 2);
        let jan = s.get_mapping_as_of(WS, spy, TimestampUs(T0 + HOUR)).await.expect("jan");
        assert_eq!(jan.len(), 1);
        assert_eq!((jan[0].exec_inst_id, jan[0].fixed_multiplier), (perp, Some(dec("0.1"))));
        let feb = s.get_mapping_as_of(WS, spy, TimestampUs(T0 + 40 * 24 * HOUR)).await.expect("feb");
        assert_eq!(feb.iter().map(|m| m.exec_inst_id.0).collect::<Vec<_>>(), [201]);
        // 可落库时间范围的两端在双后端都能往返；越界写入返回强类型错误而非 panic。
        let max_ts = TimestampUs(253_402_300_799_999_999); // 9999-12-31T23:59:59.999999Z
        let year_zero = TimestampUs(-62_167_219_200_000_000); // 0000-01-01T00:00:00Z
        let edge = mapping(InstrumentId(300), year_zero, Some(max_ts));
        s.upsert_instrument_mapping(WS, &edge).await.expect("range edges");
        let at_edge = s.get_mapping_as_of(WS, spy, TimestampUs(T0 - HOUR)).await.expect("edge query");
        assert_eq!(at_edge, [edge]);
        let beyond = mapping(InstrumentId(301), TimestampUs(max_ts.0 + 1), None);
        assert!(matches!(
            s.upsert_instrument_mapping(WS, &beyond).await,
            Err(CatalogError::TimestampOutOfRange(_))
        ));
    })
    .await;
}
