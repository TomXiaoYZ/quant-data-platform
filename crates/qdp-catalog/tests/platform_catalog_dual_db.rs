//! 平台目录双后端集成测试：只执行 `migrations/platform`，先跑临时文件 SQLite，再在设置了
//! `QDP_TEST_PG_URL` 时跑 PostgreSQL 16（每个测试独立临时数据库，结束后删除）。

use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;

use arrow::array::{Array, AsArray};
use arrow::datatypes::{DataType, Decimal128Type, Int64Type, TimeUnit, TimestampMicrosecondType};
use qdp_catalog::{
    AccessClass, CatalogDbConfig, CatalogError, CatalogStore, INSTRUMENT_BATCH_CHUNK,
    InstrumentVersion, LineageDirection, LineageEdge, LineageHop, LineageNode, MAX_LINEAGE_NODES,
    TableOwner, instruments_to_record_batch,
};
use qdp_core::{InstrumentId, LicenseClass, TimestampUs};
use rust_decimal::Decimal;
use serde_json::json;
use uuid::Uuid;

const WS: Uuid = Uuid::from_u128(0x5e1f_2a3b_4c5d_4e6f_8a9b_0c1d_2e3f_4a5b);
const T0: i64 = 1_704_067_200_000_000; // 2024-01-01T00:00:00Z
const HOUR: i64 = 3_600_000_000;
const TS: &str = "'2024-01-01T00:00:00.000000Z'";

async fn on_every_backend(test: &str, check: impl AsyncFn(&CatalogStore)) {
    let dir = tempfile::tempdir().expect("tempdir");
    let url = format!("sqlite://{}", dir.path().join("platform.db").display());
    let sqlite = CatalogStore::connect(&url).await.expect("sqlite connect");
    sqlite.run_migrations().await.expect("sqlite migrations");
    check(&sqlite).await;
    sqlite.close().await;

    let Ok(pg_url) = std::env::var("QDP_TEST_PG_URL") else {
        eprintln!("QDP_TEST_PG_URL unset: PostgreSQL leg of `{test}` skipped");
        return;
    };
    let db = format!("qdp_platform_it_{test}");
    let (base, _) = pg_url
        .rsplit_once('/')
        .expect("QDP_TEST_PG_URL names a database");
    let admin = CatalogStore::connect(&pg_url)
        .await
        .expect("pg admin connect");
    let drop_db = format!("DROP DATABASE IF EXISTS {db} WITH (FORCE)");
    admin.execute_sql(&drop_db).await.expect("drop stale db");
    admin
        .execute_sql(&format!("CREATE DATABASE {db}"))
        .await
        .expect("create db");
    let config = CatalogDbConfig::new(format!("{base}/{db}"))
        .max_connections(4)
        .acquire_timeout(Duration::from_secs(10));
    let pg = CatalogStore::from_pool(config.connect().await.expect("pg connect"));
    assert_eq!(pg.backend_name(), "postgres");
    pg.run_migrations().await.expect("pg migrations");
    check(&pg).await;
    pg.close().await;
    admin.execute_sql(&drop_db).await.expect("drop db");
    admin.close().await;
}

async fn count(s: &CatalogStore, sql_tail: &str) -> i64 {
    s.query_i64(&format!("SELECT COUNT(*) FROM {sql_tail}"))
        .await
        .expect(sql_tail)
}

fn instrument(id: i64, symbol: &str, from: i64, available: i64) -> InstrumentVersion {
    let perp = symbol.ends_with("USDT");
    let dec = |s: &str| Decimal::from_str(s).expect("decimal literal");
    InstrumentVersion {
        workspace_id: WS,
        instrument_id: InstrumentId(id),
        venue: if perp { "binance" } else { "xnas" }.into(),
        asset_class: if perp { "linear_perp" } else { "equity" }.into(),
        symbol: symbol.into(),
        base_asset: perp.then(|| "BTC".into()),
        quote_asset: "USD".into(),
        settle_asset: "USD".into(),
        calendar_id: if perp { "CRYPTO_24_7" } else { "XNYS" }.into(),
        contract_size: dec("1"),
        tick_size: dec(if perp { "0.1" } else { "0.01" }),
        qty_step: dec("0.001"),
        min_order_qty: dec("1"),
        min_notional_usd: dec("5"),
        max_leverage: dec(if perp { "20" } else { "1" }),
        funding_interval_h: perp.then_some(8),
        copy_trading_eligible: perp.then_some(true),
        margin_tiers_json: json!([]),
        fee_tiers_json: json!([{"tier": 0, "taker_bps": 4}]),
        status: "active".into(),
        license_class: LicenseClass::SyntheticPublic,
        listed_at: None,
        delisted_at: None,
        effective_from: TimestampUs(from),
        effective_to: None,
        available_at: TimestampUs(available),
        source_batch: format!("batch-{id}-{from}"),
    }
}

#[tokio::test]
async fn platform_migrations_run_standalone_without_quant_apps() {
    on_every_backend("standalone", async |s| {
        s.run_migrations().await.expect("re-running platform migrations is a no-op");
        assert_eq!(count(s, "_qdp_platform_migrations").await, 1);
        for app_table in ["instrument_mappings", "indicator_specs", "promotion_packages", "kill_orders_log", "_sqlx_migrations"] {
            let probe = format!("SELECT COUNT(*) FROM {app_table}");
            assert!(s.query_i64(&probe).await.is_err(), "{app_table} must not exist on {}", s.backend_name());
        }

        // 可扩展写入身份 + 三级访问分类。
        assert_eq!(count(s, "writer_identities").await, 5);
        s.register_writer_identity("qdp-access", "internal").await.expect("new writer");
        s.register_writer_identity("qdp-access", "internal").await.expect("idempotent writer");
        let owner = |who: &str, access_class| TableOwner {
            table_fqn: "qdp.gold.features".into(),
            table_owner: who.into(),
            access_class,
            pit_time_col: "available_at".into(),
            license_class: LicenseClass::InternalResearchOnly,
        };
        let open = owner("qdp-access", AccessClass::Open);
        s.register_table_owner(&open).await.expect("open table");
        assert_eq!(s.get_table_owner("qdp.gold.features").await.expect("get"), Some(open));
        let protected = owner("qdp-access", AccessClass::Protected);
        s.register_table_owner(&protected).await.expect("reclassify");
        assert_eq!(s.get_table_owner("qdp.gold.features").await.expect("get"), Some(protected));
        let ghost = TableOwner { table_fqn: "qdp.gold.other".into(), ..owner("ghost", AccessClass::Metered) };
        assert!(matches!(s.register_table_owner(&ghost).await, Err(CatalogError::Database(_))));
        s.execute_sql("INSERT INTO catalog_table_owners (table_fqn, table_owner) VALUES ('qdp.bronze.bars', 'qdp-ingest')")
            .await
            .expect("default access class");
        assert_eq!(count(s, "catalog_table_owners WHERE access_class = 'metered'").await, 1);
        let bad_class = "INSERT INTO catalog_table_owners (table_fqn, table_owner, access_class) VALUES ('x', 'qdp-etl', 'secret')";
        assert!(s.execute_sql(bad_class).await.is_err());
        for class in [AccessClass::Open, AccessClass::Metered, AccessClass::Protected] {
            assert_eq!(AccessClass::from_str(class.as_str()).expect("round trip"), class);
        }
        assert!(matches!(AccessClass::from_str("public"), Err(CatalogError::InvalidArgument(_))));

        // WAL 段索引：未合并流尾走部分索引，对象路径唯一。
        let (h, h2) = ("a".repeat(64), "b".repeat(64));
        s.execute_sql(&format!(
            "INSERT INTO stream_wal_segments (table_fqn, shard, seq, object_path, row_count, byte_size, \
             content_sha256, committed_snapshot_id) VALUES ('qdp.bronze.bars', 0, 0, 'wal/0/0.arrow', 60, 4096, '{h}', 7), \
             ('qdp.bronze.bars', 0, 1, 'wal/0/1.arrow', 60, 4096, '{h2}', NULL)"
        ))
        .await
        .expect("wal segments");
        assert_eq!(count(s, "stream_wal_segments WHERE committed_snapshot_id IS NULL").await, 1);
        let dup_path = format!("INSERT INTO stream_wal_segments (table_fqn, shard, seq, object_path, row_count, \
            byte_size, content_sha256) VALUES ('qdp.bronze.bars', 1, 0, 'wal/0/0.arrow', 1, 1, '{h}')");
        assert!(s.execute_sql(&dup_path).await.is_err());

        // 提交事件只接受已登记写者。
        let commit = |writer: &str| format!("INSERT INTO table_commit_events (table_fqn, snapshot_id, operation, \
            writer_id, metadata_location, committed_at) VALUES ('qdp.bronze.bars', 7, 'append', '{writer}', 'm.json', {TS})");
        s.execute_sql(&commit("qdp-runner")).await.expect("commit event");
        assert!(s.execute_sql(&commit("ghost")).await.is_err());

        // 唯一哈希链账本：链式追加、禁止分叉/悬空前驱、拒绝 UPDATE/DELETE。
        let entry = |hash: &str, prev: &str, seq: i64| format!("INSERT INTO access_trial_ledger (entry_sha256, prev_sha256, \
            workspace_id, family_id, seq, kind, recorded_at) VALUES ('{hash}', {prev}, '{WS}', 'fam', {seq}, 'read_receipt', {TS})");
        s.execute_sql(&entry(&h, "NULL", 1)).await.expect("genesis");
        s.execute_sql(&entry(&h2, &format!("'{h}'"), 2)).await.expect("chained");
        let c3 = "c".repeat(64);
        assert!(s.execute_sql(&entry(&c3, &format!("'{h}'"), 3)).await.is_err(), "fork");
        assert!(s.execute_sql(&entry(&c3, &format!("'{}'", "d".repeat(64)), 3)).await.is_err(), "dangling prev");
        let orphan = entry(&c3, "NULL", 2).replace("'fam'", "'fam2'");
        assert!(s.execute_sql(&orphan).await.is_err(), "seq = 2 without prev must be rejected");
        assert!(s.execute_sql(&entry(&c3, "NULL", 3)).await.is_err(), "chain reset");
        let genesis_with_prev = entry(&c3, &format!("'{h2}'"), 1).replace("'fam'", "'fam3'");
        assert!(s.execute_sql(&genesis_with_prev).await.is_err(), "seq = 1 must not have prev");
        assert!(s.execute_sql("UPDATE access_trial_ledger SET family_id = 'x'").await.is_err());
        assert!(s.execute_sql("DELETE FROM access_trial_ledger").await.is_err());
        assert_eq!(count(s, "access_trial_ledger").await, 2);

        // 分区租约：过期或待领取的分区只能被一个 worker 原子抢到。
        s.execute_sql("INSERT INTO scheduler_schedules (schedule_id, dag_id, cron_expr, calendar_id) \
            VALUES ('daily', 'bars_1d', '0 22 * * 1-5', 'XNYS')")
            .await
            .expect("schedule");
        s.execute_sql("INSERT INTO scheduler_partitions (schedule_id, partition_key) VALUES ('daily', '2024-01-02'), ('daily', '2024-01-03')")
            .await
            .expect("partitions");
        let lease = |worker: &str, now: &str| format!("UPDATE scheduler_partitions SET state = 'LEASED', \
            lease_owner = '{worker}', lease_until = {now}, heartbeat_at = {now}, attempt = attempt + 1 \
            WHERE schedule_id = 'daily' AND partition_key = '2024-01-02' \
            AND (state = 'PENDING' OR (state = 'LEASED' AND lease_until < {now}))");
        assert_eq!(s.execute_sql(&lease("w1", TS)).await.expect("lease"), 1);
        assert_eq!(s.execute_sql(&lease("w2", TS)).await.expect("contended"), 0);
        assert_eq!(s.execute_sql(&lease("w2", "'2024-01-01T00:00:01.000000Z'")).await.expect("expired"), 1);
        assert_eq!(count(s, "scheduler_partitions WHERE lease_owner = 'w2' AND attempt = 2").await, 1);
    })
    .await;
}

#[tokio::test]
async fn concurrent_sqlite_pools_respect_busy_timeout_without_error() {
    let dir = tempfile::tempdir().expect("tempdir");
    let url = format!("sqlite://{}", dir.path().join("shared.db").display());
    let mut stores = Vec::new();
    for _ in 0..2 {
        let pool = CatalogDbConfig::new(&url)
            .max_connections(4)
            .connect()
            .await
            .expect("pool");
        stores.push(Arc::new(CatalogStore::from_pool(pool)));
    }
    stores[0].run_migrations().await.expect("migrations");
    stores[1]
        .run_migrations()
        .await
        .expect("second pool sees applied migrations");
    assert_eq!(
        stores[1]
            .query_i64("PRAGMA busy_timeout")
            .await
            .expect("pragma"),
        5000
    );
    assert_eq!(
        stores[1]
            .query_i64("PRAGMA foreign_keys")
            .await
            .expect("pragma"),
        1
    );

    let mut tasks = Vec::new();
    for task in 0..8 {
        let store = Arc::clone(&stores[task % 2]);
        tasks.push(tokio::spawn(async move {
            for i in 0..50 {
                let edge = LineageEdge {
                    workspace_id: WS,
                    src: LineageNode::new("table", &format!("t{task}")),
                    dst: LineageNode::new("column", &format!("t{task}.c{i}")),
                    relation: "contains".into(),
                    run_id: None,
                    metadata_json: json!({}),
                };
                store.record_lineage_edge(&edge).await?;
                store
                    .register_writer_identity(&format!("ext-{task}-{i}"), "external")
                    .await?;
                store
                    .upsert_instrument_version(&instrument(
                        task as i64 * 100 + i,
                        &format!("S{task}X{i}"),
                        T0,
                        T0,
                    ))
                    .await?;
            }
            Ok::<_, CatalogError>(())
        }));
    }
    for task in tasks {
        task.await
            .expect("join")
            .expect("no SQLITE_BUSY under contention");
    }
    assert_eq!(count(&stores[0], "lineage_edges").await, 400);
    assert_eq!(
        count(&stores[1], "writer_identities WHERE kind = 'external'").await,
        400
    );
    assert_eq!(count(&stores[0], "instrument_master_scd2").await, 400);
    for store in stores {
        store.close().await;
    }
}

#[tokio::test]
async fn high_fanout_lineage_bounds_roundtrips_and_enforces_max_nodes() {
    on_every_backend("lineage", async |s| {
        // 6 层 × 100 节点：root 扇出 100 条链，第 6 层全部回指 root 形成环。
        let node = |layer: usize, i: usize| ("indicator", format!("n{layer}_{i:03}"));
        let mut edges = Vec::new();
        for i in 0..100 {
            edges.push((("table", "root".to_owned()), node(1, i)));
            for layer in 1..6 {
                edges.push((node(layer, i), node(layer + 1, i)));
            }
            edges.push((node(6, i), ("table", "root".to_owned())));
        }
        let values: Vec<String> = edges
            .iter()
            .map(|((sk, si), (dk, di))| format!("('{WS}', '{sk}', '{si}', '{dk}', '{di}', 'feeds')"))
            .collect();
        s.execute_sql(&format!(
            "INSERT INTO lineage_edges (workspace_id, src_kind, src_id, dst_kind, dst_id, relation) VALUES {}",
            values.join(", ")
        ))
        .await
        .expect("bulk edges");

        let root = LineageNode::new("table", "root");
        let down = LineageDirection::Downstream;
        let full = s.trace_lineage(WS, &root, down, 6, MAX_LINEAGE_NODES).await.expect("full");
        assert_eq!((full.hops.len(), full.round_trips, full.truncated), (600, 6, false));
        for layer in 1..=6 {
            assert_eq!(full.hops.iter().filter(|h| h.depth == layer).count(), 100, "layer {layer}");
        }
        assert!(full.hops.iter().all(|h| h.node != root), "cycle back to root is not revisited");
        let deep = s.trace_lineage(WS, &root, down, 50, MAX_LINEAGE_NODES).await.expect("deep");
        assert_eq!((deep.hops.len(), deep.round_trips), (600, 7), "one extra layer only proves exhaustion");

        let capped = s.trace_lineage(WS, &root, down, 6, 150).await.expect("capped");
        assert_eq!((capped.hops.len(), capped.round_trips, capped.truncated), (150, 2, true));
        assert_eq!(capped.hops[0].node, LineageNode::new("indicator", "n1_000"));
        assert_eq!(capped.hops[149], LineageHop { node: LineageNode::new("indicator", "n2_049"), depth: 2 });

        let exact = s.trace_lineage(WS, &root, down, 6, 100).await.expect("exact fill");
        assert_eq!((exact.hops.len(), exact.round_trips, exact.truncated), (100, 2, true), "LIMIT 1 probe");
        let edge = |from: i64, to: i64| format!("INSERT INTO lineage_edges (workspace_id, src_kind, src_id, dst_kind, \
            dst_id, relation, valid_from_snapshot, valid_to_snapshot) VALUES ('{WS}', 'table', 'a', 'table', 'b', 'feeds', {from}, {to})");
        assert!(s.execute_sql(&edge(5, 3)).await.is_err(), "snapshot range must be ordered");
        s.execute_sql(&edge(3, 5)).await.expect("ordered snapshot range");
        let dead_end = s.trace_lineage(WS, &LineageNode::new("table", "a"), down, 3, 1).await.expect("dead end");
        assert_eq!((dead_end.hops.len(), dead_end.round_trips, dead_end.truncated), (1, 2, false));
        for (depth, nodes) in [(0, 10), (-1, 10), (6, 0)] {
            let empty = s.trace_lineage(WS, &root, down, depth, nodes).await.expect("empty");
            assert_eq!((empty.hops.len(), empty.round_trips), (0, 0));
        }
        let too_many = s.trace_lineage(WS, &root, down, 6, MAX_LINEAGE_NODES + 1).await;
        assert!(matches!(too_many, Err(CatalogError::InvalidArgument(_))));

        let leaf = LineageNode::new("indicator", "n6_005");
        let up = s.trace_upstream(WS, &leaf, 2).await.expect("upstream");
        let expect = |id: &str, depth| LineageHop { node: LineageNode::new("indicator", id), depth };
        assert_eq!(up, vec![expect("n5_005", 1), expect("n4_005", 2)]);
        let up_all = s.trace_lineage(WS, &leaf, LineageDirection::Upstream, 20, MAX_LINEAGE_NODES).await.expect("up");
        assert_eq!(up_all.hops.len(), 600, "cycle reaches every other node exactly once");
    })
    .await;
}

#[tokio::test]
async fn batch_instruments_as_of_exports_arrow_record_batch() {
    on_every_backend("arrow", async |s| {
        s.upsert_instrument_version(&instrument(1, "AAPL", T0, T0))
            .await
            .expect("aapl");
        s.upsert_instrument_version(&instrument(2, "FB", T0, T0))
            .await
            .expect("fb");
        // 改代码：10h 生效，12h 才被获知。
        s.upsert_instrument_version(&instrument(2, "META", T0 + 10 * HOUR, T0 + 12 * HOUR))
            .await
            .expect("meta");
        s.upsert_instrument_version(&instrument(3, "BTCUSDT", T0, T0))
            .await
            .expect("btc");
        let ids = [
            InstrumentId(3),
            InstrumentId(2),
            InstrumentId(1),
            InstrumentId(99),
        ];

        let symbols = async |as_of: i64| {
            let batch = s
                .get_instruments_as_of_batch(WS, &ids, TimestampUs(as_of))
                .await
                .expect("batch");
            let col = |name: &str| {
                batch
                    .column_by_name(name)
                    .expect(name)
                    .as_string::<i32>()
                    .clone()
            };
            let (sym, to) = (
                col("symbol"),
                batch.column_by_name("effective_to").expect("to").clone(),
            );
            let to = to.as_primitive::<TimestampMicrosecondType>();
            let rows: Vec<(String, Option<i64>)> = (0..batch.num_rows())
                .map(|i| (sym.value(i).to_owned(), to.is_valid(i).then(|| to.value(i))))
                .collect();
            (batch, rows)
        };

        let (before, rows) = symbols(T0 - 1).await;
        assert_eq!(before.num_rows(), 0, "nothing effective before T0");
        assert!(rows.is_empty());
        let (known_rename, rows) = symbols(T0 + 11 * HOUR).await;
        assert_eq!(
            rows,
            [
                ("AAPL".into(), None),
                ("FB".into(), None),
                ("BTCUSDT".into(), None)
            ],
            "rename not yet known"
        );
        let (after, rows) = symbols(T0 + 13 * HOUR).await;
        assert_eq!(
            rows,
            [
                ("AAPL".into(), None),
                ("META".into(), None),
                ("BTCUSDT".into(), None)
            ]
        );
        let ids_col = after
            .column_by_name("instrument_id")
            .expect("id")
            .as_primitive::<Int64Type>()
            .clone();
        assert_eq!(ids_col.values().to_vec(), vec![1, 2, 3]);
        let from = after
            .column_by_name("effective_from")
            .expect("from")
            .as_primitive::<TimestampMicrosecondType>()
            .clone();
        assert_eq!(from.value(1), T0 + 10 * HOUR);
        assert_eq!(known_rename.num_rows(), 3);

        let schema = after.schema();
        assert_eq!(schema.fields().len(), 27);
        assert_eq!(
            schema
                .field_with_name("tick_size")
                .expect("tick")
                .data_type(),
            &DataType::Decimal128(38, 10)
        );
        assert_eq!(
            schema
                .field_with_name("effective_to")
                .expect("to")
                .data_type(),
            &DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()))
        );
        assert!(
            !schema
                .field_with_name("symbol")
                .expect("symbol")
                .is_nullable()
        );
        let tick = after
            .column_by_name("tick_size")
            .expect("tick")
            .as_primitive::<Decimal128Type>()
            .clone();
        assert_eq!((tick.value(0), tick.value(2)), (100_000_000, 1_000_000_000));
        let funding = after.column_by_name("funding_interval_h").expect("funding");
        assert_eq!((funding.is_null(0), funding.is_valid(2)), (true, true));
        let base = after
            .column_by_name("base_asset")
            .expect("base")
            .as_string::<i32>()
            .clone();
        assert_eq!((base.is_null(0), base.value(2)), (true, "BTC"));

        for name in ["effective_from", "available_at"] {
            assert!(
                !schema.field_with_name(name).expect(name).is_nullable(),
                "{name}"
            );
        }

        // 去重 + 跨块：36,000+ 个含重复的 ID 远超 SQLite 32,766 绑定参数上限，结果仍按 ID 升序且无重复。
        s.upsert_instrument_version(&instrument(1_500, "MSFT", T0, T0))
            .await
            .expect("msft");
        s.upsert_instrument_version(&instrument(30_001, "ETHUSDT", T0, T0))
            .await
            .expect("eth");
        let many: Vec<InstrumentId> = (1..=36_000)
            .rev()
            .chain([2, 2, 30_001, 1])
            .map(InstrumentId)
            .collect();
        let big = s
            .get_instruments_as_of_batch(WS, &many, TimestampUs(T0 + 13 * HOUR))
            .await
            .expect("chunked");
        let big_ids = big
            .column_by_name("instrument_id")
            .expect("id")
            .as_primitive::<Int64Type>()
            .clone();
        assert_eq!(big_ids.values().to_vec(), vec![1, 2, 3, 1_500, 30_001]);
        assert!(many.len() > 32_766 && many.len() > 30 * INSTRUMENT_BATCH_CHUNK);

        // Decimal128(38, 10) 无损转换：超 10 位小数或放大后溢出必须报错，冗余尾零可规范化通过。
        let dec = |raw: &str| Decimal::from_str(raw).expect("decimal");
        let with_tick = |tick: Decimal| InstrumentVersion {
            tick_size: tick,
            ..instrument(7, "X", T0, T0)
        };
        let ok = instruments_to_record_batch(&[with_tick(dec("0.100000000000"))])
            .expect("trailing zeros");
        let tick = ok
            .column_by_name("tick_size")
            .expect("tick")
            .as_primitive::<Decimal128Type>()
            .clone();
        assert_eq!(tick.value(0), 1_000_000_000);
        for bad in [dec("0.00000000001"), Decimal::MAX, Decimal::MIN] {
            let err = instruments_to_record_batch(&[with_tick(bad)]);
            assert!(matches!(err, Err(CatalogError::Decode(_))), "{bad}");
        }

        let empty = s
            .get_instruments_as_of_batch(WS, &[], TimestampUs(T0))
            .await
            .expect("empty");
        assert_eq!((empty.num_rows(), empty.num_columns()), (0, 27));
    })
    .await;
}
