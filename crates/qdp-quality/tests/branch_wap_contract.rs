//! 双层质量门契约：Typestate 快速门分级、16 Worker 分支 WAP 零污染发布、表级健康监控。
//! 目录腿跑临时 SQLite，设置 `QDP_TEST_PG_URL` 时再跑 PostgreSQL 16。

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
use std::time::Duration;

use arrow::array::{
    Array, Date32Array, Float64Array, Int64Array, RecordBatch, TimestampMicrosecondArray,
};
use arrow::datatypes::SchemaRef;
use futures::TryStreamExt;
use qdp_catalog::{AccessClass, CatalogDbConfig, CatalogStore, ObjectStoreResolver, TableOwner};
use qdp_core::LicenseClass;
use qdp_lake::iceberg::spec::{NestedField, PrimitiveType, Schema, Transform, Type};
use qdp_lake::{
    CommitOp, LakeCommitter, ParquetWriteOptions, SqlLakeCommitter, WriterRole, arrow_schema,
};
use qdp_quality::gate::{
    AdjustedTable, BarTable, CorporateActionTable, HasAvailableTime, OptionQuoteTable, Rule,
};
use qdp_quality::rules::{
    AdjustmentAfterAnnouncement, AvailableTimeAfterClose, InstrumentCoverage,
    InvalidActionDatesNoBars, InvalidActionDatesWithBars, OptionBidAsk, PreviousSessionContiguous,
    PriceJumpExplained, TradingCalendarAlignment,
};
use qdp_quality::{
    AuditAssertion, BranchWapCoordinator, ColumnKind, Gate, GateContext, HealthAlert,
    HealthMonitor, HealthPolicy, QualityError, Table, Thresholds, UnverifiedBatch, WapConfig,
    WapOutcome, validate_run_id,
};
use qdp_query::{QueryEngine, QueryEngineConfig, SnapshotSelector};
use tempfile::TempDir;
use uuid::Uuid;

const FQN: &str = "silver.bars";
const DAY_US: i64 = 86_400_000_000;
const D0: i32 = 20_000;
const WORKERS: i32 = 16;
const PER_WORKER: i64 = 50;

struct Bars;
impl Table for Bars {
    const NAME: &'static str = FQN;
    const PRIMARY_KEY: &'static [&'static str] = &["instrument_id", "trade_date"];
    const COLUMNS: &'static [(&'static str, ColumnKind)] = &[
        ("instrument_id", ColumnKind::Int64),
        ("trade_date", ColumnKind::Date32),
        ("close", ColumnKind::Float64),
        ("adj_factor", ColumnKind::Float64),
        ("available_time", ColumnKind::TimestampUs),
    ];
}
impl BarTable for Bars {}
impl HasAvailableTime for Bars {}
impl AdjustedTable for Bars {}

struct Quotes;
impl Table for Quotes {
    const NAME: &'static str = "silver.option_quotes";
    const PRIMARY_KEY: &'static [&'static str] = &["row"];
    const COLUMNS: &'static [(&'static str, ColumnKind)] =
        &[("bid", ColumnKind::Float64), ("ask", ColumnKind::Float64)];
}
impl OptionQuoteTable for Quotes {}

struct Actions;
impl Table for Actions {
    const NAME: &'static str = "silver.corporate_actions";
    const PRIMARY_KEY: &'static [&'static str] = &["instrument_id", "ex_date"];
    const COLUMNS: &'static [(&'static str, ColumnKind)] = &[
        ("instrument_id", ColumnKind::Int64),
        ("ex_date", ColumnKind::Date32),
    ];
}
impl CorporateActionTable for Actions {}

fn close_us(d: i32) -> i64 {
    i64::from(d) * DAY_US + 21 * 3_600_000_000
}

fn iceberg_schema() -> Schema {
    use PrimitiveType::{Date, Double, Long, Timestamptz};
    let req = |id, n, t| Arc::new(NestedField::required(id, n, Type::Primitive(t)));
    let opt = |id, n, t| Arc::new(NestedField::optional(id, n, Type::Primitive(t)));
    Schema::builder()
        .with_fields([
            req(1, "instrument_id", Long),
            req(2, "trade_date", Date),
            opt(3, "close", Double),
            opt(4, "adj_factor", Double),
            opt(5, "available_time", Timestamptz),
        ])
        .build()
        .expect("schema")
}

/// 一个交易日的 bar 批次：`ids` 证券，收盘价 `close(id)`，复权因子 `factor`。
fn bars(
    sch: &SchemaRef,
    d: i32,
    ids: &[i64],
    close: impl Fn(i64) -> f64,
    factor: f64,
) -> RecordBatch {
    let n = ids.len();
    RecordBatch::try_new(
        sch.clone(),
        vec![
            Arc::new(Int64Array::from(ids.to_vec())),
            Arc::new(Date32Array::from(vec![d; n])),
            Arc::new(Float64Array::from(
                ids.iter().map(|&i| close(i)).collect::<Vec<_>>(),
            )),
            Arc::new(Float64Array::from(vec![factor; n])),
            Arc::new(
                TimestampMicrosecondArray::from(vec![close_us(d) + 3_600_000_000; n])
                    .with_timezone("+00:00"),
            ),
        ],
    )
    .expect("batch")
}

fn context(days: impl IntoIterator<Item = i32>, ids: &[i64]) -> GateContext {
    let mut ctx = GateContext::default();
    for d in days {
        ctx.sessions.insert(d, close_us(d));
        for &i in ids {
            ctx.expected_adj_factors.insert((i, d), 1.0);
        }
    }
    ctx
}

fn worker_gate() -> Gate<Bars> {
    Gate::default()
        .block(TradingCalendarAlignment)
        .block(AvailableTimeAfterClose)
        .block(AdjustmentAfterAnnouncement)
}

async fn on_every_backend(test: &str, check: impl AsyncFn(&CatalogStore, &TempDir)) {
    let dir = TempDir::new().expect("tmp");
    let url = format!("sqlite://{}?mode=rwc", dir.path().join("q.db").display());
    let sq = CatalogStore::connect(&url).await.expect("sqlite");
    sq.run_migrations().await.expect("sqlite mig");
    check(&sq, &dir).await;
    sq.close().await;
    let Ok(pg_url) = std::env::var("QDP_TEST_PG_URL") else {
        eprintln!("QDP_TEST_PG_URL unset: PG16 leg of `{test}` skipped");
        return;
    };
    let db = format!("qdp_quality_it_{test}");
    let (base, _) = pg_url.rsplit_once('/').expect("pg db");
    let admin = CatalogStore::connect(&pg_url).await.expect("pg admin");
    let drop_sql = format!("DROP DATABASE IF EXISTS {db} WITH (FORCE)");
    admin.execute_sql(&drop_sql).await.expect("drop stale");
    admin
        .execute_sql(&format!("CREATE DATABASE {db}"))
        .await
        .expect("create db");
    let pool = CatalogDbConfig::new(format!("{base}/{db}"))
        .max_connections(24)
        .acquire_timeout(Duration::from_secs(20))
        .connect()
        .await
        .expect("pg pool");
    let pg = CatalogStore::from_pool(pool);
    assert_eq!(pg.backend_name(), "postgres");
    pg.run_migrations().await.expect("pg mig");
    let pg_dir = TempDir::new().expect("tmp");
    check(&pg, &pg_dir).await;
    pg.close().await;
    admin.execute_sql(&drop_sql).await.expect("drop db");
    admin.close().await;
}

async fn bars_table(store: &CatalogStore, dir: &TempDir) -> (SqlLakeCommitter, SchemaRef) {
    let own = TableOwner {
        table_fqn: FQN.into(),
        table_owner: "qdp-worker".into(),
        access_class: AccessClass::Open,
        pit_time_col: "available_time".into(),
        license_class: LicenseClass::SyntheticPublic,
    };
    store.register_table_owner(&own).await.expect("owner");
    let wh = format!("file://{}/wh", dir.path().display());
    let lake = SqlLakeCommitter::from_pool(store.pool().clone(), "qdp", &wh);
    let schema = iceberg_schema();
    let parts = [("trade_date", Transform::Identity)];
    lake.create_table(
        WriterRole::Worker,
        FQN,
        schema.clone(),
        &parts,
        BTreeMap::new(),
    )
    .await
    .expect("create");
    (lake, arrow_schema(&schema).expect("arrow"))
}

async fn append_main(lake: &SqlLakeCommitter, batch: &RecordBatch) -> i64 {
    append(lake, "main", batch).await
}

async fn append(lake: &SqlLakeCommitter, branch: &str, batch: &RecordBatch) -> i64 {
    let (_, meta) = lake.load_table(FQN).await.expect("load");
    let file = qdp_lake::write_data_file(&meta, batch, &ParquetWriteOptions::default())
        .await
        .expect("write");
    let op = CommitOp::FastAppend {
        branch: branch.into(),
        added_files: vec![file],
        properties_patch: BTreeMap::new(),
    };
    lake.commit(WriterRole::Worker, FQN, op)
        .await
        .expect("append")
        .snapshot_id
        .expect("head")
}

/// `main` 当前头快照与经 DataFusion 读到的行数。
async fn read_main(lake: &SqlLakeCommitter, engine: &QueryEngine) -> (Option<i64>, i64) {
    let (loc, meta) = lake.load_table(FQN).await.expect("load");
    let head = meta.snapshot_for_ref("main").map(|s| s.snapshot_id());
    let ctx = engine.new_session();
    let p = engine
        .iceberg_table_provider(FQN, &loc, &SnapshotSelector::Main)
        .await
        .expect("provider");
    ctx.register_table("t", p).expect("register");
    let stream = engine
        .execute_sql(&ctx, "SELECT COUNT(*) FROM t", None)
        .await
        .expect("sql");
    let batches: Vec<RecordBatch> = stream.try_collect().await.expect("collect");
    let n = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("count")
        .value(0);
    (head, n)
}

/// 16 个 Worker 并发：每个过快速门后 stage 一个交易日分区；`dirty` 时第 16 个 Worker 重写第 15 个分区。
async fn run_workers(
    wap: &BranchWapCoordinator,
    run: &qdp_quality::AuditRun,
    sch: &SchemaRef,
    dirty: bool,
) {
    let ids: Vec<i64> = (0..PER_WORKER).collect();
    let mut tasks = Vec::new();
    for w in 0..WORKERS {
        let d = D0 + 1 + if dirty && w == WORKERS - 1 { w - 1 } else { w };
        let (wap, run, batch, ids) = (
            wap.clone(),
            run.clone(),
            bars(sch, d, &ids, |i| 10.0 + i as f64, 1.0),
            ids.clone(),
        );
        tasks.push(tokio::spawn(async move {
            let ctx = context([d], &ids);
            let audited = worker_gate()
                .enforce(UnverifiedBatch::<Bars>::new(batch).expect("boundary"), &ctx)
                .expect("fast gate passes each single-partition batch");
            wap.stage(&run, &audited, &ParquetWriteOptions::default())
                .await
                .expect("stage")
        }));
    }
    for t in tasks {
        t.await.expect("join");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn sixteen_workers_branch_wap_blocks_dirty_commit_with_zero_main_pollution() {
    on_every_backend("wap16", async |store, dir| {
        let (lake, sch) = bars_table(store, dir).await;
        let ids: Vec<i64> = (0..PER_WORKER).collect();
        let base_snap = append_main(&lake, &bars(&sch, D0, &ids, |i| 10.0 + i as f64, 1.0)).await;
        let engine = QueryEngine::try_new(
            QueryEngineConfig::with_spill_dir(dir.path().join("spill")),
            ObjectStoreResolver::new(),
        )
        .expect("engine");
        let cfg = WapConfig { workspace_id: Uuid::nil(), catalog_name: "qdp".into(), role: WriterRole::Worker, table_fqn: FQN.into() };
        let wap = BranchWapCoordinator::new(lake.clone(), engine.clone(), cfg);
        let sessions: Vec<_> = (1..=WORKERS)
            .map(|k| chrono::NaiveDate::from_num_days_from_ce_opt(719_163 + D0 + k).expect("date"))
            .collect();
        let assertions = [
            AuditAssertion::primary_key_unique(Bars::PRIMARY_KEY),
            // 重复交易日去重后再与 COUNT(DISTINCT) 比较，否则干净运行也会假失败。
            AuditAssertion::calendar_coverage("trade_date", &[&sessions[..], &sessions[..3]].concat()),
            AuditAssertion::causal_order("trade_date", "available_time"),
        ];

        // 高频在线读者：记录每次读到的 (main 头, 行数)。
        let stop = Arc::new(AtomicBool::new(false));
        let reader = {
            let (lake, engine, stop) = (lake.clone(), engine.clone(), stop.clone());
            tokio::spawn(async move {
                let mut seen = Vec::new();
                while !stop.load(SeqCst) {
                    seen.push(read_main(&lake, &engine).await);
                    tokio::task::yield_now().await;
                }
                seen
            })
        };

        // 脏运行：跨分区主键冲突 + 交易日缺失，单批快速门全部放行，终审必须拦截。
        assert!(matches!(wap.begin("bad run").await, Err(QualityError::InvalidRunId(_))));
        let run = wap.begin("dirty-1").await.expect("begin");
        let fork = lake.load_table(FQN).await.expect("load").1;
        assert_eq!(fork.snapshot_for_ref(run.branch()).map(|s| s.snapshot_id()), Some(base_snap));
        run_workers(&wap, &run, &sch, true).await;
        let WapOutcome::Rejected(report) = wap.publish(run.clone(), &assertions).await.expect("publish") else {
            panic!("dirty run must be rejected");
        };
        let failed: BTreeSet<&str> = report.results.iter().filter(|r| r.blocks()).map(|r| r.rule_name.as_str()).collect();
        assert_eq!(failed, BTreeSet::from(["audit_calendar_coverage", "audit_primary_key_unique"]));
        let (_, meta) = lake.load_table(FQN).await.expect("load");
        assert_eq!(meta.snapshot_for_ref("main").map(|s| s.snapshot_id()), Some(base_snap));
        for r in [run.branch().to_owned(), format!("{}/sealed", run.branch())] {
            assert!(meta.snapshot_for_ref(&r).is_none(), "{r} dropped");
        }
        // 同 run_id 重试换新一代分支：迟到的旧 Worker 提交无法混入重试分支。
        let retry = wap.begin("dirty-1").await.expect("retry");
        assert_ne!(retry.branch(), run.branch());

        // 干净运行：终审通过后 < 100 ms 快进发布，新数据原子可见。
        let run = wap.begin("clean-1").await.expect("begin");
        run_workers(&wap, &run, &sch, false).await;
        let WapOutcome::Published { snapshot_id, fast_forward, report } =
            wap.publish(run.clone(), &assertions).await.expect("publish")
        else {
            panic!("clean run must publish");
        };
        assert!(report.results.iter().all(|r| r.status == "passed"), "{:?}", report.results);
        assert!(fast_forward < Duration::from_millis(100), "fast-forward took {fast_forward:?}");
        assert_eq!(report.snapshot_id, Some(snapshot_id), "zero-copy: main points at the audited head");
        let total = PER_WORKER * (1 + i64::from(WORKERS));
        assert_eq!(read_main(&lake, &engine).await, (Some(snapshot_id), total));
        tokio::time::sleep(Duration::from_millis(30)).await;
        stop.store(true, SeqCst);
        let seen = reader.await.expect("reader");
        assert!(seen.len() > 3, "reader ran concurrently ({} reads)", seen.len());
        for (head, n) in &seen {
            let ok = (*head == Some(base_snap) && *n == PER_WORKER) || (*head == Some(snapshot_id) && *n == total);
            assert!(ok, "dirty or torn read: head={head:?} rows={n}");
        }
        let gates = store
            .query_i64("SELECT COUNT(*) FROM lineage_edges WHERE relation = 'quality_gate' AND dst_id = 'qdp.silver.bars'")
            .await
            .expect("edges");
        assert_eq!(gates, 2, "both verdicts recorded as lineage");
    })
    .await;
}

#[test]
fn typestate_fast_gate_and_domain_rules_classify_blocking_vs_warning() {
    let sch = arrow_schema(&iceberg_schema()).expect("arrow");
    let ids: Vec<i64> = (0..10).collect();
    let d = D0 + 1;
    let mut ctx = context([D0, d], &ids);
    ctx.verifiable_instruments = ids.iter().copied().collect();
    ctx.previous_session_instruments = Some(ids.iter().copied().collect());
    ctx.previous_close = ids.iter().map(|&i| (i, 10.0)).collect();
    let gate = worker_gate()
        .block(InstrumentCoverage)
        .block(PreviousSessionContiguous)
        .warn(PriceJumpExplained);
    let check = |b: RecordBatch, ctx: &GateContext| {
        gate.enforce(UnverifiedBatch::<Bars>::new(b).expect("boundary"), ctx)
    };

    // 干净批次全部通过；未解释的 > 60% 跳变只告警放行。
    let ok = check(
        bars(&sch, d, &ids, |i| if i == 3 { 17.0 } else { 10.5 }, 1.0),
        &ctx,
    )
    .expect("passes");
    let warns: Vec<&str> = ok.warnings().map(|r| r.rule_name.as_str()).collect();
    assert_eq!(warns, ["price_jump_explained"]);
    assert_eq!(ok.batch().num_rows(), 10);
    let mut explained = ctx.clone();
    explained.non_consideration_actions.insert(3);
    let ok = check(
        bars(&sch, d, &ids, |i| if i == 3 { 17.0 } else { 10.5 }, 1.0),
        &explained,
    )
    .expect("passes");
    assert_eq!(ok.warnings().count(), 0, "split explains the jump");

    let blocked = |b: RecordBatch, ctx: &GateContext| match check(b, ctx) {
        Err(e) => e.failed,
        Ok(_) => panic!("must block"),
    };
    // 主键冲突。
    let dup = [0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 9];
    assert_eq!(
        blocked(bars(&sch, d, &dup, |_| 10.0, 1.0), &ctx),
        ["primary_key_unique"]
    );
    // 交易日历错位（周末/非交易日）：日历对齐、因果序同时失败。
    let wrong = blocked(bars(&sch, d + 1, &ids, |_| 10.0, 1.0), &ctx);
    assert!(
        wrong.contains(&"trading_calendar_alignment".to_owned()),
        "{wrong:?}"
    );
    // 复权偏差：容差 abs 5e-13（小因子下 rel 1e-9 更紧），6e-13 阻断、4e-13 放行。
    let mut tiny = ctx.clone();
    tiny.expected_adj_factors
        .values_mut()
        .for_each(|f| *f = 1e-6);
    assert_eq!(
        blocked(bars(&sch, d, &ids, |_| 10.0, 1e-6 + 6e-13), &tiny),
        ["adjustment_after_announcement"]
    );
    check(bars(&sch, d, &ids, |_| 10.0, 1e-6 + 4e-13), &tiny).expect("within tolerance");
    // 覆盖率与孤立缺口阈值 max(5, ceil(rows×0.001))。
    assert_eq!(
        blocked(bars(&sch, d, &ids[..9], |_| 10.0, 1.0), &ctx),
        ["instrument_coverage"]
    );
    let mut gaps = ctx.clone();
    gaps.previous_session_instruments = Some(ids[..4].iter().copied().collect());
    gaps.verifiable_instruments.clear();
    assert_eq!(
        blocked(bars(&sch, d, &ids, |_| 10.0, 1.0), &gaps),
        ["previous_session_contiguous"]
    );
    gaps.gap_reasons
        .insert(4, qdp_quality::GapReason::Dormant(21));
    check(bars(&sch, d, &ids, |_| 10.0, 1.0), &gaps).expect("5 isolated gaps within threshold");

    // 外部边界：主键空值、列类型不符、非法阈值、非法 run_id。
    let loose = Arc::new(arrow::datatypes::Schema::new(
        sch.fields()
            .iter()
            .map(|f| f.as_ref().clone().with_nullable(true))
            .collect::<Vec<_>>(),
    ));
    let mut cols = bars(&sch, d, &ids[..2], |_| 10.0, 1.0).columns().to_vec();
    cols[0] = Arc::new(Int64Array::from(vec![None, Some(1)]));
    let nulls = RecordBatch::try_new(loose, cols).expect("nullable batch");
    assert!(matches!(
        UnverifiedBatch::<Bars>::new(nulls),
        Err(QualityError::InvalidBatch(_))
    ));
    let narrow = bars(&sch, d, &ids, |_| 10.0, 1.0)
        .project(&[0, 1])
        .expect("project");
    assert!(matches!(
        UnverifiedBatch::<Bars>::new(narrow),
        Err(QualityError::InvalidBatch(_))
    ));
    // 期权报价：NaN 与 bid > ask 一样是无序/交叉报价，必须阻断；空侧跳过。
    let quotes = |bid: Vec<Option<f64>>, ask: Vec<Option<f64>>| {
        let q = RecordBatch::try_from_iter([
            ("bid", Arc::new(Float64Array::from(bid)) as _),
            ("ask", Arc::new(Float64Array::from(ask)) as _),
        ]);
        let v = Rule::<Quotes>::eval(&OptionBidAsk, &q.expect("quotes"), &ctx).into_result();
        v.details["violations"].as_u64()
    };
    let (n, x, inf) = (f64::NAN, Some(1.0), Some(f64::INFINITY));
    assert_eq!(
        quotes(vec![Some(n), Some(2.0), None, x], vec![x, x, x, Some(n)]),
        Some(3)
    );
    let neg = Some(f64::NEG_INFINITY);
    assert_eq!(
        quotes(vec![neg, inf], vec![x, inf]),
        Some(2),
        "±inf is not a quote"
    );
    assert_eq!(
        quotes(vec![x, Some(0.5), None], vec![x, x, Some(n)]),
        Some(0)
    );
    // 可空 `trade_date` 为空无法确认是交易日，按违规计。
    let days = Arc::new(Date32Array::from(vec![None, Some(D0)])) as _;
    let days = RecordBatch::try_from_iter([("trade_date", days)]).expect("days");
    let v = Rule::<Bars>::eval(&TradingCalendarAlignment, &days, &ctx).into_result();
    assert_eq!(v.details["violations"].as_u64(), Some(1));
    nullable_columns_fail_closed_with_null_samples(&ctx);
    let bad = Thresholds {
        adj_abs_tol: f64::NAN,
        ..Thresholds::default()
    };
    assert!(matches!(
        GateContext::default().with_thresholds(bad),
        Err(QualityError::InvalidThreshold(_))
    ));
    for id in ["", "-x", "a/b", "a b", &"x".repeat(65)] {
        assert!(validate_run_id(id).is_err(), "{id:?}");
    }
    validate_run_id("2026-12-03_run-7").expect("valid");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn freshness_and_volume_anomaly_monitor_fires_within_two_cycles() {
    on_every_backend("monitor", async |store, dir| {
        let (lake, sch) = bars_table(store, dir).await;
        let ids: Vec<i64> = (0..100).collect();
        for k in 0..5 {
            append_main(
                &lake,
                &bars(&sch, D0 + k, &ids, |i| 10.0 + (i % 2) as f64, 1.0),
            )
            .await;
        }
        let monitor = HealthMonitor::new(store.clone(), Some(lake.file_io().clone()));
        let mut policy = HealthPolicy::new(FQN, Duration::from_secs(3_600));
        policy.drift_columns = vec!["close".into()];
        let now = chrono::Utc::now().timestamp_micros();
        let meta = async || lake.load_table(FQN).await.expect("load").1;
        assert_eq!(
            monitor
                .evaluate(&policy, now, Some(&meta().await))
                .await
                .expect("healthy"),
            [],
            "steady state is quiet"
        );

        // 未发布的审计分支提交不属于 main 祖先链，不得计入行数基线。
        append(
            &lake,
            "audit/x",
            &bars(&sch, D0 + 9, &ids[..1], |_| 10.0, 1.0),
        )
        .await;

        // 日常 manifest 重写产出只含 Existing 条目的 Replace 快照，漂移比较必须越过它。
        let opts = qdp_lake::RewriteManifestsOptions::default();
        let rw = lake
            .maintainer()
            .rewrite_manifests(WriterRole::Worker, FQN, &opts)
            .await;
        assert!(rw.expect("rewrite manifests").snapshot_id.is_some());

        // 注入故障：行数骤降到 5%，且值域突然放大；随后停更。
        let snap = append_main(
            &lake,
            &bars(&sch, D0 + 5, &ids[..5], |i| 10.0 + 50.0 * i as f64, 1.0),
        )
        .await;
        let cycle = Duration::from_secs(1_800).as_micros() as i64;
        let (mut drop_at, mut stale_at, mut drift_at) = (None, None, None);
        for k in 1..=2 {
            let alerts = monitor
                .evaluate(&policy, now + k * cycle * 2, Some(&meta().await))
                .await
                .expect("evaluate");
            for a in alerts {
                match a {
                    HealthAlert::VolumeAnomaly {
                        direction: "drop",
                        snapshot_id,
                        added_rows,
                        baseline_rows,
                        ..
                    } => {
                        assert_eq!((snapshot_id, added_rows, baseline_rows), (snap, 5, 100.0));
                        drop_at.get_or_insert(k);
                    }
                    HealthAlert::FreshnessBreach { lag_us, sla_us, .. } => {
                        assert!(lag_us.expect("lag") > sla_us);
                        stale_at.get_or_insert(k);
                    }
                    HealthAlert::DistributionDrift { column, metric, .. } => {
                        assert_eq!((column.as_str(), metric), ("close", "range_width"));
                        drift_at.get_or_insert(k);
                    }
                    other => panic!("unexpected {other:?}"),
                }
            }
        }
        assert_eq!(
            drop_at,
            Some(1),
            "VolumeDrop on the first cycle after the fault"
        );
        assert!(
            stale_at.is_some_and(|k| k <= 2),
            "FreshnessBreach within two cycles"
        );
        assert_eq!(drift_at, Some(1));
        // 默认策略（未指定列）监控全部顶层列，同样捕获 `close` 漂移。
        let all = HealthPolicy::new(FQN, Duration::from_secs(3_600));
        let alerts = monitor.evaluate(&all, now, Some(&meta().await)).await;
        assert!(alerts.expect("all").iter().any(
            |a| matches!(a, HealthAlert::DistributionDrift { column, .. } if column == "close")
        ));
        // 停更后的 manifest 维护（`replace`）不得重置新鲜度时钟。
        let short = HealthPolicy::new(FQN, Duration::from_millis(500));
        tokio::time::sleep(Duration::from_millis(800)).await;
        let rw = lake
            .maintainer()
            .rewrite_manifests(WriterRole::Worker, FQN, &opts)
            .await;
        assert!(rw.expect("rewrite manifests").snapshot_id.is_some());
        let now = chrono::Utc::now().timestamp_micros();
        let alerts = monitor.evaluate(&short, now, Some(&meta().await)).await;
        assert!(
            alerts
                .expect("stale")
                .iter()
                .any(|a| matches!(a, HealthAlert::FreshnessBreach { .. }))
        );
        // 常量基线（跨度 0）后值域展开，同样判 `range_width` 漂移。
        append_main(&lake, &bars(&sch, D0 + 6, &ids, |_| 10.0, 1.0)).await;
        append_main(&lake, &bars(&sch, D0 + 7, &ids, |i| i as f64, 1.0)).await;
        let alerts = monitor.evaluate(&policy, now, Some(&meta().await)).await;
        assert!(alerts.expect("const").iter().any(|a| matches!(a,
            HealthAlert::DistributionDrift { metric: "range_width", column, .. } if column == "close")));
        // 维护重写后过期快照只剩 Replace 头：已过期的 main 祖先仍凭持久化父指针计入新鲜度。
        let mt = lake.maintainer();
        let rw = mt.rewrite_manifests(WriterRole::Worker, FQN, &opts).await;
        assert!(rw.expect("rewrite manifests").snapshot_id.is_some());
        let exp = qdp_lake::ExpireSnapshotsOptions {
            max_snapshot_age_ms: 0,
            now_ms: Some(now / 1_000 + 86_400_000),
            ..Default::default()
        };
        let rep = mt.expire_snapshots(WriterRole::Worker, FQN, &exp).await;
        assert!(!rep.expect("expire").expired_snapshot_ids.is_empty());
        let m = meta().await;
        let head = m.snapshot_for_ref("main").expect("head");
        assert!(m.snapshot_by_id(head.parent_snapshot_id().expect("parent")).is_none());
        let alerts = monitor.evaluate(&policy, now, Some(&m)).await.expect("expired");
        assert!(
            !alerts.iter().any(|a| matches!(a, HealthAlert::FreshnessBreach { .. })),
            "{alerts:?}"
        );
        let never = HealthPolicy::new("silver.never_written", Duration::from_secs(60));
        let alerts = HealthMonitor::new(store.clone(), None)
            .evaluate(&never, now, None)
            .await
            .expect("evaluate");
        assert!(matches!(
            alerts[..],
            [HealthAlert::FreshnessBreach {
                last_commit_us: None,
                ..
            }]
        ));
        let mut bad = policy.clone();
        bad.volume_drop_ratio = 1.5;
        assert!(matches!(
            monitor.evaluate(&bad, now, None).await,
            Err(QualityError::InvalidThreshold(_))
        ));
    })
    .await;
}

/// 可空列的空槽底层仍存着"合法"值（id 0/1、交易日 D0、收盘后时间）：规则必须看有效位，
/// 阻断规则判违规并以 JSON `null` 输出样本，告警规则跳过；分区日逼近 `i32::MAX` 不溢出。
fn nullable_columns_fail_closed_with_null_samples(ctx: &GateContext) {
    use arrow::buffer::NullBuffer;
    let mask = |v: &[bool]| Some(NullBuffer::from(v.to_vec()));
    let ids = |v: Vec<i64>, m: &[bool]| Arc::new(Int64Array::new(v.into(), mask(m))) as _;
    let days = |v: Vec<i32>, m: &[bool]| Arc::new(Date32Array::new(v.into(), mask(m))) as _;
    let at = close_us(D0) + 1;
    let ts = Arc::new(TimestampMicrosecondArray::new(
        vec![at; 3].into(),
        mask(&[true, true, false]),
    ));
    let b = RecordBatch::try_from_iter([
        ("instrument_id", ids(vec![1; 3], &[true; 3])),
        ("trade_date", days(vec![D0; 3], &[true, false, true])),
        ("available_time", ts as _),
    ])
    .expect("batch");
    let v = Rule::<Bars>::eval(&AvailableTimeAfterClose, &b, ctx).into_result();
    assert_eq!(v.details["violations"], 2, "{v:?}");
    assert_eq!(
        v.details["samples"],
        serde_json::json!([[1, null, at], [1, D0, null]])
    );

    let b = RecordBatch::try_from_iter([
        ("instrument_id", ids(vec![0, 0], &[true, false])),
        ("trade_date", days(vec![D0, D0], &[true, true])),
        (
            "adj_factor",
            Arc::new(Float64Array::from(vec![1.0, 1.0])) as _,
        ),
    ])
    .expect("batch");
    let v = Rule::<Bars>::eval(&AdjustmentAfterAnnouncement, &b, ctx).into_result();
    assert_eq!(v.details["violations"], 1, "{v:?}");
    assert!(v.details["samples"][0]["instrument_id"].is_null());

    let close = Float64Array::new(vec![17.0, 17.0].into(), mask(&[false, true]));
    let b = RecordBatch::try_from_iter([
        ("instrument_id", ids(vec![3, 4], &[true, true])),
        ("close", Arc::new(close) as _),
    ])
    .expect("batch");
    let v = Rule::<Bars>::eval(&PriceJumpExplained, &b, ctx).into_result();
    assert_eq!(
        v.details["samples"],
        serde_json::json!([{ "instrument_id": 4, "previous_close": 10.0, "close": 17.0 }])
    );

    // 空证券（底层 7 无 bar）无法确认无 bar → 阻断级；ex_date = i32::MAX 恰在饱和上界内。
    let mut actx = ctx.clone();
    actx.partition_date = Some(i32::MAX - 1);
    actx.instruments_with_bars = BTreeSet::from([1]);
    let b = RecordBatch::try_from_iter([
        ("instrument_id", ids(vec![7, 1, 1], &[false, true, true])),
        ("ex_date", days(vec![0, i32::MAX, -1], &[false, true, true])),
    ])
    .expect("batch");
    let v = Rule::<Actions>::eval(&InvalidActionDatesWithBars, &b, &actx).into_result();
    assert_eq!(
        v.details["samples"],
        serde_json::json!([{ "instrument_id": null, "ex_date": null }, { "instrument_id": 1, "ex_date": -1 }])
    );
    let v = Rule::<Actions>::eval(&InvalidActionDatesNoBars, &b, &actx).into_result();
    assert_eq!(v.details["violations"], 0, "{v:?}");
}
