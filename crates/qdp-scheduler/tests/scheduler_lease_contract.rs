use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use arrow::array::{
    Array, Date32Array, Float64Array, Int64Array, StringArray, TimestampMicrosecondArray,
};
use arrow::record_batch::RecordBatch;
use chrono::{NaiveDate, TimeZone, Utc};
use qdp_catalog::{AccessClass, CatalogDbConfig, CatalogStore, TableOwner};
use qdp_core::{LicenseClass, SessionKind, TimestampUs};
use qdp_lake::iceberg::spec::{MAIN_BRANCH, NestedField, PrimitiveType, Schema, Transform, Type};
use qdp_lake::{
    CommitOp, ExpireSnapshotsOptions, LakeCommitter, ParquetWriteOptions, RemoveOrphanFilesOptions,
    RewriteDataFilesOptions, RewriteManifestsOptions, SqlLakeCommitter, WriterRole, arrow_schema,
    write_data_file,
};
use qdp_scheduler::{
    AssetDag, AutoMaintenanceTrigger, DagNodeSpec, DependencyRule, MaintenancePolicy,
    MarketCalendar, PartitionContext, PartitionOutcome, PartitionStatus, PartitionWorker,
    SchedulerError, SchedulerStore, WorkerConfig,
};
use serde_json::json;
use tempfile::TempDir;

fn d(y: i32, m: u32, day: u32) -> NaiveDate {
    NaiveDate::from_ymd_opt(y, m, day).expect("valid date")
}

fn utc_ts(y: i32, m: u32, day: u32, h: u32, min: u32, s: u32) -> TimestampUs {
    TimestampUs::from_datetime_utc(
        Utc.with_ymd_and_hms(y, m, day, h, min, s)
            .single()
            .expect("valid utc"),
    )
}

async fn run_on_backends(tag: &str, check: impl AsyncFn(&SchedulerStore, &str)) {
    let tmp = TempDir::new().expect("tempdir");
    let sq_url = format!(
        "sqlite://{}?mode=rwc",
        tmp.path().join("sched.db").display()
    );
    let sqlite = SchedulerStore::connect(&sq_url)
        .await
        .expect("sqlite connect");
    sqlite.init_schema().await.expect("sqlite schema");
    check(&sqlite, "sqlite").await;
    sqlite.close().await;

    let Ok(pg_url) = std::env::var("QDP_TEST_PG_URL") else {
        eprintln!("QDP_TEST_PG_URL unset: PostgreSQL leg of `{tag}` skipped");
        return;
    };
    let db = format!("qdp_sched_{tag}");
    let (base, _) = pg_url
        .rsplit_once('/')
        .expect("QDP_TEST_PG_URL must name a db");
    let admin = CatalogStore::connect(&pg_url).await.expect("pg admin");
    let drop_sql = format!("DROP DATABASE IF EXISTS {db} WITH (FORCE)");
    admin.execute_sql(&drop_sql).await.expect("drop stale");
    admin
        .execute_sql(&format!("CREATE DATABASE {db}"))
        .await
        .expect("create db");

    let cfg = CatalogDbConfig::new(format!("{base}/{db}"))
        .max_connections(16)
        .acquire_timeout(Duration::from_secs(15));
    let pg = SchedulerStore::from_pool(cfg.connect().await.expect("pg connect"));
    pg.init_schema().await.expect("pg schema");
    check(&pg, "postgres").await;
    pg.close().await;

    admin.execute_sql(&drop_sql).await.expect("drop db");
    admin.close().await;
}

#[tokio::test]
async fn financial_calendar_and_dag_dependencies_gate_downstream_partitions() {
    run_on_backends("cal_dag", async |store, backend| {
        let nyse = MarketCalendar::nyse_daily();
        let july_windows = nyse
            .expand_windows(d(2024, 7, 1), d(2024, 7, 8))
            .expect("nyse july");
        let july_keys: Vec<_> = july_windows
            .iter()
            .map(|w| w.partition_key.as_str())
            .collect();
        // Skips July 4 Independence Day and July 6-7 weekend.
        assert_eq!(
            july_keys,
            vec![
                "2024-07-01",
                "2024-07-02",
                "2024-07-03",
                "2024-07-05",
                "2024-07-08"
            ]
        );
        assert_eq!(july_windows[2].session_kind, SessionKind::EarlyClose);
        assert_eq!(july_windows[2].ready_at, utc_ts(2024, 7, 3, 17, 20, 0));

        // Early close on Black Friday 2024-11-29 (13:20 ET = 18:20 UTC) vs regular 2024-11-27 (16:20 ET = 21:20 UTC).
        let nov_windows = nyse
            .expand_windows(d(2024, 11, 27), d(2024, 11, 29))
            .expect("nyse nov");
        assert_eq!(nov_windows.len(), 2);
        assert_eq!(nov_windows[0].session_kind, SessionKind::RegularClose);
        assert_eq!(nov_windows[0].ready_at, utc_ts(2024, 11, 27, 21, 20, 0));
        assert_eq!(nov_windows[1].session_kind, SessionKind::EarlyClose);
        assert_eq!(nov_windows[1].ready_at, utc_ts(2024, 11, 29, 18, 20, 0));

        // Crypto24x7 daily & hourly calendars include weekends/holidays continuously.
        let crypto_d = MarketCalendar::crypto_daily()
            .expand_windows(d(2024, 12, 24), d(2024, 12, 26))
            .expect("crypto daily");
        assert_eq!(crypto_d.len(), 3);
        let crypto_h = MarketCalendar::crypto_hourly()
            .expand_windows(d(2024, 12, 25), d(2024, 12, 25))
            .expect("crypto hourly");
        assert_eq!(crypto_h.len(), 24);
        assert_eq!(crypto_h[0].partition_key, "2024-12-25T00");
        assert_eq!(crypto_h[23].partition_key, "2024-12-25T23");
        assert_eq!(
            MarketCalendar::crypto_hourly()
                .lookback_keys("2024-12-25T02", 3, true)
                .expect("hourly lookback"),
            vec!["2024-12-25T00", "2024-12-25T01", "2024-12-25T02"]
        );

        // Cyclic DAG and missing upstream must be rejected at build time.
        let cyclic = AssetDag::new(
            "bad-cycle",
            vec![
                DagNodeSpec::new("a", nyse.clone()).depends_on("c", DependencyRule::Aligned),
                DagNodeSpec::new("b", nyse.clone()).depends_on("a", DependencyRule::Aligned),
                DagNodeSpec::new("c", nyse.clone()).depends_on("b", DependencyRule::Aligned),
            ],
        );
        assert!(matches!(cyclic, Err(SchedulerError::CyclicDag { .. })));

        let missing = AssetDag::new(
            "bad-up",
            vec![DagNodeSpec::new("a", nyse.clone()).depends_on("ghost", DependencyRule::Aligned)],
        );
        assert!(matches!(
            missing,
            Err(SchedulerError::MissingUpstreamNode { .. })
        ));

        // Verify Black Friday early-close readiness gating in DB claim.
        let bf_dag =
            AssetDag::new("bf-dag", vec![DagNodeSpec::new("bars", nyse.clone())]).expect("bf dag");
        let bf_plan = bf_dag
            .plan_run("bf-run", d(2024, 11, 29), d(2024, 11, 29))
            .expect("bf plan");
        store
            .register_run(&bf_plan, utc_ts(2024, 11, 29, 0, 0, 0))
            .await
            .expect("register bf");
        let before_close = store
            .claim_partitions(
                "bf-dag",
                "bf-run",
                "w1",
                Duration::from_secs(30),
                4,
                utc_ts(2024, 11, 29, 18, 19, 59),
            )
            .await
            .expect("claim before");
        assert!(
            before_close.is_empty(),
            "{backend}: early close must gate before 13:20 ET"
        );
        let at_ready = store
            .claim_partitions(
                "bf-dag",
                "bf-run",
                "w1",
                Duration::from_secs(30),
                4,
                utc_ts(2024, 11, 29, 18, 20, 0),
            )
            .await
            .expect("claim at ready");
        assert_eq!(at_ready.len(), 1);
        assert_eq!(at_ready[0].partition_key, "2024-11-29");

        // Multi-node DAG: raw_bars -> aligned adj_bars & 3-day rolling_features.
        let dag = AssetDag::new(
            "equity-pipeline",
            vec![
                DagNodeSpec::new("raw_bars", nyse.clone()).with_max_attempts(2),
                DagNodeSpec::new("adj_bars", nyse.clone())
                    .depends_on("raw_bars", DependencyRule::Aligned),
                DagNodeSpec::new("rolling_3d", nyse.clone()).depends_on(
                    "raw_bars",
                    DependencyRule::RollingWindow {
                        lookback: 3,
                        include_current: true,
                    },
                ),
            ],
        )
        .expect("valid dag");

        let ranges = HashMap::from([
            ("raw_bars".to_owned(), (d(2024, 7, 1), d(2024, 7, 8))),
            ("adj_bars".to_owned(), (d(2024, 7, 5), d(2024, 7, 8))),
            ("rolling_3d".to_owned(), (d(2024, 7, 5), d(2024, 7, 8))),
        ]);
        let plan = dag
            .plan_run_with_ranges("run-july", &ranges)
            .expect("plan july");
        let now = utc_ts(2024, 7, 10, 0, 0, 0);
        store.register_dag(&dag, now).await.expect("reg dag");
        store.register_run(&plan, now).await.expect("reg run");

        // Initially only raw_bars (5 sessions) are claimable; downstream adj_bars & rolling_3d are gated.
        let c1 = store
            .claim_partitions(
                "equity-pipeline",
                "run-july",
                "w1",
                Duration::from_secs(30),
                20,
                now,
            )
            .await
            .expect("c1");
        assert_eq!(c1.len(), 5);
        assert!(c1.iter().all(|l| l.node_id == "raw_bars"));

        // Complete 2024-07-01, 2024-07-02, 2024-07-03: rolling_3d@07-05 still needs raw_bars@07-05.
        for l in &c1 {
            if l.partition_key.as_str() <= "2024-07-03" {
                store
                    .mark_succeeded(l, &PartitionOutcome::default(), now)
                    .await
                    .expect("ok");
            }
        }
        let c2 = store
            .claim_partitions(
                "equity-pipeline",
                "run-july",
                "w1",
                Duration::from_secs(30),
                20,
                now,
            )
            .await
            .expect("c2");
        assert!(
            c2.is_empty(),
            "{backend}: downstream must remain blocked until 07-05 succeeds"
        );

        // Complete raw_bars@07-05: now BOTH adj_bars@07-05 (1:1) and rolling_3d@07-05 (needs 07-02,07-03,07-05) unblock!
        let raw_05 = c1
            .iter()
            .find(|l| l.partition_key == "2024-07-05")
            .expect("raw 05");
        store
            .mark_succeeded(raw_05, &PartitionOutcome::default(), now)
            .await
            .expect("ok 05");

        let c3 = store
            .claim_partitions(
                "equity-pipeline",
                "run-july",
                "w1",
                Duration::from_secs(30),
                20,
                now,
            )
            .await
            .expect("c3");
        let claimed_pairs: HashSet<_> = c3
            .iter()
            .map(|l| (l.node_id.as_str(), l.partition_key.as_str()))
            .collect();
        assert_eq!(
            claimed_pairs,
            HashSet::from([("adj_bars", "2024-07-05"), ("rolling_3d", "2024-07-05")])
        );

        // Verify failure retry -> DEAD_LETTER on max_attempts = 2 on raw_bars@2024-07-08.
        let raw_08 = c1
            .iter()
            .find(|l| l.partition_key == "2024-07-08")
            .expect("raw 08");
        let st1 = store
            .mark_failed(
                raw_08,
                "transient error",
                Some(TimestampUs(now.0 + 1_000)),
                now,
            )
            .await
            .expect("fail 1");
        assert_eq!(st1, PartitionStatus::RetryWait);
        let retried = store
            .claim_partitions(
                "equity-pipeline",
                "run-july",
                "w2",
                Duration::from_secs(30),
                20,
                TimestampUs(now.0 + 2_000),
            )
            .await
            .expect("retry claim");
        assert_eq!(retried.len(), 1);
        assert_eq!(retried[0].lease_epoch, 2);
        let st2 = store
            .mark_failed(
                &retried[0],
                "permanent error",
                None,
                TimestampUs(now.0 + 2_500),
            )
            .await
            .expect("fail 2");
        assert_eq!(st2, PartitionStatus::DeadLetter);

        // Cascading dead-letter: blocked downstream adj_bars@07-08 and rolling_3d@07-08 terminate cleanly.
        let cascaded = store
            .reap_exhausted_leases("equity-pipeline", "run-july", TimestampUs(now.0 + 3_000))
            .await
            .expect("cascade dead letter");
        assert!(
            cascaded >= 2,
            "{backend}: blocked downstream must cascade to DEAD_LETTER"
        );

        // Zero-partition weekend-only run must terminate immediately under PartitionWorker.
        let empty_plan = bf_dag
            .plan_run("weekend-empty", d(2024, 7, 6), d(2024, 7, 7))
            .expect("empty weekend plan");
        assert!(empty_plan.partitions.is_empty());
        store
            .register_run(&empty_plan, now)
            .await
            .expect("reg empty");
        let empty_worker = PartitionWorker::try_new(
            store.clone(),
            WorkerConfig {
                poll_interval: Duration::from_millis(5),
                ..WorkerConfig::new("empty-w")
            },
        )
        .expect("empty worker");
        let empty_stats = empty_worker
            .run_until_complete("bf-dag", "weekend-empty", |_| async {
                Ok(PartitionOutcome::default())
            })
            .await
            .expect("empty run terminates");
        assert_eq!(empty_stats.succeeded, 0);

        // Live RUNNING-state zombie lease_epoch test (both cross-owner and same-owner re-claim).
        let fence_dag = AssetDag::new(
            "fence-dag",
            vec![
                DagNodeSpec::new("up", nyse.clone()).with_max_attempts(4),
                DagNodeSpec::new("down", nyse.clone())
                    .with_max_attempts(2)
                    .depends_on("up", DependencyRule::Aligned),
            ],
        )
        .expect("fence dag");
        let fence_plan = fence_dag
            .plan_run("fence-run", d(2024, 7, 1), d(2024, 7, 1))
            .expect("fence plan");
        store
            .register_run(&fence_plan, now)
            .await
            .expect("reg fence");

        let e1 = store
            .claim_partitions(
                "fence-dag",
                "fence-run",
                "w1",
                Duration::from_millis(50),
                1,
                now,
            )
            .await
            .expect("w1 claim");
        assert_eq!(e1[0].lease_epoch, 1);
        store
            .save_checkpoint(&e1[0], &json!({"owner": "w1"}), now)
            .await
            .expect("w1 cp");

        // Lease expires; w2 claims at epoch = 2 while status stays RUNNING.
        let t_exp = TimestampUs(now.0 + 100_000);
        let e2 = store
            .claim_partitions(
                "fence-dag",
                "fence-run",
                "w2",
                Duration::from_millis(50),
                1,
                t_exp,
            )
            .await
            .expect("w2 claim");
        assert_eq!(e2[0].lease_epoch, 2);
        store
            .save_checkpoint(&e2[0], &json!({"owner": "w2", "step": 2}), t_exp)
            .await
            .expect("w2 cp");

        // While w2 is actively RUNNING at epoch = 2, stale epoch = 1 must be rejected on all 4 paths.
        assert!(matches!(
            store
                .renew_lease(&e1[0], Duration::from_secs(10), t_exp)
                .await,
            Err(SchedulerError::LeaseLost(_))
        ));
        assert!(matches!(
            store
                .save_checkpoint(&e1[0], &json!({"rogue": 1}), t_exp)
                .await,
            Err(SchedulerError::LeaseLost(_))
        ));
        assert!(matches!(
            store
                .mark_succeeded(&e1[0], &PartitionOutcome::default(), t_exp)
                .await,
            Err(SchedulerError::LeaseLost(_))
        ));
        assert!(matches!(
            store.mark_failed(&e1[0], "rogue", None, t_exp).await,
            Err(SchedulerError::LeaseLost(_))
        ));

        // Same-owner re-claim after expiry bumps epoch = 3; stale epoch = 2 of same owner is also rejected.
        let t_exp2 = TimestampUs(t_exp.0 + 100_000);
        let e3 = store
            .claim_partitions(
                "fence-dag",
                "fence-run",
                "w2",
                Duration::from_secs(10),
                1,
                t_exp2,
            )
            .await
            .expect("w2 reclaim");
        assert_eq!(e3[0].lease_epoch, 3);
        assert_eq!(e3[0].latest_checkpoint, json!({"owner": "w2", "step": 2}));
        assert!(matches!(
            store
                .save_checkpoint(&e2[0], &json!({"stale": 2}), t_exp2)
                .await,
            Err(SchedulerError::LeaseLost(_))
        ));
        assert!(matches!(
            store
                .mark_succeeded(&e2[0], &PartitionOutcome::default(), t_exp2)
                .await,
            Err(SchedulerError::LeaseLost(_))
        ));
        store
            .mark_succeeded(&e3[0], &PartitionOutcome::default(), t_exp2)
            .await
            .expect("epoch 3 succeeds");

        // Poison-pill consecutive crashes (without mark_failed) converge to DEAD_LETTER and block downstream.
        let poison_plan = fence_dag
            .plan_run("poison-run", d(2024, 7, 1), d(2024, 7, 1))
            .expect("poison plan");
        store
            .register_run(&poison_plan, now)
            .await
            .expect("reg poison");
        // Manually exhaust up@2024-07-01 via 4 crash claims (max_attempts = 4) without mark_failed.
        for i in 0..4_i64 {
            let t = TimestampUs(now.0 + i * 200_000);
            let l = store
                .claim_partitions(
                    "fence-dag",
                    "poison-run",
                    "crash-w",
                    Duration::from_millis(50),
                    1,
                    t,
                )
                .await
                .expect("crash claim");
            assert_eq!(l.len(), 1);
            assert_eq!(l[0].node_id, "up");
        }
        let poison_worker = PartitionWorker::try_new(
            store.clone(),
            WorkerConfig {
                poll_interval: Duration::from_millis(5),
                lease_ttl: Duration::from_millis(50),
                heartbeat_interval: Duration::from_millis(15),
                ..WorkerConfig::new("reaper-w")
            },
        )
        .expect("reaper worker");
        tokio::time::sleep(Duration::from_millis(70)).await;
        let poison_stats = poison_worker
            .run_until_complete("fence-dag", "poison-run", |_| async {
                Ok(PartitionOutcome::default())
            })
            .await
            .expect("poison run converges");
        assert_eq!(poison_stats.succeeded, 0);
        let poison_counts = store
            .run_status_counts("fence-dag", "poison-run")
            .await
            .expect("poison counts");
        assert_eq!(
            poison_counts.dead_letter, 2,
            "{backend}: up + down must both reach DEAD_LETTER"
        );

        // Single-partition panic isolation: panicking partition must not abort batch siblings or worker.
        let iso_dag = AssetDag::new(
            "iso-dag",
            vec![DagNodeSpec::new("iso", nyse.clone()).with_max_attempts(2)],
        )
        .expect("iso dag");
        let iso_plan = iso_dag
            .plan_run("iso-run", d(2024, 7, 1), d(2024, 7, 3))
            .expect("iso plan");
        store.register_run(&iso_plan, now).await.expect("reg iso");
        let iso_worker = PartitionWorker::try_new(
            store.clone(),
            WorkerConfig {
                claim_batch_size: 3,
                poll_interval: Duration::from_millis(5),
                retry_base_delay: Duration::from_millis(5),
                ..WorkerConfig::new("iso-w")
            },
        )
        .expect("iso worker");
        let iso_stats = iso_worker
            .run_until_complete("iso-dag", "iso-run", |ctx| async move {
                if ctx.partition_key == "2024-07-01" && ctx.attempt == 1 {
                    panic!("simulated single-partition panic");
                }
                Ok(PartitionOutcome::default())
            })
            .await
            .expect("iso worker survives panic");
        assert_eq!(
            iso_stats.succeeded, 3,
            "{backend}: all 3 partitions must succeed after isolated panic retry"
        );

        // Local TTL expiry self-fencing: when DB pool closes mid-execution, worker cancels handler at deadline.
        if backend == "sqlite" {
            let tmp_f = TempDir::new().expect("tmp fence");
            let f_url = format!(
                "sqlite://{}?mode=rwc",
                tmp_f.path().join("fence.db").display()
            );
            let f_store = SchedulerStore::connect(&f_url).await.expect("f store");
            f_store.init_schema().await.expect("f schema");
            let f_plan = iso_dag
                .plan_run("ttl-run", d(2024, 7, 1), d(2024, 7, 1))
                .expect("ttl plan");
            f_store.register_run(&f_plan, now).await.expect("reg ttl");
            let f_worker = PartitionWorker::try_new(
                f_store.clone(),
                WorkerConfig {
                    lease_ttl: Duration::from_millis(120),
                    heartbeat_interval: Duration::from_millis(30),
                    poll_interval: Duration::from_millis(5),
                    ..WorkerConfig::new("ttl-w")
                },
            )
            .expect("ttl worker");
            let side_effect_done = Arc::new(AtomicBool::new(false));
            let se = Arc::clone(&side_effect_done);
            let (tx, rx) = tokio::sync::oneshot::channel();
            let tx = Arc::new(tokio::sync::Mutex::new(Some(tx)));
            let h = tokio::spawn(async move {
                let _ = f_worker
                    .run_until_complete("iso-dag", "ttl-run", move |_| {
                        let se = Arc::clone(&se);
                        let tx = Arc::clone(&tx);
                        async move {
                            if let Some(s) = tx.lock().await.take() {
                                let _ = s.send(());
                            }
                            tokio::time::sleep(Duration::from_secs(2)).await;
                            se.store(true, Ordering::Release);
                            Ok(PartitionOutcome::default())
                        }
                    })
                    .await;
            });
            let _ = rx.await;
            f_store.close().await;
            tokio::time::sleep(Duration::from_millis(220)).await;
            h.abort();
            assert!(
                !side_effect_done.load(Ordering::Acquire),
                "local TTL fencing must cancel handler before side effect"
            );
        }
    })
    .await;
}

#[tokio::test]
async fn two_thousand_five_hundred_twenty_partitions_parallel_claim_crash_takeover_zero_duplicates()
{
    let nyse = MarketCalendar::nyse_daily();
    let all_windows = nyse
        .expand_windows(d(2015, 1, 1), d(2025, 12, 31))
        .expect("expand 10y");
    assert!(all_windows.len() >= 2520);
    let end_2520 = all_windows[2519].session_date;
    let dag = AssetDag::new(
        "nyse-backfill-10y",
        vec![DagNodeSpec::new("daily", nyse).with_max_attempts(6)],
    )
    .expect("dag");

    run_on_backends("2520_parallel", async |store, backend| {
        let now = utc_ts(2026, 1, 1, 0, 0, 0);
        store.register_dag(&dag, now).await.expect("reg dag");

        // 1. Single-worker serial baseline (claim_batch_size = 1, 2ms simulated async work).
        let serial_plan = dag
            .plan_run("serial-2520", d(2015, 1, 1), end_2520)
            .expect("serial plan");
        assert_eq!(serial_plan.partitions.len(), 2520);
        store
            .register_run(&serial_plan, now)
            .await
            .expect("register serial");

        let mut serial_cfg = WorkerConfig::new("serial-w0");
        serial_cfg.claim_batch_size = 1;
        serial_cfg.lease_ttl = Duration::from_secs(10);
        serial_cfg.heartbeat_interval = Duration::from_secs(2);
        serial_cfg.poll_interval = Duration::from_millis(5);
        let serial_worker = PartitionWorker::try_new(store.clone(), serial_cfg).expect("w0");

        let serial_start = Instant::now();
        let serial_stats = serial_worker
            .run_until_complete("nyse-backfill-10y", "serial-2520", |ctx| async move {
                tokio::time::sleep(Duration::from_millis(1)).await;
                Ok(PartitionOutcome {
                    checkpoint: Some(json!({"done": ctx.partition_key})),
                    output_snapshot_id: Some(1),
                    rows_written: Some(10),
                })
            })
            .await
            .expect("serial complete");
        let serial_elapsed = serial_start.elapsed();
        assert_eq!(serial_stats.succeeded, 2520);

        // 2. Parallel 8-worker run with injected crash + checkpoint resumption + zombie fencing!
        let parallel_plan = dag
            .plan_run("parallel-2520", d(2015, 1, 1), end_2520)
            .expect("parallel plan");
        assert_eq!(parallel_plan.partitions.len(), 2520);
        store
            .register_run(&parallel_plan, now)
            .await
            .expect("register parallel");

        // Inject a crashed worker holding 8 leases at epoch = 1 with saved checkpoints.
        let now_real = TimestampUs::from_datetime_utc(Utc::now());
        let zombie_leases = store
            .claim_partitions(
                "nyse-backfill-10y",
                "parallel-2520",
                "crashed-worker",
                Duration::from_millis(120),
                8,
                now_real,
            )
            .await
            .expect("zombie claim");
        assert_eq!(zombie_leases.len(), 8);
        for zl in &zombie_leases {
            assert_eq!(zl.lease_epoch, 1);
            store
                .save_checkpoint(zl, &json!({"phase": "partial", "rows": 42}), now_real)
                .await
                .expect("save partial cp");
        }
        // Let the crashed worker's 120ms lease expire without heartbeat.
        tokio::time::sleep(Duration::from_millis(160)).await;

        let resumed_keys = Arc::new(Mutex::new(HashSet::new()));
        let zombie_keys: Arc<HashSet<String>> = Arc::new(
            zombie_leases
                .iter()
                .map(|l| l.partition_key.clone())
                .collect(),
        );

        let parallel_start = Instant::now();
        let mut handles = Vec::new();
        let mut all_stats = Vec::new();
        for idx in 0..8 {
            let mut cfg = WorkerConfig::new(format!("worker-{idx}"));
            cfg.claim_batch_size = 8;
            cfg.lease_ttl = Duration::from_millis(250);
            cfg.heartbeat_interval = Duration::from_millis(60);
            cfg.poll_interval = Duration::from_millis(5);
            cfg.retry_base_delay = Duration::from_millis(10);
            let worker = PartitionWorker::try_new(store.clone(), cfg).expect("worker");
            all_stats.push(Arc::clone(worker.stats()));
            let resumed = Arc::clone(&resumed_keys);
            let zkeys = Arc::clone(&zombie_keys);
            handles.push(tokio::spawn(async move {
                worker
                    .run_until_complete(
                        "nyse-backfill-10y",
                        "parallel-2520",
                        move |ctx: PartitionContext| {
                            let resumed = Arc::clone(&resumed);
                            let zkeys = Arc::clone(&zkeys);
                            async move {
                                if zkeys.contains(&ctx.partition_key) {
                                    assert!(ctx.lease_epoch >= 2, "takeover must bump lease_epoch");
                                    if ctx.latest_checkpoint.get("phase").and_then(|v| v.as_str())
                                        == Some("partial")
                                    {
                                        resumed
                                            .lock()
                                            .expect("lock")
                                            .insert(ctx.partition_key.clone());
                                    }
                                }
                                tokio::time::sleep(Duration::from_millis(1)).await;
                                ctx.save_checkpoint(&json!({"phase": "committed", "epoch": ctx.lease_epoch}))
                                    .await?;
                                Ok(PartitionOutcome {
                                    checkpoint: Some(json!({"phase": "committed", "epoch": ctx.lease_epoch})),
                                    output_snapshot_id: Some(ctx.lease_epoch),
                                    rows_written: Some(100),
                                })
                            }
                        },
                    )
                    .await
            }));
        }

        // Mid-run crash injection: abort worker-0 after 30ms; workers 1..7 take over any lost leases.
        tokio::time::sleep(Duration::from_millis(30)).await;
        handles[0].abort();

        for (idx, h) in handles.into_iter().enumerate() {
            match h.await {
                Ok(Ok(_)) => {}
                Ok(Err(e)) => panic!("{backend} worker-{idx} failed: {e}"),
                Err(je) if idx == 0 && je.is_cancelled() => {}
                Err(je) => panic!("{backend} worker-{idx} panicked: {je}"),
            }
        }
        let parallel_elapsed = parallel_start.elapsed();
        // worker-0 is aborted at an arbitrary await point: its DB commit may land while the
        // in-memory counter increment is cancelled, so take its count from the durable owner
        // column; surviving workers 1..7 must match the DB exactly.
        let sql = "SELECT lease_owner, COUNT(*) FROM qdp_scheduler_partitions \
                   WHERE dag_id = 'nyse-backfill-10y' AND run_id = 'parallel-2520' AND status = 'SUCCEEDED' \
                   GROUP BY lease_owner";
        let by_owner: HashMap<String, i64> = qdp_catalog::with_backend!(store, |p| {
            sqlx::query_as::<_, (String, i64)>(sql)
                .fetch_all(p)
                .await
                .expect("owner counts")
        })
        .into_iter()
        .collect();
        let mut total_succeeded = 0usize;
        for (idx, st) in all_stats.iter().enumerate() {
            let (mem, db) = (
                st.snapshot().succeeded,
                by_owner.get(&format!("worker-{idx}")).copied().unwrap_or(0) as usize,
            );
            if idx == 0 {
                assert!(mem <= db, "{backend}: aborted worker-0 counted {mem} > {db} durable");
                total_succeeded += db;
            } else {
                assert_eq!(mem, db, "{backend}: worker-{idx} stats must match durable commits");
                total_succeeded += mem;
            }
        }

        // Now crashed zombie worker wakes up with stale lease_epoch=1 and tries every write path.
        let mut zombie_write_successes = 0usize;
        for zl in &zombie_leases {
            let later = TimestampUs::from_datetime_utc(Utc::now());
            if store.renew_lease(zl, Duration::from_secs(30), later).await.is_ok() {
                zombie_write_successes += 1;
            }
            if store.save_checkpoint(zl, &json!({"rogue": true}), later).await.is_ok() {
                zombie_write_successes += 1;
            }
            if store
                .mark_succeeded(zl, &PartitionOutcome::default(), later)
                .await
                .is_ok()
            {
                zombie_write_successes += 1;
            }
            if store.mark_failed(zl, "rogue", None, later).await.is_ok() {
                zombie_write_successes += 1;
            }
        }
        assert_eq!(zombie_write_successes, 0, "{backend}: zombie epoch=1 must be rejected");
        assert_eq!(
            *resumed_keys.lock().expect("lock"),
            *zombie_keys,
            "{backend}: all 8 crashed partitions must resume from saved checkpoint"
        );

        let counts = store
            .run_status_counts("nyse-backfill-10y", "parallel-2520")
            .await
            .expect("counts");
        assert_eq!(counts.total, 2520);
        assert_eq!(counts.succeeded, 2520);
        assert_eq!(counts.dead_letter, 0);
        assert_eq!(total_succeeded, 2520, "{backend}: zero duplicate commits allowed");
        assert!(
            parallel_elapsed < serial_elapsed,
            "{backend}: parallel ({parallel_elapsed:?}) must be significantly faster than serial ({serial_elapsed:?})"
        );
    })
    .await;
}

fn lake_schema() -> Schema {
    use PrimitiveType::{Date, Double, Long, String as Str, Timestamptz};
    let f = |id, n, t| Arc::new(NestedField::new(id, n, Type::Primitive(t), true));
    Schema::builder()
        .with_fields([
            f(1, "id", Long),
            f(2, "symbol", Str),
            f(3, "partition_date", Date),
            f(4, "event_time", Timestamptz),
            f(5, "available_at", Timestamptz),
            f(6, "close", Double),
        ])
        .build()
        .expect("schema")
}

fn bar_batch(day: i32, id: i64, close: f64) -> RecordBatch {
    let t0 = i64::from(day) * 86_400_000_000 + id * 1_000_000;
    let ev = Arc::new(TimestampMicrosecondArray::from_iter_values([t0]).with_timezone("+00:00"));
    let av = Arc::new(
        TimestampMicrosecondArray::from_iter_values([t0 + 60_000_000]).with_timezone("+00:00"),
    );
    let cols: Vec<Arc<dyn Array>> = vec![
        Arc::new(Int64Array::from_iter_values([id])),
        Arc::new(StringArray::from_iter_values(["AAPL"])),
        Arc::new(Date32Array::from_iter_values([day])),
        ev,
        av,
        Arc::new(Float64Array::from_iter_values([close])),
    ];
    RecordBatch::try_new(arrow_schema(&lake_schema()).expect("arrow"), cols).expect("batch")
}

#[tokio::test]
async fn auto_maintenance_trigger_executes_lake_compaction_with_exclusive_lease() {
    run_on_backends("maint", async |store, backend| {
        let tmp = TempDir::new().expect("tempdir");
        let root = tmp.path().canonicalize().expect("canon");
        let wh = format!("file://{}/wh", root.display());

        let committer = SqlLakeCommitter::from_pool(store.pool().clone(), "qdp", &wh);
        let cat = CatalogStore::from_pool(store.pool().clone());
        cat.run_migrations().await.expect("catalog migrations");

        let table = "silver.equity_bar_1d";
        cat.register_table_owner(&TableOwner {
            table_fqn: table.into(),
            table_owner: "qdp-worker".into(),
            access_class: AccessClass::Metered,
            pit_time_col: "available_at".into(),
            license_class: LicenseClass::SyntheticPublic,
        })
        .await
        .expect("register owner");

        committer
            .create_table(
                WriterRole::Worker,
                table,
                lake_schema(),
                &[("partition_date", Transform::Identity)],
                BTreeMap::new(),
            )
            .await
            .expect("create table");

        let (_, meta) = committer.load_table(table).await.expect("load");
        let wopts = ParquetWriteOptions {
            bitemporal: Some(("event_time".into(), "available_at".into())),
            ..Default::default()
        };
        for (idx, day) in [
            (1_i64, 20_000),
            (2, 20_000),
            (3, 20_000),
            (4, 20_000),
            (5, 20_001),
            (6, 20_002),
        ] {
            let df = write_data_file(&meta, &bar_batch(day, idx, 180.0 + idx as f64), &wopts)
                .await
                .expect("write parquet");
            committer
                .commit(
                    WriterRole::Worker,
                    table,
                    CommitOp::FastAppend {
                        branch: MAIN_BRANCH.into(),
                        added_files: vec![df],
                        properties_patch: BTreeMap::new(),
                    },
                )
                .await
                .expect("commit bar");
        }

        let trigger_a = AutoMaintenanceTrigger::new(store.clone(), committer.clone(), "maint-a");
        let trigger_b = AutoMaintenanceTrigger::new(store.clone(), committer.clone(), "maint-b");

        let mut policy = MaintenancePolicy {
            branch: MAIN_BRANCH.into(),
            max_snapshots: 3,
            max_small_files: 4,
            min_small_file_ratio: 0.5,
            max_manifests: 2,
            orphan_gc_interval: Some(Duration::from_secs(60)),
            lease_ttl: Duration::from_secs(60),
            expire_options: ExpireSnapshotsOptions {
                max_snapshot_age_ms: 0,
                min_snapshots_to_keep: 2,
                now_ms: Some(Utc::now().timestamp_millis() + 10_000),
                ..Default::default()
            },
            rewrite_data_options: RewriteDataFilesOptions::with_target_file_size(64 << 20),
            rewrite_manifests_options: RewriteManifestsOptions {
                branch: MAIN_BRANCH.into(),
                target_manifest_size_bytes: 8 << 20,
                min_manifests_to_rewrite: 2,
            },
            orphan_options: RemoveOrphanFilesOptions {
                older_than: Duration::from_secs(3600),
                dry_run: true,
                ..Default::default()
            },
        };
        policy.rewrite_data_options.min_input_files = 2;

        // Mutual-exclusion check: while maint-a holds the lease, maint-b must skip without compacting.
        let now = TimestampUs::from_datetime_utc(Utc::now());
        let held_epoch = store
            .try_acquire_maintenance_lease(table, "maint-a", Duration::from_secs(60), now)
            .await
            .expect("acquire")
            .expect("epoch");
        let skipped = trigger_b
            .evaluate_and_run(table, &policy, None, now)
            .await
            .expect("skipped");
        assert!(
            skipped.skipped_lease_held,
            "{backend}: concurrent maintenance must skip"
        );
        assert!(skipped.rewrite_data_files.is_none());
        assert!(
            store
                .release_maintenance_lease(table, "maint-a", held_epoch, now)
                .await
                .expect("release")
        );
        // Stale epoch of maint-a cannot renew once released / superseded.
        let epoch_b = store
            .try_acquire_maintenance_lease(table, "maint-b", Duration::from_secs(60), now)
            .await
            .expect("reacquire")
            .expect("epoch b");
        assert!(epoch_b > held_epoch);
        assert!(
            !store
                .renew_maintenance_lease(table, "maint-a", held_epoch, Duration::from_secs(60), now)
                .await
                .expect("stale maint renew must return false")
        );
        assert!(
            store
                .release_maintenance_lease(table, "maint-b", epoch_b, now)
                .await
                .expect("release b")
        );

        // Clock-skew regression: past caller clock (1h behind wall clock) must not deadlock subsequent runs.
        let past_now = TimestampUs(now.0 - 3_600_000_000);
        let report = trigger_a
            .evaluate_and_run(table, &policy, None, past_now)
            .await
            .expect("run maintenance with past clock");
        assert!(!report.skipped_lease_held);
        assert_eq!(report.acquired_lease_epoch, Some(epoch_b + 1));

        let compact = report.rewrite_data_files.expect("rewrite_data_files ran");
        assert_eq!(compact.rewritten_files_count, 4);
        assert_eq!(compact.added_files_count, 1);

        let manifests = report.rewrite_manifests.expect("rewrite_manifests ran");
        assert_eq!(manifests.rewritten_manifests_count, 3);
        assert_eq!(manifests.added_manifests_count, 1);

        let expired = report.expire_snapshots.expect("expire_snapshots ran");
        assert!(!expired.expired_snapshot_ids.is_empty());
        assert_eq!(expired.retained_snapshot_count, 2);
        assert!(report.remove_orphan_files.is_some());

        // Subsequent call at past_now + 1s (and future_now + 1h) must succeed without lease lockup.
        let follow_up = trigger_b
            .evaluate_and_run(
                table,
                &policy,
                Some(past_now),
                TimestampUs(past_now.0 + 1_000_000),
            )
            .await
            .expect("follow-up after past clock must not deadlock");
        assert!(!follow_up.skipped_lease_held);
        assert_eq!(follow_up.acquired_lease_epoch, Some(epoch_b + 2));

        let future_now = TimestampUs(now.0 + 3_600_000_000);
        let future_run = trigger_a
            .evaluate_and_run(table, &policy, Some(future_now), future_now)
            .await
            .expect("run with future clock");
        assert!(!future_run.skipped_lease_held);
        assert_eq!(future_run.acquired_lease_epoch, Some(epoch_b + 3));

        let post = trigger_a
            .inspect_table(
                table,
                MAIN_BRANCH,
                policy.rewrite_data_options.min_file_size_bytes,
            )
            .await
            .expect("inspect post");
        assert_eq!(post.snapshot_count, 2);
        assert_eq!(post.data_file_count, 3);
        assert_eq!(post.manifest_count, 1);
    })
    .await;
}
