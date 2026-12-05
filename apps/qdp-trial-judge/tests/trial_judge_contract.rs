//! Contract tests for `apps/qdp-trial-judge` and `qdp-verify` CLI:
//! 1. Dual-backend (SQLite + PG16) shared SQL hash-chain ledger spanning gateway `ReadReceiptV2`,
//!    external evaluations, built-in `qdp-bt` runs, `N_eff`/PSR/DSR, `LORD++`, and exact
//!    `BigRational` Gram-Schmidt collinear clone detection;
//! 2. `forward_watchdog` 4-level telescoping conservation & `EValueDriftMonitor`, plus end-to-end
//!    `qdp-verify` CLI binary verification and single-character / single-bit tamper rejection.

use std::{collections::BTreeMap, process::Command, sync::Arc, time::Duration};

use arrow::array::{Float64Array, Int64Array, RecordBatch, StringArray, TimestampMicrosecondArray};
use ed25519_dalek::SigningKey;
use iceberg::spec::{NestedField, PrimitiveType, Schema as IceSchema, SortOrder, Type};
use qdp_access::{AccessGateway, AccessRequestContext, GatewayConfig, TrialLedger};
use qdp_bt::{
    AssetMode, BacktestConfig, BacktestEngine, BacktestRequest, InstrumentSpec, MarginTier,
    MarketTick, ReceiptEnvelope, SleeveTarget,
};
use qdp_catalog::{AccessClass, CatalogDbConfig, CatalogStore, ObjectStoreResolver, TableOwner};
use qdp_core::{LicenseClass, TimestampUs};
use qdp_lake::{
    CommitOp, LakeCommitter, ParquetWriteOptions, SqlLakeCommitter, WriterRole, arrow_schema,
    write_data_file,
};
use qdp_query::{QueryEngine, QueryEngineConfig};
use qdp_trial_judge::{
    CONSERVATION_EPS, CandidateEvaluationInput, EValueDriftMonitor, JudgeConfig, JudgeError,
    LordPlusPlus, ReceiptAttestation, TelescopeSnapshot, TrialJudge, TrialVerdict,
    compute_effective_trials, evaluate_telescope, verify_proof_bundle, verify_telescope_gates,
};
use serde_json::Value;
use tempfile::TempDir;
use uuid::Uuid;

const WS: Uuid = Uuid::from_u128(0x0195_c101_c202_7303_8404_c505_c606_c707);
const BASE_US: i64 = 1_704_067_200_000_000;
const DAY_US: i64 = 86_400_000_000;
const HOLDOUT_US: i64 = BASE_US + 30 * DAY_US;
const NOW_US: i64 = BASE_US + 35 * DAY_US;

fn signing_key(seed: u8) -> SigningKey {
    SigningKey::from_bytes(&[seed; 32])
}

async fn on_every_backend(test: &str, check: impl AsyncFn(&CatalogStore)) {
    let dir = TempDir::new().expect("tmp");
    let url = format!(
        "sqlite://{}?mode=rwc",
        dir.path().join("judge.db").display()
    );
    let sq = CatalogStore::connect(&url).await.expect("sqlite");
    sq.run_migrations().await.expect("sqlite mig");
    check(&sq).await;
    sq.close().await;

    let Ok(pg_url) = std::env::var("QDP_TEST_PG_URL") else {
        eprintln!("QDP_TEST_PG_URL unset: PG16 leg of `{test}` skipped");
        return;
    };
    let db = format!("qdp_judge_it_{test}");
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

async fn setup_gateway_and_receipt(
    store: &CatalogStore,
    gate_key: &SigningKey,
    family_id: &str,
) -> (TempDir, AccessGateway, qdp_access::ReadReceiptV2) {
    let dir = TempDir::new().expect("lake dir");
    let warehouse = format!(
        "file://{}/wh",
        dir.path().canonicalize().expect("canon").display()
    );
    let committer = SqlLakeCommitter::from_pool(store.pool().clone(), "qdp", &warehouse);

    let f = |id, n, t| Arc::new(NestedField::optional(id, n, Type::Primitive(t)));
    let schema = IceSchema::builder()
        .with_fields([
            f(1, "id", PrimitiveType::Long),
            f(2, "symbol", PrimitiveType::String),
            f(3, "available_at", PrimitiveType::Timestamptz),
            f(4, "close", PrimitiveType::Double),
        ])
        .build()
        .expect("schema");

    let fqn = "market.bars_m3";
    store
        .register_table_owner(&TableOwner {
            table_fqn: fqn.into(),
            table_owner: "qdp-worker".into(),
            access_class: AccessClass::Protected,
            pit_time_col: "available_at".into(),
            license_class: LicenseClass::SyntheticPublic,
        })
        .await
        .expect("register owner");
    committer
        .create_table_with_sort_order(
            WriterRole::Worker,
            fqn,
            schema.clone(),
            &[],
            SortOrder::unsorted_order(),
            BTreeMap::new(),
        )
        .await
        .expect("create table");
    let (_, meta) = committer.load_table(fqn).await.expect("load table");
    let batch = RecordBatch::try_new(
        arrow_schema(&schema).expect("arrow schema"),
        vec![
            Arc::new(Int64Array::from(vec![1, 2, 3])),
            Arc::new(StringArray::from(vec!["BTC", "BTC", "BTC"])),
            Arc::new(
                TimestampMicrosecondArray::from(vec![
                    Some(BASE_US + DAY_US),
                    Some(BASE_US + 2 * DAY_US),
                    Some(HOLDOUT_US + 2 * DAY_US),
                ])
                .with_timezone("+00:00"),
            ),
            Arc::new(Float64Array::from(vec![100.0, 102.0, 999.0])),
        ],
    )
    .expect("batch");
    let df = write_data_file(&meta, &batch, &ParquetWriteOptions::default())
        .await
        .expect("write parquet");
    let op = CommitOp::FastAppend {
        branch: "main".into(),
        added_files: vec![df],
        properties_patch: BTreeMap::new(),
    };
    committer
        .commit(WriterRole::Worker, fqn, op)
        .await
        .expect("commit");

    let mut cfg = GatewayConfig::new("qdp", gate_key.clone(), [7u8; 32]);
    cfg.holdout_cutoff_us = Some(HOLDOUT_US);
    let qcfg = QueryEngineConfig::with_spill_dir(dir.path().join("spill"));
    let qeng = QueryEngine::try_new(qcfg, ObjectStoreResolver::new()).expect("query engine");
    let gw = AccessGateway::new(store.clone(), qeng, cfg);

    let mut req = AccessRequestContext::new("external-py", WS, family_id);
    req.now_us = Some(NOW_US);
    let planned = gw
        .plan_query(&req, "SELECT id, close FROM market.bars_m3 ORDER BY id")
        .await
        .expect("plan guarded query");
    assert!(!planned.receipt.claim.holdout_unlocked);
    assert_eq!(planned.receipt.claim.effective_cutoff_us, Some(HOLDOUT_US));
    assert!(planned.receipt.ledger_entry_sha256.is_some());
    (dir, gw, planned.receipt)
}

fn synthetic_orthogonal_series(n: usize) -> (Vec<f64>, Vec<f64>, Vec<f64>, Vec<f64>) {
    // 4 deterministic series: incumbent_a (positive drift), strong_ortho_alpha (orthogonal + positive drift),
    // noise_weak (near-zero drift), and collinear_clone (linear combo + tiny 1e-5 noise).
    let mut inc = Vec::with_capacity(n);
    let mut ortho = Vec::with_capacity(n);
    let mut weak = Vec::with_capacity(n);
    let mut clone_s = Vec::with_capacity(n);

    for i in 0..n {
        let t = i as f64;
        // Orthogonal trigonometric bases on [0, 2*pi)
        let angle = 2.0 * std::f64::consts::PI * t / (n as f64);
        let b1 = (2.0 * angle).sin();
        let b2 = (5.0 * angle).cos();
        let b3 = (11.0 * angle).sin();
        let r_inc = ((0.008 + 0.015 * b1) * 1e6).round() / 1e6;
        let r_ortho = ((0.010 + 0.012 * b2) * 1e6).round() / 1e6;
        let r_weak = ((-0.0005 + 0.020 * b3) * 1e6).round() / 1e6;
        let r_clone = 1.0002 * r_inc + 1e-5 * b3;
        inc.push(r_inc);
        ortho.push(r_ortho);
        weak.push(r_weak);
        clone_s.push(r_clone);
    }
    (inc, ortho, weak, clone_s)
}

#[tokio::test]
async fn shared_sql_ledger_judges_flight_and_bt_trials_and_flags_collinear_clones() {
    // Pure mathematical checks on N_eff and LORD++ first.
    let n = 120usize;
    let mut basis_4 = (0..4).map(|_| Vec::with_capacity(n)).collect::<Vec<_>>();
    for i in 0..n {
        let a = 2.0 * std::f64::consts::PI * (i as f64) / (n as f64);
        basis_4[0].push((1.0 * a).sin());
        basis_4[1].push((2.0 * a).sin());
        basis_4[2].push((3.0 * a).sin());
        basis_4[3].push((4.0 * a).sin());
    }
    let (n_eff_indep, _) = compute_effective_trials(&basis_4).expect("n_eff indep");
    assert!(
        (n_eff_indep - 4.0).abs() < 1e-6,
        "orthogonal trials must have N_eff -> 4.0, got {n_eff_indep}"
    );

    let clones_4 = vec![
        basis_4[0].clone(),
        basis_4[0].iter().map(|x| 2.0 * x).collect(),
        basis_4[0].iter().map(|x| 0.5 * x + 0.01).collect(),
        basis_4[0].clone(),
    ];
    let (n_eff_collinear, _) = compute_effective_trials(&clones_4).expect("n_eff collinear");
    assert!(
        (n_eff_collinear - 1.0).abs() < 1e-9,
        "collinear clones must converge to N_eff == 1.0, got {n_eff_collinear}"
    );

    // LORD++ non-negative wealth invariant across alternating rejections & discoveries.
    let mut lord_check = LordPlusPlus::default();
    for step in 0..25 {
        let p = if step % 5 == 0 { 1e-6 } else { 0.85 };
        let res = lord_check.test(p).expect("lord step");
        assert!(res.wealth_after >= 0.0, "LORD++ wealth must stay >= 0");
        assert!(res.alpha_t >= 0.0);
    }
    assert!(!lord_check.discovery_times().is_empty());

    // Dual-backend (SQLite + PG16) shared SQL hash-chain end-to-end contract.
    on_every_backend("shared_ledger", async |store| {
        let gate_key = signing_key(21);
        let judge_key = signing_key(42);
        let family = "fam-m3-3-shared";

        // 1. Gateway Flight/SQL guarded read writes seq=1 (`read_receipt`).
        let (_dir, gw, receipt) = setup_gateway_and_receipt(store, &gate_key, family).await;
        let ledger = gw.ledger();

        let (incumbent, survivor_alpha, weak_noise, collinear_clone) =
            synthetic_orthogonal_series(120);

        let mut judge = TrialJudge::new(
            ledger.clone(),
            gate_key.verifying_key(),
            judge_key.clone(),
            JudgeConfig::default(),
            LordPlusPlus::default(),
        );

        let att = ReceiptAttestation {
            receipt: receipt.clone(),
            holdout_rows_exposed: 0,
        };

        // 2. External Python/Flight evaluation appends seq=2 (`evaluation`).
        let ext_entry = judge
            .record_external_evaluation(
                (WS, family, "cand-external-py"),
                &survivor_alpha,
                &att,
                false,
                Some(TimestampUs::from_micros(NOW_US + 1)),
            )
            .await
            .expect("record external eval");
        assert_eq!(ext_entry.seq, 2);

        // 3. Built-in `qdp-bt` consumes the exact same gateway ReadReceiptV2 and appends seq=3 (`evaluation`).
        let bt = BacktestEngine::new(gate_key.verifying_key());
        let bt_req = BacktestRequest {
            config: BacktestConfig {
                workspace_id: WS,
                family_id: family.into(),
                candidate_id: "cand-bt-native".into(),
                initial_cash: 100_000.0,
                collateral: None,
                periods_per_year: 252.0,
            },
            instrument: InstrumentSpec {
                symbol: "BTC-PERP".into(),
                mode: AssetMode::LinearPerp,
                contract_size: 1.0,
                funding_interval_h: 8,
                margin_tiers: vec![MarginTier {
                    max_notional: f64::INFINITY,
                    mmr: 0.01,
                }],
                bankruptcy_fee_rate: 0.005,
                maker_fee_rate: 0.0002,
                taker_fee_rate: 0.0005,
                half_spread_bps: 1.0,
                slippage_bps: 1.0,
            },
            receipt: ReceiptEnvelope {
                receipt: receipt.clone(),
                holdout_rows_exposed: 0,
                allow_holdout_ceremony: false,
                expires_at_us: Some(NOW_US + DAY_US),
                now_us: NOW_US,
            },
            ticks: vec![
                MarketTick {
                    timestamp_us: BASE_US + DAY_US,
                    trade_price: 100.0,
                    trade_high: 101.0,
                    trade_low: 99.0,
                    mark_price: 100.0,
                    mark_high: 101.0,
                    mark_low: 99.0,
                    funding_rate: 0.0001,
                },
                MarketTick {
                    timestamp_us: BASE_US + 2 * DAY_US,
                    trade_price: 104.0,
                    trade_high: 105.0,
                    trade_low: 100.0,
                    mark_price: 104.0,
                    mark_high: 105.0,
                    mark_low: 100.0,
                    funding_rate: 0.0001,
                },
            ],
            sleeve_targets: vec![
                vec![SleeveTarget {
                    sleeve_id: "bt-s1".into(),
                    target_qty: 10.0,
                    is_maker: true,
                }],
                vec![SleeveTarget {
                    sleeve_id: "bt-s1".into(),
                    target_qty: 10.0,
                    is_maker: true,
                }],
            ],
            protective_stops: vec![],
            cash_flows: vec![],
        };
        let bt_rep = bt
            .run_and_record(&bt_req, &ledger, Some(TimestampUs::from_micros(NOW_US + 2)))
            .await
            .expect("bt run_and_record");
        assert!(bt_rep.ledger_entry_sha256.is_some());

        let mk_input = |cid: &str,
                        cand: Vec<f64>,
                        fam_pool: Vec<Vec<f64>>,
                        incs: Vec<Vec<f64>>,
                        ts_off: i64| CandidateEvaluationInput {
            workspace_id: WS,
            family_id: family.into(),
            candidate_id: cid.into(),
            candidate_returns: cand,
            family_returns: fam_pool,
            incumbent_returns: incs,
            crisis_mask: None,
            receipts: vec![att.clone()],
            allow_holdout_ceremony: false,
            recorded_at: Some(TimestampUs::from_micros(NOW_US + ts_off)),
        };

        // Record 3rd evaluation (`cand-weak-noise`, seq=4) so family pool has exact 3 recorded trials.
        judge
            .record_external_evaluation(
                (WS, family, "cand-weak-noise"),
                &weak_noise,
                &att,
                false,
                Some(TimestampUs::from_micros(NOW_US + 3)),
            )
            .await
            .expect("record weak eval");
        let family_pool = vec![
            survivor_alpha.clone(),
            collinear_clone.clone(),
            weak_noise.clone(),
        ];
        // Unrecorded candidate, substituted returns, omitted pool, and padded pool must all fail closed.
        assert!(matches!(
            judge
                .judge_candidate(mk_input(
                    "cand-unrecorded",
                    survivor_alpha.clone(),
                    family_pool.clone(),
                    vec![incumbent.clone()],
                    4
                ))
                .await,
            Err(JudgeError::ReceiptRejected(_))
        ));
        assert!(matches!(
            judge
                .judge_candidate(mk_input(
                    "cand-external-py",
                    weak_noise.clone(),
                    family_pool.clone(),
                    vec![incumbent.clone()],
                    4
                ))
                .await,
            Err(JudgeError::InvalidInput(_))
        ));
        assert!(matches!(
            judge
                .judge_candidate(mk_input(
                    "cand-external-py",
                    survivor_alpha.clone(),
                    vec![survivor_alpha.clone()],
                    vec![incumbent.clone()],
                    4
                ))
                .await,
            Err(JudgeError::InvalidInput(_))
        ));
        let mut padded_pool = family_pool.clone();
        padded_pool.push(survivor_alpha.clone());
        assert!(matches!(
            judge
                .judge_candidate(mk_input(
                    "cand-external-py",
                    survivor_alpha.clone(),
                    padded_pool,
                    vec![incumbent.clone()],
                    4
                ))
                .await,
            Err(JudgeError::InvalidInput(_))
        ));

        // 4. Judge independent strong alpha (recorded via external Flight eval seq=2) -> SURVIVOR.
        let out_survivor = judge
            .judge_candidate(mk_input(
                "cand-external-py",
                survivor_alpha.clone(),
                family_pool.clone(),
                vec![incumbent.clone()],
                4,
            ))
            .await
            .expect("judge survivor");
        assert_eq!(out_survivor.verdict, TrialVerdict::Survivor);
        assert!(out_survivor.stats.dsr >= 0.95);
        assert!(out_survivor.lord.wealth_after >= 0.0);
        verify_proof_bundle(
            &out_survivor.proof_bundle,
            Some(&gate_key.verifying_key()),
            Some(&judge_key.verifying_key()),
        )
        .expect("offline verify survivor bundle");

        // Replaying adjudication for an already-judged candidate must fail closed without advancing LORD++.
        let lord_after_surv = judge.lord_state().clone();
        assert!(matches!(
            judge
                .judge_candidate(mk_input(
                    "cand-external-py",
                    survivor_alpha.clone(),
                    family_pool.clone(),
                    vec![incumbent.clone()],
                    5
                ))
                .await,
            Err(JudgeError::InvalidInput(_))
        ));
        assert_eq!(judge.lord_state(), &lord_after_surv);

        // 5. Judge near-collinear clone (recorded via qdp-bt seq=3) -> REDUNDANT_WITH_INCUMBENT.
        let duplicated_incumbents = vec![
            incumbent.clone(),
            incumbent.iter().map(|x| 2.0 * x).collect(),
        ];
        let out_clone = judge
            .judge_candidate(mk_input(
                "cand-bt-native",
                collinear_clone.clone(),
                family_pool.clone(),
                duplicated_incumbents,
                5,
            ))
            .await
            .expect("judge clone");
        assert_eq!(out_clone.verdict, TrialVerdict::RedundantWithIncumbent);
        let ortho_res = out_clone.orthogonal.expect("orthogonal result");
        assert!(ortho_res.exact_orthogonality_verified);
        assert_eq!(ortho_res.basis_rank, 1);
        assert!(ortho_res.max_crisis_corr > 0.75);
        assert!(ortho_res.orthogonal_sharpe_delta < 0.15);

        // Verify failed adjudication does not mutate LORD++, then reject weak noise candidate.
        let lord_before = judge.lord_state().clone();
        assert!(
            judge
                .judge_candidate(mk_input(
                    "cand-weak-noise",
                    weak_noise.clone(),
                    family_pool.clone(),
                    vec![vec![0.01, 0.02, 0.03]],
                    6
                ))
                .await
                .is_err()
        );
        assert_eq!(judge.lord_state(), &lord_before);

        let out_rej = judge
            .judge_candidate(mk_input(
                "cand-weak-noise",
                weak_noise.clone(),
                family_pool,
                vec![incumbent],
                6,
            ))
            .await
            .expect("judge weak");
        assert_eq!(out_rej.verdict, TrialVerdict::Rejected);
        assert!(judge.lord_state().wealth() >= 0.0);

        let chain = ledger
            .verify_ledger_chain(WS, family)
            .await
            .expect("chain intact");
        assert_eq!(chain.len(), 7);
        assert_eq!(
            chain.iter().map(|e| e.kind.as_str()).collect::<Vec<_>>(),
            vec![
                "read_receipt",
                "evaluation",
                "evaluation",
                "evaluation",
                "verdict",
                "verdict",
                "verdict"
            ]
        );
    })
    .await;
}

fn flip_one_hex_char(hex_str: &str) -> String {
    let mut chars: Vec<char> = hex_str.chars().collect();
    let idx = chars.len() / 2;
    chars[idx] = if chars[idx] == '0' { '1' } else { '0' };
    chars.into_iter().collect()
}

fn run_qdp_verify(args: &[&str]) -> std::process::Output {
    Command::new(env!("CARGO_BIN_EXE_qdp-verify"))
        .args(args)
        .output()
        .expect("execute qdp-verify binary")
}

#[tokio::test]
async fn forward_watchdog_conservation_and_qdp_verify_cli_detects_single_bit_tamper() {
    // --- 1. forward_watchdog 4-level telescoping conservation & L1 == 0 gate ---
    let clean_snap = TelescopeSnapshot {
        r_l0: 0.0125,
        r_obs_bt: 0.0121,               // L4 = -0.0004 (data revision)
        r_live_wt_theo: 0.0121,         // L1 = 0.0 (zero signal logic drift)
        r_real_fill_theo_carry: 0.0114, // L2 = -0.0007 (execution slippage)
        r_live: 0.0111,                 // L3 = -0.0003 (funding & carry)
    };
    let attr = verify_telescope_gates(clean_snap).expect("clean telescope must pass");
    assert!(attr.conservation_residual <= CONSERVATION_EPS);
    assert_eq!(attr.l1_signal_logic, 0.0);
    assert!((attr.l4_data_revision - (-0.0004)).abs() < 1e-12);
    assert!((attr.l2_execution_slippage - (-0.0007)).abs() < 1e-12);
    assert!((attr.l3_funding_and_carry - (-0.0003)).abs() < 1e-12);

    // Non-zero L1 must fail closed.
    let bad_l1 = TelescopeSnapshot {
        r_live_wt_theo: 0.0122,
        ..clean_snap
    };
    let attr_bad = evaluate_telescope(bad_l1).expect("eval bad l1");
    assert!(!attr_bad.l1_gate_passed);
    assert!(matches!(
        verify_telescope_gates(bad_l1),
        Err(JudgeError::WatchdogViolation(_))
    ));

    // --- 2. Anytime-valid EValueDriftMonitor ---
    let mut calm = EValueDriftMonitor::new(2.0, 0.005, 0.05).expect("monitor");
    for s in 0..20 {
        let x = if s % 2 == 0 { 0.0002 } else { -0.0002 };
        assert!(
            !calm.observe(x).expect("observe"),
            "zero-mean noise must not alarm"
        );
    }
    assert!(calm.e_value() < calm.alert_threshold());

    let mut drifting = EValueDriftMonitor::new(20.0, 0.005, 0.05).expect("drift monitor");
    let mut triggered = false;
    for _ in 0..40 {
        if drifting.observe(0.015).expect("observe drift") {
            triggered = true;
            break;
        }
    }
    assert!(
        triggered,
        "persistent slippage drift must trigger E_t >= 1/alpha"
    );
    assert!(drifting.e_value() >= drifting.alert_threshold());

    // --- 3. Real `qdp-verify` CLI binary end-to-end verification & tamper rejection matrix ---
    let tmp = TempDir::new().expect("tmp");
    let db_url = format!("sqlite://{}?mode=rwc", tmp.path().join("cli.db").display());
    let store = CatalogStore::connect(&db_url).await.expect("sqlite");
    store.run_migrations().await.expect("mig");
    let gate_key = signing_key(77);
    let judge_key = signing_key(88);
    let family = "fam-cli-verify";
    let (_lake_dir, gw, receipt) = setup_gateway_and_receipt(&store, &gate_key, family).await;
    let ledger: TrialLedger = gw.ledger();

    let (incumbent, survivor_alpha, _, _) = synthetic_orthogonal_series(120);
    let mut judge = TrialJudge::new(
        ledger,
        gate_key.verifying_key(),
        judge_key.clone(),
        JudgeConfig::default(),
        LordPlusPlus::default(),
    );
    let cli_att = ReceiptAttestation {
        receipt,
        holdout_rows_exposed: 0,
    };
    judge
        .record_external_evaluation(
            (WS, family, "cand-cli-ok"),
            &survivor_alpha,
            &cli_att,
            false,
            Some(TimestampUs::from_micros(NOW_US + 9)),
        )
        .await
        .expect("record cli eval");
    let outcome = judge
        .judge_candidate(CandidateEvaluationInput {
            workspace_id: WS,
            family_id: family.into(),
            candidate_id: "cand-cli-ok".into(),
            candidate_returns: survivor_alpha.clone(),
            family_returns: vec![survivor_alpha],
            incumbent_returns: vec![incumbent],
            crisis_mask: None,
            receipts: vec![cli_att],
            allow_holdout_ceremony: false,
            recorded_at: Some(TimestampUs::from_micros(NOW_US + 10)),
        })
        .await
        .expect("adjudicate");

    let bundle_path = tmp.path().join("bundle.json");
    let bundle_json = serde_json::to_string_pretty(&outcome.proof_bundle).expect("serialize");
    // Zero-leakage text check: no source code, signal series, or absolute USD capital fields.
    for forbidden in [
        "strategy_source",
        "source_code",
        "signal_series",
        "pnl_usd",
        "equity_usd",
        "capital_usd",
    ] {
        assert!(
            !bundle_json.contains(forbidden),
            "ProofBundle leaked `{forbidden}`"
        );
    }
    std::fs::write(&bundle_path, &bundle_json).expect("write bundle");
    let bp = bundle_path.to_str().expect("path str");

    // Valid invocation form 1: `qdp-verify verify bundle.json`
    let out1 = run_qdp_verify(&["verify", bp]);
    assert!(
        out1.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&out1.stderr)
    );

    // Valid invocation form 2: `qdp-verify bundle.json --gate-pubkey ... --judge-pubkey ...`
    let gate_hex = hex::encode(gate_key.verifying_key().to_bytes());
    let judge_hex = hex::encode(judge_key.verifying_key().to_bytes());
    let out2 = run_qdp_verify(&[bp, "--gate-pubkey", &gate_hex, "--judge-pubkey", &judge_hex]);
    assert!(
        out2.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&out2.stderr)
    );

    // Tamper matrix: every single-character / single-bit mutation must exit non-zero.
    let base_val: Value = serde_json::from_str(&bundle_json).expect("parse val");
    let mut cases: Vec<(&str, Value)> = Vec::new();

    // (a) Single-bit tamper on ReadReceiptV2 Ed25519 signature.
    let mut t1 = base_val.clone();
    let old_sig = t1["receipts"][0]["receipt"]["signature_hex"]
        .as_str()
        .expect("sig")
        .to_string();
    t1["receipts"][0]["receipt"]["signature_hex"] = Value::String(flip_one_hex_char(&old_sig));
    cases.push(("receipt_sig_bitflip", t1));

    // (b) Single-char tamper on hash-chain entry_sha256.
    let mut t2 = base_val.clone();
    let old_hash = t2["ledger_chain"][0]["entry_sha256"]
        .as_str()
        .expect("hash")
        .to_string();
    t2["ledger_chain"][0]["entry_sha256"] = Value::String(flip_one_hex_char(&old_hash));
    cases.push(("ledger_hash_tamper", t2));

    // (c) Tamper holdout_rows_exposed from 0 to 1.
    let mut t3 = base_val.clone();
    t3["receipts"][0]["holdout_rows_exposed"] = serde_json::json!(1);
    cases.push(("holdout_rows_exposed_tamper", t3));

    // (d) Tamper verdict from SURVIVOR to REJECTED.
    let mut t4 = base_val.clone();
    t4["verdict"] = Value::String("REJECTED".into());
    cases.push(("verdict_tamper", t4));

    // (e) Single-bit tamper on judge_signature_hex.
    let mut t5 = base_val.clone();
    let old_jsig = t5["judge_signature_hex"]
        .as_str()
        .expect("jsig")
        .to_string();
    t5["judge_signature_hex"] = Value::String(flip_one_hex_char(&old_jsig));
    cases.push(("judge_sig_bitflip", t5));

    // (f) Inject forbidden sensitive leakage key.
    let mut t6 = base_val.clone();
    t6["ledger_chain"][0]["payload"]["strategy_source"] = Value::String("def alpha(): pass".into());
    cases.push(("sensitive_leak_injection", t6));

    for (name, mutated) in cases {
        let p = tmp.path().join(format!("tamper_{name}.json"));
        std::fs::write(&p, serde_json::to_vec(&mutated).expect("ser")).expect("write");
        let res = run_qdp_verify(&["verify", p.to_str().expect("p")]);
        assert!(
            !res.status.success(),
            "qdp-verify MUST reject tamper case `{name}` with non-zero exit code"
        );
    }

    store.close().await;
}
