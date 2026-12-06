//! Dual-backend (SQLite + PG16) contract & adversarial regression tests for `apps/qdp-trial-judge`:
//! 1. Shared SQL hash-chain ledger spanning `AccessGateway::export_attested_bars`, native 120-bar
//!    `qdp-bt` (`bt_attempt` + `bt_result`), external evaluations (idempotency + uncommitted penalty),
//!    persistent/concurrent `LORD++`, and exact `BigRational` Gram-Schmidt collinear clone detection;
//! 2. `forward_watchdog`, scale-invariant/overflow-safe stats, Spec §3.2 `LORD++`, zero-leakage
//!    closed-schema `ProofBundle`, and `qdp-verify` CLI with mandatory external trust anchors.

use std::{collections::BTreeMap, process::Command, sync::Arc, time::Duration};

use arrow::array::{Float64Array, Int64Array, RecordBatch, StringArray, TimestampMicrosecondArray};
use ed25519_dalek::{Signer, SigningKey};
use iceberg::spec::{NestedField, PrimitiveType, Schema as IceSchema, SortOrder, Type};
use qdp_access::{
    AccessGateway, AccessRequestContext, AttestedBar, GatewayConfig, LedgerHashScheme, TrialLedger,
};
use qdp_bt::{
    AssetMode, BacktestConfig, BacktestEngine, BacktestRequest, FixedClock, InstrumentSpec,
    MarginTier, MarketTick, ReceiptEnvelope, SleeveTarget,
};
use qdp_catalog::{AccessClass, CatalogDbConfig, CatalogStore, ObjectStoreResolver, TableOwner};
use qdp_core::{LicenseClass, TimestampUs};
use qdp_lake::{
    CommitOp, LakeCommitter, ParquetWriteOptions, SqlLakeCommitter, WriterRole, arrow_schema,
    write_data_file,
};
use qdp_query::{QueryEngine, QueryEngineConfig};
use qdp_trial_judge::judge::proof_bundle_canonical_bytes;
use qdp_trial_judge::{
    CONSERVATION_EPS, CandidateEvaluationInput, EValueDriftMonitor, JudgeConfig, JudgeError,
    LordPlusPlus, OrthogonalGateConfig, ReceiptAttestation, TelescopeSnapshot, TrialJudge,
    TrialVerdict, TrustAnchors, compute_effective_trials, compute_psr_dsr,
    evaluate_orthogonal_gate, evaluate_telescope, verify_proof_bundle, verify_telescope_gates,
};
use serde_json::{Value, json};
use tempfile::TempDir;
use uuid::Uuid;

const WS: Uuid = Uuid::from_u128(0x0195_c101_c202_7303_8404_c505_c606_c707);
const BASE_US: i64 = 1_704_067_200_000_000;
const BAR_US: i64 = 8 * 3_600_000_000;
const HOLDOUT_US: i64 = BASE_US + 150 * BAR_US;
const NOW_US: i64 = BASE_US + 155 * BAR_US;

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

/// Build an Iceberg table with 120 pre-holdout bars (plus 2 holdout bars clipped by gateway)
/// and export a gateway-signed `ReadReceiptV2` + `AttestedBar` slice.
type Setup = (
    TempDir,
    AccessGateway,
    qdp_access::ReadReceiptV2,
    Vec<AttestedBar>,
);

async fn setup_gateway_and_bars(
    store: &CatalogStore,
    gate_key: &SigningKey,
    family_id: &str,
) -> Setup {
    seed_bars(store, gate_key, family_id, "market.bars_m3", 1).await
}

/// `mark`: 0 = close+funding only (no mark columns), 1 = independent mark tracking close,
/// 2 = independent flat mark while bar 60 trade close spikes down 99%.
async fn seed_bars(
    store: &CatalogStore,
    gate_key: &SigningKey,
    family_id: &str,
    fqn: &str,
    mark: u8,
) -> Setup {
    let dir = TempDir::new().expect("lake dir");
    let wh = format!(
        "file://{}/wh",
        dir.path().canonicalize().expect("canon").display()
    );
    let committer = SqlLakeCommitter::from_pool(store.pool().clone(), "qdp", &wh);
    let f = |id, n, t| Arc::new(NestedField::optional(id, n, Type::Primitive(t)));
    let schema = IceSchema::builder()
        .with_fields([
            f(1, "id", PrimitiveType::Long),
            f(2, "symbol", PrimitiveType::String),
            f(3, "available_at", PrimitiveType::Timestamptz),
            f(4, "close", PrimitiveType::Double),
            f(5, "timestamp_us", PrimitiveType::Timestamptz),
            f(6, "funding_rate", PrimitiveType::Double),
        ])
        .with_fields(
            (mark > 0)
                .then(|| {
                    [
                        f(7, "mark_close", PrimitiveType::Double),
                        f(8, "mark_high", PrimitiveType::Double),
                        f(9, "mark_low", PrimitiveType::Double),
                    ]
                })
                .into_iter()
                .flatten(),
        )
        .with_fields((mark == 2).then(|| f(10, "trade_price", PrimitiveType::Double)))
        .build()
        .expect("schema");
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

    // 120 pre-holdout deterministic bars whose 1x long unit returns closely track an incumbent-like
    // cycle, plus 2 post-holdout bars that ClipBarrierExec MUST physically drop.
    let n = 120usize;
    let (mut ids, mut syms, mut tss, mut evs, mut closes, mut frs) = (
        vec![0_i64],
        vec!["BTC-PERP"],
        vec![Some(BASE_US + BAR_US)],
        vec![Some(BASE_US)],
        vec![100.0_f64],
        vec![0.001_f64],
    );
    let mut px = 100.0_f64;
    for i in 0..n {
        let a = 2.0 * std::f64::consts::PI * (i as f64) / (n as f64);
        if i > 0 {
            px *= 1.0 + 0.008 + 0.015 * (2.0 * a).sin();
        }
        let ts = BASE_US + ((i + 1) as i64) * BAR_US;
        ids.push((i + 1) as i64);
        syms.push("BTC-PERP");
        tss.push(Some(ts));
        evs.push(Some(ts));
        closes.push(if mark == 2 && i == 60 { px * 0.01 } else { px });
        frs.push(0.0);
    }
    let marks = closes
        .iter()
        .enumerate()
        .map(|(i, c)| if mark == 2 && i == 61 { closes[60] } else { *c })
        .collect::<Vec<_>>();
    for j in 1..=2 {
        let ts = HOLDOUT_US + (j as i64) * BAR_US;
        ids.push((n + j) as i64);
        syms.push("BTC-PERP");
        tss.push(Some(ts));
        evs.push(Some(ts));
        closes.push(999_999.0);
        frs.push(0.0);
    }
    let mut marks = marks;
    marks.extend([999_999.0; 2]);
    let mut cols: Vec<arrow::array::ArrayRef> = vec![
        Arc::new(Int64Array::from(ids)),
        Arc::new(StringArray::from(syms)),
        Arc::new(TimestampMicrosecondArray::from(tss).with_timezone("+00:00")),
        // mark == 2: the spiking print lives only in `trade_price`; `close` stays flat (decoy fallback).
        Arc::new(Float64Array::from(if mark == 2 {
            marks.clone()
        } else {
            closes.clone()
        })),
        Arc::new(TimestampMicrosecondArray::from(evs).with_timezone("+00:00")),
        Arc::new(Float64Array::from(frs)),
    ];
    if mark > 0 {
        for k in [1.0, 1.001, 0.999] {
            cols.push(Arc::new(Float64Array::from_iter_values(
                marks.iter().map(|m| m * k),
            )));
        }
    }
    if mark == 2 {
        cols.push(Arc::new(Float64Array::from(closes)));
    }
    let batch =
        RecordBatch::try_new(arrow_schema(&schema).expect("arrow schema"), cols).expect("batch");
    let df = write_data_file(&meta, &batch, &ParquetWriteOptions::default())
        .await
        .expect("parquet");
    committer
        .commit(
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

    let mut cfg = GatewayConfig::new("qdp", gate_key.clone(), [7u8; 32]);
    cfg.holdout_cutoff_us = Some(HOLDOUT_US);
    cfg.ticket_ttl = Duration::from_secs(3600);
    let qeng = QueryEngine::try_new(
        QueryEngineConfig::with_spill_dir(dir.path().join("spill")),
        ObjectStoreResolver::new(),
    )
    .expect("qeng");
    let gw = AccessGateway::new(store.clone(), qeng, cfg).with_clock(Arc::new(FixedClock(NOW_US)));

    let req = AccessRequestContext::new("secret-principal-alice", WS, family_id);
    let (rcpt, bars) = gw
        .export_attested_bars(
            &req,
            &format!("SELECT * FROM {fqn} WHERE id > 0 ORDER BY id"),
        )
        .await
        .expect("export attested bars");
    assert_eq!(bars.len(), 120, "holdout rows must be clipped");
    assert!(!rcpt.claim.holdout_unlocked && rcpt.claim.holdout_rows_exposed == 0);
    assert!(rcpt.claim.coverage.is_some() && rcpt.ledger_entry_sha256.is_some());
    (dir, gw, rcpt, bars)
}

fn synthetic_series(n: usize) -> (Vec<f64>, Vec<f64>, Vec<f64>) {
    let (mut inc, mut ortho, mut weak) = (
        Vec::with_capacity(n),
        Vec::with_capacity(n),
        Vec::with_capacity(n),
    );
    for i in 0..n {
        let a = 2.0 * std::f64::consts::PI * (i as f64) / (n as f64);
        inc.push(((0.008 + 0.015 * (2.0 * a).sin()) * 1e6).round() / 1e6);
        ortho.push(((0.010 + 0.012 * (5.0 * a).cos()) * 1e6).round() / 1e6);
        weak.push(((-0.0005 + 0.020 * (11.0 * a).sin()) * 1e6).round() / 1e6);
    }
    (inc, ortho, weak)
}

fn bt_request(
    fam: &str,
    cid: &str,
    rcpt: qdp_access::ReadReceiptV2,
    bars: &[AttestedBar],
) -> BacktestRequest {
    let ticks: Vec<MarketTick> = bars.iter().map(MarketTick::from_attested_bar).collect();
    let n = ticks.len();
    BacktestRequest {
        config: BacktestConfig {
            workspace_id: WS,
            family_id: fam.into(),
            candidate_id: cid.into(),
            trial_id: None,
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
            maker_fee_rate: 0.0,
            taker_fee_rate: 0.0,
            half_spread_bps: 0.0,
            slippage_bps: 0.0,
        },
        receipt: ReceiptEnvelope {
            receipt: rcpt,
            allow_holdout_ceremony: false,
        },
        ticks,
        sleeve_targets: vec![
            vec![SleeveTarget {
                sleeve_id: "bt-s1".into(),
                target_qty: 100.0,
                is_maker: true
            }];
            n
        ],
        protective_stops: vec![],
        cash_flows: vec![],
    }
}

#[tokio::test]
async fn shared_sql_ledger_judges_flight_and_bt_trials_and_flags_collinear_clones() {
    // --- Mathematical regressions: M1 (scale invariance), M2 (finite overflow), M5 (LORD++ domain) ---
    let n = 120usize;
    let mut basis_4 = (0..4).map(|_| Vec::with_capacity(n)).collect::<Vec<_>>();
    for i in 0..n {
        let a = 2.0 * std::f64::consts::PI * (i as f64) / (n as f64);
        for (k, s) in basis_4.iter_mut().enumerate() {
            s.push(((k + 1) as f64 * a).sin());
        }
    }
    let (n_eff_indep, _) = compute_effective_trials(&basis_4).expect("n_eff indep");
    assert!((n_eff_indep - 4.0).abs() < 1e-6);

    // M1: exact scale invariance under 1e-10 scaling for both N_eff and orthogonal gate.
    let base_v = vec![-1.0, 0.0, 1.0, 0.5, -0.5, 0.25];
    let tiny_v: Vec<f64> = base_v.iter().map(|x| x * 1e-10).collect();
    let (ne_1, _) = compute_effective_trials(&[base_v.clone(), base_v.clone()]).expect("ne1");
    let (ne_t, _) = compute_effective_trials(&[tiny_v.clone(), tiny_v.clone()]).expect("net");
    assert!(
        (ne_1 - 1.0).abs() < 1e-9 && (ne_t - 1.0).abs() < 1e-9,
        "M1 scale invariance"
    );
    let og_1 = evaluate_orthogonal_gate(
        &base_v,
        std::slice::from_ref(&base_v),
        None,
        &OrthogonalGateConfig::default(),
    )
    .expect("og1");
    let og_t = evaluate_orthogonal_gate(
        &tiny_v,
        std::slice::from_ref(&tiny_v),
        None,
        &OrthogonalGateConfig::default(),
    )
    .expect("ogt");
    assert!(
        (og_1.max_crisis_corr - og_t.max_crisis_corr).abs() < 1e-12
            && og_1.redundant == og_t.redundant
    );

    // M2: extreme finite inputs never return NaN/Inf in Ok(...).
    let huge_const = vec![1e308; 4];
    assert!(matches!(
        compute_psr_dsr(&huge_const, std::slice::from_ref(&huge_const), 0.95),
        Err(JudgeError::InvalidInput(_))
    ));
    let huge_var = vec![1e308, 0.5e308, 1e308, 0.5e308];
    let m2_ok =
        compute_psr_dsr(&huge_var, std::slice::from_ref(&huge_var), 0.95).expect("huge finite ok");
    assert!(m2_ok.sharpe.is_finite() && m2_ok.dsr.is_finite() && m2_ok.p_value.is_finite());

    // M5: LORD++ strict Spec §3.2 domain + non-default initial wealth + consecutive/spaced discoveries.
    assert!(matches!(
        LordPlusPlus::new(0.03, 0.05),
        Err(JudgeError::InvalidInput(_))
    ));
    let mut l_custom = LordPlusPlus::new(0.01, 0.05).expect("w0=0.01, alpha=0.05 (psi=0.04)");
    let s1 = l_custom.test(1e-6).expect("d1");
    assert!(s1.discovery && (s1.alpha_t - 0.005).abs() < 1e-12);
    // Consecutive discovery at t=2: alpha_2 = gamma(2)*0.01 + gamma(1)*(0.04 - 0.01) = 1/6*0.01 + 0.5*0.03.
    let s2 = l_custom.test(1e-6).expect("d2");
    assert!(s2.discovery && (s2.alpha_t - (0.01 / 6.0 + 0.015)).abs() < 1e-12);
    let s3 = l_custom.test(0.9).expect("miss");
    assert!(!s3.discovery && s3.wealth_after >= 0.0);
    // Spaced discovery at t=4: gamma(4)*0.01 + gamma(3)*0.04 + gamma(2)*0.04.
    let s4 = l_custom.test(1e-6).expect("d4");
    let exp_a4 = LordPlusPlus::gamma(4) * 0.01
        + LordPlusPlus::gamma(3) * 0.04
        + LordPlusPlus::gamma(2) * 0.04;
    assert!(s4.discovery && (s4.alpha_t - exp_a4).abs() < 1e-12);

    // --- Dual-backend (SQLite + PG16) end-to-end contract + CRITICAL 1 / HIGH 2 / HIGH 3 ---
    on_every_backend("shared_ledger", async |store| {
        let gate_key = signing_key(21);
        let judge_key = signing_key(42);
        let fam = "fam-m3-3-shared";
        let (_dir, gw, receipt_120, bars_120) = setup_gateway_and_bars(store, &gate_key, fam).await;
        let ledger = gw.ledger();
        let (_, survivor_alpha, weak_noise) = synthetic_series(120);

        let mut judge = TrialJudge::new(
            ledger.clone(), gate_key.verifying_key(), judge_key.clone(),
            JudgeConfig::default(), LordPlusPlus::default(),
        );
        let att_120 = ReceiptAttestation::from(receipt_120.clone());

        // HIGH 2: detached/off-chain receipt rejected; idempotent retry does not add trials; conflict rejected.
        let mut fake_rcpt = receipt_120.clone();
        fake_rcpt.ledger_entry_sha256 = Some("f".repeat(64));
        let fake_signed = qdp_access::ReadReceiptV2::sign(fake_rcpt.claim.clone(), 99, fake_rcpt.ledger_entry_sha256.clone(), &gate_key).expect("sign");
        assert!(matches!(
            judge.record_external_evaluation((WS, fam, "cand-detached"), &survivor_alpha, &ReceiptAttestation::from(fake_signed), false, None).await,
            Err(JudgeError::ReceiptRejected(_))
        ));

        let ext1 = judge
            .record_external_evaluation((WS, fam, "cand-external-py"), &survivor_alpha, &att_120, false, Some(TimestampUs::from_micros(NOW_US + 1)))
            .await
            .expect("record external");
        let ext1_retry = judge
            .record_external_evaluation((WS, fam, "cand-external-py"), &survivor_alpha, &att_120, false, Some(TimestampUs::from_micros(NOW_US + 2)))
            .await
            .expect("idempotent retry");
        assert_eq!(ext1.entry_sha256, ext1_retry.entry_sha256, "retry must be idempotent");
        assert!(matches!(
            judge.record_external_evaluation((WS, fam, "cand-external-py"), &weak_noise, &att_120, false, None).await,
            Err(JudgeError::InvalidInput(_))
        ));
        // Short (< 3 obs) external evaluations must be rejected before committing.
        assert!(matches!(
            judge.record_external_evaluation((WS, fam, "cand-too-short"), &[0.01, -0.01], &att_120, false, None).await,
            Err(JudgeError::InvalidInput(_))
        ));

        // CRITICAL 1: Native `qdp-bt` runs FULL 120 real bars from Iceberg and commits its ACTUAL returns!
        let bt = BacktestEngine::with_clock(gate_key.verifying_key(), Arc::new(FixedClock(NOW_US + 10)));
        let bt_rep = bt
            .run(&bt_request(fam, "cand-bt-native", receipt_120.clone(), &bars_120), &ledger, Some(TimestampUs::from_micros(NOW_US + 3)))
            .await
            .expect("120-bar bt run");
        assert_eq!(bt_rep.returns.len(), 120);
        let bt_actual_returns = bt_rep.returns.clone();
        // Use quantized bt_actual_returns (+ zero-mean tiny trig noise) as incumbent so dup_incs has exact rank 1.
        let incumbent_like_bt: Vec<f64> = bt_actual_returns
            .iter()
            .enumerate()
            .map(|(i, &r)| {
                let a = 2.0 * std::f64::consts::PI * (i as f64) / 120.0;
                ((r * 1.0001 + 1e-5 * (11.0 * a).sin()) * 1e6).round() / 1e6
            })
            .collect();

        // CRITICAL 1 negative regression: run a 2-bar backtest and try to pass 120 synthetic returns -> MUST REJECT!
        let req2 = AccessRequestContext::new("secret-principal-alice", WS, "fam-tamper-c1");
        let (rcpt_2, bars_2) = gw
            .export_attested_bars(&req2, "SELECT * FROM market.bars_m3 WHERE id BETWEEN 1 AND 2 ORDER BY id")
            .await
            .expect("2-bar export");
        assert_eq!(bars_2.len(), 2);
        // Delayed per-bar availability (`available_at > timestamp_us` on id=0) must be attested and rejected by qdp-bt!
        let (rcpt_del, bars_del) = gw
            .export_attested_bars(&req2, "SELECT * FROM market.bars_m3 WHERE id = 0")
            .await
            .expect("delayed export");
        assert_eq!(rcpt_del.claim.coverage.as_ref().expect("cov").delayed_availability_rows, 1);
        assert!(matches!(
            bt.run(&bt_request("fam-tamper-c1", "cand-delayed", rcpt_del, &bars_del), &ledger, None).await,
            Err(qdp_bt::BacktestError::ReceiptGuard(_))
        ));
        // Omitting authoritative columns (`available_at`/`timestamp_us`/`funding_rate`), transforming, cross-aliasing, wildcard-replacing, table-aliasing, or CTE-wrapping must fail closed.
        for bad_sql in [
            "SELECT id, symbol, close FROM market.bars_m3 WHERE id > 0 ORDER BY id",
            "SELECT id, symbol, timestamp_us, available_at, close FROM market.bars_m3 WHERE id > 0 ORDER BY id",
            "SELECT id, symbol, available_at, close, funding_rate FROM market.bars_m3 WHERE id = 0",
            "SELECT id, symbol, available_at - INTERVAL '8 hour' AS available_at, close, timestamp_us, funding_rate FROM market.bars_m3 WHERE id BETWEEN 1 AND 3",
            "SELECT id, symbol, available_at AS timestamp_us, available_at, close, funding_rate FROM market.bars_m3 WHERE id BETWEEN 1 AND 3",
            "SELECT * REPLACE (available_at AS timestamp_us) FROM market.bars_m3 WHERE id BETWEEN 1 AND 3",
            "SELECT symbol, close, available_at, source_available_at, funding_rate FROM market.bars_m3 AS b(id, symbol, source_available_at, close, available_at, funding_rate)",
            "WITH s AS (SELECT id, symbol, available_at - INTERVAL '8 hour' AS available_at, close FROM market.bars_m3) SELECT * FROM s",
        ] {
            assert!(gw.export_attested_bars(&req2, bad_sql).await.is_err(), "must reject `{bad_sql}`");
        }
        let rep_2 = bt.run(&bt_request("fam-tamper-c1", "cand-2bar", rcpt_2.clone(), &bars_2), &ledger, None).await.expect("2-bar run");
        assert_eq!(rep_2.returns.len(), 2);
        assert!(matches!(
            judge.judge_candidate(CandidateEvaluationInput {
                workspace_id: WS, family_id: "fam-tamper-c1".into(), candidate_id: "cand-2bar".into(),
                trial_id: Some(rep_2.trial_id.clone()), candidate_returns: survivor_alpha.clone(),
                family_returns: vec![survivor_alpha.clone()], incumbent_returns: vec![], crisis_mask: None,
                receipts: vec![ReceiptAttestation::from(rcpt_2.clone())], allow_holdout_ceremony: false, recorded_at: None,
            }).await,
            Err(JudgeError::InvalidInput(_))
        ));

        // Record 3rd trial (`cand-weak-noise`) on `fam`, plus borrow-receipt negative test.
        let req_other = AccessRequestContext::new("secret-principal-alice", WS, fam);
        let (rcpt_other, _) = gw
            .export_attested_bars(&req_other, "SELECT * FROM market.bars_m3 WHERE id > 0 ORDER BY id")
            .await
            .expect("second receipt");
        judge
            .record_external_evaluation((WS, fam, "cand-weak-noise"), &weak_noise, &ReceiptAttestation::from(rcpt_other.clone()), false, Some(TimestampUs::from_micros(NOW_US + 4)))
            .await
            .expect("record weak");

        let fam_pool = vec![survivor_alpha.clone(), bt_actual_returns.clone(), weak_noise.clone()];
        let mk_in = |cid: &str, cand: Vec<f64>, pool: Vec<Vec<f64>>, incs: Vec<Vec<f64>>, rcpts: Vec<ReceiptAttestation>, off: i64| CandidateEvaluationInput {
            workspace_id: WS, family_id: fam.into(), candidate_id: cid.into(), trial_id: None,
            candidate_returns: cand, family_returns: pool, incumbent_returns: incs, crisis_mask: None,
            receipts: rcpts, allow_holdout_ceremony: false, recorded_at: Some(TimestampUs::from_micros(NOW_US + off)),
        };

        // Borrowing another candidate's receipt (`rcpt_other` for `cand-external-py` which used `receipt_120`) -> REJECT!
        assert!(matches!(
            judge.judge_candidate(mk_in("cand-external-py", survivor_alpha.clone(), fam_pool.clone(), vec![incumbent_like_bt.clone()], vec![ReceiptAttestation::from(rcpt_other.clone())], 5)).await,
            Err(JudgeError::ReceiptRejected(_))
        ));
        // Substituting returns -> REJECT!
        assert!(matches!(
            judge.judge_candidate(mk_in("cand-bt-native", survivor_alpha.clone(), fam_pool.clone(), vec![incumbent_like_bt.clone()], vec![att_120.clone()], 5)).await,
            Err(JudgeError::InvalidInput(_))
        ));

        // 1. Judge independent strong alpha -> SURVIVOR.
        let out_surv = judge
            .judge_candidate(mk_in("cand-external-py", survivor_alpha.clone(), fam_pool.clone(), vec![incumbent_like_bt.clone()], vec![att_120.clone()], 5))
            .await
            .expect("judge survivor");
        assert_eq!(out_surv.verdict, TrialVerdict::Survivor);
        assert!(out_surv.stats.dsr >= 0.95 && out_surv.lord.step == 1);
        verify_proof_bundle(&out_surv.proof_bundle, &gate_key.verifying_key(), &judge_key.verifying_key()).expect("verify survivor");

        // HIGH 3 (Restart): fresh TrialJudge instance MUST inherit persisted LORD++ step=1 & exact wealth!
        let mut restarted = TrialJudge::new(
            ledger.clone(), gate_key.verifying_key(), judge_key.clone(),
            JudgeConfig::default(), LordPlusPlus::default(),
        );
        let persisted = restarted.load_lord_state(WS).await.expect("load lord");
        assert_eq!(persisted.step(), 1);
        assert!((persisted.wealth() - out_surv.lord.wealth_after).abs() < 1e-12);

        // HIGH 3 (Concurrent race on SAME candidate): exactly ONE succeeds, ONE fails, step advances once to 2!
        let mut racer_a = TrialJudge::new(ledger.clone(), gate_key.verifying_key(), judge_key.clone(), JudgeConfig::default(), LordPlusPlus::default());
        let mut racer_b = TrialJudge::new(ledger.clone(), gate_key.verifying_key(), judge_key.clone(), JudgeConfig::default(), LordPlusPlus::default());
        let dup_incs = vec![incumbent_like_bt.clone(), incumbent_like_bt.iter().map(|x| 2.0 * x).collect()];
        let (ra, rb) = tokio::join!(
            racer_a.judge_candidate(mk_in("cand-bt-native", bt_actual_returns.clone(), fam_pool.clone(), dup_incs.clone(), vec![att_120.clone()], 6)),
            racer_b.judge_candidate(mk_in("cand-bt-native", bt_actual_returns.clone(), fam_pool.clone(), dup_incs, vec![att_120.clone()], 6)),
        );
        let (ok_count, clone_out) = match (ra, rb) {
            (Ok(o), Err(_)) | (Err(_), Ok(o)) => (1, o),
            (Ok(_), Ok(_)) => panic!("both concurrent racers succeeded on same candidate!"),
            (Err(e1), Err(e2)) => panic!("both racers failed: {e1} / {e2}"),
        };
        assert_eq!(ok_count, 1);
        assert_eq!(clone_out.verdict, TrialVerdict::RedundantWithIncumbent);
        assert_eq!(clone_out.lord.step, 2);
        let ortho = clone_out.orthogonal.expect("ortho");
        assert!(ortho.exact_orthogonality_verified && ortho.basis_rank == 1 && ortho.max_crisis_corr > 0.75 && ortho.orthogonal_sharpe_delta < 0.15);

        // HIGH 2 (Uncommitted penalty): add an unreported metered read + abandoned bt_attempt on a fresh family
        // and assert trials_in_family and N_eff increase conservatively!
        let fam_pen = "fam-penalty";
        let rp = AccessRequestContext::new("secret-principal-alice", WS, fam_pen);
        let (r_used, b_used) = gw.export_attested_bars(&rp, "SELECT * FROM market.bars_m3 WHERE id > 0 ORDER BY id").await.expect("r1");
        let (_r_hidden, _) = gw.export_attested_bars(&rp, "SELECT * FROM market.bars_m3 WHERE id > 0 ORDER BY id").await.expect("r_hidden");
        bt.record_attempt(&bt_request(fam_pen, "cand-abandoned", r_used.clone(), &b_used), &ledger, None).await.expect("abandoned attempt");
        restarted.record_external_evaluation((WS, fam_pen, "cand-pen-eval"), &survivor_alpha, &ReceiptAttestation::from(r_used.clone()), false, None).await.expect("eval");

        // HIGH 3 (Cross-family concurrency): race `fam` (`cand-weak-noise`) vs `fam_pen` (`cand-pen-eval`).
        let mut cf_a = TrialJudge::new(ledger.clone(), gate_key.verifying_key(), judge_key.clone(), JudgeConfig::default(), LordPlusPlus::default());
        let mut cf_b = TrialJudge::new(ledger.clone(), gate_key.verifying_key(), judge_key.clone(), JudgeConfig::default(), LordPlusPlus::default());
        let (out_weak, out_pen) = tokio::join!(
            cf_a.judge_candidate(mk_in("cand-weak-noise", weak_noise.clone(), fam_pool, vec![incumbent_like_bt], vec![ReceiptAttestation::from(rcpt_other)], 7)),
            cf_b.judge_candidate(CandidateEvaluationInput {
                workspace_id: WS, family_id: fam_pen.into(), candidate_id: "cand-pen-eval".into(),
                trial_id: None, candidate_returns: survivor_alpha.clone(), family_returns: vec![survivor_alpha],
                incumbent_returns: vec![], crisis_mask: None, receipts: vec![ReceiptAttestation::from(r_used)],
                allow_holdout_ceremony: false, recorded_at: Some(TimestampUs::from_micros(NOW_US + 8)),
            }),
        );
        let (out_weak, out_pen) = (out_weak.expect("weak"), out_pen.expect("pen"));
        assert_eq!(out_weak.verdict, TrialVerdict::Rejected);
        // 1 completed + 1 unreported read + 1 abandoned bt_attempt = 3 effective trials!
        assert_eq!(out_pen.stats.trials_in_family, 3);
        assert!((out_pen.stats.n_eff - 3.0).abs() < 1e-9);
        let mut steps = vec![out_weak.lord.step, out_pen.lord.step];
        steps.sort_unstable();
        assert_eq!(steps, vec![3, 4], "cross-family concurrent LORD++ steps must be strictly sequential");
        assert_eq!(restarted.load_lord_state(WS).await.expect("final lord").step(), 4);

        // Bankrupt sibling alignment: an early-bankrupt qdp-bt trial (truncated returns) must NOT brick
        // adjudication of surviving candidates in the same family, and must still penalize trials_in_family / N_eff.
        let fam_bk = "fam-bankrupt-align";
        let rbk = AccessRequestContext::new("secret-principal-alice", WS, fam_bk);
        let (rcpt_bk, bars_bk) = gw.export_attested_bars(&rbk, "SELECT * FROM market.bars_m3 WHERE id > 0 ORDER BY id").await.expect("r_bk");
        let mut bk_req = bt_request(fam_bk, "cand-early-bankrupt", rcpt_bk.clone(), &bars_bk);
        bk_req.config.initial_cash = 200.0;
        bk_req.instrument.bankruptcy_fee_rate = 0.25;
        bk_req.sleeve_targets = (0..bars_bk.len())
            .map(|_| vec![qdp_bt::SleeveTarget { sleeve_id: "s1".into(), target_qty: -50.0, is_maker: false }])
            .collect();
        let bk_rep = bt.run(&bk_req, &ledger, Some(TimestampUs::from_micros(NOW_US + 9))).await.expect("bankrupt bt");
        assert!(bk_rep.bankrupt && bk_rep.returns.len() < bars_bk.len(), "bankrupt trial must terminate early");
        let surv_rep = bt.run(&bt_request(fam_bk, "cand-surviving", rcpt_bk.clone(), &bars_bk), &ledger, Some(TimestampUs::from_micros(NOW_US + 10))).await.expect("surviving bt");
        assert!(!surv_rep.bankrupt && surv_rep.returns.len() == bars_bk.len());
        // Omitting the bankrupt sibling OR zero-padding it must still be rejected.
        let mk_bk_in = |pool: Vec<Vec<f64>>| CandidateEvaluationInput {
            workspace_id: WS, family_id: fam_bk.into(), candidate_id: "cand-surviving".into(),
            trial_id: Some(surv_rep.trial_id.clone()), candidate_returns: surv_rep.returns.clone(),
            family_returns: pool, incumbent_returns: vec![], crisis_mask: None,
            receipts: vec![ReceiptAttestation::from(rcpt_bk.clone())],
            allow_holdout_ceremony: false, recorded_at: Some(TimestampUs::from_micros(NOW_US + 11)),
        };
        assert!(restarted.judge_candidate(mk_bk_in(vec![surv_rep.returns.clone()])).await.is_err());
        let mut padded = bk_rep.returns.clone();
        padded.resize(bars_bk.len(), 0.0);
        assert!(restarted.judge_candidate(mk_bk_in(vec![surv_rep.returns.clone(), padded])).await.is_err());
        // Supplying exact committed returns (full surviving + truncated bankrupt) adjudicates cleanly!
        let bk_out = restarted.judge_candidate(mk_bk_in(vec![surv_rep.returns.clone(), bk_rep.returns.clone()])).await.expect("surviving trial with bankrupt sibling must adjudicate");
        assert_eq!(bk_out.stats.trials_in_family, 2);
        assert!((bk_out.stats.n_eff - 2.0).abs() < 1e-9);
        verify_proof_bundle(&bk_out.proof_bundle, &gate_key.verifying_key(), &judge_key.verifying_key()).expect("bundle verifies");

        // Native 2-bar (short non-bankrupt) sibling on the same family as a 120-bar candidate must also
        // be counted conservatively without bricking the 120-bar candidate (while the 2-bar candidate itself fails).
        let fam_short = "fam-short-bt-sibling";
        let rs = AccessRequestContext::new("secret-principal-alice", WS, fam_short);
        let (rcpt_s2, bars_s2) = gw.export_attested_bars(&rs, "SELECT * FROM market.bars_m3 WHERE id BETWEEN 1 AND 2 ORDER BY id").await.expect("r_s2");
        let (rcpt_s120, bars_s120) = gw.export_attested_bars(&rs, "SELECT * FROM market.bars_m3 WHERE id > 0 ORDER BY id").await.expect("r_s120");
        let rep_s2 = bt.run(&bt_request(fam_short, "cand-short-2bar", rcpt_s2.clone(), &bars_s2), &ledger, None).await.expect("2bar");
        let rep_s120 = bt.run(&bt_request(fam_short, "cand-full-120bar", rcpt_s120.clone(), &bars_s120), &ledger, None).await.expect("120bar");
        assert!(matches!(
            restarted.judge_candidate(CandidateEvaluationInput {
                workspace_id: WS, family_id: fam_short.into(), candidate_id: "cand-short-2bar".into(),
                trial_id: Some(rep_s2.trial_id.clone()), candidate_returns: rep_s2.returns.clone(),
                family_returns: vec![rep_s2.returns.clone(), rep_s120.returns.clone()],
                incumbent_returns: vec![], crisis_mask: None, receipts: vec![ReceiptAttestation::from(rcpt_s2)],
                allow_holdout_ceremony: false, recorded_at: None,
            }).await,
            Err(JudgeError::InvalidInput(_))
        ));
        let s120_out = restarted.judge_candidate(CandidateEvaluationInput {
            workspace_id: WS, family_id: fam_short.into(), candidate_id: "cand-full-120bar".into(),
            trial_id: Some(rep_s120.trial_id.clone()), candidate_returns: rep_s120.returns.clone(),
            family_returns: vec![rep_s2.returns.clone(), rep_s120.returns.clone()],
            incumbent_returns: vec![], crisis_mask: None, receipts: vec![ReceiptAttestation::from(rcpt_s120.clone())],
            allow_holdout_ceremony: false, recorded_at: None,
        }).await.expect("120-bar candidate with 2-bar native sibling must adjudicate");
        assert_eq!(s120_out.stats.trials_in_family, 2);
        assert!((s120_out.stats.n_eff - 2.0).abs() < 1e-9);
        // External candidate alongside the 2-bar native sibling must also register and adjudicate cleanly.
        let att_s120 = ReceiptAttestation::from(rcpt_s120);
        restarted.record_external_evaluation((WS, fam_short, "cand-ext-alongside-2bar"), &rep_s120.returns, &att_s120, false, None).await.expect("ext alongside 2bar");
        let ext_s_out = restarted.judge_candidate(CandidateEvaluationInput {
            workspace_id: WS, family_id: fam_short.into(), candidate_id: "cand-ext-alongside-2bar".into(),
            trial_id: None, candidate_returns: rep_s120.returns.clone(),
            family_returns: vec![rep_s2.returns, rep_s120.returns.clone(), rep_s120.returns],
            incumbent_returns: vec![], crisis_mask: None, receipts: vec![att_s120],
            allow_holdout_ceremony: false, recorded_at: None,
        }).await.expect("ext alongside 2bar adjudicates");
        assert_eq!(ext_s_out.stats.trials_in_family, 3);
        assert!((ext_s_out.stats.n_eff - 2.0).abs() < 1e-9);
        // Non-overlapping equal-length native backtests (bars 1..=60 vs 61..=120) must NOT correlate by index!
        let fam_tl = "fam-disjoint-timeline";
        let rtl = AccessRequestContext::new("secret-principal-alice", WS, fam_tl);
        let (r_w1, b_w1) = gw.export_attested_bars(&rtl, "SELECT * FROM market.bars_m3 WHERE id BETWEEN 1 AND 60 ORDER BY id").await.expect("w1");
        let (r_w2, b_w2) = gw.export_attested_bars(&rtl, "SELECT * FROM market.bars_m3 WHERE id > 60 ORDER BY id").await.expect("w2");
        let rep_w1 = bt.run(&bt_request(fam_tl, "cand-w1", r_w1.clone(), &b_w1), &ledger, None).await.expect("rw1");
        let rep_w2 = bt.run(&bt_request(fam_tl, "cand-w2", r_w2, &b_w2), &ledger, None).await.expect("rw2");
        assert_eq!((rep_w1.returns.len(), rep_w2.returns.len()), (60, 60));
        let tl_out = restarted.judge_candidate(CandidateEvaluationInput {
            workspace_id: WS, family_id: fam_tl.into(), candidate_id: "cand-w1".into(),
            trial_id: Some(rep_w1.trial_id), candidate_returns: rep_w1.returns.clone(),
            family_returns: vec![rep_w1.returns, rep_w2.returns], incumbent_returns: vec![], crisis_mask: None,
            receipts: vec![ReceiptAttestation::from(r_w1)], allow_holdout_ceremony: false, recorded_at: None,
        }).await.expect("disjoint timelines");
        assert!((tl_out.stats.n_eff - 2.0).abs() < 1e-9, "disjoint equal-length windows must not correlate");

        // Constant nonzero committed sibling must not brick valid candidates in the same family,
        // while adjudicating the constant candidate itself still fails with InvalidInput.
        let fam_const = "fam-const-sibling";
        let rco = AccessRequestContext::new("secret-principal-alice", WS, fam_const);
        let (rcpt_co, _) = gw.export_attested_bars(&rco, "SELECT * FROM market.bars_m3 WHERE id > 0 ORDER BY id").await.expect("r_co");
        let const_nz = vec![0.001_f64; 120];
        let att_co = ReceiptAttestation::from(rcpt_co);
        restarted.record_external_evaluation((WS, fam_const, "cand-const-nz"), &const_nz, &att_co, false, Some(TimestampUs::from_micros(NOW_US + 12))).await.expect("const eval");
        restarted.record_external_evaluation((WS, fam_const, "cand-real-valid"), &surv_rep.returns, &att_co, false, Some(TimestampUs::from_micros(NOW_US + 13))).await.expect("real eval");
        assert!(matches!(
            restarted.judge_candidate(CandidateEvaluationInput {
                workspace_id: WS, family_id: fam_const.into(), candidate_id: "cand-const-nz".into(),
                trial_id: None, candidate_returns: const_nz.clone(), family_returns: vec![const_nz.clone(), surv_rep.returns.clone()],
                incumbent_returns: vec![], crisis_mask: None, receipts: vec![att_co.clone()],
                allow_holdout_ceremony: false, recorded_at: Some(TimestampUs::from_micros(NOW_US + 14)),
            }).await,
            Err(JudgeError::InvalidInput(_))
        ));
        let co_out = restarted.judge_candidate(CandidateEvaluationInput {
            workspace_id: WS, family_id: fam_const.into(), candidate_id: "cand-real-valid".into(),
            trial_id: None, candidate_returns: surv_rep.returns.clone(), family_returns: vec![const_nz, surv_rep.returns.clone()],
            incumbent_returns: vec![], crisis_mask: None, receipts: vec![att_co],
            allow_holdout_ceremony: false, recorded_at: Some(TimestampUs::from_micros(NOW_US + 15)),
        }).await.expect("valid candidate with constant nonzero sibling must adjudicate");
        assert_eq!(co_out.stats.trials_in_family, 2);
        assert!((co_out.stats.n_eff - 2.0).abs() < 1e-9);

        // Two distinct families in the same workspace may independently adjudicate the same candidate_id,
        // while re-adjudicating that candidate_id in the SAME family remains blocked.
        let (fam_dup_a, fam_dup_b) = ("fam-shared-cid-a", "fam-shared-cid-b");
        for (f, ts_off) in [(fam_dup_a, 16), (fam_dup_b, 17)] {
            let rf = AccessRequestContext::new("secret-principal-alice", WS, f);
            let (rcpt_f, _) = gw.export_attested_bars(&rf, "SELECT * FROM market.bars_m3 WHERE id > 0 ORDER BY id").await.expect("r_dup");
            let att_f = ReceiptAttestation::from(rcpt_f);
            restarted.record_external_evaluation((WS, f, "cand-shared-id"), &surv_rep.returns, &att_f, false, Some(TimestampUs::from_micros(NOW_US + ts_off))).await.expect("ext dup");
            let out_f = restarted.judge_candidate(CandidateEvaluationInput {
                workspace_id: WS, family_id: f.into(), candidate_id: "cand-shared-id".into(),
                trial_id: None, candidate_returns: surv_rep.returns.clone(), family_returns: vec![surv_rep.returns.clone()],
                incumbent_returns: vec![], crisis_mask: None, receipts: vec![att_f.clone()],
                allow_holdout_ceremony: false, recorded_at: Some(TimestampUs::from_micros(NOW_US + ts_off + 10)),
            }).await.expect("distinct families must independently adjudicate same candidate_id");
            verify_proof_bundle(&out_f.proof_bundle, &gate_key.verifying_key(), &judge_key.verifying_key()).expect("bundle ok");
            // Same family re-adjudication must fail.
            assert!(restarted.judge_candidate(CandidateEvaluationInput {
                workspace_id: WS, family_id: f.into(), candidate_id: "cand-shared-id".into(),
                trial_id: None, candidate_returns: surv_rep.returns.clone(), family_returns: vec![surv_rep.returns.clone()],
                incumbent_returns: vec![], crisis_mask: None, receipts: vec![att_f],
                allow_holdout_ceremony: false, recorded_at: None,
            }).await.is_err());
        }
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
    let clean = TelescopeSnapshot {
        r_l0: 0.0125,
        r_obs_bt: 0.0121,
        r_live_wt_theo: 0.0121,
        r_real_fill_theo_carry: 0.0114,
        r_live: 0.0111,
    };
    let attr = verify_telescope_gates(clean).expect("clean telescope");
    assert!(attr.conservation_residual <= CONSERVATION_EPS && attr.l1_signal_logic == 0.0);
    let bad_l1 = TelescopeSnapshot {
        r_live_wt_theo: 0.0122,
        ..clean
    };
    assert!(!evaluate_telescope(bad_l1).expect("eval").l1_gate_passed);
    assert!(matches!(
        verify_telescope_gates(bad_l1),
        Err(JudgeError::WatchdogViolation(_))
    ));

    // --- 2. Anytime-valid EValueDriftMonitor + M3 overflow/saturation regressions ---
    let mut calm = EValueDriftMonitor::new(2.0, 0.005, 0.05).expect("calm");
    for s in 0..20 {
        assert!(
            !calm
                .observe(if s % 2 == 0 { 0.0002 } else { -0.0002 })
                .expect("obs")
        );
    }
    let mut drifting = EValueDriftMonitor::new(20.0, 0.005, 0.05).expect("drift");
    assert!((0..40).any(|_| drifting.observe(0.015).expect("obs")));
    assert!(drifting.e_value() >= drifting.alert_threshold());
    // M3: large finite increment saturates e_value() cleanly while keeping alert true.
    let mut sat = EValueDriftMonitor::new(1.0, 1.0, 0.05).expect("sat");
    assert!(sat.observe(1000.0).expect("sat obs"));
    assert!(sat.e_value().is_finite() && sat.e_value() == f64::MAX && sat.is_triggered());
    // M3: overflowing params or increment MUST fail closed with Err (never Ok(false) + NaN!).
    assert!(matches!(
        EValueDriftMonitor::new(1e308, 1.0, 0.05),
        Err(JudgeError::InvalidInput(_))
    ));
    let mut ovf = EValueDriftMonitor::new(1e100, 1.0, 0.05).expect("ovf");
    assert!(matches!(
        ovf.observe(1e308),
        Err(JudgeError::InvalidInput(_))
    ));
    assert_eq!(ovf.steps(), 0);

    // --- 3. Zero-leakage ProofBundle (HIGH 5) + Mandatory External Trust Anchors (HIGH 4) + Closed Schema (M4) ---
    let tmp = TempDir::new().expect("tmp");
    let store = CatalogStore::connect(&format!(
        "sqlite://{}?mode=rwc",
        tmp.path().join("cli.db").display()
    ))
    .await
    .expect("sq");
    store.run_migrations().await.expect("mig");
    let (gate_key, judge_key, rogue_key) = (signing_key(77), signing_key(88), signing_key(99));
    let fam = "fam-cli-verify";
    let (_lake, gw, receipt, _) = setup_gateway_and_bars(&store, &gate_key, fam).await;
    let ledger: TrialLedger = gw.ledger();

    // Inject synthetic historical ledger entry with sensitive payload to prove zero leakage (HIGH 5).
    ledger
        .append(
            (WS, fam, "read_receipt"),
            json!({ "secret_formula": "TOP_SECRET_ALPHA_FORMULA_999", "sql": "SELECT secret_col FROM private_desk", "principal": "desk-quant-bob" }),
            vec!["0".repeat(64)],
            Some(TimestampUs::from_micros(NOW_US + 5)),
        )
        .await
        .expect("append sensitive history");

    let (incumbent, survivor_alpha, _) = synthetic_series(120);
    let mut judge = TrialJudge::new(
        ledger,
        gate_key.verifying_key(),
        judge_key.clone(),
        JudgeConfig::default(),
        LordPlusPlus::default(),
    );
    let att = ReceiptAttestation::from(receipt);
    judge
        .record_external_evaluation(
            (WS, fam, "cand-cli-ok"),
            &survivor_alpha,
            &att,
            false,
            Some(TimestampUs::from_micros(NOW_US + 9)),
        )
        .await
        .expect("eval");
    let outcome = judge
        .judge_candidate(CandidateEvaluationInput {
            workspace_id: WS,
            family_id: fam.into(),
            candidate_id: "cand-cli-ok".into(),
            trial_id: None,
            candidate_returns: survivor_alpha.clone(),
            family_returns: vec![survivor_alpha],
            incumbent_returns: vec![incumbent],
            crisis_mask: None,
            receipts: vec![att],
            allow_holdout_ceremony: false,
            recorded_at: Some(TimestampUs::from_micros(NOW_US + 10)),
        })
        .await
        .expect("adjudicate");

    let bundle_path = tmp.path().join("bundle.json");
    let bundle_json =
        String::from_utf8(proof_bundle_canonical_bytes(&outcome.proof_bundle).expect("canon"))
            .expect("utf8");
    // HIGH 5 zero-leakage hard assertions: NO raw payload, secret string, principal, table, or column!
    for secret in [
        "TOP_SECRET_ALPHA_FORMULA_999",
        "secret_formula",
        "private_desk",
        "desk-quant-bob",
        "secret-principal-alice",
        "bars_m3",
        "projected_columns",
        "strategy_source",
    ] {
        assert!(
            !bundle_json.contains(secret),
            "ProofBundle leaked `{secret}`"
        );
    }
    std::fs::write(&bundle_path, &bundle_json).expect("write");
    let bp = bundle_path.to_str().expect("bp");
    let gate_hex = hex::encode(gate_key.verifying_key().to_bytes());
    let judge_hex = hex::encode(judge_key.verifying_key().to_bytes());
    let rogue_hex = hex::encode(rogue_key.verifying_key().to_bytes());

    // HIGH 4: CLI MUST reject missing anchors or mismatched anchors!
    assert!(
        !run_qdp_verify(&["verify", bp]).status.success(),
        "missing anchors must fail"
    );
    assert!(
        !run_qdp_verify(&["verify", bp, "--gate-pubkey", &gate_hex])
            .status
            .success(),
        "missing judge anchor must fail"
    );
    assert!(
        !run_qdp_verify(&["verify", bp, "--judge-pubkey", &judge_hex])
            .status
            .success(),
        "missing gate anchor must fail"
    );
    assert!(
        !run_qdp_verify(&[
            "verify",
            bp,
            "--gate-pubkey",
            &rogue_hex,
            "--judge-pubkey",
            &judge_hex
        ])
        .status
        .success(),
        "wrong gate anchor must fail"
    );
    assert!(
        !run_qdp_verify(&[
            "verify",
            bp,
            "--gate-pubkey",
            &gate_hex,
            "--judge-pubkey",
            &rogue_hex
        ])
        .status
        .success(),
        "wrong judge anchor must fail"
    );

    // Valid forms: CLI flags AND --trust-anchors file.
    let ok1 = run_qdp_verify(&[
        "verify",
        bp,
        "--gate-pubkey",
        &gate_hex,
        "--judge-pubkey",
        &judge_hex,
    ]);
    assert!(
        ok1.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&ok1.stderr)
    );
    let anchors_path = tmp.path().join("anchors.json");
    std::fs::write(
        &anchors_path,
        serde_json::to_vec(&TrustAnchors {
            gate_verifying_key_hex: gate_hex.clone(),
            judge_verifying_key_hex: judge_hex.clone(),
        })
        .expect("anchors"),
    )
    .expect("write anchors");
    let ok2 = run_qdp_verify(&[bp, "--trust-anchors", anchors_path.to_str().expect("ap")]);
    assert!(
        ok2.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&ok2.stderr)
    );

    // Tamper matrix (including MEDIUM 4 closed-schema unknown field, truncated chain, stats tamper).
    let base_val: Value = serde_json::from_str(&bundle_json).expect("parse");
    type Mutator = fn(&mut Value);
    let tamper_fns: [(&str, Mutator); 8] = [
        ("receipt_sig_bitflip", |v| {
            let s = v["receipts"][0]["signature_hex"]
                .as_str()
                .expect("s")
                .to_owned();
            v["receipts"][0]["signature_hex"] = Value::String(flip_one_hex_char(&s));
        }),
        ("ledger_hash_tamper", |v| {
            let s = v["ledger_chain"][0]["entry_sha256"]
                .as_str()
                .expect("h")
                .to_owned();
            v["ledger_chain"][0]["entry_sha256"] = Value::String(flip_one_hex_char(&s));
        }),
        ("holdout_rows_exposed_tamper", |v| {
            v["receipts"][0]["holdout_rows_exposed"] = json!(1);
        }),
        ("verdict_tamper", |v| {
            v["verdict"] = Value::String("REJECTED".into());
        }),
        ("judge_sig_bitflip", |v| {
            let s = v["judge_signature_hex"].as_str().expect("j").to_owned();
            v["judge_signature_hex"] = Value::String(flip_one_hex_char(&s));
        }),
        ("unknown_field_injection", |v| {
            v["extra_untrusted_field"] = Value::String("injected".into());
        }),
        ("truncated_chain_missing_seq1", |v| {
            v["ledger_chain"].as_array_mut().expect("arr").remove(0);
        }),
        ("stats_dsr_tamper", |v| {
            v["stats_summary"]["dsr"] = json!(0.9999);
        }),
    ];
    for (name, mutate) in tamper_fns {
        let mut mutated = base_val.clone();
        mutate(&mut mutated);
        let p = tmp.path().join(format!("tamper_{name}.json"));
        std::fs::write(&p, serde_json::to_vec(&mutated).expect("ser")).expect("write");
        let res = run_qdp_verify(&[
            "verify",
            p.to_str().expect("p"),
            "--gate-pubkey",
            &gate_hex,
            "--judge-pubkey",
            &judge_hex,
        ]);
        assert!(!res.status.success(), "qdp-verify must reject `{name}`");
    }

    // Positive constant orthogonal residual (inc + 0.001) has undefined zero-variance Sharpe and must
    // fail closed with InvalidInput instead of being misclassified as REDUNDANT_WITH_INCUMBENT,
    // while an identically collinear clone (2 * inc, zero residual) remains REDUNDANT_WITH_INCUMBENT.
    let zero_mean_inc = vec![-0.02, -0.01, 0.01, 0.02];
    let pos_const_alpha: Vec<f64> = zero_mean_inc.iter().map(|v| v + 0.001).collect();
    assert!(matches!(
        evaluate_orthogonal_gate(
            &pos_const_alpha,
            std::slice::from_ref(&zero_mean_inc),
            None,
            &OrthogonalGateConfig::default()
        ),
        Err(JudgeError::InvalidInput(_))
    ));
    let exact_clone: Vec<f64> = zero_mean_inc.iter().map(|v| v * 2.0).collect();
    let clone_res = evaluate_orthogonal_gate(
        &exact_clone,
        &[zero_mean_inc],
        None,
        &OrthogonalGateConfig::default(),
    )
    .expect("exact clone");
    assert!(clone_res.redundant && clone_res.orthogonal_sharpe_delta == 0.0);

    store.close().await;
}

#[tokio::test]
async fn perp_requires_independent_mark_and_legacy_ledger_upgrades_cleanly() {
    on_every_backend("mark_legacy", async |store| {
        let (gate_key, judge_key) = (signing_key(31), signing_key(32));
        let bt = BacktestEngine::with_clock(gate_key.verifying_key(), Arc::new(FixedClock(NOW_US + 10)));
        let ledger = TrialLedger::new(store.clone());
        // H1(a): close + funding only (no independent mark columns) MUST NOT back a perp backtest.
        let (_l0, _g0, r0, b0) = seed_bars(store, &gate_key, "fam-nomark", "market.bars_nomark", 0).await;
        let cov0 = r0.claim.coverage.clone().expect("cov");
        assert!(cov0.funding_attested && !cov0.mark_attested);
        let e = bt.run(&bt_request("fam-nomark", "cand-nomark", r0, &b0), &ledger, None).await;
        assert!(matches!(e, Err(qdp_bt::BacktestError::ReceiptGuard(ref m)) if m == "unattested perp mark"), "{e:?}");
        // H1(b): a 99% trade-print spike with flat independent mark passes and never liquidates.
        let (_l1, g1, r1, b1) = seed_bars(store, &gate_key, "fam-spike", "market.bars_spike", 2).await;
        // Omitting a present `trade_price` (so `close` would substitute) MUST fail closed.
        let no_tp = "SELECT id, symbol, available_at, close, timestamp_us, funding_rate, mark_close, mark_high, mark_low FROM market.bars_spike WHERE id > 0";
        let req_s = AccessRequestContext::new("secret-principal-alice", WS, "fam-spike");
        assert!(g1.export_attested_bars(&req_s, no_tp).await.is_err(), "trade_price omission must be rejected");
        assert!(r1.claim.coverage.as_ref().expect("cov").mark_attested);
        assert!(b1[60].trade_price < 0.02 * b1[60].mark_price && b1[60].mark_low <= b1[60].mark_price);
        let mut spike_req = bt_request("fam-spike", "cand-spike", r1, &b1);
        spike_req.sleeve_targets.iter_mut().for_each(|t| t[0].target_qty = 3_000.0);
        let spike = bt.run(&spike_req, &ledger, None).await.expect("flat-mark spike run");
        assert!(spike.liquidations.is_empty(), "trade spike must not trigger mark-based liquidation");

        // H2: immutable legacy v1 read_receipt (sensitive SQL payload) heads a family that must stay adjudicable.
        let fam = "fam-legacy-up";
        let mut leg = qdp_access::LedgerEntry {
            entry_sha256: String::new(),
            prev_sha256: None,
            workspace_id: WS,
            family_id: fam.into(),
            seq: 1,
            kind: "read_receipt".into(),
            candidate_id: None,
            verdict: None,
            payload: json!({"principal": "legacy-desk-carol", "sql": "SELECT alpha_secret FROM desk_private"}),
            receipt_digests: vec!["b".repeat(64)],
            recorded_at: "2023-12-01T00:00:00.000000Z".into(),
        };
        leg.entry_sha256 = leg.compute_legacy_entry_sha256().expect("legacy sha");
        assert_ne!(leg.entry_sha256, leg.compute_entry_sha256().expect("v2 sha"));
        store
            .execute_sql(&format!(
                "INSERT INTO access_trial_ledger (entry_sha256, prev_sha256, workspace_id, family_id, seq, kind, candidate_id, verdict, payload_json, receipt_digests_json, recorded_at) \
                 VALUES ('{}', NULL, '{WS}', '{fam}', 1, 'read_receipt', NULL, NULL, '{}', '[\"{}\"]', '{}')",
                leg.entry_sha256, canonical_json(&leg.payload), "b".repeat(64), leg.recorded_at
            ))
            .await
            .expect("insert legacy v1");
        let (r2, out) = bt_and_judge(store, (&gate_key, &judge_key), fam, "market.bars_legacy").await;
        assert_eq!(r2.seq, 2, "v2 receipt chains onto the legacy head");
        assert_eq!(out.stats.trials_in_family, 2, "M counts the uncommitted legacy read");
        let raw = proof_bundle_canonical_bytes(&out.proof_bundle).expect("canon");
        let text = String::from_utf8(raw.clone()).expect("utf8");
        for s in ["legacy-desk-carol", "alpha_secret", "desk_private", "secret-principal-alice"] {
            assert!(!text.contains(s), "bundle leaked `{s}`");
        }
        assert!(text.contains("V1_LEGACY_ATTESTED") && text.contains("V2_PAYLOAD_COMMIT"));
        let dir = TempDir::new().expect("tmp");
        let bp = dir.path().join("legacy_bundle.json");
        std::fs::write(&bp, &raw).expect("write");
        let (gh, jh) = (hex::encode(gate_key.verifying_key().to_bytes()), hex::encode(judge_key.verifying_key().to_bytes()));
        let ok = run_qdp_verify(&["verify", bp.to_str().expect("p"), "--gate-pubkey", &gh, "--judge-pubkey", &jh]);
        assert_eq!(ok.status.code(), Some(0), "stderr: {}", String::from_utf8_lossy(&ok.stderr));

        // Guard 3A: V1_LEGACY_ATTESTED is restricted to a contiguous prefix of legacy entries only.
        let resign = |b: &mut qdp_trial_judge::ProofBundle| {
            let mut v = serde_json::to_value(&*b).expect("val");
            v.as_object_mut().expect("obj").remove("judge_signature_hex");
            let msg = [b"qdp.proof_bundle.v1:".as_slice(), canonical_json(&v).as_bytes()].concat();
            b.judge_signature_hex = hex::encode(judge_key.sign(&msg).to_bytes());
        };
        let mut b_v1_after_v2 = out.proof_bundle.clone();
        b_v1_after_v2.ledger_chain[2].hash_scheme = LedgerHashScheme::V1LegacyAttested;
        resign(&mut b_v1_after_v2);
        assert!(verify_proof_bundle(&b_v1_after_v2, &gate_key.verifying_key(), &judge_key.verifying_key()).is_err());
        let mut b_v1_verdict = out.proof_bundle.clone();
        b_v1_verdict.ledger_chain.last_mut().expect("tail").hash_scheme = LedgerHashScheme::V1LegacyAttested;
        resign(&mut b_v1_verdict);
        assert!(verify_proof_bundle(&b_v1_verdict, &gate_key.verifying_key(), &judge_key.verifying_key()).is_err());
        let mut b_v1_cand = out.proof_bundle.clone();
        b_v1_cand.ledger_chain[0].candidate_id = Some("cand-j".into());
        resign(&mut b_v1_cand);
        assert!(verify_proof_bundle(&b_v1_cand, &gate_key.verifying_key(), &judge_key.verifying_key()).is_err());
        // SQL layer also rejects V1 entries appended after a V2 entry or with kind = verdict.
        let v2_head = ledger.append((WS, "fam-v1-after-v2", "read_receipt"), json!({"v": 2}), vec![], None).await.expect("v2");
        let mut bad_v1 = qdp_access::LedgerEntry {
            entry_sha256: String::new(), prev_sha256: Some(v2_head.entry_sha256.clone()),
            workspace_id: WS, family_id: "fam-v1-after-v2".into(), seq: 2, kind: "read_receipt".into(),
            candidate_id: None, verdict: None, payload: json!({"v": 1}), receipt_digests: vec![],
            recorded_at: "2023-12-01T00:00:00.000000Z".into(),
        };
        bad_v1.entry_sha256 = bad_v1.compute_legacy_entry_sha256().expect("sha");
        store.execute_sql(&format!(
            "INSERT INTO access_trial_ledger (entry_sha256, prev_sha256, workspace_id, family_id, seq, kind, candidate_id, verdict, payload_json, receipt_digests_json, recorded_at) \
             VALUES ('{}', '{}', '{WS}', 'fam-v1-after-v2', 2, 'read_receipt', NULL, NULL, '{{\"v\":1}}', '[]', '{}')",
            bad_v1.entry_sha256, v2_head.entry_sha256, bad_v1.recorded_at
        )).await.expect("ins v1 after v2");
        assert!(ledger.verify_ledger_chain(WS, "fam-v1-after-v2").await.is_err());

        // Codex P2 #1: overflowing 1e308 Spot backtest fails without poisoning family adjudication.
        let fam_ovf = "fam-ovf-clean";
        let (_lo, gw_o, ro, bo) = seed_bars(store, &gate_key, fam_ovf, "market.bars_ovf", 1).await;
        let mut ovf_req = bt_request(fam_ovf, "cand-ovf", ro.clone(), &bo);
        ovf_req.instrument = InstrumentSpec {
            symbol: "BTC-PERP".into(), mode: AssetMode::Spot, contract_size: 10.0,
            funding_interval_h: 0, margin_tiers: vec![], bankruptcy_fee_rate: 0.0,
            maker_fee_rate: 0.0, taker_fee_rate: 0.0, half_spread_bps: 0.0, slippage_bps: 0.0,
        };
        ovf_req.sleeve_targets = vec![vec![SleeveTarget { sleeve_id: "s".into(), target_qty: 1e308, is_maker: false }]; bo.len()];
        assert!(matches!(bt.run(&ovf_req, &ledger, None).await, Err(qdp_bt::BacktestError::InvalidInput(_))));
        let good_rep = bt.run(&bt_request(fam_ovf, "cand-good", ro.clone(), &bo), &ledger, None).await.expect("good bt");
        let mut judge_ovf = TrialJudge::new(ledger.clone(), gate_key.verifying_key(), judge_key.clone(), JudgeConfig::default(), LordPlusPlus::default());
        let ovf_out = judge_ovf.judge_candidate(CandidateEvaluationInput {
            workspace_id: WS, family_id: fam_ovf.into(), candidate_id: "cand-good".into(),
            trial_id: Some(good_rep.trial_id), candidate_returns: good_rep.returns.clone(),
            family_returns: vec![good_rep.returns], incumbent_returns: vec![], crisis_mask: None,
            receipts: vec![ReceiptAttestation::from(ro)], allow_holdout_ceremony: false, recorded_at: None,
        }).await.expect("sibling adjudicates cleanly");
        assert_eq!(ovf_out.stats.trials_in_family, 2, "failed overflow attempt counts as uncommitted penalty");
        verify_proof_bundle(&ovf_out.proof_bundle, &gate_key.verifying_key(), &judge_key.verifying_key()).expect("bundle ok");

        // Codex P2 #2: native backtest explicitly reusing an external_eval trial_id on a disjoint window
        // must NOT bypass timeline matching and collapse N_eff from 2 to 1.
        let fam_col = "fam-tid-collision";
        let rc = AccessRequestContext::new("secret-principal-alice", WS, fam_col);
        let (r_w1, _) = gw_o.export_attested_bars(&rc, "SELECT * FROM market.bars_ovf WHERE id BETWEEN 1 AND 60 ORDER BY id").await.expect("w1");
        let (r_w2, b_w2) = gw_o.export_attested_bars(&rc, "SELECT * FROM market.bars_ovf WHERE id > 60 ORDER BY id").await.expect("w2");
        let ext_tid = format!("ext:{}:cand-ext", r_w1.ledger_entry_sha256.as_deref().expect("r1 sha"));
        let mut bt_col_req = bt_request(fam_col, "cand-bt", r_w2.clone(), &b_w2);
        bt_col_req.config.trial_id = Some(ext_tid.clone());
        let rep_col = bt.run(&bt_col_req, &ledger, None).await.expect("bt with shared tid");
        judge_ovf.record_external_evaluation((WS, fam_col, "cand-ext"), &rep_col.returns, &ReceiptAttestation::from(r_w1), false, None).await.expect("ext eval");
        let col_out = judge_ovf.judge_candidate(CandidateEvaluationInput {
            workspace_id: WS, family_id: fam_col.into(), candidate_id: "cand-bt".into(),
            trial_id: Some(ext_tid), candidate_returns: rep_col.returns.clone(),
            family_returns: vec![rep_col.returns.clone(), rep_col.returns], incumbent_returns: vec![], crisis_mask: None,
            receipts: vec![ReceiptAttestation::from(r_w2)], allow_holdout_ceremony: false, recorded_at: None,
        }).await.expect("collision adjudicates");
        assert_eq!(col_out.stats.trials_in_family, 2);
        assert!((col_out.stats.n_eff - 2.0).abs() < 1e-9, "shared trial_id across disjoint windows must penalize N_eff=2, got {}", col_out.stats.n_eff);
        verify_proof_bundle(&col_out.proof_bundle, &gate_key.verifying_key(), &judge_key.verifying_key()).expect("bundle ok");
    })
    .await;
}

fn canonical_json(v: &Value) -> String {
    qdp_access::canonical_json_string(v).expect("canon")
}

async fn bt_and_judge(
    store: &CatalogStore,
    (gate_key, judge_key): (&SigningKey, &SigningKey),
    fam: &str,
    fqn: &str,
) -> (qdp_access::ReadReceiptV2, qdp_trial_judge::JudgeOutcome) {
    let (_lake, gw, rcpt, bars) = seed_bars(store, gate_key, fam, fqn, 1).await;
    let bt =
        BacktestEngine::with_clock(gate_key.verifying_key(), Arc::new(FixedClock(NOW_US + 10)));
    let rep = bt
        .run(
            &bt_request(fam, "cand-j", rcpt.clone(), &bars),
            &gw.ledger(),
            None,
        )
        .await
        .expect("bt");
    let mut judge = TrialJudge::new(
        gw.ledger(),
        gate_key.verifying_key(),
        judge_key.clone(),
        JudgeConfig::default(),
        LordPlusPlus::default(),
    );
    let out = judge
        .judge_candidate(CandidateEvaluationInput {
            workspace_id: WS,
            family_id: fam.into(),
            candidate_id: "cand-j".into(),
            trial_id: Some(rep.trial_id.clone()),
            candidate_returns: rep.returns.clone(),
            family_returns: vec![rep.returns.clone()],
            incumbent_returns: vec![],
            crisis_mask: None,
            receipts: vec![ReceiptAttestation::from(rcpt.clone())],
            allow_holdout_ceremony: false,
            recorded_at: Some(TimestampUs::from_micros(NOW_US + 20)),
        })
        .await
        .expect("adjudicate");
    (rcpt, out)
}

#[tokio::test]
async fn orthogonal_extreme_scale_invariance_and_canonical_file_byte_integrity() {
    // M3: 1x vs 1e308x (largest finite magnitude) yields identical rank / residual / redundant verdict.
    let a = [1.0, -0.5, 0.25, 1.5, -1.0, 0.75, -0.25, 0.5];
    let b = [0.3, 1.0, -1.2, 0.1, 0.9, -0.4, 0.6, -1.1];
    let cfg = OrthogonalGateConfig::default();
    for cand in [a.to_vec(), b.iter().map(|x| x * 1.25).collect()] {
        let (c308, b308): (Vec<f64>, Vec<f64>) = (
            cand.iter().map(|x| x * 1e308).collect(),
            b.iter().map(|x| x * 1e308).collect(),
        );
        let g1 = evaluate_orthogonal_gate(&cand, &[b.to_vec()], None, &cfg).expect("1x");
        let g308 = evaluate_orthogonal_gate(&c308, std::slice::from_ref(&b308), None, &cfg)
            .expect("1e308x");
        assert!(c308.iter().all(|x| x.is_finite()));
        assert_eq!(
            (g1.basis_rank, g1.redundant),
            (g308.basis_rank, g308.redundant),
            "{g1:?} vs {g308:?}"
        );
        assert!(
            (g1.residual_energy_ratio - g308.residual_energy_ratio).abs() <= 1e-9,
            "{g1:?} vs {g308:?}"
        );
        assert!((g1.max_crisis_corr - g308.max_crisis_corr).abs() <= 1e-9);
        // Cross-scale span > 1e400 (1e308 vs 1e-100) must not underflow either nonzero series to zero.
        let (c_tiny, b_tiny): (Vec<f64>, Vec<f64>) = (
            cand.iter().map(|x| x * 1e-100).collect(),
            b.iter().map(|x| x * 1e-100).collect(),
        );
        for (cc, bb) in [(&c_tiny, &b308), (&c308, &b_tiny)] {
            let gm = evaluate_orthogonal_gate(cc, std::slice::from_ref(bb), None, &cfg)
                .expect("cross-scale");
            assert_eq!((g1.basis_rank, g1.redundant), (gm.basis_rank, gm.redundant));
            assert!((g1.residual_energy_ratio - gm.residual_energy_ratio).abs() <= 1e-9);
            assert!((g1.max_crisis_corr - gm.max_crisis_corr).abs() <= 1e-9);
        }
    }

    on_every_backend("canon_bytes", async |store| {
        let (gate_key, judge_key) = (signing_key(41), signing_key(42));
        let fam = "fam-canon";
        // M5: receipt_digests must be exactly 64 lowercase hex at append and public-proof construction.
        let ledger = TrialLedger::new(store.clone());
        for bad in [
            "A".repeat(64),
            "0".repeat(63),
            "g".repeat(64),
            "strategy-notes".into(),
        ] {
            assert!(
                matches!(
                    ledger
                        .append(
                            (WS, fam, "read_receipt"),
                            json!({"x": 1}),
                            vec![bad.clone()],
                            None
                        )
                        .await,
                    Err(qdp_access::AccessError::InvalidArgument(_))
                ),
                "append accepted `{bad}`"
            );
        }
        assert!(ledger.list_entries(WS, fam).await.expect("list").is_empty());

        // M4: issuance time comes only from the gateway-owned clock (no request-supplied time exists).
        let (rcpt, out) =
            bt_and_judge(store, (&gate_key, &judge_key), fam, "market.bars_canon").await;
        assert_eq!(rcpt.claim.issued_at_us, NOW_US);
        let (_lake, gw, _, _) =
            seed_bars(store, &gate_key, "fam-clock", "market.bars_clock", 1).await;
        let req = AccessRequestContext::new("secret-principal-alice", WS, "fam-clock");
        let (r_late, _) = gw
            .with_clock(Arc::new(FixedClock(NOW_US + 777)))
            .export_attested_bars(
                &req,
                "SELECT * FROM market.bars_clock WHERE id > 0 ORDER BY id",
            )
            .await
            .expect("late export");
        assert_eq!(r_late.claim.issued_at_us, NOW_US + 777);

        let mut bad_entry = ledger.list_entries(WS, fam).await.expect("list")[0].clone();
        bad_entry.receipt_digests = vec!["F".repeat(64)];
        assert!(
            bad_entry.to_public_proof().is_err(),
            "public proof must reject non-hex digests"
        );

        // M2: only the canonical bytes (plus one optional trailing LF) verify; any re-encoding fails.
        let raw = proof_bundle_canonical_bytes(&out.proof_bundle).expect("canon");
        let text = String::from_utf8(raw.clone()).expect("utf8");
        let v: Value = serde_json::from_slice(&raw).expect("json");
        let upper = |path: &[&str]| {
            let mut m = v.clone();
            let mut cur = &mut m;
            for k in path {
                cur = match k.parse::<usize>() {
                    Ok(i) => &mut cur[i],
                    Err(_) => &mut cur[*k],
                };
            }
            *cur = Value::String(cur.as_str().expect("str").to_uppercase());
            serde_json::to_vec(&m).expect("ser")
        };
        let dir = TempDir::new().expect("tmp");
        let (gh, jh) = (
            hex::encode(gate_key.verifying_key().to_bytes()),
            hex::encode(judge_key.verifying_key().to_bytes()),
        );
        let verify = |name: &str, bytes: &[u8]| {
            let p = dir.path().join(name);
            std::fs::write(&p, bytes).expect("write");
            run_qdp_verify(&[
                "verify",
                p.to_str().expect("p"),
                "--gate-pubkey",
                &gh,
                "--judge-pubkey",
                &jh,
            ])
            .status
            .success()
        };
        assert!(
            verify("canon.json", &raw) && verify("canon_lf.json", format!("{text}\n").as_bytes())
        );
        let pretty = serde_json::to_vec_pretty(&v).expect("pretty");
        let bad_cases: [(&str, Vec<u8>); 7] = [
            ("pretty", pretty),
            ("lead_space", format!(" {text}").into_bytes()),
            ("inner_space", text.replacen("\":", "\": ", 1).into_bytes()),
            ("double_lf", format!("{text}\n\n").into_bytes()),
            ("crlf", format!("{text}\r\n").into_bytes()),
            ("judge_sig_upper", upper(&["judge_signature_hex"])),
            (
                "digest_upper",
                upper(&["ledger_chain", "0", "receipt_digests", "0"]),
            ),
        ];
        for (name, bytes) in bad_cases {
            assert!(
                !verify(name, &bytes),
                "qdp-verify accepted non-canonical `{name}`"
            );
        }
    })
    .await;
}

#[tokio::test]
async fn proof_projection_failure_leaves_zero_verdict_and_legacy_evaluation_upgrades() {
    on_every_backend("m3_3c_atomic_legacy", async |store| {
        let (gate_key, judge_key) = (signing_key(51), signing_key(52));
        let ledger = TrialLedger::new(store.clone());
        let ins_v1 = async |fam: &str, seq: i64, prev: Option<&str>, kind: &str, payload: Value, dg: Vec<String>| {
            let mut e = qdp_access::LedgerEntry {
                entry_sha256: String::new(),
                prev_sha256: prev.map(str::to_owned),
                workspace_id: WS,
                family_id: fam.into(),
                seq,
                kind: kind.into(),
                candidate_id: None,
                verdict: None,
                payload,
                receipt_digests: dg,
                recorded_at: "2023-12-01T00:00:00.000000Z".into(),
            };
            e.entry_sha256 = e.compute_legacy_entry_sha256().expect("v1 sha");
            let prev_sql = e.prev_sha256.as_deref().map_or("NULL".into(), |p| format!("'{p}'"));
            let dg_json = serde_json::to_string(&e.receipt_digests).expect("dg");
            store.execute_sql(&format!(
                "INSERT INTO access_trial_ledger (entry_sha256, prev_sha256, workspace_id, family_id, seq, kind, candidate_id, verdict, payload_json, receipt_digests_json, recorded_at) \
                 VALUES ('{}', {prev_sql}, '{WS}', '{fam}', {seq}, '{kind}', NULL, NULL, '{}', '{dg_json}', '{}')",
                e.entry_sha256, canonical_json(&e.payload), e.recorded_at
            )).await.expect("ins v1");
            e.entry_sha256
        };

        // HIGH 1: uppercase hex digest on legacy v1 read fails public projection BEFORE DB commit
        // leaving 0 verdict rows and LORD++ step strictly at 0 across retries.
        let fam_up = "fam-upper-atomic";
        ins_v1(fam_up, 1, None, "read_receipt", json!({"sql": "SELECT legacy_upper"}), vec!["B".repeat(64)]).await;
        let (_l0, gw0, rcpt0, bars0) = seed_bars(store, &gate_key, fam_up, "market.bars_upper", 1).await;
        let bt = BacktestEngine::with_clock(gate_key.verifying_key(), Arc::new(FixedClock(NOW_US + 10)));
        let rep0 = bt.run(&bt_request(fam_up, "cand-upper", rcpt0.clone(), &bars0), &gw0.ledger(), None).await.expect("bt");
        let mut judge0 = TrialJudge::new(gw0.ledger(), gate_key.verifying_key(), judge_key.clone(), JudgeConfig::default(), LordPlusPlus::default());
        for attempt in 0..2 {
            let err = judge0.judge_candidate(CandidateEvaluationInput {
                workspace_id: WS, family_id: fam_up.into(), candidate_id: "cand-upper".into(),
                trial_id: Some(rep0.trial_id.clone()), candidate_returns: rep0.returns.clone(),
                family_returns: vec![rep0.returns.clone()], incumbent_returns: vec![], crisis_mask: None,
                receipts: vec![ReceiptAttestation::from(rcpt0.clone())], allow_holdout_ceremony: false, recorded_at: None,
            }).await.expect_err("uppercase legacy digest must fail projection");
            assert!(err.to_string().contains("receipt_digests must be 64 lowercase hex"), "attempt {attempt}: {err}");
            let verdicts = ledger.list_entries(WS, fam_up).await.expect("fam").into_iter().filter(|e| e.kind == "verdict").count();
            assert_eq!(verdicts, 0, "verdict must not be committed on projection failure");
            assert_eq!(judge0.load_lord_state(WS).await.expect("lord").step(), 0, "LORD++ step must stay 0");
            assert!(ledger.list_entries(WS, qdp_trial_judge::LORD_CONTROLLER_FAMILY_ID).await.expect("ctrl").is_empty());
        }

        // HIGH 2: families with valid legacy v1 read + legacy v1 evaluation upgrade cleanly (both linked and unlinked).
        let (gh, jh) = (hex::encode(gate_key.verifying_key().to_bytes()), hex::encode(judge_key.verifying_key().to_bytes()));
        let dir = TempDir::new().expect("tmp");
        for (fam, tbl, linked, exp_m) in [
            ("fam-v1-eval-linked", "market.bars_v1_link", true, 2usize),
            ("fam-v1-eval-unlinked", "market.bars_v1_unlk", false, 3usize),
        ] {
            let r1 = ins_v1(fam, 1, None, "read_receipt", json!({"principal": "legacy-desk-secret"}), vec!["b".repeat(64)]).await;
            let eval_dg = if linked { vec![r1.clone()] } else { vec!["a".repeat(64)] };
            ins_v1(fam, 2, Some(&r1), "evaluation", json!({"legacy": true, "score": 1.25}), eval_dg).await;
            let (rcpt, out) = bt_and_judge(store, (&gate_key, &judge_key), fam, tbl).await;
            assert_eq!(rcpt.seq, 3);
            assert_eq!(out.stats.trials_in_family, exp_m, "{fam} M mismatch");
            let raw = proof_bundle_canonical_bytes(&out.proof_bundle).expect("canon");
            let text = String::from_utf8(raw.clone()).expect("utf8");
            for secret in ["legacy-desk-secret", "\"legacy\"", "\"score\"", "1.25"] {
                assert!(!text.contains(secret), "{fam} leaked `{secret}`");
            }
            assert_eq!(
                out.proof_bundle.ledger_chain.iter().filter(|e| e.hash_scheme == LedgerHashScheme::V1LegacyAttested).count(),
                2
            );
            let bp = dir.path().join(format!("{fam}.json"));
            std::fs::write(&bp, &raw).expect("write");
            let ok = run_qdp_verify(&["verify", bp.to_str().expect("p"), "--gate-pubkey", &gh, "--judge-pubkey", &jh]);
            assert_eq!(ok.status.code(), Some(0), "stderr: {}", String::from_utf8_lossy(&ok.stderr));
        }
    })
    .await;
}

#[test]
fn orthogonal_gate_preserves_small_exact_residual_sharpe_while_rejecting_scaled_clones() {
    let cfg = OrthogonalGateConfig::default();
    let inc = vec![-0.5, 0.5, -0.5, 0.5];
    let cand: Vec<f64> = inc
        .iter()
        .zip([1e-7, 1e-7, 2e-7, 2e-7])
        .map(|(x, d)| x + d)
        .collect();
    let res = evaluate_orthogonal_gate(&cand, std::slice::from_ref(&inc), None, &cfg).expect("ok");
    let expected_sr = 1.5 * 3.0_f64.sqrt() * 252.0_f64.sqrt();
    assert!(res.exact_orthogonality_verified);
    assert!(
        !res.redundant,
        "small exact orthogonal alpha must not be flagged redundant: {res:?}"
    );
    assert!(
        (res.orthogonal_sharpe_delta - expected_sr).abs() < 1e-5,
        "expected ~{expected_sr:.6}, got {:.6}",
        res.orthogonal_sharpe_delta
    );
    // Original, 1e-10, and 1e308 scaled clones must still be rejected as redundant with 0 residual Sharpe.
    let b = vec![0.3, 1.0, -1.2, 0.1, 0.9, -0.4, 0.6, -1.1];
    let clone_cases: [(Vec<f64>, Vec<f64>); 5] = [
        (inc.iter().map(|x| x * 2.0).collect(), inc.clone()),
        (inc.iter().map(|x| x * 1e-10).collect(), inc.clone()),
        (
            inc.iter().map(|x| x * 1e308).collect(),
            inc.iter().map(|x| x * 1e308).collect(),
        ),
        (b.iter().map(|x| x * 1.25 * 1e-10).collect(), b.clone()),
        (
            b.iter().map(|x| x * 1.25 * 1e308).collect(),
            b.iter().map(|x| x * 1e308).collect(),
        ),
    ];
    for (i, (c_vec, i_vec)) in clone_cases.into_iter().enumerate() {
        let g = evaluate_orthogonal_gate(&c_vec, &[i_vec], None, &cfg).expect("clone");
        assert!(
            g.redundant && g.orthogonal_sharpe_delta == 0.0,
            "clone case {i}: {g:?}"
        );
    }
    // Sparse single-day 1e-7 orthogonal alpha across long windows (T=1024/4096/8192) must keep exact sqrt(252/T) Sharpe.
    for len in [1024usize, 4096, 8192] {
        let mut sparse_inc = vec![0.0_f64; len];
        for (i, v) in sparse_inc.iter_mut().enumerate().skip(1) {
            *v = if i % 2 == 1 { 0.75 } else { -0.75 };
        }
        let mut sparse_cand = sparse_inc.clone();
        sparse_cand[0] += 1e-7;
        let mask = vec![true; len];
        let g = evaluate_orthogonal_gate(&sparse_cand, &[sparse_inc], Some(&mask), &cfg)
            .expect("sparse");
        let exp_sr = (252.0 / (len as f64)).sqrt();
        assert!(
            g.exact_orthogonality_verified && g.basis_rank == 1 && !g.redundant,
            "len={len}: {g:?}"
        );
        assert!(
            (g.orthogonal_sharpe_delta - exp_sr).abs() < 1e-7,
            "len={len}: expected {exp_sr:.9}, got {:.9}",
            g.orthogonal_sharpe_delta
        );
    }
    // Long-window (T=4096) clones across original, 1e-10, and 1e308 scales (including non-grid-aligned values) stay redundant.
    let long_inc: Vec<f64> = (0..4096)
        .map(|i| ((i as f64) * 0.137).sin() * 0.8 + b[i % b.len()] * 0.1)
        .collect();
    let long_mask = vec![true; long_inc.len()];
    for (c_scale, i_scale) in [(1.0, 1.0), (1e-10, 1.0), (1e308, 1e308)] {
        let lc: Vec<f64> = long_inc
            .iter()
            .map(|x| x * std::f64::consts::SQRT_2 * c_scale)
            .collect();
        let li: Vec<f64> = long_inc.iter().map(|x| x * i_scale).collect();
        let g = evaluate_orthogonal_gate(&lc, &[li], Some(&long_mask), &cfg).expect("long clone");
        assert!(
            g.redundant && g.orthogonal_sharpe_delta == 0.0,
            "long clone ({c_scale:e}, {i_scale:e}): {g:?}"
        );
    }
}

#[test]
fn near_collinear_multi_basis_clones_and_rescaled_units_are_rejected_while_preserving_sparse_signal()
 {
    let cfg = OrthogonalGateConfig::default();
    let (pi, e) = (std::f64::consts::PI, std::f64::consts::E);
    let x = [0.7, -0.9, 0.37, 0.61, -0.48, 0.53, -0.29, 0.81];
    let y = [0.6, 0.7, -0.2, 1.0, -0.75, 0.24, 0.85, -0.39];
    let build = |len: usize| {
        let (mut b1, mut b2_ord, mut b2_nc) = (vec![0.0; len], vec![0.0; len], vec![0.0; len]);
        for t in 1..len {
            let (xt, yt) = (x[t % 8], y[t % 8]);
            b1[t] = 0.01 * xt;
            b2_ord[t] = 0.01 * yt;
            b2_nc[t] = 0.01 * ((pi / e - 0.001) * xt + 0.0001 * yt);
        }
        (b1, b2_ord, b2_nc)
    };
    let len = 4096usize;
    let mask = vec![true; len];
    let (b1, b2_ord, b2_nc) = build(len);
    let lin = |a: &[f64], b: &[f64], ca: f64, cb: f64| -> Vec<f64> {
        a.iter().zip(b).map(|(&u, &v)| ca * u + cb * v).collect()
    };

    // 1. Ordinary 2-basis clone: pi*b1 - e*b2_ord.
    let ord_clone = lin(&b1, &b2_ord, pi, -e);
    let g_ord =
        evaluate_orthogonal_gate(&ord_clone, &[b1.clone(), b2_ord.clone()], Some(&mask), &cfg)
            .expect("ord clone");
    assert!(
        g_ord.exact_orthogonality_verified
            && g_ord.basis_rank == 2
            && g_ord.redundant
            && g_ord.orthogonal_sharpe_delta == 0.0,
        "ord clone: {g_ord:?}"
    );

    // 2 & 3. Near-collinear 2-basis clone: both original sign and negated must be redundant with 0 Sharpe.
    let nc_clone = lin(&b1, &b2_nc, pi, -e);
    for (label, c, i1, i2) in [
        ("nc_pos", nc_clone.clone(), b1.clone(), b2_nc.clone()),
        (
            "nc_neg",
            nc_clone.iter().map(|v| -v).collect(),
            b1.iter().map(|v| -v).collect(),
            b2_nc.iter().map(|v| -v).collect(),
        ),
    ] {
        let g = evaluate_orthogonal_gate(&c, &[i1, i2], Some(&mask), &cfg).expect(label);
        assert!(
            g.exact_orthogonality_verified
                && g.basis_rank == 2
                && g.redundant
                && g.orthogonal_sharpe_delta == 0.0,
            "{label}: {g:?}"
        );
    }

    // 4. Near-collinear 2-basis with 2nd column unit-rescaled by 1e-100 (both signs & reversed column order).
    let b2_tiny: Vec<f64> = b2_nc.iter().map(|v| v * 1e-100).collect();
    let nc_tiny_clone = lin(&b1, &b2_tiny, pi, -(e * 1e100));
    for (label, sign, rev) in [
        ("nc_1e-100_pos", 1.0, false),
        ("nc_1e-100_neg", -1.0, false),
        ("nc_1e-100_rev", -1.0, true),
    ] {
        let c: Vec<f64> = nc_tiny_clone.iter().map(|v| sign * v).collect();
        let i1: Vec<f64> = b1.iter().map(|v| sign * v).collect();
        let i2: Vec<f64> = b2_tiny.iter().map(|v| sign * v).collect();
        let incs = if rev { vec![i2, i1] } else { vec![i1, i2] };
        let g = evaluate_orthogonal_gate(&c, &incs, Some(&mask), &cfg).expect(label);
        assert!(
            g.exact_orthogonality_verified
                && g.basis_rank == 2
                && g.redundant
                && g.orthogonal_sharpe_delta == 0.0,
            "{label}: {g:?}"
        );
    }

    // 5. Real day-0 1e-7 orthogonal increment atop ordinary & near-collinear 2-basis across T=1024/4096/8192.
    for n in [1024usize, 4096, 8192] {
        let (sb1, sb2_ord, sb2_nc) = build(n);
        let smask = vec![true; n];
        let exp_sr = (252.0 / (n as f64)).sqrt();
        for (label, b2) in [("ord_sparse", &sb2_ord), ("nc_sparse", &sb2_nc)] {
            let mut sc = lin(&sb1, b2, pi, -e);
            sc[0] += 1e-7;
            let g = evaluate_orthogonal_gate(&sc, &[sb1.clone(), b2.clone()], Some(&smask), &cfg)
                .expect(label);
            assert!(
                g.exact_orthogonality_verified && g.basis_rank == 2 && !g.redundant,
                "{label} n={n}: {g:?}"
            );
            assert!(
                (g.orthogonal_sharpe_delta - exp_sr).abs() < 1e-6,
                "{label} n={n}: expected {exp_sr:.9}, got {:.9}",
                g.orthogonal_sharpe_delta
            );
        }
    }

    // 6. Float-duplicate basis column (b2 = pi*b1) must be dropped to rank=1 without corrupting real signals.
    let dup_b2: Vec<f64> = b1.iter().map(|v| pi * v).collect();
    let dup_clone: Vec<f64> = b1.iter().map(|v| e * v).collect();
    let g_dup =
        evaluate_orthogonal_gate(&dup_clone, &[b1.clone(), dup_b2.clone()], Some(&mask), &cfg)
            .expect("dup basis clone");
    assert!(
        g_dup.exact_orthogonality_verified
            && g_dup.basis_rank == 1
            && g_dup.redundant
            && g_dup.orthogonal_sharpe_delta == 0.0,
        "dup basis clone: {g_dup:?}"
    );
    let mut dup_real = dup_clone;
    dup_real[0] += 1e-7;
    let g_real = evaluate_orthogonal_gate(&dup_real, &[b1.clone(), dup_b2], Some(&mask), &cfg)
        .expect("dup basis real");
    let exp_4096 = (252.0 / (len as f64)).sqrt();
    assert!(
        g_real.exact_orthogonality_verified
            && g_real.basis_rank == 1
            && !g_real.redundant
            && (g_real.orthogonal_sharpe_delta - exp_4096).abs() < 1e-6,
        "dup basis real: {g_real:?}"
    );

    // 7 (MEDIUM 1). Sparse 1e-15 day-0 alpha atop [0, 0, ±0.75...] must keep exact Sharpe, while
    // resolvable ±1e-4 uniform constant offsets still fail with zero-variance error.
    let mut m1_inc = vec![0.0_f64; len];
    for (i, v) in m1_inc.iter_mut().enumerate().skip(2) {
        *v = if i % 2 == 0 { 0.75 } else { -0.75 };
    }
    let mut m1_cand = m1_inc.clone();
    m1_cand[0] += 1e-15;
    let g_m1 = evaluate_orthogonal_gate(&m1_cand, std::slice::from_ref(&m1_inc), Some(&mask), &cfg)
        .expect("MEDIUM 1 sparse 1e-15");
    assert!(
        g_m1.exact_orthogonality_verified
            && g_m1.basis_rank == 1
            && !g_m1.redundant
            && (g_m1.orthogonal_sharpe_delta - exp_4096).abs() < 1e-9,
        "MEDIUM 1: {g_m1:?}"
    );
    for shift in [1e-4, -1e-4] {
        let shifted: Vec<f64> = m1_inc.iter().map(|v| v + shift).collect();
        assert!(
            matches!(
                evaluate_orthogonal_gate(
                    &shifted,
                    std::slice::from_ref(&m1_inc),
                    Some(&mask),
                    &cfg
                ),
                Err(JudgeError::InvalidInput(_))
            ),
            "constant offset {shift:e} must fail zero-variance check"
        );
    }

    // 8 (MEDIUM 2). Tiny 1e-180 orthogonal component (norm^2 = 1e-360 < f64::MIN_POSITIVE) must
    // yield identical rank=2, Sharpe=0, redundant=true under both [b1, b2] and [b2, b1] orders.
    let mut b2_180 = b1.clone();
    b2_180[0] = 1e-180;
    let lin_180 = lin(&b1, &b2_180, pi, -e);
    for (label, cand_v, incs_v) in [
        ("m2_b1_b2_clone", &b2_180, vec![b1.clone(), b2_180.clone()]),
        ("m2_b2_b1_clone", &b2_180, vec![b2_180.clone(), b1.clone()]),
        ("m2_b1_b2_lin", &lin_180, vec![b1.clone(), b2_180.clone()]),
        ("m2_b2_b1_lin", &lin_180, vec![b2_180.clone(), b1]),
    ] {
        let g = evaluate_orthogonal_gate(cand_v, &incs_v, Some(&mask), &cfg).expect(label);
        assert!(
            g.exact_orthogonality_verified
                && g.basis_rank == 2
                && g.redundant
                && g.orthogonal_sharpe_delta == 0.0,
            "{label}: {g:?}"
        );
    }

    // 9 (MEDIUM 3). Single-column 323+ decade span ([0, ±7.5e307...] + day-0 1e-16) must preserve
    // the exact day-0 increment without f64 prescaling underflow.
    let mut m3_inc = vec![0.0_f64; len];
    for (i, v) in m3_inc.iter_mut().enumerate().skip(1) {
        *v = if i % 2 == 1 { 7.5e307 } else { -7.5e307 };
    }
    let mut m3_cand = m3_inc.clone();
    m3_cand[0] += 1e-16;
    let g_m3 = evaluate_orthogonal_gate(&m3_cand, &[m3_inc], Some(&mask), &cfg)
        .expect("MEDIUM 3 7.5e307 + 1e-16");
    assert!(
        g_m3.exact_orthogonality_verified
            && g_m3.basis_rank == 1
            && !g_m3.redundant
            && g_m3.residual_energy_ratio.is_finite()
            && (g_m3.orthogonal_sharpe_delta - exp_4096).abs() < 1e-9,
        "MEDIUM 3: {g_m3:?}"
    );

    // 10 (M3-3e). Non-dyadic rational coefficient (beta = 1/3, basis entry ±5.0 -> ±5/3) clone and
    // day-0 sparse increment remain exact under multiply-then-round error-bound order.
    let mut nd_inc = vec![0.0_f64; len];
    for (i, v) in nd_inc.iter_mut().enumerate().skip(1) {
        *v = if i % 2 == 1 { 5.0 } else { -5.0 };
    }
    let nd_clone: Vec<f64> = nd_inc.iter().map(|v| v / 3.0).collect();
    let g_nd_clone =
        evaluate_orthogonal_gate(&nd_clone, std::slice::from_ref(&nd_inc), Some(&mask), &cfg)
            .expect("M3-3e 1/3 * 5 clone");
    assert!(
        g_nd_clone.exact_orthogonality_verified
            && g_nd_clone.basis_rank == 1
            && g_nd_clone.redundant
            && g_nd_clone.orthogonal_sharpe_delta == 0.0,
        "M3-3e clone: {g_nd_clone:?}"
    );
    let mut nd_real = nd_clone;
    nd_real[0] += 1e-15;
    let g_nd_real = evaluate_orthogonal_gate(&nd_real, &[nd_inc], Some(&mask), &cfg)
        .expect("M3-3e 1/3 * 5 + 1e-15");
    assert!(
        g_nd_real.exact_orthogonality_verified
            && g_nd_real.basis_rank == 1
            && !g_nd_real.redundant
            && (g_nd_real.orthogonal_sharpe_delta - exp_4096).abs() < 1e-9,
        "M3-3e real: {g_nd_real:?}"
    );
}
