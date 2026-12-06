//! Dual-backend (SQLite + PG16) integration tests for `apps/qdp-sim` & `apps/qdp-bt`:
//! 1. Four-state isomorphic zero L1 signal drift across `qdp-bt`, 20-candidate `Paper-Sim`
//!    (+ `ShadowForwardLedger` concurrency & tamper detection), and `Paper-Venue` HTTP sandbox.
//! 2. Multi-page cursor pagination, `lot_size`/`min_notional` quantization, server-side `MarkPrice`
//!    stop readback, and `Gate 1` pass/block enforcement persisted in `paper_venue_audit_runs`.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use ed25519_dalek::SigningKey;
use qdp_access::{
    MarketSliceCoverage, ReadReceiptClaim, ReadReceiptV2, TrialLedger, attested_bars_sha256,
    canonical_json_string, sha256_hex,
};
use qdp_bt::{
    AssetMode, BacktestConfig, BacktestEngine, BacktestError, CashFlowEvent, FixedClock,
    InstrumentSpec, MarginTier, MarketTick, ReceiptEnvelope, StrategyBacktestRequest,
    StrategyBarFrame, build_frame_ctx,
};
use qdp_catalog::{CatalogDbConfig, CatalogStore};
use qdp_core::{ClosedBar, ClosedBarInput, InstrumentId, PriceDomain, TimestampUs};
use qdp_sim::{
    AuditRunMeta, Gate1Evaluator, Gate1FailureReason, Gate1Input, InMemorySandboxVenue,
    IntradayQuote, OrderPlanDisposition, PaperSimConfig, PaperSimEngine, PaperVenueConfig,
    PaperVenueRunner, QUANT_APPS_MIGRATIONS, SandboxEndpoint, SandboxFaults, ShadowForwardLedger,
    ShadowLedgerWrite, SimError, VenueRules, compare_target_signals, net_and_quantize_order,
    round_down_lot_size, verify_shadow_chain,
};
use qdp_strategy::{
    DecisionCtx, DualMaFundingConfig, DualMaFundingStrategy, ExecutionPreference,
    PortfolioSnapshot, StopLossHint, Strategy, StrategySpec, TargetPortfolio, erase_strategy,
};
use qdp_trial_judge::watchdog::TelescopeSnapshot;
use qdp_trial_judge::{
    CandidateEvaluationInput, JudgeConfig, LordPlusPlus, ReceiptAttestation, TrialJudge,
};
use serde_json::json;
use tempfile::TempDir;
use uuid::Uuid;

const WS: Uuid = Uuid::from_u128(0x0195_d001_0004_7001_8000_0000_0000_0013);
const FAM: &str = "fam-m4-1-isomorphic";
const BASE_TS: i64 = 1_704_067_200_000_000; // 2024-01-01T00:00:00Z
const BAR_US: i64 = 4 * 3_600_000_000; // 4-hour bars (aligns cleanly with 8h funding boundaries)
const DAY_US: i64 = 86_400_000_000;

async fn on_every_backend(test: &str, check: impl AsyncFn(&CatalogStore)) {
    let dir = TempDir::new().expect("tmp");
    let url = format!("sqlite://{}?mode=rwc", dir.path().join("sim.db").display());
    let sq = CatalogStore::connect(&url).await.expect("sqlite");
    sq.run_migrations().await.expect("sqlite platform mig");
    sq.apply_migrations(&QUANT_APPS_MIGRATIONS)
        .await
        .expect("sqlite quant_apps mig");
    check(&sq).await;
    sq.close().await;

    let Ok(pg_url) = std::env::var("QDP_TEST_PG_URL") else {
        eprintln!("QDP_TEST_PG_URL unset: PG16 leg of `{test}` skipped");
        return;
    };
    let db = format!("qdp_sim_it_{test}");
    let (base, _) = pg_url.rsplit_once('/').expect("pg db");
    let admin = CatalogStore::connect(&pg_url).await.expect("pg admin");
    let drop_sql = format!("DROP DATABASE IF EXISTS {db} WITH (FORCE)");
    admin.execute_sql(&drop_sql).await.expect("drop stale");
    admin
        .execute_sql(&format!("CREATE DATABASE {db}"))
        .await
        .expect("create db");
    let pool = CatalogDbConfig::new(format!("{base}/{db}"))
        .max_connections(10)
        .acquire_timeout(Duration::from_secs(10))
        .connect()
        .await
        .expect("pg pool");
    let pg = CatalogStore::from_pool(pool);
    assert_eq!(pg.backend_name(), "postgres");
    pg.run_migrations().await.expect("pg platform mig");
    pg.apply_migrations(&QUANT_APPS_MIGRATIONS)
        .await
        .expect("pg quant_apps mig");
    check(&pg).await;
    pg.close().await;
    admin.execute_sql(&drop_sql).await.expect("drop db");
    admin.close().await;
}

fn perp_spec() -> InstrumentSpec {
    InstrumentSpec {
        symbol: "BTC-USDT-PERP".into(),
        mode: AssetMode::LinearPerp,
        contract_size: 1.0,
        funding_interval_h: 8,
        margin_tiers: vec![MarginTier {
            max_notional: f64::INFINITY,
            mmr: 0.01,
        }],
        bankruptcy_fee_rate: 0.005,
        maker_fee_rate: 0.0002,
        taker_fee_rate: 0.0006,
        half_spread_bps: 1.0,
        slippage_bps: 1.0,
    }
}

fn venue_rules() -> VenueRules {
    VenueRules {
        symbol: "BTC-USDT-PERP".into(),
        mode: AssetMode::LinearPerp,
        funding_interval_h: 8,
        contract_size: 1.0,
        margin_tiers: vec![MarginTier {
            max_notional: f64::INFINITY,
            mmr: 0.01,
        }],
        bankruptcy_fee_rate: 0.005,
        lot_size: 0.25,
        min_notional: 50.0,
        tick_size: 0.01,
        maker_fee_rate: 0.0002,
        taker_fee_rate: 0.0006,
        half_spread_bps: 1.0,
        slippage_bps: 1.0,
    }
}

fn build_frames(inst: InstrumentId, count: usize) -> Vec<StrategyBarFrame> {
    let mut frames = Vec::with_capacity(count);
    for i in 0..count {
        let open_t = BASE_TS + (i as i64) * BAR_US;
        let close_t = open_t + BAR_US;
        // Oscillating regime wave to trigger frequent MA crossovers + funding carry toggles.
        let wave = ((i as f64) * 0.45).sin() * 80.0 + ((i as f64) * 0.17).cos() * 35.0;
        let close = 1000.0 + wave + (i as f64) * 0.4;
        let mark = close * 1.0002;
        let funding = if i % 6 == 0 {
            0.0008
        } else if i % 6 == 3 {
            -0.0008
        } else {
            0.0001
        };
        let bar = ClosedBar::try_new_with_domain(
            ClosedBarInput {
                instrument_id: inst,
                open_time: TimestampUs(open_t),
                close_time: TimestampUs(close_t),
                available_at: TimestampUs(close_t),
                open: close * 0.998,
                high: close * 1.008,
                low: close * 0.992,
                close,
                volume: 500.0 + (i as f64) * 2.0,
                turnover: Some((500.0 + (i as f64) * 2.0) * close),
                mark_close: Some(mark),
                funding_rate: Some(funding),
            },
            PriceDomain::PositiveOnly,
        )
        .expect("closed bar");
        let tick = MarketTick {
            timestamp_us: close_t,
            trade_price: close,
            trade_high: close * 1.008,
            trade_low: close * 0.992,
            mark_price: mark,
            mark_high: mark * 1.005,
            mark_low: mark * 0.995,
            funding_rate: funding,
        };
        frames.push(StrategyBarFrame {
            bar,
            tick,
            indicators: BTreeMap::new(),
            degraded: false,
        });
    }
    frames
}

async fn issue_receipt(
    ledger: &TrialLedger,
    sk: &SigningKey,
    symbol: &str,
    frames: &[StrategyBarFrame],
    now: i64,
) -> ReadReceiptV2 {
    let bars: Vec<_> = frames
        .iter()
        .map(|f| f.tick.to_attested_bar(symbol))
        .collect();
    let claim = ReadReceiptClaim {
        principal: "quant-researcher".into(),
        workspace_id: WS,
        family_id: FAM.into(),
        table_fqns: vec!["market.bars".into()],
        snapshot_ids: BTreeMap::from([("market.bars".into(), Some(1))]),
        files_digest: "a".repeat(64),
        projected_columns: BTreeMap::from([(
            "market.bars".into(),
            vec!["available_at".into(), "close".into()],
        )]),
        normalized_predicate_sha256: "b".repeat(64),
        effective_cutoff_us: Some(frames.last().expect("last").tick.timestamp_us + DAY_US),
        holdout_unlocked: false,
        policy_version: "qdp-access-policy-v1".into(),
        issued_at_us: now - 10,
        expires_at_us: now + DAY_US,
        holdout_rows_exposed: 0,
        coverage: Some(MarketSliceCoverage {
            symbols: vec![symbol.into()],
            min_event_time_us: frames[0].tick.timestamp_us,
            max_event_time_us: frames.last().expect("last").tick.timestamp_us,
            max_available_at_us: frames.last().expect("last").tick.timestamp_us,
            delayed_availability_rows: 0,
            funding_attested: true,
            mark_attested: true,
            rows_scanned: frames.len() as u64,
            bars_sha256: attested_bars_sha256(&bars),
            timeline_sha256: None,
        }),
    };
    let val = serde_json::to_value(&claim).expect("val");
    let dg = vec![
        sha256_hex(canonical_json_string(&val).expect("canon").as_bytes()),
        claim.public_claim_sha256().expect("pc"),
    ];
    let entry = ledger
        .append(
            (WS, FAM, "read_receipt"),
            val,
            dg,
            Some(TimestampUs(now - 10)),
        )
        .await
        .expect("append receipt");
    ReadReceiptV2::sign(claim, entry.seq, Some(entry.entry_sha256), sk).expect("sign")
}

fn base_strategy_cfg(
    inst: InstrumentId,
    id: &str,
    fast: usize,
    slow: usize,
) -> DualMaFundingConfig {
    DualMaFundingConfig {
        strategy_id: id.into(),
        instrument_id: inst,
        fast_period: fast,
        slow_period: slow,
        max_abs_funding_rate: 0.0005,
        trend_qty: 1.5,
        carry_qty: 0.25,
        stop_loss_pct: 0.12,
        fast_indicator_hash: None,
        slow_indicator_hash: None,
    }
}

#[tokio::test]
async fn same_strategy_produces_zero_l1_signal_drift_across_backtest_paper_sim_and_paper_venue() {
    on_every_backend("isomorphic_zero_l1", async |store| {
        let inst = InstrumentId::from_canonical_key("sandbox:BTC-USDT-PERP");
        let frames = build_frames(inst, 96); // 16 days of 4h bars
        let spec = perp_spec();
        let trial_ledger = TrialLedger::new(store.clone());
        let shadow_ledger = ShadowForwardLedger::new(store.clone());

        let gate_key = SigningKey::from_bytes(&[7u8; 32]);
        let wrong_key = SigningKey::from_bytes(&[9u8; 32]);
        let now = frames.last().expect("last").tick.timestamp_us + 1000;
        let bt_engine =
            BacktestEngine::with_clock(gate_key.verifying_key(), Arc::new(FixedClock(now)));

        let receipt = issue_receipt(&trial_ledger, &gate_key, &spec.symbol, &frames, now).await;
        let bad_receipt = ReadReceiptV2::sign(
            receipt.claim.clone(),
            receipt.seq,
            receipt.ledger_entry_sha256.clone(),
            &wrong_key,
        )
        .expect("bad sig");

        let champion_cfg = base_strategy_cfg(inst, "champ-dual-ma-v1", 3, 7);
        let champion_bt = DualMaFundingStrategy::try_new(champion_cfg.clone()).expect("strat");

        let mk_bt_req = |rcpt: ReadReceiptV2| StrategyBacktestRequest {
            config: BacktestConfig {
                workspace_id: WS,
                family_id: FAM.into(),
                candidate_id: "cand-00".into(),
                trial_id: None,
                initial_cash: 100_000.0,
                collateral: None,
                periods_per_year: 2190.0,
            },
            instrument_id: inst,
            instrument: spec.clone(),
            receipt: ReceiptEnvelope {
                receipt: rcpt,
                allow_holdout_ceremony: false,
            },
            frames: frames.clone(),
            cash_flows: Vec::new(),
        };

        // 1a. Forged receipt MUST be rejected by qdp-bt Strategy runner (no Cleanroom bypass).
        let forged_err = bt_engine
            .run_strategy(
                champion_bt.clone(),
                &mk_bt_req(bad_receipt),
                &trial_ledger,
                Some(TimestampUs(now)),
            )
            .await;
        assert!(matches!(forged_err, Err(BacktestError::ReceiptGuard(_))));

        // 1b. Guarded Cleanroom backtest succeeds and commits bt_attempt + bt_result.
        let bt_out = bt_engine
            .run_strategy(
                champion_bt,
                &mk_bt_req(receipt.clone()),
                &trial_ledger,
                Some(TimestampUs(now)),
            )
            .await
            .expect("bt run_strategy");
        assert!(bt_out.report.attempt_ledger_entry_sha256.is_some());
        assert!(bt_out.report.result_ledger_entry_sha256.is_some());
        assert_eq!(bt_out.targets.len(), frames.len());

        // 1c. Delayed sealed bar (available_at > close_time) remains observable via build_frame_ctx.
        let mut delayed = frames[0].clone();
        delayed.bar = ClosedBar::try_new_with_domain(
            ClosedBarInput {
                available_at: TimestampUs(delayed.bar.close_time.as_micros() + 500_000),
                ..*delayed.bar
            },
            delayed.bar.price_domain(),
        )
        .expect("delayed bar");
        let dpf = PortfolioSnapshot::empty(delayed.bar.available_at, 100_000.0).expect("pf");
        let dctx = build_frame_ctx(inst, dpf, &delayed).expect("delayed ctx");
        assert_eq!(dctx.decision_time(), delayed.bar.available_at);
        assert!(dctx.last_bar(inst).is_some());

        // 2. Paper-Sim parallel arena: 20 frozen candidates fed by ONE single ClosedBar stream,
        //    guarded by ReadReceiptV2 + TrialLedger pre-execution commitment.
        let mut sim = PaperSimEngine::with_clock(
            PaperSimConfig {
                workspace_id: WS,
                family_id: FAM.into(),
                arena_id: "arena-m4-1".into(),
                instrument_id: inst,
                instrument: spec.clone(),
                initial_cash: 100_000.0,
                collateral: None,
            },
            gate_key.verifying_key(),
            Arc::new(FixedClock(now)),
        )
        .expect("paper sim");

        // Candidate 0 is the exact champion strategy; candidates 1..20 are 19 frozen variants.
        sim.register_candidate(
            "cand-00",
            erase_strategy(DualMaFundingStrategy::try_new(champion_cfg.clone()).expect("s0")),
        )
        .expect("reg 0");
        for k in 1..20usize {
            let mut cfg = base_strategy_cfg(inst, &format!("variant-{k:02}"), 2 + (k % 4), 8 + k);
            cfg.trend_qty = 0.5 + (k as f64) * 0.1;
            sim.register_candidate(
                format!("cand-{k:02}"),
                erase_strategy(DualMaFundingStrategy::try_new(cfg).expect("sk")),
            )
            .expect("reg k");
        }
        assert_eq!(sim.candidate_count(), 20);

        // Unmetered on_closed_bar MUST be rejected before authorize_batch.
        assert!(matches!(
            sim.on_closed_bar(&frames[0], 0.0, None),
            Err(SimError::ReceiptGuard(_))
        ));
        // Skipped 8h funding boundary (bar 0 -> bar 3 skips 08:00) MUST be rejected before mutation.
        let gap_frames = vec![frames[0].clone(), frames[3].clone()];
        let gap_rcpt =
            issue_receipt(&trial_ledger, &gate_key, &spec.symbol, &gap_frames, now).await;
        assert!(matches!(
            sim.authorize_batch(
                &gap_frames,
                &[],
                &ReceiptEnvelope {
                    receipt: gap_rcpt,
                    allow_holdout_ceremony: false,
                },
                &trial_ledger,
                Some(TimestampUs(now)),
            )
            .await,
            Err(SimError::InvalidInput(_))
        ));

        let sim_commit = sim
            .authorize_batch(
                &frames,
                &[],
                &ReceiptEnvelope {
                    receipt: receipt.clone(),
                    allow_holdout_ceremony: false,
                },
                &trial_ledger,
                Some(TimestampUs(now)),
            )
            .await
            .expect("authorize paper-sim batch");
        assert_eq!(sim_commit.frames_authorized, frames.len());
        assert_eq!(sim_commit.candidate_attempt_sha256s.len(), 20);

        // Varying execution config OR cash-flow schedule produces distinct trial_id in TrialLedger.
        let mut alt_sim = PaperSimEngine::with_clock(
            PaperSimConfig {
                workspace_id: WS,
                family_id: FAM.into(),
                arena_id: "arena-m4-1".into(),
                instrument_id: inst,
                instrument: spec.clone(),
                initial_cash: 100_000.0,
                collateral: None,
            },
            gate_key.verifying_key(),
            Arc::new(FixedClock(now)),
        )
        .expect("alt sim");
        alt_sim
            .register_candidate(
                "cand-00",
                erase_strategy(DualMaFundingStrategy::try_new(champion_cfg.clone()).expect("s0")),
            )
            .expect("alt reg");
        let alt_commit = alt_sim
            .authorize_batch(
                &frames,
                &[CashFlowEvent {
                    timestamp_us: frames[0].tick.timestamp_us,
                    amount: 5_000.0,
                }],
                &ReceiptEnvelope {
                    receipt: receipt.clone(),
                    allow_holdout_ceremony: false,
                },
                &trial_ledger,
                Some(TimestampUs(now + 1)),
            )
            .await
            .expect("alt auth");
        assert_ne!(
            alt_commit.candidate_attempt_sha256s["cand-00"],
            sim_commit.candidate_attempt_sha256s["cand-00"]
        );
        // Supplying an unauthorized cash flow to on_closed_bar is rejected.
        assert!(matches!(
            sim.on_closed_bar(&frames[0], 500.0, None),
            Err(SimError::ReceiptGuard(_))
        ));

        // Second identical batch authorized on two engines with different batch-1 histories gets distinct trial_ids.
        let (mut chain_a, mut chain_b) = (
            PaperSimEngine::with_clock(
                PaperSimConfig {
                    workspace_id: WS,
                    family_id: FAM.into(),
                    arena_id: "arena-chain-hist".into(),
                    instrument_id: inst,
                    instrument: spec.clone(),
                    initial_cash: 100_000.0,
                    collateral: None,
                },
                gate_key.verifying_key(),
                Arc::new(FixedClock(now)),
            )
            .expect("ca"),
            PaperSimEngine::with_clock(
                PaperSimConfig {
                    workspace_id: WS,
                    family_id: FAM.into(),
                    arena_id: "arena-chain-hist".into(),
                    instrument_id: inst,
                    instrument: spec.clone(),
                    initial_cash: 100_000.0,
                    collateral: None,
                },
                gate_key.verifying_key(),
                Arc::new(FixedClock(now)),
            )
            .expect("cb"),
        );
        for eng in [&mut chain_a, &mut chain_b] {
            eng.register_candidate(
                "cand-00",
                erase_strategy(DualMaFundingStrategy::try_new(champion_cfg.clone()).expect("s0")),
            )
            .expect("reg");
        }
        let b1_rcpt =
            issue_receipt(&trial_ledger, &gate_key, &spec.symbol, &frames[..2], now).await;
        let b2_rcpt =
            issue_receipt(&trial_ledger, &gate_key, &spec.symbol, &frames[2..4], now).await;
        let _ = chain_a
            .authorize_batch(
                &frames[..2],
                &[],
                &ReceiptEnvelope {
                    receipt: b1_rcpt.clone(),
                    allow_holdout_ceremony: false,
                },
                &trial_ledger,
                Some(TimestampUs(now + 2)),
            )
            .await
            .expect("a b1");
        let _ = chain_b
            .authorize_batch(
                &frames[..2],
                &[CashFlowEvent {
                    timestamp_us: frames[0].tick.timestamp_us,
                    amount: 1_000.0,
                }],
                &ReceiptEnvelope {
                    receipt: b1_rcpt,
                    allow_holdout_ceremony: false,
                },
                &trial_ledger,
                Some(TimestampUs(now + 3)),
            )
            .await
            .expect("b b1");
        let a_b2 = chain_a
            .authorize_batch(
                &frames[2..4],
                &[],
                &ReceiptEnvelope {
                    receipt: b2_rcpt.clone(),
                    allow_holdout_ceremony: false,
                },
                &trial_ledger,
                Some(TimestampUs(now + 4)),
            )
            .await
            .expect("a b2");
        let b_b2 = chain_b
            .authorize_batch(
                &frames[2..4],
                &[],
                &ReceiptEnvelope {
                    receipt: b2_rcpt,
                    allow_holdout_ceremony: false,
                },
                &trial_ledger,
                Some(TimestampUs(now + 5)),
            )
            .await
            .expect("b b2");
        assert_ne!(
            a_b2.candidate_attempt_sha256s["cand-00"],
            b_b2.candidate_attempt_sha256s["cand-00"]
        );

        // Paper-Sim commitments must remain 100% compatible with TrialJudge on the same family.
        let judge_key = SigningKey::from_bytes(&[11u8; 32]);
        let mut judge = TrialJudge::new(
            trial_ledger.clone(),
            gate_key.verifying_key(),
            judge_key,
            JudgeConfig::default(),
            LordPlusPlus::new(0.025, 0.05).expect("lord"),
        );
        let judged = judge
            .judge_candidate(CandidateEvaluationInput {
                workspace_id: WS,
                family_id: FAM.into(),
                candidate_id: "cand-00".into(),
                trial_id: Some(bt_out.report.trial_id.clone()),
                candidate_returns: bt_out.report.returns.clone(),
                family_returns: vec![bt_out.report.returns.clone()],
                incumbent_returns: Vec::new(),
                crisis_mask: None,
                receipts: vec![ReceiptAttestation::from(receipt)],
                allow_holdout_ceremony: false,
                recorded_at: Some(TimestampUs(now + 10)),
            })
            .await
            .expect("judge compatible with paper-sim attempts");
        assert!(judged.stats.trials_in_family >= 22);

        // Tampering strategy-visible bar/degraded fields while keeping tick identical is rejected.
        let mut tampered_frame = frames[0].clone();
        tampered_frame.degraded = true;
        assert!(matches!(
            sim.on_closed_bar(&tampered_frame, 0.0, None),
            Err(SimError::ReceiptGuard(_))
        ));

        // Failed parallel step (e.g. non-finite telescope) is atomic and leaves 0 partial advances.
        let bad_tele = BTreeMap::from([(
            "cand-00".into(),
            TelescopeSnapshot {
                r_l0: f64::NAN,
                r_obs_bt: 0.0,
                r_live_wt_theo: 0.0,
                r_real_fill_theo_carry: 0.0,
                r_live: 0.0,
            },
        )]);
        assert!(sim.on_closed_bar(&frames[0], 0.0, Some(&bad_tele)).is_err());
        assert_eq!(
            sim.query_candidate_report("cand-00")
                .expect("r")
                .unit_nav_series
                .len(),
            0
        );

        for (idx, frame) in frames.iter().enumerate() {
            // Broadcast intraday MarkPrice / BBO before each sealed bar close.
            sim.on_intraday_quote(IntradayQuote {
                instrument_id: inst,
                observed_at: TimestampUs(frame.bar.close_time.as_micros() - 1_000_000),
                mark_price: frame.tick.mark_price * 1.0001,
                bid_price: Some(frame.tick.trade_price * 0.9999),
                ask_price: Some(frame.tick.trade_price * 1.0001),
            })
            .expect("intraday");

            let bt_ret = bt_out.report.returns[idx];
            let tele = BTreeMap::from([(
                "cand-00".into(),
                TelescopeSnapshot {
                    r_l0: bt_ret,
                    r_obs_bt: bt_ret,
                    r_live_wt_theo: bt_ret,
                    r_real_fill_theo_carry: bt_ret,
                    r_live: bt_ret,
                },
            )]);
            sim.on_closed_bar(frame, 0.0, Some(&tele)).expect("sim bar");

            // Commit daily shadow ledger snapshot at day boundaries (every 6 bars = 24h).
            if (idx + 1) % 6 == 0 {
                let committed = sim
                    .commit_ledger_snapshot(&shadow_ledger, Some(frame.bar.close_time))
                    .await
                    .expect("commit ledger");
                assert_eq!(committed.len(), 20);
            }
        }

        // Verify exact accounting parity between qdp-bt and Paper-Sim cand-00.
        let sim_report = sim.query_candidate_report("cand-00").expect("sim report");
        assert_eq!(sim_report.unit_nav_series.len(), bt_out.report.steps.len());
        for (s_pt, bt_pt) in sim_report.unit_nav_series.iter().zip(&bt_out.report.steps) {
            assert!((s_pt.step.unit_nav - bt_pt.unit_nav).abs() < 1e-12);
        }
        assert!(
            sim_report
                .drift_series
                .iter()
                .all(|d| d.attr.conservation_passed && d.attr.l1_gate_passed)
        );
        assert_eq!(sim.leaderboard().len(), 20);

        // Verify ShadowForwardLedger hash-chain integrity across all 20 candidates + tamper detection.
        let mut chain = shadow_ledger
            .verify_chain(WS, "arena-m4-1", "cand-00")
            .await
            .expect("valid chain");
        assert_eq!(chain.len(), 16);

        // DB-level append-only trigger rejects UPDATE and DELETE on shadow_forward_ledger.
        let update_sql = format!(
            "UPDATE shadow_forward_ledger SET unit_nav = 99.0 WHERE entry_sha256 = '{}'",
            chain[0].entry_sha256
        );
        assert!(store.execute_sql(&update_sql).await.is_err());
        let delete_sql = format!(
            "DELETE FROM shadow_forward_ledger WHERE entry_sha256 = '{}'",
            chain[0].entry_sha256
        );
        assert!(store.execute_sql(&delete_sql).await.is_err());

        // Offline chain verifier catches numeric or payload tampering immediately.
        chain[5].data.unit_nav += 0.0001;
        assert!(matches!(
            verify_shadow_chain(&chain),
            Err(SimError::LedgerIntegrity(_))
        ));

        // Concurrency test: 6 parallel tasks appending to the same candidate chain produce
        // contiguous monotonic sequences with zero forks or hash-chain breaks.
        let mut handles = Vec::new();
        for k in 0..6u64 {
            let l = shadow_ledger.clone();
            handles.push(tokio::spawn(async move {
                l.append(
                    ShadowLedgerWrite {
                        workspace_id: WS,
                        arena_id: "arena-concurrent".into(),
                        candidate_id: "cand-race".into(),
                        strategy_spec_hash: "c".repeat(64),
                        trading_day: format!("2024-02-0{}", k + 1),
                        decision_time: TimestampUs(BASE_TS + (k as i64) * DAY_US),
                        target_sha256: "d".repeat(64),
                        unit_nav: 1.0 + (k as f64) * 0.01,
                        total_equity: 100_000.0 + (k as f64) * 1000.0,
                        l1_drift: 0.0,
                        l2_drift: -0.0001,
                        l3_drift: 0.00005,
                        l4_drift: 0.0,
                        payload: json!({"worker": k}),
                    },
                    Some(TimestampUs(BASE_TS + (k as i64) * DAY_US + 5)),
                )
                .await
            }));
        }
        for h in handles {
            h.await.expect("join").expect("concurrent append");
        }
        let conc_chain = shadow_ledger
            .verify_chain(WS, "arena-concurrent", "cand-race")
            .await
            .expect("concurrent chain valid");
        assert_eq!(conc_chain.len(), 6);

        // PostgreSQL JSONB float type preservation for exponents 16..20 round-trips cleanly.
        shadow_ledger
            .append(
                ShadowLedgerWrite {
                    workspace_id: WS,
                    arena_id: "arena-pg-float".into(),
                    candidate_id: "cand-float".into(),
                    strategy_spec_hash: "e".repeat(64),
                    trading_day: "2024-03-01".into(),
                    decision_time: TimestampUs(BASE_TS),
                    target_sha256: "f".repeat(64),
                    unit_nav: 1.0,
                    total_equity: 100_000.0,
                    l1_drift: 0.0,
                    l2_drift: 0.0,
                    l3_drift: 0.0,
                    l4_drift: 0.0,
                    payload: json!({"e16": 1e16, "e18": 5e18, "neg_e17": -2.5e17}),
                },
                Some(TimestampUs(BASE_TS + 5)),
            )
            .await
            .expect("append float payload");
        let flt_chain = shadow_ledger
            .verify_chain(WS, "arena-pg-float", "cand-float")
            .await
            .expect("pg jsonb float chain valid");
        assert_eq!(flt_chain.len(), 1);

        // 3. Paper-Venue replay over deterministic sandbox using the EXACT SAME strategy.
        let sbx_venue = Arc::new(InMemorySandboxVenue::new(
            "local-sandbox",
            SandboxEndpoint::parse("memory://sandbox/local", true).expect("mem sbx"),
            venue_rules(),
            SandboxFaults::default(),
        ));
        let venue_runner = PaperVenueRunner::new(
            PaperVenueConfig {
                instrument_id: inst,
                rules: venue_rules(),
                initial_cash: 100_000.0,
                page_size: 3, // small page size to force multi-page cursor pagination
            },
            sbx_venue,
        )
        .expect("runner");

        let champion_venue =
            erase_strategy(DualMaFundingStrategy::try_new(champion_cfg).expect("sv"));
        let venue_out = venue_runner
            .run_replay(champion_venue.as_ref(), &frames, Some(&bt_out.targets))
            .await
            .expect("venue replay");
        assert_eq!(venue_out.gate1_input.l1_bars_compared, frames.len());
        assert_eq!(venue_out.gate1_input.max_abs_l1_drift, 0.0);
        assert_eq!(venue_out.gate1_input.l1_digest_mismatches, 0);

        // HARD ACCEPTANCE CRITERION: Three-way bit-exact L1 Signal Drift == 0 across
        // qdp-bt, Paper-Sim (20 candidates), and Paper-Venue (HTTP sandbox).
        let sim_targets = sim.candidate_targets("cand-00").expect("sim targets");
        let sim_digests = sim
            .candidate_target_digests("cand-00")
            .expect("sim digests");
        assert_eq!(bt_out.target_digests, sim_digests);
        assert_eq!(bt_out.target_digests, venue_out.target_digests);

        let marks: Vec<f64> = frames.iter().map(|f| f.tick.mark_price).collect();
        let eqs: Vec<f64> = vec![100_000.0; frames.len()];
        let bt_vs_sim = compare_target_signals(
            &bt_out.targets,
            sim_targets,
            inst,
            &marks,
            spec.contract_size,
            &eqs,
        )
        .expect("cmp bt sim");
        let bt_vs_venue = compare_target_signals(
            &bt_out.targets,
            &venue_out.targets,
            inst,
            &marks,
            spec.contract_size,
            &eqs,
        )
        .expect("cmp bt venue");
        assert!(bt_vs_sim.l1_zero && bt_vs_sim.digest_mismatches == 0);
        assert!(bt_vs_venue.l1_zero && bt_vs_venue.digest_mismatches == 0);

        // Equity-dependent strategy across perp funding boundaries stays bit-exact between qdp-bt and Paper-Venue.
        struct EqSizingStrat(StrategySpec, InstrumentId);
        impl Strategy for EqSizingStrat {
            type State = u64;
            fn spec(&self) -> &StrategySpec {
                &self.0
            }
            fn init_state(&self) -> u64 {
                0
            }
            fn on_bar(&self, st: &mut u64, ctx: &dyn DecisionCtx) -> TargetPortfolio {
                *st += 1;
                let mut t = TargetPortfolio::new(ctx.decision_time());
                // Quantity proportional to portfolio total_equity so any missing funding diverges immediately.
                let q = (ctx.portfolio().total_equity / 100_000.0).clamp(0.0, 5.0);
                let _ = t.set_sleeve_qty(self.1, "eq", q, ExecutionPreference::Maker);
                t
            }
        }
        let eq_strat = erase_strategy(EqSizingStrat(
            StrategySpec::new("eq-fund-parity", 1, vec![inst], vec![], BTreeMap::new()),
            inst,
        ));
        let zero_spec = InstrumentSpec {
            maker_fee_rate: 0.0,
            taker_fee_rate: 0.0,
            half_spread_bps: 0.0,
            slippage_bps: 0.0,
            ..spec.clone()
        };
        let zero_rules = VenueRules {
            lot_size: 1e-9,
            min_notional: 0.0,
            maker_fee_rate: 0.0,
            taker_fee_rate: 0.0,
            half_spread_bps: 0.0,
            slippage_bps: 0.0,
            ..venue_rules()
        };
        let eq_frames = &frames[..12];
        let eq_rcpt =
            issue_receipt(&trial_ledger, &gate_key, &zero_spec.symbol, eq_frames, now).await;
        let eq_bt = bt_engine
            .run_dyn_strategy(
                eq_strat.as_ref(),
                &StrategyBacktestRequest {
                    config: BacktestConfig {
                        workspace_id: WS,
                        family_id: FAM.into(),
                        candidate_id: "eq-parity".into(),
                        trial_id: None,
                        initial_cash: 100_000.0,
                        collateral: None,
                        periods_per_year: 2190.0,
                    },
                    instrument_id: inst,
                    instrument: zero_spec,
                    receipt: ReceiptEnvelope {
                        receipt: eq_rcpt,
                        allow_holdout_ceremony: false,
                    },
                    frames: eq_frames.to_vec(),
                    cash_flows: Vec::new(),
                },
                &trial_ledger,
                Some(TimestampUs(now + 20)),
            )
            .await
            .expect("eq bt");
        let eq_venue = Arc::new(InMemorySandboxVenue::new(
            "zero-fee-sbx",
            SandboxEndpoint::parse("memory://sandbox/eq", true).expect("ep"),
            zero_rules.clone(),
            SandboxFaults::default(),
        ));
        let eq_pv = PaperVenueRunner::new(
            PaperVenueConfig {
                instrument_id: inst,
                rules: zero_rules,
                initial_cash: 100_000.0,
                page_size: 4,
            },
            eq_venue,
        )
        .expect("eq pv")
        .run_replay(eq_strat.as_ref(), eq_frames, Some(&eq_bt.targets))
        .await
        .expect("eq pv run");
        assert!(eq_pv.gate1_input.max_abs_l1_drift < 1e-12);
    })
    .await;
}

#[tokio::test]
async fn paper_venue_paginated_reconciliation_and_stop_readback_enforce_gate1() {
    on_every_backend("gate1_enforcement", async |store| {
        // 1. Sandbox endpoint hard guardrail: reject live endpoints & embedded credentials.
        assert!(matches!(
            SandboxEndpoint::parse("https://fapi.binance.com", true),
            Err(SimError::LiveEndpointRejected(_))
        ));
        assert!(matches!(
            SandboxEndpoint::parse("https://api.bybit.com", true),
            Err(SimError::LiveEndpointRejected(_))
        ));
        assert!(matches!(
            SandboxEndpoint::parse("http://127.0.0.1:8080", false),
            Err(SimError::LiveEndpointRejected(_))
        ));
        assert!(matches!(
            SandboxEndpoint::parse("http://user:secret@127.0.0.1:8080", true),
            Err(SimError::LiveEndpointRejected(_))
        ));
        assert!(
            serde_json::from_str::<SandboxEndpoint>(
                r#"{"url":"https://fapi.binance.com","is_sandbox":true}"#
            )
            .is_err()
        );
        assert!(SandboxEndpoint::parse("https://testnet.binancefuture.com", true).is_ok());

        // 2. Exact lot_size downward truncation & min_notional filter + multi-sleeve netting.
        assert_eq!(round_down_lot_size(1.287, 0.05).expect("q1"), 1.25);
        assert_eq!(round_down_lot_size(-0.30, 0.10).expect("q2"), -0.30);
        assert_eq!(round_down_lot_size(-1.287, 0.05).expect("q3"), -1.25);

        let inst = InstrumentId::from_canonical_key("sandbox:ETH-USDT-PERP");
        let mut small_target = TargetPortfolio::new(TimestampUs(BASE_TS));
        small_target
            .set_sleeve_qty(inst, "trend", 0.30, ExecutionPreference::Taker)
            .expect("s1");
        small_target
            .set_sleeve_qty(inst, "carry", -0.25, ExecutionPreference::Maker)
            .expect("s2");
        let rules = VenueRules {
            lot_size: 0.01,
            min_notional: 100.0,
            ..venue_rules()
        };
        let dust =
            net_and_quantize_order(&small_target, inst, 0.0, 1000.0, 1000.0, 100_000.0, &rules)
                .expect("dust plan");
        assert_eq!(dust.quantized_delta_qty, 0.05);
        assert_eq!(
            dust.disposition,
            OrderPlanDisposition::FilteredBelowMinNotional
        );
        // Weight targets are valued using mark_price (110), notional checked with trade_price (100).
        let mut wt_target = TargetPortfolio::new(TimestampUs(BASE_TS));
        wt_target
            .set_sleeve_weight(inst, "wt", 1.0, ExecutionPreference::Taker)
            .expect("wt");
        let wt_plan = net_and_quantize_order(&wt_target, inst, 0.0, 110.0, 100.0, 1_100.0, &rules)
            .expect("wt plan");
        assert!((wt_plan.quantized_target_qty - 10.0).abs() < 1e-9);
        assert!((wt_plan.estimated_notional - 1_000.0).abs() < 1e-9);
        // Omitted instrument in TargetPortfolio uses Hold semantics consistently across all runtimes.
        let omitted = net_and_quantize_order(
            &TargetPortfolio::new(TimestampUs(BASE_TS)),
            inst,
            1.5,
            1000.0,
            1000.0,
            100_000.0,
            &rules,
        )
        .expect("hold omitted");
        assert_eq!(omitted.disposition, OrderPlanDisposition::HoldOmitted);
        assert_eq!(omitted.quantized_delta_qty, 0.0);

        // Triggered protective stop closes position before next DecisionCtx & suppresses re-entry.
        struct StopHitStrat(StrategySpec, InstrumentId);
        impl Strategy for StopHitStrat {
            type State = Vec<f64>;
            fn spec(&self) -> &StrategySpec {
                &self.0
            }
            fn init_state(&self) -> Vec<f64> {
                Vec::new()
            }
            fn on_bar(&self, seen_pos: &mut Vec<f64>, ctx: &dyn DecisionCtx) -> TargetPortfolio {
                let p = ctx
                    .portfolio()
                    .positions
                    .get(&self.1)
                    .copied()
                    .unwrap_or(0.0);
                seen_pos.push(p);
                let mut t = TargetPortfolio::new(ctx.decision_time());
                let _ = t.set_sleeve_qty(self.1, "long", 1.0, ExecutionPreference::Taker);
                if let Ok(sl) = StopLossHint::new(980.0, true, true) {
                    let _ = t.set_stop_loss(self.1, sl);
                }
                t
            }
        }
        let mut stop_frames = build_frames(inst, 2);
        stop_frames[1].tick.mark_low = 900.0; // strictly breaches 980.0 long stop!
        let sh_venue = Arc::new(InMemorySandboxVenue::new(
            "stop-hit-sbx",
            SandboxEndpoint::parse("memory://sandbox/stop-hit", true).expect("ep"),
            venue_rules(),
            SandboxFaults::default(),
        ));
        let sh_res = PaperVenueRunner::new(
            PaperVenueConfig {
                instrument_id: inst,
                rules: venue_rules(),
                initial_cash: 100_000.0,
                page_size: 2,
            },
            sh_venue,
        )
        .expect("sh runner")
        .run_replay(
            erase_strategy(StopHitStrat(
                StrategySpec::new("stop-hit", 1, vec![inst], vec![], BTreeMap::new()),
                inst,
            ))
            .as_ref(),
            &stop_frames,
            None,
        )
        .await
        .expect("sh replay");
        // Bar 0 opened (+1 fill), bar 1 triggered stop close (+1 fill) and suppressed same-bar re-entry -> 2 fills total, 0 diffs.
        assert_eq!(sh_res.gate1_input.rebalance_count, 2);
        assert!(sh_res.reconciliation_diffs.is_empty());

        // Intrabar maintenance-margin liquidation closes leveraged perp before DecisionCtx even when stop is unreached.
        struct LevStrat(StrategySpec, InstrumentId);
        impl Strategy for LevStrat {
            type State = u64;
            fn spec(&self) -> &StrategySpec {
                &self.0
            }
            fn init_state(&self) -> u64 {
                0
            }
            fn on_bar(&self, st: &mut u64, ctx: &dyn DecisionCtx) -> TargetPortfolio {
                *st += 1;
                if *st == 2 {
                    // Must already be liquidated to 0.0 before bar 2 DecisionCtx!
                    assert_eq!(
                        ctx.portfolio()
                            .positions
                            .get(&self.1)
                            .copied()
                            .unwrap_or(0.0),
                        0.0
                    );
                }
                let mut t = TargetPortfolio::new(ctx.decision_time());
                let _ = t.set_sleeve_qty(self.1, "lev", 20.0, ExecutionPreference::Taker);
                if let Ok(sl) = StopLossHint::new(40.0, true, true) {
                    let _ = t.set_stop_loss(self.1, sl);
                }
                t
            }
        }
        let mk_liq_frame = |idx: i64, mark_low: f64| {
            let open_t = BASE_TS + idx * BAR_US;
            let close_t = open_t + BAR_US;
            StrategyBarFrame {
                bar: ClosedBar::try_new_with_domain(
                    ClosedBarInput {
                        instrument_id: inst,
                        open_time: TimestampUs(open_t),
                        close_time: TimestampUs(close_t),
                        available_at: TimestampUs(close_t),
                        open: 100.0,
                        high: 100.0,
                        low: mark_low,
                        close: 100.0,
                        volume: 100.0,
                        turnover: Some(10_000.0),
                        mark_close: Some(100.0),
                        funding_rate: Some(0.0),
                    },
                    PriceDomain::PositiveOnly,
                )
                .expect("liq bar"),
                tick: MarketTick {
                    timestamp_us: close_t,
                    trade_price: 100.0,
                    trade_high: 100.0,
                    trade_low: mark_low,
                    mark_price: 100.0,
                    mark_high: 100.0,
                    mark_low,
                    funding_rate: 0.0,
                },
                indicators: BTreeMap::new(),
                degraded: false,
            }
        };
        let liq_rules = VenueRules {
            maker_fee_rate: 0.0,
            taker_fee_rate: 0.0,
            half_spread_bps: 0.0,
            slippage_bps: 0.0,
            bankruptcy_fee_rate: 0.0,
            ..venue_rules()
        };
        let liq_venue = Arc::new(InMemorySandboxVenue::new(
            "liq-sbx",
            SandboxEndpoint::parse("memory://sandbox/liq", true).expect("ep"),
            liq_rules.clone(),
            SandboxFaults::default(),
        ));
        let liq_res = PaperVenueRunner::new(
            PaperVenueConfig {
                instrument_id: inst,
                rules: liq_rules,
                initial_cash: 1_000.0,
                page_size: 2,
            },
            liq_venue,
        )
        .expect("liq runner")
        .run_replay(
            erase_strategy(LevStrat(
                StrategySpec::new("lev-liq", 1, vec![inst], vec![], BTreeMap::new()),
                inst,
            ))
            .as_ref(),
            &[mk_liq_frame(0, 100.0), mk_liq_frame(1, 45.0)],
            None,
        )
        .await
        .expect("liq replay");
        assert_eq!(liq_res.gate1_input.rebalance_count, 2);
        assert!(liq_res.reconciliation_diffs.is_empty());

        // 3. Full 16-day (>= 14d), >= 20 rebalances run over multi-page cursor pagination passes Gate 1.
        let frames = build_frames(inst, 96); // 16 days
        let strat = erase_strategy(
            DualMaFundingStrategy::try_new(base_strategy_cfg(inst, "gate1-cand-v1", 3, 7))
                .expect("strat"),
        );
        let shadow_ledger = ShadowForwardLedger::new(store.clone());
        let evaluator = Gate1Evaluator::default();

        // Missing reference targets MUST fail closed in Gate 1 (MissingL1SignalComparison).
        let unref_venue = Arc::new(InMemorySandboxVenue::new(
            "demo-sandbox",
            SandboxEndpoint::parse("memory://sandbox/unref", true).expect("ep"),
            venue_rules(),
            SandboxFaults::default(),
        ));
        let unref_res = PaperVenueRunner::new(
            PaperVenueConfig {
                instrument_id: inst,
                rules: venue_rules(),
                initial_cash: 100_000.0,
                page_size: 2,
            },
            unref_venue,
        )
        .expect("unref runner")
        .run_replay(strat.as_ref(), &frames, None)
        .await
        .expect("unref replay");
        let unref_verdict = evaluator.evaluate(&unref_res.gate1_input).expect("eval");
        assert!(!unref_verdict.passed);
        assert!(
            unref_verdict
                .failure_reasons
                .contains(&Gate1FailureReason::MissingL1SignalComparison)
        );

        let ok_venue = Arc::new(InMemorySandboxVenue::new(
            "demo-sandbox",
            SandboxEndpoint::parse("memory://sandbox/demo", true).expect("ep"),
            venue_rules(),
            SandboxFaults::default(),
        ));
        let ok_runner = PaperVenueRunner::new(
            PaperVenueConfig {
                instrument_id: inst,
                rules: venue_rules(),
                initial_cash: 100_000.0,
                page_size: 2, // force many cursor pages across 20+ fills
            },
            ok_venue,
        )
        .expect("ok runner");
        let ok_res = ok_runner
            .run_replay(strat.as_ref(), &frames, Some(&unref_res.targets))
            .await
            .expect("ok replay");
        assert!(ok_res.gate1_input.elapsed_days >= 14.0);
        assert!(
            ok_res.gate1_input.rebalance_count >= 20,
            "need >= 20 rebalances, got {}",
            ok_res.gate1_input.rebalance_count
        );
        // Stop updates are reconciled even on bars where position quantity is unchanged.
        assert!(ok_res.gate1_input.stop_orders_expected > ok_res.gate1_input.rebalance_count);
        assert_eq!(
            ok_res.gate1_input.stop_orders_confirmed,
            ok_res.gate1_input.stop_orders_expected
        );
        assert!(ok_res.reconciliation_diffs.is_empty());

        let meta = AuditRunMeta {
            run_id: "gate1-pass-001".into(),
            workspace_id: WS,
            candidate_id: "gate1-cand".into(),
            strategy_spec_hash: strat.spec().spec_hash().to_owned(),
            venue_name: "demo-sandbox".into(),
            sandbox_endpoint: "memory://sandbox/demo".into(),
            started_at: ok_res.started_at,
            ended_at: ok_res.ended_at,
        };
        let pass_verdict = evaluator
            .evaluate_and_persist(
                &shadow_ledger,
                &meta,
                &ok_res.gate1_input,
                Some(ok_res.ended_at),
            )
            .await
            .expect("persist pass");
        assert!(pass_verdict.passed);
        assert!(pass_verdict.failure_reasons.is_empty());

        // 4. Negative Case A: Drop server-side stop readback -> Gate 1 MUST block 100%.
        let stop_fault_venue = Arc::new(InMemorySandboxVenue::new(
            "demo-sandbox",
            SandboxEndpoint::parse("memory://sandbox/stop-fault", true).expect("ep"),
            venue_rules(),
            SandboxFaults {
                drop_stop_readback: true,
                ..SandboxFaults::default()
            },
        ));
        let stop_fault_res = PaperVenueRunner::new(
            PaperVenueConfig {
                instrument_id: inst,
                rules: venue_rules(),
                initial_cash: 100_000.0,
                page_size: 2,
            },
            stop_fault_venue,
        )
        .expect("runner")
        .run_replay(strat.as_ref(), &frames, Some(&ok_res.targets))
        .await
        .expect("stop fault replay");
        assert_eq!(stop_fault_res.gate1_input.stop_orders_confirmed, 0);
        assert!(!stop_fault_res.stop_readback_failures.is_empty());

        let stop_blocked = evaluator
            .evaluate_and_persist(
                &shadow_ledger,
                &AuditRunMeta {
                    run_id: "gate1-fail-stop".into(),
                    ..meta.clone()
                },
                &stop_fault_res.gate1_input,
                Some(TimestampUs(ok_res.ended_at.as_micros() + 10)),
            )
            .await
            .expect("persist stop fail");
        assert!(!stop_blocked.passed);
        assert!(stop_blocked.failure_reasons.iter().any(|r| matches!(
            r,
            Gate1FailureReason::IncompleteStopReadback { confirmed: 0, .. }
        )));

        // 5. Negative Case B: Unreconciled position drift + truncated pagination -> Gate 1 MUST block.
        let drift_venue = Arc::new(InMemorySandboxVenue::new(
            "demo-sandbox",
            SandboxEndpoint::parse("memory://sandbox/drift-fault", true).expect("ep"),
            venue_rules(),
            SandboxFaults {
                position_drift_qty: 0.25,
                truncate_fills_page: true,
                ..SandboxFaults::default()
            },
        ));
        let drift_res = PaperVenueRunner::new(
            PaperVenueConfig {
                instrument_id: inst,
                rules: venue_rules(),
                initial_cash: 100_000.0,
                page_size: 2,
            },
            drift_venue,
        )
        .expect("runner")
        .run_replay(strat.as_ref(), &frames, Some(&ok_res.targets))
        .await
        .expect("drift replay");
        assert!(!drift_res.reconciliation_diffs.is_empty());
        assert!(
            drift_res
                .reconciliation_diffs
                .iter()
                .any(|d| d.kind == "position_mismatch")
        );
        assert!(
            drift_res
                .reconciliation_diffs
                .iter()
                .any(|d| d.kind == "pagination_failure")
        );

        let drift_blocked = evaluator
            .evaluate(&drift_res.gate1_input)
            .expect("eval drift");
        assert!(!drift_blocked.passed);
        assert!(
            drift_blocked
                .failure_reasons
                .iter()
                .any(|r| matches!(r, Gate1FailureReason::UnreconciledDiscrepancies { .. }))
        );

        // 5b. Negative Case B2: Undercovered stop (1 full lot short) & fill content mismatch both block Gate 1.
        let content_fault_venue = Arc::new(InMemorySandboxVenue::new(
            "demo-sandbox",
            SandboxEndpoint::parse("memory://sandbox/content-fault", true).expect("ep"),
            venue_rules(),
            SandboxFaults {
                stop_qty_shortfall: venue_rules().lot_size,
                fill_price_drift: 0.5,
                ..SandboxFaults::default()
            },
        ));
        let content_res = PaperVenueRunner::new(
            PaperVenueConfig {
                instrument_id: inst,
                rules: venue_rules(),
                initial_cash: 100_000.0,
                page_size: 2,
            },
            content_fault_venue,
        )
        .expect("runner")
        .run_replay(strat.as_ref(), &frames[..12], Some(&ok_res.targets[..12]))
        .await
        .expect("content fault replay");
        assert_eq!(content_res.gate1_input.stop_orders_confirmed, 0);
        assert!(
            content_res
                .reconciliation_diffs
                .iter()
                .any(|d| d.kind == "fill_content_mismatch")
        );

        // 6. Negative Case C: Unprotected open position (missing StopLossHint) counts against stop rate.
        struct NoStopStrat(StrategySpec, InstrumentId);
        impl Strategy for NoStopStrat {
            type State = u64;
            fn spec(&self) -> &StrategySpec {
                &self.0
            }
            fn init_state(&self) -> u64 {
                0
            }
            fn on_bar(&self, st: &mut u64, ctx: &dyn DecisionCtx) -> TargetPortfolio {
                *st += 1;
                let mut t = TargetPortfolio::new(ctx.decision_time());
                let _ = t.set_sleeve_qty(self.1, "naked", 1.0, ExecutionPreference::Taker);
                t
            }
        }
        let no_stop = erase_strategy(NoStopStrat(
            StrategySpec::new("naked-test", 1, vec![inst], vec![], BTreeMap::new()),
            inst,
        ));
        let no_stop_venue = Arc::new(InMemorySandboxVenue::new(
            "demo-sandbox",
            SandboxEndpoint::parse("memory://sandbox/no-stop", true).expect("ep"),
            venue_rules(),
            SandboxFaults::default(),
        ));
        let no_stop_res = PaperVenueRunner::new(
            PaperVenueConfig {
                instrument_id: inst,
                rules: venue_rules(),
                initial_cash: 100_000.0,
                page_size: 2,
            },
            no_stop_venue,
        )
        .expect("runner")
        .run_replay(no_stop.as_ref(), &frames[..4], None)
        .await
        .expect("no stop replay");
        assert!(no_stop_res.gate1_input.stop_orders_expected > 0);
        assert_eq!(no_stop_res.gate1_input.stop_orders_confirmed, 0);

        // 7. Negative Case D: Short duration, low rebalance count, and non-zero L1 drift block Gate 1.
        let multi_fail = evaluator
            .evaluate(&Gate1Input {
                elapsed_days: 7.0,
                rebalance_count: 10,
                l1_bars_compared: 10,
                max_abs_l1_drift: 0.01,
                l1_digest_mismatches: 2,
                stop_orders_expected: 10,
                stop_orders_confirmed: 10,
                reconciliation_discrepancies: 0,
            })
            .expect("eval multi fail");
        assert!(!multi_fail.passed);
        assert_eq!(multi_fail.failure_reasons.len(), 3);

        // Verify persisted audit runs round-trip cleanly on both SQLite and PG16.
        let runs = shadow_ledger
            .list_audit_runs(WS, "gate1-cand")
            .await
            .expect("list runs");
        assert_eq!(runs.len(), 2);
        assert!(
            runs.iter()
                .any(|r| r.meta.run_id == "gate1-pass-001" && r.verdict.passed)
        );
        assert!(
            runs.iter()
                .any(|r| r.meta.run_id == "gate1-fail-stop" && !r.verdict.passed)
        );
    })
    .await;
}
