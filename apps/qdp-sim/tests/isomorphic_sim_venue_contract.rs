//! Dual-backend (SQLite + PG16) integration tests for `apps/qdp-sim` & `apps/qdp-bt`:
//! 1. Three-way zero L1 signal drift across `qdp-bt`, 20-candidate `Paper-Sim` (+ `ShadowForwardLedger`
//!    hash chain, unbound vs bound 4-track `L1..L4`, tamper & concurrency), and `Paper-Venue`.
//! 2. Multi-page full-account reconciliation, integer-lot `reduce_only` stop readback with flat
//!    zero-residue check, `Gate 1` hard promotion bound to `FrozenBacktestBaseline`, and exact
//!    sandbox endpoint allowlist.
//! 3. Adversarial probes for H1–H8 and M2 (metered cleanroom seal, monotonic delayed causal clock,
//!    univariate L1/L2/L3/L4 counterfactuals, mid-batch DB failure idempotent retry, and all 7
//!    audit counterexamples).

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use ed25519_dalek::SigningKey;
use qdp_access::{
    MarketSliceCoverage, ReadReceiptClaim, ReadReceiptV2, TrialLedger, attested_bars_sha256,
    canonical_json_string, sha256_hex,
};
use qdp_bt::{
    AccountingStepper, AssetMode, BacktestConfig, BacktestEngine, BacktestError, Clock, FixedClock,
    FrozenBacktestBaseline, InstrumentSpec, MarginTier, MarketTick, ReceiptEnvelope,
    StrategyBacktestRequest, StrategyBarFrame, build_frame_ctx,
};
use qdp_catalog::{CatalogDbConfig, CatalogStore};
use qdp_core::{ClosedBar, ClosedBarInput, InstrumentId, PriceDomain, TimestampUs};
use qdp_indicators::{FieldValue, IndicatorOutput};
use qdp_sim::{
    DEFAULT_MAX_OBSERVATION_GAP_US, DriftAttribution, ExecutionMode, Gate1DiagnosticConfig,
    Gate1DiagnosticEvaluator, Gate1Evaluator, Gate1FailureReason, InMemorySandboxVenue,
    IntradayQuote, MarkStopOrder, MarkStopRequest, OrderPlanDisposition, PaginatedPage,
    PaperSimConfig, PaperSimEngine, PaperVenueConfig, PaperVenueRunArtifact, PaperVenueRunner,
    QUANT_APPS_MIGRATIONS, SandboxEndpoint, SandboxFaults, SandboxVenueAdapter,
    ShadowForwardLedger, ShadowLedgerWrite, SimError, VenueFill, VenueOrderAck, VenueOrderRequest,
    VenueResource, VenueRules, compare_target_signals, net_and_quantize_order, round_down_lot_size,
    verify_shadow_chain,
};
use qdp_strategy::{
    DecisionCtx, DegradedSignal, DualMaFundingConfig, DualMaFundingStrategy, ExecutionPreference,
    PortfolioSnapshot, StopLossHint, Strategy, StrategySpec, TargetPortfolio, TimedIndicatorOutput,
    erase_strategy,
};
use qdp_trial_judge::{
    CandidateEvaluationInput, JudgeConfig, LordPlusPlus, ReceiptAttestation, TrialJudge,
};
use serde_json::json;
use tempfile::TempDir;
use uuid::Uuid;

const WS: Uuid = Uuid::from_u128(0x0195_d001_0004_7001_8000_0000_0000_0013);
const FAM: &str = "fam-m4-1-isomorphic";
const BASE_TS: i64 = 1_704_067_200_000_000; // 2024-01-01T00:00:00Z
const BAR_US: i64 = 4 * 3_600_000_000;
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

#[derive(Debug)]
struct StepObservationClock {
    times: Vec<i64>,
    idx: AtomicUsize,
}
impl StepObservationClock {
    fn from_frames(frames: &[StrategyBarFrame]) -> Self {
        Self {
            times: frames.iter().map(|f| f.tick.timestamp_us + 500).collect(),
            idx: AtomicUsize::new(0),
        }
    }
}
impl Clock for StepObservationClock {
    fn now_us(&self) -> i64 {
        let i = self.idx.fetch_add(1, Ordering::SeqCst);
        self.times
            .get(i)
            .copied()
            .unwrap_or(*self.times.last().expect("times"))
    }
}

/// Test-only live sandbox wrapper around [`InMemorySandboxVenue`] to exercise the non-replay
/// `LiveSandboxBurnIn` Gate 1 path without contacting external exchanges.
struct LiveSandboxHarness(InMemorySandboxVenue);
#[async_trait]
impl SandboxVenueAdapter for LiveSandboxHarness {
    fn endpoint(&self) -> &SandboxEndpoint {
        self.0.endpoint()
    }
    fn venue_name(&self) -> &str {
        self.0.venue_name()
    }
    fn is_live_sandbox_adapter(&self) -> bool {
        true
    }
    async fn place_order(&self, r: &VenueOrderRequest) -> Result<VenueOrderAck, SimError> {
        self.0.place_order(r).await
    }
    async fn place_mark_stop(&self, r: &MarkStopRequest) -> Result<MarkStopOrder, SimError> {
        self.0.place_mark_stop(r).await
    }
    async fn cancel_mark_stops(&self, sym: &str) -> Result<usize, SimError> {
        self.0.cancel_mark_stops(sym).await
    }
    async fn evaluate_mark_stops(
        &self,
        sym: &str,
        mh: f64,
        ml: f64,
        pm: f64,
        cash: f64,
        tp: f64,
        ts: i64,
    ) -> Result<Vec<VenueFill>, SimError> {
        self.0
            .evaluate_mark_stops(sym, mh, ml, pm, cash, tp, ts)
            .await
    }
    async fn evaluate_liquidation(
        &self,
        sym: &str,
        cm: f64,
        rm: f64,
        cash: f64,
        tp: f64,
        ts: i64,
    ) -> Result<Option<VenueFill>, SimError> {
        self.0.evaluate_liquidation(sym, cm, rm, cash, tp, ts).await
    }
    async fn list_page(
        &self,
        r: VenueResource,
        sym: Option<&str>,
        cur: Option<&str>,
        lim: usize,
    ) -> Result<PaginatedPage<serde_json::Value>, SimError> {
        self.0.list_page(r, sym, cur, lim).await
    }
}

fn pv_cfg(inst: InstrumentId, rules: VenueRules, cash: f64, page_size: usize) -> PaperVenueConfig {
    PaperVenueConfig {
        instrument_id: inst,
        rules,
        initial_cash: cash,
        page_size,
        max_allowed_gap_us: DEFAULT_MAX_OBSERVATION_GAP_US,
    }
}

fn build_frames(inst: InstrumentId, count: usize) -> Vec<StrategyBarFrame> {
    (0..count)
        .map(|i| {
            let open_t = BASE_TS + (i as i64) * BAR_US;
            let close_t = open_t + BAR_US;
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
            .expect("bar");
            StrategyBarFrame {
                bar,
                tick: MarketTick {
                    timestamp_us: close_t,
                    trade_price: close,
                    trade_high: close * 1.008,
                    trade_low: close * 0.992,
                    mark_price: mark,
                    mark_high: mark * 1.005,
                    mark_low: mark * 0.995,
                    funding_rate: funding,
                },
                auxiliary_bars: Vec::new(),
                indicators: Vec::new(),
                degraded_signals: Vec::new(),
            }
        })
        .collect()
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
    let last_ts = frames.last().expect("last").tick.timestamp_us;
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
        effective_cutoff_us: Some(last_ts + DAY_US),
        holdout_unlocked: false,
        policy_version: "qdp-access-policy-v1".into(),
        issued_at_us: now - 10,
        expires_at_us: now + DAY_US,
        holdout_rows_exposed: 0,
        coverage: Some(MarketSliceCoverage {
            symbols: vec![symbol.into()],
            min_event_time_us: frames[0].tick.timestamp_us,
            max_event_time_us: last_ts,
            max_available_at_us: last_ts,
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

fn bt_req(
    cand: &str,
    inst: InstrumentId,
    spec: InstrumentSpec,
    receipt: ReadReceiptV2,
    frames: Vec<StrategyBarFrame>,
) -> StrategyBacktestRequest {
    StrategyBacktestRequest {
        config: BacktestConfig {
            workspace_id: WS,
            family_id: FAM.into(),
            candidate_id: cand.into(),
            trial_id: None,
            initial_cash: 100_000.0,
            collateral: None,
            periods_per_year: 2190.0,
        },
        instrument_id: inst,
        instrument: spec,
        receipt: ReceiptEnvelope {
            receipt,
            allow_holdout_ceremony: false,
        },
        frames,
        cash_flows: Vec::new(),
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

        // 1a. Forged receipt MUST be rejected by qdp-bt Strategy runner.
        let forged_err = bt_engine
            .run_strategy(
                champion_bt.clone(),
                &bt_req("cand-00", inst, spec.clone(), bad_receipt, frames.clone()),
                &trial_ledger,
                Some(TimestampUs(now)),
            )
            .await;
        assert!(matches!(forged_err, Err(BacktestError::ReceiptGuard(_))));

        // 1b. Guarded Cleanroom backtest succeeds and freezes a sealed FrozenBacktestBaseline.
        let bt_out = bt_engine
            .run_strategy(
                champion_bt,
                &bt_req(
                    "cand-00",
                    inst,
                    spec.clone(),
                    receipt.clone(),
                    frames.clone(),
                ),
                &trial_ledger,
                Some(TimestampUs(now)),
            )
            .await
            .expect("bt run_strategy");
        assert!(bt_out.report.attempt_ledger_entry_sha256.is_some());
        assert!(bt_out.report.result_ledger_entry_sha256.is_some());
        let baseline = bt_out.freeze_baseline().expect("freeze baseline");
        let bl_json = serde_json::to_string(&baseline).expect("ser bl");
        assert!(serde_json::from_str::<FrozenBacktestBaseline>(&bl_json).is_ok());
        let tampered_bl = bl_json.replace("qdp-bt-strategy", "paper-venue-fake");
        assert!(serde_json::from_str::<FrozenBacktestBaseline>(&tampered_bl).is_err());

        // 1c. Delayed sealed bar remains observable at its real available_at via build_frame_ctx.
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

        // 2. Paper-Sim parallel arena: 20 frozen candidates; only cand-00 has a bound baseline.
        let mut sim = PaperSimEngine::with_clock(
            PaperSimConfig {
                workspace_id: WS,
                family_id: FAM.into(),
                arena_id: "arena-m4-1".into(),
                instrument_id: inst,
                instrument: spec.clone(),
                initial_cash: 100_000.0,
                collateral: None,
                lot_size: None,
            },
            gate_key.verifying_key(),
            Arc::new(FixedClock(now)),
        )
        .expect("paper sim");

        sim.register_candidate(
            "cand-00",
            erase_strategy(DualMaFundingStrategy::try_new(champion_cfg.clone()).expect("s0")),
        )
        .expect("reg 0");
        sim.bind_candidate_baseline("cand-00", baseline.clone())
            .expect("bind baseline");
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
            sim.on_closed_bar(&frames[0], 0.0),
            Err(SimError::ReceiptGuard(_))
        ));
        // Skipped 8h funding boundary MUST be rejected before mutation.
        let gap_frames = vec![frames[0].clone(), frames[3].clone()];
        let gap_rcpt =
            issue_receipt(&trial_ledger, &gate_key, &spec.symbol, &gap_frames, now).await;
        assert!(matches!(
            sim.authorize_batch(
                &gap_frames,
                &[],
                &ReceiptEnvelope {
                    receipt: gap_rcpt,
                    allow_holdout_ceremony: false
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

        // Unauthorized cash flow or tampered degraded signal is rejected.
        assert!(matches!(
            sim.on_closed_bar(&frames[0], 500.0),
            Err(SimError::ReceiptGuard(_))
        ));
        let mut tampered_frame = frames[0].clone();
        tampered_frame.degraded_signals.push(DegradedSignal {
            instrument_id: inst,
            observed_at: tampered_frame.bar.close_time,
            degraded: true,
        });
        assert!(matches!(
            sim.on_closed_bar(&tampered_frame, 0.0),
            Err(SimError::ReceiptGuard(_))
        ));

        // Paper-Sim commitments remain 100% compatible with TrialJudge on the same family.
        let mut judge = TrialJudge::new(
            trial_ledger.clone(),
            gate_key.verifying_key(),
            SigningKey::from_bytes(&[11u8; 32]),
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
            .expect("judge compatible");
        assert!(judged.stats.trials_in_family >= 21);

        // Stream all 96 bars (mark-only intraday quote preserves exact qdp-bt fill parity).
        for (idx, frame) in frames.iter().enumerate() {
            sim.on_intraday_quote(IntradayQuote {
                instrument_id: inst,
                observed_at: TimestampUs(frame.bar.close_time.as_micros() - 1_000_000),
                mark_price: frame.tick.mark_price * 1.0001,
                bid_price: None,
                ask_price: None,
            })
            .expect("intraday");
            sim.on_closed_bar(frame, 0.0).expect("sim bar");
            if (idx + 1) % 6 == 0 {
                let committed = sim
                    .commit_ledger_snapshot(&shadow_ledger, Some(frame.bar.close_time))
                    .await
                    .expect("commit ledger");
                assert_eq!(committed.len(), 20);
            }
        }

        // Exact accounting & bound L1..L4 parity on cand-00; explicit Unbound on cand-01.
        let sim_report = sim.query_candidate_report("cand-00").expect("sim report");
        assert_eq!(sim_report.unit_nav_series.len(), bt_out.report.steps.len());
        for (s_pt, bt_pt) in sim_report.unit_nav_series.iter().zip(&bt_out.report.steps) {
            assert!((s_pt.step.unit_nav - bt_pt.unit_nav).abs() < 1e-12);
        }
        assert!(sim_report.drift_series.iter().all(|d| matches!(
            &d.attribution,
            DriftAttribution::Bound { attr, .. } if attr.conservation_passed && attr.l1_gate_passed
        )));
        let unbound_rep = sim.query_candidate_report("cand-01").expect("unbound");
        assert_eq!(unbound_rep.summary.max_abs_l1_drift, None);
        assert!(
            unbound_rep
                .drift_series
                .iter()
                .all(|d| matches!(d.attribution, DriftAttribution::Unbound { .. }))
        );
        let unbound_chain = shadow_ledger
            .verify_chain(WS, "arena-m4-1", "cand-01")
            .await
            .expect("unbound chain");
        assert_eq!(unbound_chain.len(), 16);
        assert_eq!(unbound_chain[0].data.attribution_status, "unbound");
        assert_eq!(unbound_chain[0].data.l1_drift, None);

        // ShadowForwardLedger hash-chain integrity, append-only triggers, concurrency & PG float.
        let mut chain = shadow_ledger
            .verify_chain(WS, "arena-m4-1", "cand-00")
            .await
            .expect("valid chain");
        assert_eq!(chain.len(), 16);
        assert_eq!(chain[0].data.attribution_status, "bound");
        assert!(
            store
                .execute_sql(&format!(
                    "UPDATE shadow_forward_ledger SET unit_nav = 99.0 WHERE entry_sha256 = '{}'",
                    chain[0].entry_sha256
                ))
                .await
                .is_err()
        );
        assert!(
            store
                .execute_sql(&format!(
                    "DELETE FROM shadow_forward_ledger WHERE entry_sha256 = '{}'",
                    chain[0].entry_sha256
                ))
                .await
                .is_err()
        );
        chain[5].data.unit_nav += 0.0001;
        assert!(matches!(
            verify_shadow_chain(&chain),
            Err(SimError::LedgerIntegrity(_))
        ));

        let mut handles = Vec::new();
        for k in 0..6u64 {
            let l = shadow_ledger.clone();
            handles.push(tokio::spawn(async move {
                l.append(
                    ShadowLedgerWrite {
                        workspace_id: WS,
                        arena_id: "arena-concurrent".into(),
                        candidate_id: "cand-race".into(),
                        event_kind: "daily_snapshot".into(),
                        idempotency_key: format!("worker-{k}"),
                        strategy_spec_hash: "c".repeat(64),
                        trading_day: format!("2024-02-0{}", k + 1),
                        decision_time: TimestampUs(BASE_TS + (k as i64) * DAY_US),
                        target_sha256: "d".repeat(64),
                        unit_nav: 1.0 + (k as f64) * 0.01,
                        total_equity: 100_000.0 + (k as f64) * 1000.0,
                        attribution_status: "bound".into(),
                        l1_drift: Some(0.0),
                        l2_drift: Some(-0.0001),
                        l3_drift: Some(0.00005),
                        l4_drift: Some(0.0),
                        payload: json!({"worker": k, "e18": 5e18}),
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

        // 3. Paper-Venue replay over deterministic sandbox using the EXACT SAME strategy.
        let sbx_venue = Arc::new(InMemorySandboxVenue::new(
            "local-sandbox",
            SandboxEndpoint::parse("in-memory://sandbox/local", true).expect("mem sbx"),
            venue_rules(),
            SandboxFaults::default(),
        ));
        let venue_runner =
            PaperVenueRunner::new(pv_cfg(inst, venue_rules(), 100_000.0, 3), sbx_venue)
                .expect("runner");
        let champion_venue =
            erase_strategy(DualMaFundingStrategy::try_new(champion_cfg).expect("sv"));
        let venue_out = venue_runner
            .run_replay(champion_venue.as_ref(), &frames, Some(&baseline))
            .await
            .expect("venue replay");
        assert_eq!(venue_out.gate1_input().l1_bars_compared, frames.len());
        assert_eq!(venue_out.gate1_input().max_abs_l1_drift, 0.0);
        assert_eq!(venue_out.gate1_input().l1_digest_mismatches, 0);

        let sim_targets = sim.candidate_targets("cand-00").expect("sim targets");
        let sim_digests = sim
            .candidate_target_digests("cand-00")
            .expect("sim digests");
        assert_eq!(bt_out.target_digests, sim_digests);
        assert_eq!(bt_out.target_digests, venue_out.target_digests());
        let marks: Vec<f64> = frames.iter().map(|f| f.tick.mark_price).collect();
        let eqs: Vec<f64> = vec![100_000.0; frames.len()];
        assert!(
            compare_target_signals(&bt_out.targets, sim_targets, inst, &marks, 1.0, &eqs)
                .expect("cmp sim")
                .l1_zero
        );
        assert!(
            compare_target_signals(
                &bt_out.targets,
                venue_out.targets(),
                inst,
                &marks,
                1.0,
                &eqs
            )
            .expect("cmp venue")
            .l1_zero
        );
    })
    .await;
}

#[tokio::test]
async fn paper_venue_paginated_reconciliation_and_stop_readback_enforce_gate1() {
    on_every_backend("gate1_enforcement", async |store| {
        // H8: Exact official sandbox host allowlist — reject substring spoofing & non-sandbox hosts.
        for bad in [
            "https://fapi.binance.com",
            "https://api.bybit.com",
            "https://evil-sandbox.example.com",
            "https://my-testnet.attacker.io",
            "https://demo.evil.org",
            "http://testnet.binancefuture.com",
            "http://127.0.0.1:8080",
            "https://user:secret@testnet.binancefuture.com",
        ] {
            assert!(
                matches!(
                    SandboxEndpoint::parse(bad, true),
                    Err(SimError::LiveEndpointRejected(_))
                ),
                "expected reject for {bad}"
            );
        }
        assert!(matches!(
            SandboxEndpoint::parse("in-memory://sandbox/local", false),
            Err(SimError::LiveEndpointRejected(_))
        ));
        assert!(
            serde_json::from_str::<SandboxEndpoint>(
                r#"{"url":"https://evil-sandbox.example.com","is_sandbox":true}"#
            )
            .is_err()
        );
        assert!(SandboxEndpoint::parse("in-memory://sandbox/local", true).is_ok());
        assert!(SandboxEndpoint::parse("https://testnet.binancefuture.com", true).is_ok());

        // Quantization & hold semantics.
        assert_eq!(round_down_lot_size(1.287, 0.05).expect("q1"), 1.25);
        assert_eq!(round_down_lot_size(-1.287, 0.05).expect("q3"), -1.25);
        let inst = InstrumentId::from_canonical_key("sandbox:BTC-USDT-PERP");
        let rules = VenueRules {
            lot_size: 0.01,
            min_notional: 100.0,
            ..venue_rules()
        };
        let mut small_target = TargetPortfolio::new(TimestampUs(BASE_TS));
        small_target
            .set_sleeve_qty(inst, "trend", 0.30, ExecutionPreference::Taker)
            .expect("s1");
        small_target
            .set_sleeve_qty(inst, "carry", -0.25, ExecutionPreference::Maker)
            .expect("s2");
        let dust =
            net_and_quantize_order(&small_target, inst, 0.0, 1000.0, 1000.0, 100_000.0, &rules)
                .expect("dust");
        assert_eq!(
            dust.disposition,
            OrderPlanDisposition::FilteredBelowMinNotional
        );

        // H6: Passive stop-hit and liquidation fills MUST NOT count as active_rebalance_count!
        struct StopHitStrat(StrategySpec, InstrumentId);
        impl Strategy for StopHitStrat {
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
                let _ = t.set_sleeve_qty(self.1, "long", 1.0, ExecutionPreference::Taker);
                let _ = t.set_stop_loss(self.1, StopLossHint::new(980.0, true, true).expect("ok"));
                t
            }
        }
        let mut stop_frames = build_frames(inst, 2);
        stop_frames[1].tick.mark_low = 900.0;
        let sh_venue = Arc::new(InMemorySandboxVenue::new(
            "stop-hit-sbx",
            SandboxEndpoint::parse("in-memory://sandbox/stop-hit", true).expect("ep"),
            venue_rules(),
            SandboxFaults::default(),
        ));
        let sh_res = PaperVenueRunner::new(pv_cfg(inst, venue_rules(), 100_000.0, 2), sh_venue)
            .expect("sh")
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
        assert_eq!(sh_res.gate1_input().active_rebalance_count, 1);
        assert_eq!(sh_res.gate1_input().protective_stop_fills, 1);
        assert!(sh_res.reconciliation_diffs().is_empty());

        // Real ledger-committed FrozenBacktestBaseline for Gate 1 official promotion.
        let frames = build_frames(inst, 96); // 16 days
        let strat_cfg = base_strategy_cfg(inst, "gate1-cand-v1", 3, 7);
        let strat = erase_strategy(DualMaFundingStrategy::try_new(strat_cfg.clone()).expect("s"));
        let trial_ledger = TrialLedger::new(store.clone());
        let shadow_ledger = ShadowForwardLedger::new(store.clone());
        let gate_key = SigningKey::from_bytes(&[7u8; 32]);
        let now = frames.last().expect("last").tick.timestamp_us + 1000;
        let bt_engine =
            BacktestEngine::with_clock(gate_key.verifying_key(), Arc::new(FixedClock(now)));
        let rcpt = issue_receipt(&trial_ledger, &gate_key, "BTC-USDT-PERP", &frames, now).await;
        let bt_out = bt_engine
            .run_dyn_strategy(
                strat.as_ref(),
                &bt_req("gate1-cand", inst, perp_spec(), rcpt, frames.clone()),
                &trial_ledger,
                Some(TimestampUs(now)),
            )
            .await
            .expect("bt baseline");
        let baseline = bt_out.freeze_baseline().expect("freeze baseline");
        let evaluator = Gate1Evaluator::strict();

        // H6: Replay-only InMemorySandboxVenue is rejected by run_burn_in, AND DeterministicReplay
        // CANNOT earn a Gate 1 promotion certificate!
        let replay_venue = Arc::new(InMemorySandboxVenue::new(
            "demo-sandbox",
            SandboxEndpoint::parse("in-memory://sandbox/replay", true).expect("ep"),
            venue_rules(),
            SandboxFaults::default(),
        ));
        let replay_runner =
            PaperVenueRunner::new(pv_cfg(inst, venue_rules(), 100_000.0, 2), replay_venue)
                .expect("r");
        assert!(
            replay_runner
                .run_burn_in(
                    strat.as_ref(),
                    &frames,
                    &baseline,
                    &StepObservationClock::from_frames(&frames),
                )
                .await
                .is_err()
        );
        let replay_art = replay_runner
            .run_replay(strat.as_ref(), &frames, Some(&baseline))
            .await
            .expect("replay");
        assert_eq!(
            replay_art.execution_mode(),
            ExecutionMode::DeterministicReplay
        );
        let replay_v = evaluator
            .evaluate_gate1_promotion(&baseline, &replay_art)
            .expect("eval replay");
        assert!(!replay_v.passed);
        assert!(replay_v.promotion_certificate.is_none());
        assert!(
            replay_v
                .failure_reasons
                .contains(&Gate1FailureReason::ReplayOnlyNotLiveBurnIn)
        );

        // Instantaneous wall-clock burn-in (< 14d observed span) MUST be rejected by Gate 1!
        let fast_venue = Arc::new(LiveSandboxHarness(InMemorySandboxVenue::new(
            "demo-sandbox",
            SandboxEndpoint::parse("in-memory://sandbox/fast", true).expect("ep"),
            venue_rules(),
            SandboxFaults::default(),
        )));
        let fast_art = PaperVenueRunner::new(pv_cfg(inst, venue_rules(), 100_000.0, 2), fast_venue)
            .expect("fast")
            .run_burn_in(strat.as_ref(), &frames, &baseline, &FixedClock(now))
            .await
            .expect("fast burn-in");
        let fast_v = evaluator
            .evaluate_gate1_promotion(&baseline, &fast_art)
            .expect("eval fast");
        assert!(!fast_v.passed);
        assert!(
            fast_v
                .failure_reasons
                .iter()
                .any(|r| matches!(r, Gate1FailureReason::InsufficientDuration { .. }))
        );

        // Positive Gate 1: LiveSandboxBurnIn with real measured observation clock & reverse fill order passes 100%.
        let ok_venue = Arc::new(LiveSandboxHarness(InMemorySandboxVenue::new(
            "demo-sandbox",
            SandboxEndpoint::parse("in-memory://sandbox/demo", true).expect("ep"),
            venue_rules(),
            SandboxFaults {
                reverse_fills_order: true,
                ..SandboxFaults::default()
            },
        )));
        let ok_art = PaperVenueRunner::new(pv_cfg(inst, venue_rules(), 100_000.0, 2), ok_venue)
            .expect("ok")
            .run_burn_in(
                strat.as_ref(),
                &frames,
                &baseline,
                &StepObservationClock::from_frames(&frames),
            )
            .await
            .expect("burn-in");
        // Tampering body.targets in serialized PaperVenueRunArtifact JSON MUST fail deserialization!
        let mut art_val = serde_json::to_value(&ok_art).expect("ser art");
        art_val["body"]["targets"][0] =
            serde_json::to_value(TargetPortfolio::new(TimestampUs(BASE_TS))).expect("t");
        assert!(serde_json::from_value::<PaperVenueRunArtifact>(art_val).is_err());

        assert!(ok_art.gate1_input().elapsed_days >= 14.0);
        assert!(ok_art.gate1_input().active_rebalance_count >= 20);
        assert_eq!(
            ok_art.gate1_input().stop_orders_confirmed,
            ok_art.gate1_input().stop_orders_expected
        );
        assert!(ok_art.reconciliation_diffs().is_empty());
        let pass_v = evaluator
            .evaluate_and_persist_promotion(
                &shadow_ledger,
                "gate1-pass-001",
                &baseline,
                &ok_art,
                Some(ok_art.ended_at()),
            )
            .await
            .expect("persist pass");
        assert!(pass_v.passed);
        assert!(pass_v.promotion_certificate.is_some());

        // Negative A: Drop stop readback -> Gate 1 blocks 100%.
        let stop_fault_venue = Arc::new(LiveSandboxHarness(InMemorySandboxVenue::new(
            "demo-sandbox",
            SandboxEndpoint::parse("in-memory://sandbox/stop-fault", true).expect("ep"),
            venue_rules(),
            SandboxFaults {
                drop_stop_readback: true,
                ..SandboxFaults::default()
            },
        )));
        let stop_art =
            PaperVenueRunner::new(pv_cfg(inst, venue_rules(), 100_000.0, 2), stop_fault_venue)
                .expect("r")
                .run_burn_in(
                    strat.as_ref(),
                    &frames,
                    &baseline,
                    &StepObservationClock::from_frames(&frames),
                )
                .await
                .expect("stop fault");
        let stop_blocked = evaluator
            .evaluate_and_persist_promotion(
                &shadow_ledger,
                "gate1-fail-stop",
                &baseline,
                &stop_art,
                Some(TimestampUs(ok_art.ended_at().as_micros() + 10)),
            )
            .await
            .expect("persist stop fail");
        assert!(!stop_blocked.passed);
        assert!(stop_blocked.promotion_certificate.is_none());
        assert!(stop_blocked.failure_reasons.iter().any(|r| matches!(
            r,
            Gate1FailureReason::IncompleteStopReadback { confirmed: 0, .. }
        )));

        // Negative B: Position drift + truncated pagination -> Gate 1 blocks.
        let drift_venue = Arc::new(LiveSandboxHarness(InMemorySandboxVenue::new(
            "demo-sandbox",
            SandboxEndpoint::parse("in-memory://sandbox/drift-fault", true).expect("ep"),
            venue_rules(),
            SandboxFaults {
                position_drift_qty: 0.25,
                truncate_fills_page: true,
                ..SandboxFaults::default()
            },
        )));
        let drift_art =
            PaperVenueRunner::new(pv_cfg(inst, venue_rules(), 100_000.0, 2), drift_venue)
                .expect("r")
                .run_burn_in(
                    strat.as_ref(),
                    &frames,
                    &baseline,
                    &StepObservationClock::from_frames(&frames),
                )
                .await
                .expect("drift");
        let drift_v = evaluator
            .evaluate_gate1_promotion(&baseline, &drift_art)
            .expect("eval drift");
        assert!(!drift_v.passed);
        assert!(
            drift_v
                .failure_reasons
                .iter()
                .any(|r| matches!(r, Gate1FailureReason::UnreconciledDiscrepancies { .. }))
        );

        // H5: Separate diagnostic evaluator with relaxed thresholds NEVER grants promotion.
        let diag = Gate1DiagnosticEvaluator::new(Gate1DiagnosticConfig {
            min_elapsed_days: 0.0,
            min_active_rebalance_count: 0,
            check_zero_l1_drift: false,
            target_stop_readback_rate: 0.0,
            max_reconciliation_discrepancies: 999,
        })
        .expect("diag")
        .diagnose(drift_art.gate1_input())
        .expect("run diag");
        assert!(!diag.is_promotion_eligible);

        let runs = shadow_ledger
            .list_audit_runs(WS, "gate1-cand")
            .await
            .expect("list runs");
        assert_eq!(runs.len(), 2);
    })
    .await;
}

#[tokio::test]
async fn h1_h2_h7_m2_cleanroom_causal_clock_univariate_drift_and_idempotent_recovery() {
    on_every_backend("h1_h2_h7_m2", async |store| {
        let inst_a = InstrumentId::from_canonical_key("sandbox:BTC-USDT-PERP");
        let inst_b = InstrumentId::from_canonical_key("sandbox:ETH-USDT-PERP");
        let spec = perp_spec();
        let trial_ledger = TrialLedger::new(store.clone());
        let shadow_ledger = ShadowForwardLedger::new(store.clone());
        let gate_key = SigningKey::from_bytes(&[7u8; 32]);
        let wrong_key = SigningKey::from_bytes(&[9u8; 32]);
        let frames = build_frames(inst_a, 16);
        let now = frames.last().expect("last").tick.timestamp_us + 1000;
        let bt_engine =
            BacktestEngine::with_clock(gate_key.verifying_key(), Arc::new(FixedClock(now)));

        // H1: External crate cannot mint MeteredAccountingAuth with forged receipt, and cannot
        // step unattested or extra ticks beyond the authorized receipt batch.
        let rcpt_2 = issue_receipt(&trial_ledger, &gate_key, &spec.symbol, &frames[..2], now).await;
        let bad_rcpt = ReadReceiptV2::sign(
            rcpt_2.claim.clone(),
            rcpt_2.seq,
            rcpt_2.ledger_entry_sha256.clone(),
            &wrong_key,
        )
        .expect("bad");
        assert!(matches!(
            bt_engine
                .authorize_forward_attempt(
                    WS,
                    FAM,
                    "ext-cand",
                    "ext-trial-bad",
                    (&spec.symbol, spec.mode),
                    &[frames[0].tick.clone(), frames[1].tick.clone()],
                    &ReceiptEnvelope { receipt: bad_rcpt, allow_holdout_ceremony: false },
                    json!({"phase": "bt_attempt", "trial_id": "ext-trial-bad"}),
                    "batch-bad",
                    &trial_ledger,
                    Some(TimestampUs(now)),
                )
                .await,
            Err(BacktestError::ReceiptGuard(_))
        ));
        let auth = bt_engine
            .authorize_forward_attempt(
                WS,
                FAM,
                "ext-cand",
                "ext-trial-ok",
                (&spec.symbol, spec.mode),
                &[frames[0].tick.clone(), frames[1].tick.clone()],
                &ReceiptEnvelope { receipt: rcpt_2, allow_holdout_ceremony: false },
                json!({
                    "phase": "bt_attempt", "trial_id": "ext-trial-ok",
                    "candidate_id": "ext-cand", "batch_digest": "batch-ok",
                    "receipt_entry_sha256": frames[0].tick.timestamp_us.to_string(),
                }),
                "batch-ok",
                &trial_ledger,
                Some(TimestampUs(now)),
            )
            .await
            .expect("valid auth");
        let mut stp = AccountingStepper::from_authorized(spec.clone(), 100_000.0, None, auth)
            .expect("authorized stepper");
        // Tampered tick rejected!
        let mut bad_tick = frames[0].tick.clone();
        bad_tick.trade_price += 1.0;
        assert!(matches!(
            stp.begin_bar(&bad_tick, None, 0.0),
            Err(BacktestError::ReceiptGuard(_))
        ));
        // Authorized 2 ticks succeed; 3rd unattested tick rejected!
        for t in [&frames[0].tick, &frames[1].tick] {
            let o = stp.begin_bar(t, None, 0.0).expect("begin");
            let _ = stp.finish_bar(t, o, &[]).expect("finish");
        }
        assert!(matches!(
            stp.begin_bar(&frames[2].tick, None, 0.0),
            Err(BacktestError::ReceiptGuard(_))
        ));

        // H2: Audit line 56 exact repro — Bar 0 delayed until Bar 2 is available (12:00 UTC) +
        // multi-instrument auxiliary bar B delayed by +1us + independent indicator/degraded timestamps.
        struct ClockSpyStrat(StrategySpec, InstrumentId, InstrumentId);
        impl Strategy for ClockSpyStrat {
            type State = Vec<i64>;
            fn spec(&self) -> &StrategySpec {
                &self.0
            }
            fn init_state(&self) -> Vec<i64> {
                Vec::new()
            }
            fn on_bar(&self, times: &mut Vec<i64>, ctx: &dyn DecisionCtx) -> TargetPortfolio {
                let dt = ctx.decision_time().as_micros();
                if let Some(&prev) = times.last() {
                    assert!(dt > prev, "decision clock moved backwards: {dt} <= {prev}");
                }
                times.push(dt);
                let ind_hash = "3".repeat(64);
                if times.len() == 1 {
                    assert!(ctx.indicator(self.1, &ind_hash, "ema").is_none());
                } else {
                    assert_eq!(
                        ctx.indicator(self.1, &ind_hash, "ema").and_then(FieldValue::as_f64),
                        Some(1010.0)
                    );
                }
                let mut t = TargetPortfolio::new(ctx.decision_time());
                let q = if ctx.last_bar(self.2).is_some() { 1.5 } else { 1.0 };
                let _ = t.set_sleeve_qty(self.1, "s", q, ExecutionPreference::Taker);
                if let Some(b) = ctx.last_bar(self.1) {
                    let m = b.mark_close.unwrap_or(b.close);
                    let _ = t.set_stop_loss(self.1, StopLossHint::new(m * 0.9, true, true).expect("ok"));
                }
                t
            }
        }
        let mut delayed_frames = frames[..3].to_vec();
        let t2 = delayed_frames[2].bar.close_time;
        // Bar 0 delayed until Bar 2 (12:00 UTC)!
        delayed_frames[0].bar = ClosedBar::try_new_with_domain(
            ClosedBarInput {
                available_at: t2,
                ..*delayed_frames[0].bar
            },
            delayed_frames[0].bar.price_domain(),
        )
        .expect("delayed b0");
        // Bar 1 also carries auxiliary bar for instrument B delayed to t2, plus indicator available at t2.
        let aux_b = ClosedBar::try_new_with_domain(
            ClosedBarInput {
                instrument_id: inst_b,
                open_time: delayed_frames[1].bar.open_time,
                close_time: delayed_frames[1].bar.close_time,
                available_at: t2,
                ..*delayed_frames[1].bar
            },
            delayed_frames[1].bar.price_domain(),
        )
        .expect("aux b");
        delayed_frames[1].auxiliary_bars.push(aux_b);
        let f1_close = delayed_frames[1].bar.close_time;
        delayed_frames[1].indicators.push(TimedIndicatorOutput {
            instrument_id: inst_a,
            spec_hash: "3".repeat(64),
            as_of_time: f1_close,
            available_at: t2,
            output: IndicatorOutput::new().with("ema", FieldValue::F64(1010.0)),
        });

        let spy = erase_strategy(ClockSpyStrat(
            StrategySpec::new("clock-spy", 1, vec![inst_a, inst_b], vec![], BTreeMap::new()),
            inst_a,
            inst_b,
        ));
        let d_rcpt = issue_receipt(&trial_ledger, &gate_key, &spec.symbol, &delayed_frames, now).await;
        let d_bt = bt_engine
            .run_dyn_strategy(
                spy.as_ref(),
                &bt_req("spy", inst_a, spec.clone(), d_rcpt.clone(), delayed_frames.clone()),
                &trial_ledger,
                Some(TimestampUs(now)),
            )
            .await
            .expect("delayed bt");
        // Only 2 strictly monotonic decisions: [08:00, 12:00], and ZERO trade on bar 0 (04:00)!
        assert_eq!(d_bt.targets.len(), 2);
        assert_eq!(d_bt.targets[0].decision_time, delayed_frames[1].bar.close_time);
        assert_eq!(d_bt.targets[1].decision_time, delayed_frames[2].bar.close_time);
        assert_eq!(d_bt.report.steps[0].net_traded_qty, 0.0);
        // Decision 0 saw no inst_b (qty=1.0), decision 1 saw inst_b at t2 (qty=1.5)!
        assert_eq!(d_bt.targets[0].net_quantity(inst_a, 1000.0, 1.0, 100_000.0).expect("ok"), 1.0);
        assert_eq!(d_bt.targets[1].net_quantity(inst_a, 1000.0, 1.0, 100_000.0).expect("ok"), 1.5);

        // Paper-Sim & Paper-Venue produce bit-exact same delayed decisions!
        let mut d_sim = PaperSimEngine::with_clock(
            PaperSimConfig {
                workspace_id: WS,
                family_id: FAM.into(),
                arena_id: "arena-h2".into(),
                instrument_id: inst_a,
                instrument: spec.clone(),
                initial_cash: 100_000.0,
                collateral: None,
                lot_size: None,
            },
            gate_key.verifying_key(),
            Arc::new(FixedClock(now)),
        )
        .expect("d_sim");
        d_sim.register_candidate("spy", spy.clone()).expect("reg");
        d_sim
            .authorize_batch(
                &delayed_frames,
                &[],
                &ReceiptEnvelope { receipt: d_rcpt, allow_holdout_ceremony: false },
                &trial_ledger,
                Some(TimestampUs(now)),
            )
            .await
            .expect("auth d_sim");
        for f in &delayed_frames {
            d_sim.on_closed_bar(f, 0.0).expect("step");
        }
        assert_eq!(d_sim.candidate_target_digests("spy").expect("dig"), d_bt.target_digests);
        let d_pv = PaperVenueRunner::new(
            pv_cfg(inst_a, venue_rules(), 100_000.0, 2),
            Arc::new(InMemorySandboxVenue::new(
                "h2-sbx",
                SandboxEndpoint::parse("in-memory://sandbox/h2", true).expect("ep"),
                venue_rules(),
                SandboxFaults::default(),
            )),
        )
        .expect("d_pv")
        .run_replay(spy.as_ref(), &delayed_frames, Some(&d_bt.freeze_baseline().expect("ok")))
        .await
        .expect("d_pv run");
        assert_eq!(d_pv.target_digests(), d_bt.target_digests);

        // H7: Univariate L1, L2 (BBO spread), L3 (fee rate), and L4 (degradation) attribution tests!
        let strat_cfg = base_strategy_cfg(inst_a, "h7-base", 2, 4);
        let strat_main = erase_strategy(DualMaFundingStrategy::try_new(strat_cfg.clone()).expect("ok"));
        let h7_rcpt = issue_receipt(&trial_ledger, &gate_key, &spec.symbol, &frames, now).await;
        let h7_bt = bt_engine
            .run_dyn_strategy(
                strat_main.as_ref(),
                &bt_req("h7-cand", inst_a, spec.clone(), h7_rcpt.clone(), frames.clone()),
                &trial_ledger,
                Some(TimestampUs(now)),
            )
            .await
            .expect("h7 bt");
        let h7_bl = h7_bt.freeze_baseline().expect("h7 bl");

        // Helper to run univariate Paper-Sim perturbation against h7_bl.
        let run_h7 = |arena: &str,
                      live_spec: InstrumentSpec,
                      strat_live: Arc<dyn qdp_strategy::DynStrategy>,
                      use_wide_bbo: bool,
                      degrade_bar: Option<usize>| {
            let mut live_frames = frames.clone();
            if let Some(di) = degrade_bar {
                let d_ts = live_frames[di].bar.close_time;
                live_frames[di].degraded_signals.push(DegradedSignal {
                    instrument_id: inst_a,
                    observed_at: d_ts,
                    degraded: true,
                });
            }
            let (tl, gk, bl) = (trial_ledger.clone(), gate_key.clone(), h7_bl.clone());
            let arena = arena.to_owned();
            async move {
                let r = issue_receipt(&tl, &gk, &live_spec.symbol, &live_frames, now).await;
                let mut sim = PaperSimEngine::with_clock(
                    PaperSimConfig {
                        workspace_id: WS,
                        family_id: FAM.into(),
                        arena_id: arena,
                        instrument_id: inst_a,
                        instrument: live_spec,
                        initial_cash: 100_000.0,
                        collateral: None,
                        lot_size: None,
                    },
                    gk.verifying_key(),
                    Arc::new(FixedClock(now)),
                )
                .expect("sim");
                sim.register_candidate("c", strat_live).expect("ok");
                sim.bind_candidate_baseline("c", bl).expect("ok");
                let quotes: Vec<(i64, IntradayQuote)> = if use_wide_bbo {
                    live_frames
                        .iter()
                        .map(|f| {
                            (
                                f.tick.timestamp_us,
                                IntradayQuote {
                                    instrument_id: inst_a,
                                    observed_at: TimestampUs(f.bar.close_time.as_micros() - 1000),
                                    mark_price: f.tick.mark_price,
                                    bid_price: Some(f.tick.trade_price * 0.99),
                                    ask_price: Some(f.tick.trade_price * 1.01),
                                },
                            )
                        })
                        .collect()
                } else {
                    Vec::new()
                };
                sim.authorize_batch_with_quotes(
                    &live_frames,
                    &[],
                    &quotes,
                    &ReceiptEnvelope { receipt: r, allow_holdout_ceremony: false },
                    &tl,
                    Some(TimestampUs(now)),
                )
                .await
                .expect("ok");
                if !use_wide_bbo {
                    // Injecting an unauthorized execution BBO MUST be rejected by ReceiptGuard!
                    sim.on_intraday_quote(IntradayQuote {
                        instrument_id: inst_a,
                        observed_at: TimestampUs(live_frames[0].bar.close_time.as_micros() - 1000),
                        mark_price: live_frames[0].tick.mark_price,
                        bid_price: Some(live_frames[0].tick.trade_price * 0.98),
                        ask_price: Some(live_frames[0].tick.trade_price * 1.02),
                    })
                    .expect("ok");
                    assert!(matches!(
                        sim.on_closed_bar(&live_frames[0], 0.0),
                        Err(SimError::ReceiptGuard(_))
                    ));
                    // Restore mark-only quote (no execution BBO override).
                    sim.on_intraday_quote(IntradayQuote {
                        instrument_id: inst_a,
                        observed_at: TimestampUs(live_frames[0].bar.close_time.as_micros() - 1000),
                        mark_price: live_frames[0].tick.mark_price,
                        bid_price: None,
                        ask_price: None,
                    })
                    .expect("ok");
                }
                for (i, f) in live_frames.iter().enumerate() {
                    if use_wide_bbo {
                        sim.on_intraday_quote(quotes[i].1).expect("ok");
                    }
                    sim.on_closed_bar(f, 0.0).expect("ok");
                }
                let rep = sim.query_candidate_report("c").expect("ok");
                let mut sums = [0.0_f64; 4]; // [l1, l2, l3, l4]
                for d in &rep.drift_series {
                    let DriftAttribution::Bound { attr, .. } = &d.attribution else {
                        panic!("expected Bound attribution");
                    };
                    assert!(attr.conservation_passed);
                    sums[0] += attr.l1_signal_logic.abs();
                    sums[1] += attr.l2_execution_slippage.abs();
                    sums[2] += attr.l3_funding_and_carry.abs();
                    sums[3] += attr.l4_data_revision.abs();
                }
                sums
            }
        };

        // 1) Univariate BBO spread -> ONLY L2 > 0!
        let bbo_s = run_h7("h7-bbo", spec.clone(), strat_main.clone(), true, None).await;
        assert!(bbo_s[1] > 1e-6 && bbo_s[0] == 0.0 && bbo_s[2] == 0.0 && bbo_s[3] == 0.0, "{bbo_s:?}");
        // 2) Univariate fee rate -> ONLY L3 > 0!
        let hi_fee = InstrumentSpec { taker_fee_rate: 0.01, maker_fee_rate: 0.005, ..spec.clone() };
        let fee_s = run_h7("h7-fee", hi_fee, strat_main.clone(), false, None).await;
        assert!(fee_s[2] > 1e-6 && fee_s[0] == 0.0 && fee_s[1] == 0.0 && fee_s[3] == 0.0, "{fee_s:?}");
        // 3) Univariate degradation -> ONLY L4 > 0!
        let deg_s = run_h7("h7-deg", spec.clone(), strat_main.clone(), false, Some(8)).await;
        assert!(deg_s[3] > 1e-6 && deg_s[0] == 0.0 && deg_s[1] == 0.0 && deg_s[2] == 0.0, "{deg_s:?}");
        // 4) Univariate signal difference -> ONLY L1 > 0!
        let mut alt_cfg = strat_cfg;
        alt_cfg.trend_qty = 4.0;
        let strat_alt = erase_strategy(DualMaFundingStrategy::try_new(alt_cfg).expect("ok"));
        let sig_s = run_h7("h7-sig", spec.clone(), strat_alt, false, None).await;
        assert!(sig_s[0] > 1e-6 && sig_s[1] == 0.0 && sig_s[2] == 0.0 && sig_s[3] == 0.0, "{sig_s:?}");

        // M2: Multi-candidate mid-batch failure on candidate #2 + full-batch retry recovers
        // idempotently with EXACTLY 1 event per candidate in both TrialLedger and ShadowForwardLedger!
        let mut m2_sim = PaperSimEngine::with_clock(
            PaperSimConfig {
                workspace_id: WS,
                family_id: FAM.into(),
                arena_id: "arena-m2-idem".into(),
                instrument_id: inst_a,
                instrument: spec.clone(),
                initial_cash: 100_000.0,
                collateral: None,
                lot_size: None,
            },
            gate_key.verifying_key(),
            Arc::new(FixedClock(now)),
        )
        .expect("ok");
        for cid in ["cand-a", "cand-b", "cand-c"] {
            m2_sim.register_candidate(cid, strat_main.clone()).expect("ok");
        }
        let is_pg = store.backend_name() == "postgres";
        let add_fault_trigger = async |tbl: &str, trg: &str| {
            if is_pg {
                store
                    .execute_sql(&format!(
                        "CREATE OR REPLACE FUNCTION {trg}_fn() RETURNS trigger LANGUAGE plpgsql AS $$ \
                         BEGIN IF NEW.candidate_id = 'cand-b' THEN RAISE EXCEPTION 'simulated mid-batch fault'; END IF; \
                         RETURN NEW; END $$;"
                    ))
                    .await
                    .expect("ok");
                store
                    .execute_sql(&format!(
                        "CREATE TRIGGER {trg} BEFORE INSERT ON {tbl} FOR EACH ROW EXECUTE FUNCTION {trg}_fn();"
                    ))
                    .await
                    .expect("ok");
            } else {
                store
                    .execute_sql(&format!(
                        "CREATE TRIGGER {trg} BEFORE INSERT ON {tbl} WHEN NEW.candidate_id = 'cand-b' \
                         BEGIN SELECT RAISE(ABORT, 'simulated mid-batch fault'); END;"
                    ))
                    .await
                    .expect("ok");
            }
        };
        let drop_fault_trigger = async |tbl: &str, trg: &str| {
            if is_pg {
                store.execute_sql(&format!("DROP TRIGGER {trg} ON {tbl};")).await.expect("ok");
                store.execute_sql(&format!("DROP FUNCTION {trg}_fn();")).await.expect("ok");
            } else {
                store.execute_sql(&format!("DROP TRIGGER {trg};")).await.expect("ok");
            }
        };

        // Fail authorize_batch on cand-b after cand-a already committed -> clear fault -> retry!
        add_fault_trigger("access_trial_ledger", "trg_m2_fail_trial").await;
        let m2_rcpt = issue_receipt(&trial_ledger, &gate_key, &spec.symbol, &frames[..2], now).await;
        let m2_env = ReceiptEnvelope { receipt: m2_rcpt, allow_holdout_ceremony: false };
        assert!(
            m2_sim
                .authorize_batch(&frames[..2], &[], &m2_env, &trial_ledger, Some(TimestampUs(now)))
                .await
                .is_err()
        );
        drop_fault_trigger("access_trial_ledger", "trg_m2_fail_trial").await;
        let m2_commit = m2_sim
            .authorize_batch(&frames[..2], &[], &m2_env, &trial_ledger, Some(TimestampUs(now)))
            .await
            .expect("authorize_batch retry succeeds idempotently");
        assert_eq!(m2_commit.candidate_attempt_sha256s.len(), 3);
        let tl_entries = trial_ledger.list_entries(WS, FAM).await.expect("list tl");
        for cid in ["cand-a", "cand-b", "cand-c"] {
            let n = tl_entries
                .iter()
                .filter(|e| {
                    e.payload.get("arena_id").and_then(|v| v.as_str()) == Some("arena-m2-idem")
                        && e.candidate_id.as_deref() == Some(cid)
                })
                .count();
            assert_eq!(n, 1, "cand {cid} must have exactly 1 bt_attempt after retry");
        }

        m2_sim.on_closed_bar(&frames[0], 0.0).expect("ok");
        // Fail commit_ledger_snapshot on cand-b after cand-a committed -> clear fault -> retry!
        add_fault_trigger("shadow_forward_ledger", "trg_m2_fail_shadow").await;
        assert!(
            m2_sim
                .commit_ledger_snapshot(&shadow_ledger, Some(frames[0].bar.close_time))
                .await
                .is_err()
        );
        drop_fault_trigger("shadow_forward_ledger", "trg_m2_fail_shadow").await;
        let recovered = m2_sim
            .commit_ledger_snapshot(&shadow_ledger, Some(frames[0].bar.close_time))
            .await
            .expect("snapshot retry succeeds idempotently");
        assert_eq!(recovered.len(), 3);
        for cid in ["cand-a", "cand-b", "cand-c"] {
            let ch = shadow_ledger
                .verify_chain(WS, "arena-m2-idem", cid)
                .await
                .expect("valid chain");
            assert_eq!(ch.len(), 1, "cand {cid} must have exactly 1 snapshot after retry");
        }
    })
    .await;
}

#[tokio::test]
async fn h3_h4_h6_adversarial_stops_reconciliation_and_spot_gap_probes() {
    let inst = InstrumentId::from_canonical_key("sandbox:BTC-USDT-PERP");
    let frames = build_frames(inst, 16);

    // Audit line 52: lot_size = 1e-10, 15 lots open, readback 5 lots short -> MUST FAIL!
    struct TinyLotStrat(StrategySpec, InstrumentId);
    impl Strategy for TinyLotStrat {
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
            let _ = t.set_sleeve_qty(self.1, "tiny", 1.5e-9, ExecutionPreference::Taker);
            let m = ctx.last_bar(self.1).expect("ok").mark_close.expect("ok");
            let _ = t.set_stop_loss(self.1, StopLossHint::new(m * 0.9, true, true).expect("ok"));
            t
        }
    }
    let tiny_rules = VenueRules {
        lot_size: 1e-10,
        min_notional: 0.0,
        ..venue_rules()
    };
    let tiny_venue = Arc::new(InMemorySandboxVenue::new(
        "tiny-sbx",
        SandboxEndpoint::parse("in-memory://sandbox/tiny", true).expect("ok"),
        tiny_rules.clone(),
        SandboxFaults {
            stop_qty_shortfall: 5e-10,
            ..SandboxFaults::default()
        },
    ));
    let tiny_art = PaperVenueRunner::new(pv_cfg(inst, tiny_rules, 100_000.0, 2), tiny_venue)
        .expect("ok")
        .run_replay(
            erase_strategy(TinyLotStrat(
                StrategySpec::new("tiny-lot", 1, vec![inst], vec![], BTreeMap::new()),
                inst,
            ))
            .as_ref(),
            &frames[..4],
            None,
        )
        .await
        .expect("ok");
    assert_eq!(tiny_art.gate1_input().stop_orders_confirmed, 0);
    assert!(!tiny_art.stop_readback_failures().is_empty());

    // Audit line 53: Long position with short-side stop hint (is_long_stop_below=false) -> MUST FAIL!
    struct WrongSideStopStrat(StrategySpec, InstrumentId, bool);
    impl Strategy for WrongSideStopStrat {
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
            let _ = t.set_sleeve_qty(self.1, "long", 1.0, ExecutionPreference::Taker);
            let m = ctx.last_bar(self.1).expect("ok").mark_close.expect("ok");
            let sl = if self.2 {
                StopLossHint::new(m * 1.1, false, true).expect("ok")
            } else {
                StopLossHint::new(m * 0.9, true, false).expect("ok")
            };
            let _ = t.set_stop_loss(self.1, sl);
            t
        }
    }
    for wrong_dir in [true, false] {
        let v = Arc::new(InMemorySandboxVenue::new(
            "bad-stop-sbx",
            SandboxEndpoint::parse("in-memory://sandbox/bad-stop", true).expect("ok"),
            venue_rules(),
            SandboxFaults::default(),
        ));
        let art = PaperVenueRunner::new(pv_cfg(inst, venue_rules(), 100_000.0, 2), v)
            .expect("ok")
            .run_replay(
                erase_strategy(WrongSideStopStrat(
                    StrategySpec::new("bad-stop", 1, vec![inst], vec![], BTreeMap::new()),
                    inst,
                    wrong_dir,
                ))
                .as_ref(),
                &frames[..4],
                None,
            )
            .await
            .expect("ok");
        assert_eq!(art.gate1_input().stop_orders_confirmed, 0);
        assert!(!art.stop_readback_failures().is_empty());
    }

    // Audit line 54: Alternating open/flat with cancel_stops_noop + 1 unexpected open order -> CAUGHT!
    struct AltFlatStrat(StrategySpec, InstrumentId);
    impl Strategy for AltFlatStrat {
        type State = u64;
        fn spec(&self) -> &StrategySpec {
            &self.0
        }
        fn init_state(&self) -> u64 {
            0
        }
        fn on_bar(&self, st: &mut u64, ctx: &dyn DecisionCtx) -> TargetPortfolio {
            let open = (*st).is_multiple_of(2);
            *st += 1;
            let mut t = TargetPortfolio::new(ctx.decision_time());
            let _ = t.set_sleeve_qty(
                self.1,
                "alt",
                if open { 1.0 } else { 0.0 },
                ExecutionPreference::Taker,
            );
            if open {
                let m = ctx.last_bar(self.1).expect("ok").mark_close.expect("ok");
                let _ =
                    t.set_stop_loss(self.1, StopLossHint::new(m * 0.9, true, true).expect("ok"));
            }
            t
        }
    }
    let noop_venue = Arc::new(InMemorySandboxVenue::new(
        "noop-sbx",
        SandboxEndpoint::parse("in-memory://sandbox/noop", true).expect("ok"),
        venue_rules(),
        SandboxFaults {
            cancel_stops_noop: true,
            extra_open_orders: vec![VenueFill {
                order_id: "rogue-open-1".into(),
                symbol: "BTC-USDT-PERP".into(),
                signed_qty: 0.5,
                fill_price: 1000.0,
                fee_paid: 0.0,
                timestamp_us: BASE_TS,
            }],
            ..SandboxFaults::default()
        },
    ));
    let noop_art = PaperVenueRunner::new(pv_cfg(inst, venue_rules(), 100_000.0, 2), noop_venue)
        .expect("ok")
        .run_replay(
            erase_strategy(AltFlatStrat(
                StrategySpec::new("alt-flat", 1, vec![inst], vec![], BTreeMap::new()),
                inst,
            ))
            .as_ref(),
            &frames[..6],
            None,
        )
        .await
        .expect("ok");
    assert!(!noop_art.stop_readback_failures().is_empty());
    assert!(
        noop_art
            .reconciliation_diffs()
            .iter()
            .any(|d| d.kind == "residual_active_stop")
    );
    assert!(
        noop_art
            .reconciliation_diffs()
            .iter()
            .any(|d| d.kind == "unexpected_open_order")
    );

    // Audit line 55: Pre-existing position in another symbol (SOL-USDT-PERP qty=3.0) + duplicate row, page_size=1 -> CAUGHT!
    let extra_pos_venue = Arc::new(InMemorySandboxVenue::new(
        "extra-pos-sbx",
        SandboxEndpoint::parse("in-memory://sandbox/extra-pos", true).expect("ok"),
        venue_rules(),
        SandboxFaults {
            extra_positions: BTreeMap::from([("SOL-USDT-PERP".into(), 3.0)]),
            duplicate_position_row: true,
            ..SandboxFaults::default()
        },
    ));
    let extra_art =
        PaperVenueRunner::new(pv_cfg(inst, venue_rules(), 100_000.0, 1), extra_pos_venue)
            .expect("ok")
            .run_replay(
                erase_strategy(AltFlatStrat(
                    StrategySpec::new("alt-flat", 1, vec![inst], vec![], BTreeMap::new()),
                    inst,
                ))
                .as_ref(),
                &frames[..2],
                None,
            )
            .await
            .expect("ok");
    assert!(
        extra_art
            .reconciliation_diffs()
            .iter()
            .any(|d| d.kind == "unexpected_symbol_position")
    );
    assert!(
        extra_art
            .reconciliation_diffs()
            .iter()
            .any(|d| d.kind == "duplicate_position_row")
    );

    // H6: Spot observation gap (> max_allowed_gap_us) flagged by Gate 1!
    let spot_rules = VenueRules {
        symbol: "BTC-USDT".into(),
        mode: AssetMode::Spot,
        funding_interval_h: 0,
        ..venue_rules()
    };
    let mut gapped = vec![frames[0].clone(), frames[1].clone()];
    gapped[1].bar = ClosedBar::try_new_with_domain(
        ClosedBarInput {
            open_time: TimestampUs(BASE_TS + 15 * DAY_US),
            close_time: TimestampUs(BASE_TS + 15 * DAY_US + BAR_US),
            available_at: TimestampUs(BASE_TS + 15 * DAY_US + BAR_US),
            ..*gapped[1].bar
        },
        gapped[1].bar.price_domain(),
    )
    .expect("ok");
    gapped[1].tick.timestamp_us = gapped[1].bar.close_time.as_micros();
    let spot_venue = Arc::new(InMemorySandboxVenue::new(
        "spot-gap-sbx",
        SandboxEndpoint::parse("in-memory://sandbox/spot-gap", true).expect("ok"),
        spot_rules.clone(),
        SandboxFaults::default(),
    ));
    let gap_art = PaperVenueRunner::new(pv_cfg(inst, spot_rules, 100_000.0, 2), spot_venue)
        .expect("ok")
        .run_replay(
            erase_strategy(AltFlatStrat(
                StrategySpec::new("spot-gap", 1, vec![inst], vec![], BTreeMap::new()),
                inst,
            ))
            .as_ref(),
            &gapped,
            None,
        )
        .await
        .expect("ok");
    assert!(
        gap_art.gate1_input().max_observation_gap_us > gap_art.gate1_input().max_allowed_gap_us
    );
}

#[tokio::test]
async fn codex_r6_intermediate_accounting_missing_baseline_and_dual_ma_dedup() {
    let inst = InstrumentId(61);
    let spec = perp_spec();
    let mut frames = build_frames(inst, 4);
    let mid_ts = TimestampUs(frames[1].bar.open_time.as_micros() + BAR_US / 4);
    let aux_bar = ClosedBar::try_new_with_domain(
        ClosedBarInput {
            instrument_id: InstrumentId(99),
            open_time: frames[1].bar.open_time,
            close_time: mid_ts,
            available_at: mid_ts,
            open: 100.0,
            high: 100.0,
            low: 100.0,
            close: 100.0,
            volume: 1.0,
            turnover: None,
            mark_close: Some(100.0),
            funding_rate: None,
        },
        frames[1].bar.price_domain(),
    )
    .expect("ok");
    frames[1].auxiliary_bars.push(aux_bar);
    frames[1].tick.mark_price = frames[0].tick.mark_price * 1.5;
    frames[1].tick.mark_high = frames[1].tick.mark_price;
    frames[1].tick.trade_price = frames[1].tick.mark_price;
    frames[1].tick.trade_high = frames[1].tick.trade_price;
    frames[1].bar = ClosedBar::try_new_with_domain(
        ClosedBarInput {
            close: frames[1].tick.trade_price,
            high: frames[1].tick.trade_price,
            mark_close: Some(frames[1].tick.mark_price),
            ..*frames[1].bar
        },
        frames[1].bar.price_domain(),
    )
    .expect("ok");

    let seen_eq = Arc::new(std::sync::Mutex::new(Vec::<(i64, f64)>::new()));
    struct SpyStrat(
        StrategySpec,
        InstrumentId,
        Arc<std::sync::Mutex<Vec<(i64, f64)>>>,
    );
    impl Strategy for SpyStrat {
        type State = ();
        fn spec(&self) -> &StrategySpec {
            &self.0
        }
        fn init_state(&self) {}
        fn on_bar(&self, _: &mut (), ctx: &dyn DecisionCtx) -> TargetPortfolio {
            self.2.lock().expect("ok").push((
                ctx.decision_time().as_micros(),
                ctx.portfolio().total_equity,
            ));
            let mut t = TargetPortfolio::new(ctx.decision_time());
            let _ = t.set_sleeve_qty(self.1, "s", 1.0, ExecutionPreference::Taker);
            t
        }
    }
    let store = CatalogStore::connect("sqlite::memory:").await.expect("ok");
    store.run_migrations().await.expect("ok");
    store
        .apply_migrations(&QUANT_APPS_MIGRATIONS)
        .await
        .expect("ok");
    let trial_ledger = TrialLedger::new(store.clone());
    let gate_key = SigningKey::from_bytes(&[73u8; 32]);
    let now = frames[3].tick.timestamp_us + 1000;
    let rcpt = issue_receipt(&trial_ledger, &gate_key, &spec.symbol, &frames[..3], now).await;
    let bt_engine = BacktestEngine::with_clock(gate_key.verifying_key(), Arc::new(FixedClock(now)));
    let spy = SpyStrat(
        StrategySpec::new("spy-pre-mtm", 1, vec![inst], vec![], BTreeMap::new()),
        inst,
        Arc::clone(&seen_eq),
    );
    let out = bt_engine
        .run_strategy(
            spy,
            &bt_req(
                "cand-pre-mtm",
                inst,
                spec.clone(),
                rcpt,
                frames[..3].to_vec(),
            ),
            &trial_ledger,
            Some(TimestampUs(now)),
        )
        .await
        .expect("ok");
    let obs = seen_eq.lock().expect("ok").clone();
    assert_eq!(obs.len(), 4);
    assert_eq!(obs[1].0, mid_ts.as_micros());
    assert!(
        (obs[1].1 - obs[0].1).abs() < 50.0,
        "mid-bar decision leaked post-begin_bar MTM: {obs:?}"
    );
    assert!(
        obs[2].1 > obs[1].1 + 400.0,
        "bar-close decision should see bar-1 MTM: {obs:?}"
    );

    // P2: Missing baseline timestamp keeps counterfactual auth aligned, stays Unbound until
    // return intervals re-align, and supports binding baseline after authorize_batch.
    let bl = out.freeze_baseline().expect("ok");
    let mut sim_frames = build_frames(inst, 4);
    sim_frames[0] = frames[0].clone();
    sim_frames[1].tick.timestamp_us = frames[0].tick.timestamp_us + BAR_US / 2;
    sim_frames[1].bar = ClosedBar::try_new_with_domain(
        ClosedBarInput {
            open_time: frames[0].bar.close_time,
            close_time: TimestampUs(sim_frames[1].tick.timestamp_us),
            available_at: TimestampUs(sim_frames[1].tick.timestamp_us),
            ..*sim_frames[1].bar
        },
        sim_frames[1].bar.price_domain(),
    )
    .expect("ok");
    sim_frames[2] = frames[1].clone();
    sim_frames[2].auxiliary_bars.clear();
    sim_frames[3] = frames[2].clone();
    let sim_rcpt = issue_receipt(&trial_ledger, &gate_key, &spec.symbol, &sim_frames, now).await;
    let mut sim = PaperSimEngine::with_clock(
        PaperSimConfig {
            workspace_id: WS,
            family_id: FAM.into(),
            arena_id: "r6-cf-align".into(),
            instrument_id: inst,
            instrument: spec.clone(),
            initial_cash: 100_000.0,
            collateral: None,
            lot_size: None,
        },
        gate_key.verifying_key(),
        Arc::new(FixedClock(now)),
    )
    .expect("ok");
    let strat_cfg = base_strategy_cfg(inst, "r6-cf", 2, 3);
    sim.register_candidate(
        "cand-cf",
        erase_strategy(DualMaFundingStrategy::try_new(strat_cfg.clone()).expect("ok")),
    )
    .expect("ok");
    let _ = sim
        .authorize_batch(
            &sim_frames,
            &[],
            &ReceiptEnvelope {
                receipt: sim_rcpt,
                allow_holdout_ceremony: false,
            },
            &trial_ledger,
            Some(TimestampUs(now)),
        )
        .await
        .expect("ok");
    // Bind baseline AFTER authorize_batch (before first frame): cf_tracks must initialize cleanly.
    sim.bind_candidate_baseline("cand-cf", bl).expect("ok");
    for f in &sim_frames {
        sim.on_closed_bar(f, 0.0).expect("aligned cf");
    }
    let rep = sim.query_candidate_report("cand-cf").expect("ok");
    assert!(matches!(
        rep.drift_series[0].attribution,
        DriftAttribution::Bound { .. }
    ));
    assert!(matches!(
        rep.drift_series[1].attribution,
        DriftAttribution::Unbound { .. }
    ));
    assert!(matches!(
        rep.drift_series[2].attribution,
        DriftAttribution::Unbound { .. }
    ));
    assert!(matches!(
        rep.drift_series[3].attribution,
        DriftAttribution::Bound { .. }
    ));

    // P2 #6: DualMaFundingStrategy does not double-fold EMAs on repeated decision for same bar close_time.
    let strat = DualMaFundingStrategy::try_new(strat_cfg).expect("ok");
    let mut s_state = strat.init_state();
    let mut sched = qdp_bt::CausalFrameScheduler::new();
    let _ = sched.ingest_and_drain_due(&frames[0]);
    let pf = PortfolioSnapshot::empty(frames[0].bar.close_time, 100_000.0).expect("ok");
    let c1 = sched
        .build_ctx(frames[0].bar.close_time, pf.clone())
        .expect("ok");
    let _ = strat.on_bar(&mut s_state, &c1);
    let c2 = sched
        .build_ctx(TimestampUs(frames[0].bar.close_time.as_micros() + 1000), pf)
        .expect("ok");
    let _ = strat.on_bar(&mut s_state, &c2);
    assert_eq!(s_state.bars_seen, 1);
}
