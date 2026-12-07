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
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use arrow::array::{Float64Array, Int64Array, RecordBatch, StringArray, TimestampMicrosecondArray};
use arrow::datatypes::{DataType, Field, Schema as ArrowSchema, TimeUnit};
use async_trait::async_trait;
use datafusion::datasource::MemTable;
use ed25519_dalek::SigningKey;
use qdp_access::{
    AccessGateway, AccessRequestContext, AttestedInputRow, GatewayConfig, HoldoutUnlockToken,
    MarketSliceCoverage, ReadReceiptClaim, ReadReceiptV2, TrialLedger, attested_bars_sha256,
    attested_input_rows_sha256, canonical_json_string, sha256_hex,
};
use qdp_bt::engine::{accounting_config_digest_sha256, verify_slice_receipt};
use qdp_bt::{
    AccountingStepper, AssetMode, BacktestConfig, BacktestEngine, BacktestError, CashFlowEvent,
    Clock, FixedClock, FrozenBacktestBaseline, InstrumentSpec, MarginTier, MarketTick,
    ReceiptEnvelope, StrategyBacktestRequest, StrategyBarFrame, StrategyInputReceipts,
    build_frame_ctx, closed_bar_to_attested, strategy_runner::target_trace_sha256,
    timed_indicator_to_attested,
};
use qdp_catalog::{
    AccessClass, CatalogDbConfig, CatalogStore, InstrumentVersion, ObjectStoreResolver, TableOwner,
};
use qdp_core::{ClosedBar, ClosedBarInput, InstrumentId, LicenseClass, PriceDomain, TimestampUs};
use qdp_indicators::{FieldValue, IndicatorOutput};
use qdp_query::{QueryEngine, QueryEngineConfig};
use qdp_sim::{
    AuditRunMeta, ClockSource, DEFAULT_MAX_OBSERVATION_GAP_US, DriftAttribution, ExecutionMedium,
    ExecutionMode, Gate1DiagnosticConfig, Gate1DiagnosticEvaluator, Gate1Evaluator,
    Gate1FailureReason, GuardedBboBatch, InMemorySandboxVenue, IntradayQuote, MarkStopOrder,
    MarkStopRequest, OrderPlanDisposition, PaginatedPage, PaperSimConfig, PaperSimEngine,
    PaperVenueConfig, PaperVenueRunArtifact, PaperVenueRunner, QUANT_APPS_MIGRATIONS,
    RemoteAdapterSessionProof, RemoteMediumSeal, SandboxEndpoint, SandboxFaults,
    SandboxVenueAdapter, ShadowForwardLedger, ShadowLedgerWrite, SignedSandboxObservation,
    SimError, TrustedSandboxObserver, VenueFill, VenueOrderAck, VenueOrderRequest, VenueResource,
    VenueRules, compare_target_signals, issue_remote_medium_seal, net_and_quantize_order,
    record_sandbox_observation, register_trusted_sandbox_observer, round_down_lot_size,
    verify_shadow_chain,
};
use qdp_strategy::{
    DecisionCtx, DegradedSignal, DualMaFundingConfig, DualMaFundingStrategy, ExecutionPreference,
    PortfolioSnapshot, StopLossHint, Strategy, StrategySpec, TargetPortfolio, TimedIndicatorOutput,
    erase_strategy,
};
use qdp_trial_judge::{
    CandidateEvaluationInput, JudgeConfig, JudgeError, LordPlusPlus, ReceiptAttestation,
    TrialJudge, verify_proof_bundle,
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
    fn is_in_memory_fixture(&self) -> bool {
        self.0.is_in_memory_fixture()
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

struct VerifiedRemoteAdapter(InMemorySandboxVenue, OnceLock<RemoteMediumSeal>);
#[async_trait]
impl SandboxVenueAdapter for VerifiedRemoteAdapter {
    fn endpoint(&self) -> &SandboxEndpoint {
        self.0.endpoint()
    }
    fn venue_name(&self) -> &str {
        self.0.venue_name()
    }
    fn is_live_sandbox_adapter(&self) -> bool {
        true
    }
    fn execution_medium(&self) -> ExecutionMedium {
        ExecutionMedium::RemoteExchangeSandbox
    }
    fn remote_medium_seal(&self) -> Option<RemoteMediumSeal> {
        self.1.get().cloned()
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
        s: &str,
        mh: f64,
        ml: f64,
        pm: f64,
        c: f64,
        tp: f64,
        ts: i64,
    ) -> Result<Vec<VenueFill>, SimError> {
        self.0.evaluate_mark_stops(s, mh, ml, pm, c, tp, ts).await
    }
    async fn evaluate_liquidation(
        &self,
        s: &str,
        cm: f64,
        rm: f64,
        c: f64,
        tp: f64,
        ts: i64,
    ) -> Result<Option<VenueFill>, SimError> {
        self.0.evaluate_liquidation(s, cm, rm, c, tp, ts).await
    }
    async fn list_page(
        &self,
        r: VenueResource,
        s: Option<&str>,
        cur: Option<&str>,
        lim: usize,
    ) -> Result<PaginatedPage<serde_json::Value>, SimError> {
        self.0.list_page(r, s, cur, lim).await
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

async fn issue_inputs(
    ledger: &TrialLedger,
    sk: &SigningKey,
    sym: &str,
    frames: &[StrategyBarFrame],
    now: i64,
) -> StrategyInputReceipts {
    let bc = &["symbol", "open", "close", "volume", "available_at"][..];
    let ic = &["symbol", "spec_hash", "output_sha256", "available_at"][..];
    let (mut pri, mut aux, mut ind) = (Vec::new(), Vec::new(), Vec::new());
    for f in frames {
        pri.push(closed_bar_to_attested(&f.bar));
        aux.extend(f.auxiliary_bars.iter().map(closed_bar_to_attested));
        ind.extend(f.indicators.iter().map(timed_indicator_to_attested));
    }
    let mut mk = Vec::new();
    for (rows, cols) in [(pri, bc), (aux, bc), (ind, ic)] {
        if rows.is_empty() {
            mk.push(None);
            continue;
        }
        let mut w = [i64::MAX, i64::MIN, i64::MIN];
        for r in &rows {
            let (t, a) = match r {
                AttestedInputRow::Bar(_, t, _, _, _) => (t[1], t[2]),
                AttestedInputRow::Indicator(_, t, _, _) => (t[0], t[1]),
            };
            w = [w[0].min(t), w[1].max(t), w[2].max(a)];
        }
        let mut c = issue_receipt(ledger, sk, sym, &frames[..1], now)
            .await
            .claim;
        c.projected_columns = BTreeMap::from([(
            "market.bars".into(),
            cols.iter().map(|s| (*s).into()).collect(),
        )]);
        c.effective_cutoff_us = Some(w[2].max(now) + DAY_US);
        let cov = c.coverage.as_mut().expect("cov");
        (
            cov.min_event_time_us,
            cov.max_event_time_us,
            cov.max_available_at_us,
        ) = (w[0], w[1], w[2]);
        (cov.rows_scanned, cov.bars_sha256) = (
            rows.len() as u64,
            attested_input_rows_sha256(&rows).expect("d"),
        );
        let val = serde_json::to_value(&c).expect("v");
        let dg = vec![
            sha256_hex(canonical_json_string(&val).expect("c").as_bytes()),
            c.public_claim_sha256().expect("p"),
        ];
        let e = ledger
            .append(
                (WS, FAM, "read_receipt"),
                val,
                dg,
                Some(TimestampUs(now - 10)),
            )
            .await
            .expect("a");
        let receipt = ReadReceiptV2::sign(c, e.seq, Some(e.entry_sha256), sk).expect("s");
        mk.push(Some(ReceiptEnvelope {
            receipt,
            allow_holdout_ceremony: false,
        }));
    }
    StrategyInputReceipts {
        primary_bars: mk[0].clone(),
        auxiliary_bars: mk[1].clone(),
        indicators: mk[2].clone(),
    }
}

struct PvAuth {
    vk: ed25519_dalek::VerifyingKey,
    rcpt: ReceiptEnvelope,
    ins: StrategyInputReceipts,
    tl: TrialLedger,
    now: i64,
}
impl PvAuth {
    async fn issue(
        tl: &TrialLedger,
        sk: &SigningKey,
        sym: &str,
        fs: &[StrategyBarFrame],
        now: i64,
    ) -> Self {
        let rcpt = ReceiptEnvelope {
            receipt: issue_receipt(tl, sk, sym, fs, now).await,
            allow_holdout_ceremony: false,
        };
        let ins = issue_inputs(tl, sk, sym, fs, now).await;
        Self {
            vk: sk.verifying_key(),
            rcpt,
            ins,
            tl: tl.clone(),
            now,
        }
    }
    fn m<'a>(&'a self, cid: &'a str) -> qdp_sim::paper_venue::PaperVenueMetering<'a> {
        qdp_sim::paper_venue::PaperVenueMetering {
            workspace_id: WS,
            family_id: FAM,
            candidate_id: cid,
            trial_id: None,
            gate_vk: &self.vk,
            receipt: &self.rcpt,
            input_receipts: &self.ins,
            ledger: &self.tl,
            clock: Arc::new(FixedClock(self.now)),
            at: Some(TimestampUs(self.now)),
        }
    }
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
    input_receipts: StrategyInputReceipts,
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
        input_receipts,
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
        let inputs = issue_inputs(&trial_ledger, &gate_key, &spec.symbol, &frames, now).await;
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
                &bt_req(
                    "cand-00",
                    inst,
                    spec.clone(),
                    bad_receipt,
                    inputs.clone(),
                    frames.clone(),
                ),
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
                    inputs.clone(),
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
        sim.bind_candidate_baseline("cand-00", baseline.clone(), &trial_ledger)
            .await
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
            .authorize_batch_with_inputs(
                &frames,
                &[],
                None,
                &inputs,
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
        let pva_880 = PvAuth::issue(&trial_ledger, &gate_key, &spec.symbol, &frames, now).await;
        let venue_out = venue_runner
            .run_replay(
                champion_venue.as_ref(),
                &frames,
                Some(&baseline),
                &pva_880.m("cand-00"),
            )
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
        let trial_ledger = TrialLedger::new(store.clone());
        let gate_key = SigningKey::from_bytes(&[7u8; 32]);
        let sh_now = stop_frames.last().expect("l").tick.timestamp_us + 1000;
        let sh_pva = PvAuth::issue(
            &trial_ledger,
            &gate_key,
            "BTC-USDT-PERP",
            &stop_frames,
            sh_now,
        )
        .await;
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
                &sh_pva.m("stop-hit"),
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
        let shadow_ledger = ShadowForwardLedger::new(store.clone());
        let now = frames.last().expect("last").tick.timestamp_us + 1000;
        let bt_engine =
            BacktestEngine::with_clock(gate_key.verifying_key(), Arc::new(FixedClock(now)));
        let rcpt = issue_receipt(&trial_ledger, &gate_key, "BTC-USDT-PERP", &frames, now).await;
        let inps = issue_inputs(&trial_ledger, &gate_key, "BTC-USDT-PERP", &frames, now).await;
        let g1_pva = PvAuth::issue(&trial_ledger, &gate_key, "BTC-USDT-PERP", &frames, now).await;
        let bt_out = bt_engine
            .run_dyn_strategy(
                strat.as_ref(),
                &bt_req("gate1-cand", inst, perp_spec(), rcpt, inps, frames.clone()),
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
                    &g1_pva.m("gate1-cand"),
                )
                .await
                .is_err()
        );
        let replay_art = replay_runner
            .run_replay(
                strat.as_ref(),
                &frames,
                Some(&baseline),
                &g1_pva.m("gate1-cand"),
            )
            .await
            .expect("replay");
        assert_eq!(
            replay_art.execution_mode(),
            ExecutionMode::DeterministicReplay
        );
        let replay_v = evaluator
            .evaluate_simulated(store, &baseline, &replay_art)
            .await
            .expect("eval replay");
        assert!(!replay_v.simulated_passed && !replay_v.is_promotion_eligible);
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
            .run_burn_in(
                strat.as_ref(),
                &frames,
                &baseline,
                &FixedClock(now),
                &g1_pva.m("gate1-cand"),
            )
            .await
            .expect("fast burn-in");
        let fast_v = evaluator
            .evaluate_simulated(store, &baseline, &fast_art)
            .await
            .expect("eval fast");
        assert!(!fast_v.simulated_passed && !fast_v.is_promotion_eligible);
        assert!(
            fast_v
                .failure_reasons
                .iter()
                .any(|r| matches!(r, Gate1FailureReason::InsufficientDuration { .. }))
        );

        // Positive Gate 1: local memory harness + synthetic clock (even with remote URL) yields
        // SimulatedPass only and is REJECTED by official promotion; official promotion succeeds
        // only against a CatalogStore-registered trusted observer + persisted remote observation.
        let obs_signer = SigningKey::from_bytes(&[11u8; 32]);
        let remote_ep =
            SandboxEndpoint::parse("https://testnet.binancefuture.com", true).expect("ep");
        register_trusted_sandbox_observer(
            store,
            &TrustedSandboxObserver {
                workspace_id: WS,
                venue_name: "demo-sandbox".into(),
                sandbox_endpoint: remote_ep.as_str().into(),
                observer_id: "obs-demo-1".into(),
                verifying_key_hex: hex::encode(obs_signer.verifying_key().to_bytes()),
            },
        )
        .await
        .expect("reg obs");
        let ok_venue = Arc::new(LiveSandboxHarness(InMemorySandboxVenue::new(
            "demo-sandbox",
            remote_ep.clone(),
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
                &g1_pva.m("gate1-cand"),
            )
            .await
            .expect("burn-in");
        assert_eq!(ok_art.execution_medium(), ExecutionMedium::LocalInMemory);
        assert_eq!(ok_art.clock_source(), ClockSource::Synthetic);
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
        // Local memory artifact with remote URL MUST be rejected by official promotion!
        assert!(matches!(
            evaluator
                .evaluate_and_persist_promotion(
                    store,
                    &shadow_ledger,
                    &baseline,
                    &ok_art,
                    "gate1-pass-001",
                )
                .await,
            Err(SimError::LiveEndpointRejected(_))
        ));
        let ok_remote_art = as_remote_observer_artifact(&ok_art);
        let ok_obs = sign_obs(
            &obs_signer,
            "obs-demo-1",
            "gate1-pass-001",
            &baseline,
            &ok_remote_art,
        );
        record_sandbox_observation(store, &ok_obs)
            .await
            .expect("rec obs");
        let pass_v = evaluator
            .evaluate_and_persist_promotion(
                store,
                &shadow_ledger,
                &baseline,
                &ok_remote_art,
                "gate1-pass-001",
            )
            .await
            .expect("persist pass");
        assert!(pass_v.passed);
        assert!(pass_v.promotion_certificate.is_some());

        // Negative A: Drop stop readback -> Gate 1 blocks 100%.
        let stop_fault_venue = Arc::new(LiveSandboxHarness(InMemorySandboxVenue::new(
            "demo-sandbox",
            remote_ep,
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
                    &g1_pva.m("gate1-cand"),
                )
                .await
                .expect("stop fault");
        let stop_remote_art = as_remote_observer_artifact(&stop_art);
        let stop_obs = sign_obs(
            &obs_signer,
            "obs-demo-1",
            "gate1-fail-stop",
            &baseline,
            &stop_remote_art,
        );
        record_sandbox_observation(store, &stop_obs)
            .await
            .expect("rec stop obs");
        let stop_blocked = evaluator
            .evaluate_and_persist_promotion(
                store,
                &shadow_ledger,
                &baseline,
                &stop_remote_art,
                "gate1-fail-stop",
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
                    &g1_pva.m("gate1-cand"),
                )
                .await
                .expect("drift");
        let drift_v = evaluator
            .evaluate_simulated(store, &baseline, &drift_art)
            .await
            .expect("eval drift");
        assert!(!drift_v.simulated_passed && !drift_v.is_promotion_eligible);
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
        let cfg_dig = accounting_config_digest_sha256(&spec, 100_000.0, None).expect("cfg");
        let batch_dig = "d".repeat(64);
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
                    &cfg_dig,
                    &batch_dig,
                    &trial_ledger,
                    Some(TimestampUs(now)),
                )
                .await,
            Err(BacktestError::ReceiptGuard(_))
        ));
        let real_rcpt_sha = rcpt_2.ledger_entry_sha256.clone().expect("r_sha");
        let auth = bt_engine
            .authorize_forward_attempt(
                WS,
                FAM,
                "ext-cand",
                "ext-trial-ok",
                (&spec.symbol, spec.mode),
                &[frames[0].tick.clone(), frames[1].tick.clone()],
                &ReceiptEnvelope { receipt: rcpt_2, allow_holdout_ceremony: false },
                &cfg_dig,
                &batch_dig,
                &trial_ledger,
                Some(TimestampUs(now)),
            )
            .await
            .expect("valid auth");
        let entries = trial_ledger.list_entries(WS, FAM).await.expect("list");
        let att = entries
            .iter()
            .find(|e| e.entry_sha256 == auth.attempt_ledger_entry_sha256())
            .expect("bt_attempt");
        assert_eq!(att.payload["receipt_entry_sha256"], real_rcpt_sha);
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
        let d_inps = issue_inputs(&trial_ledger, &gate_key, &spec.symbol, &delayed_frames, now).await;
        let d_bt = bt_engine
            .run_dyn_strategy(
                spy.as_ref(),
                &bt_req("spy", inst_a, spec.clone(), d_rcpt.clone(), d_inps.clone(), delayed_frames.clone()),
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
            .authorize_batch_with_inputs(
                &delayed_frames,
                &[],
                None,
                &d_inps,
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
        let d_pva = PvAuth::issue(&trial_ledger, &gate_key, &spec.symbol, &delayed_frames, now).await;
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
        .run_replay(spy.as_ref(), &delayed_frames, Some(&d_bt.freeze_baseline().expect("ok")), &d_pva.m("spy"))
        .await
        .expect("d_pv run");
        assert_eq!(d_pv.target_digests(), d_bt.target_digests);

        // H7: Univariate L1, L2 (BBO spread), L3 (fee rate), and L4 (degradation) attribution tests!
        let strat_cfg = base_strategy_cfg(inst_a, "h7-base", 2, 4);
        let strat_main = erase_strategy(DualMaFundingStrategy::try_new(strat_cfg.clone()).expect("ok"));
        let h7_rcpt = issue_receipt(&trial_ledger, &gate_key, &spec.symbol, &frames, now).await;
        let h7_inps = issue_inputs(&trial_ledger, &gate_key, &spec.symbol, &frames, now).await;
        let h7_bt = bt_engine
            .run_dyn_strategy(
                strat_main.as_ref(),
                &bt_req("h7-cand", inst_a, spec.clone(), h7_rcpt.clone(), h7_inps, frames.clone()),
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
            let (tl, gk, bl, bl_s) = (
                trial_ledger.clone(),
                gate_key.clone(),
                h7_bl.clone(),
                strat_main.clone(),
            );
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
                sim.bind_candidate_baseline_with_strategy("c", bl, Some(bl_s), &tl)
                    .await
                    .expect("ok");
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
                let bbo_batch = if quotes.is_empty() {
                    None
                } else {
                    Some(
                        export_bbo_via_gateway(
                            store, &gk, WS, FAM, "BTC-USDT-PERP", inst_a, &quotes, now,
                            Some(now + DAY_US),
                        )
                        .await
                        .expect("gw bbo"),
                    )
                };
                let li = issue_inputs(&tl, &gk, "BTC-USDT-PERP", &live_frames, now).await;
                sim.authorize_batch_with_inputs(
                    &live_frames,
                    &[],
                    bbo_batch.as_ref(),
                    &li,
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
        // 5) Univariate live half-spread/slippage -> ONLY L2 > 0!
        let hi_slip = InstrumentSpec { half_spread_bps: 25.0, slippage_bps: 50.0, ..spec.clone() };
        let slip_s = run_h7("h7-slip", hi_slip, strat_main.clone(), false, None).await;
        assert!(slip_s[1] > 1e-6 && slip_s[0] == 0.0 && slip_s[2] == 0.0 && slip_s[3] == 0.0, "{slip_s:?}");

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
        let m2_inps = issue_inputs(&trial_ledger, &gate_key, &spec.symbol, &frames[..2], now).await;
        let m2_env = ReceiptEnvelope { receipt: m2_rcpt, allow_holdout_ceremony: false };
        assert!(
            m2_sim
                .authorize_batch_with_inputs(&frames[..2], &[], None, &m2_inps, &m2_env, &trial_ledger, Some(TimestampUs(now)))
                .await
                .is_err()
        );
        drop_fault_trigger("access_trial_ledger", "trg_m2_fail_trial").await;
        let m2_commit = m2_sim
            .authorize_batch_with_inputs(&frames[..2], &[], None, &m2_inps, &m2_env, &trial_ledger, Some(TimestampUs(now)))
            .await
            .expect("authorize_batch retry succeeds idempotently");
        assert_eq!(m2_commit.candidate_attempt_sha256s.len(), 3);
        let tl_entries = trial_ledger.list_entries(WS, FAM).await.expect("list tl");
        for cid in ["cand-a", "cand-b", "cand-c"] {
            let n = tl_entries
                .iter()
                .filter(|e| {
                    e.payload["phase"] == "bt_attempt" && e.candidate_id.as_deref() == Some(cid)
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
    let tmp_d = TempDir::new().expect("t");
    let st = CatalogStore::connect(&format!(
        "sqlite://{}?mode=rwc",
        tmp_d.path().join("h.db").display()
    ))
    .await
    .expect("sq");
    st.run_migrations().await.expect("m1");
    st.apply_migrations(&QUANT_APPS_MIGRATIONS)
        .await
        .expect("m2");
    let (tl, sk) = (TrialLedger::new(st), SigningKey::from_bytes(&[7u8; 32]));
    let inst = InstrumentId::from_canonical_key("sandbox:BTC-USDT-PERP");
    let frames = build_frames(inst, 16);
    let now = frames.last().expect("l").tick.timestamp_us + 20 * DAY_US;
    let pva4 = PvAuth::issue(&tl, &sk, "BTC-USDT-PERP", &frames[..4], now).await;
    let pva6 = PvAuth::issue(&tl, &sk, "BTC-USDT-PERP", &frames[..6], now).await;
    let pva2 = PvAuth::issue(&tl, &sk, "BTC-USDT-PERP", &frames[..2], now).await;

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
            &pva4.m("tiny"),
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
                &pva4.m("bad-stop"),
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
            &pva6.m("alt-flat"),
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
                &pva2.m("alt-flat"),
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
    let gap_pva = PvAuth::issue(&tl, &sk, "BTC-USDT", &gapped, now).await;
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
            &gap_pva.m("spot-gap"),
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
    let inps = issue_inputs(&trial_ledger, &gate_key, &spec.symbol, &frames[..3], now).await;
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
                inps,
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
    let sim_inps = issue_inputs(&trial_ledger, &gate_key, &spec.symbol, &sim_frames, now).await;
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
        .authorize_batch_with_inputs(
            &sim_frames,
            &[],
            None,
            &sim_inps,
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
    let bl_spy = erase_strategy(SpyStrat(
        StrategySpec::new("spy-pre-mtm", 1, vec![inst], vec![], BTreeMap::new()),
        inst,
        Arc::new(std::sync::Mutex::new(Vec::new())),
    ));
    sim.bind_candidate_baseline_with_strategy("cand-cf", bl, Some(bl_spy), &trial_ledger)
        .await
        .expect("ok");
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

#[allow(clippy::too_many_arguments)]
async fn make_bbo_gateway(
    store: &CatalogStore,
    sk: &SigningKey,
    row_symbol: &str,
    quotes: &[(i64, IntradayQuote)],
    now: i64,
) -> (AccessGateway, TempDir) {
    let fqn = "qdp.silver.bbo_quotes";
    store
        .register_table_owner(&TableOwner {
            table_fqn: fqn.into(),
            table_owner: "qdp-worker".into(),
            access_class: AccessClass::Metered,
            pit_time_col: "observed_at_us".into(),
            license_class: LicenseClass::SyntheticPublic,
        })
        .await
        .expect("register bbo owner");
    let ts_dt = DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()));
    let schema = Arc::new(ArrowSchema::new(vec![
        Field::new("symbol", DataType::Utf8, false),
        Field::new("bar_ts_us", DataType::Int64, false),
        Field::new("observed_at_us", ts_dt, false),
        Field::new("mark_price", DataType::Float64, false),
        Field::new("bid_price", DataType::Float64, false),
        Field::new("ask_price", DataType::Float64, false),
    ]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(StringArray::from(vec![row_symbol; quotes.len()])),
            Arc::new(Int64Array::from_iter_values(quotes.iter().map(|(t, _)| *t))),
            Arc::new(
                TimestampMicrosecondArray::from_iter_values(
                    quotes.iter().map(|(_, q)| q.observed_at.as_micros()),
                )
                .with_timezone("UTC"),
            ),
            Arc::new(Float64Array::from_iter_values(
                quotes.iter().map(|(_, q)| q.mark_price),
            )),
            Arc::new(Float64Array::from_iter_values(
                quotes.iter().map(|(_, q)| q.bid_price.expect("bid")),
            )),
            Arc::new(Float64Array::from_iter_values(
                quotes.iter().map(|(_, q)| q.ask_price.expect("ask")),
            )),
        ],
    )
    .expect("bbo batch");
    let tmp = TempDir::new().expect("spill");
    let eng = QueryEngine::try_new(
        QueryEngineConfig::with_spill_dir(tmp.path().join("spill")),
        ObjectStoreResolver::new(),
    )
    .expect("eng");
    let mut cfg = GatewayConfig::new("qdp", sk.clone(), [0x42; 32]);
    cfg.holdout_cutoff_us = Some(now + 2 * DAY_US);
    let gw = AccessGateway::new(store.clone(), eng, cfg).with_clock(Arc::new(FixedClock(now)));
    gw.register_extra_table(
        fqn,
        Arc::new(MemTable::try_new(schema, vec![vec![batch]]).expect("mem")),
    );
    (gw, tmp)
}

#[allow(clippy::too_many_arguments)]
async fn export_bbo_via_gateway(
    store: &CatalogStore,
    sk: &SigningKey,
    ws: Uuid,
    fam: &str,
    symbol: &str,
    inst: InstrumentId,
    quotes: &[(i64, IntradayQuote)],
    now: i64,
    cutoff: Option<i64>,
) -> Result<GuardedBboBatch, SimError> {
    let (gw, _tmp) = make_bbo_gateway(store, sk, symbol, quotes, now).await;
    let mut req = AccessRequestContext::new("quant-researcher", ws, fam);
    req.as_of_cutoff_us = cutoff;
    let sql = "SELECT symbol, bar_ts_us, observed_at_us, mark_price, bid_price, ask_price FROM qdp.silver.bbo_quotes ORDER BY bar_ts_us";
    GuardedBboBatch::export_from_gateway(&gw, &req, sql, symbol, inst, None, false).await
}

fn rehash_art_val(mut v: serde_json::Value) -> PaperVenueRunArtifact {
    let b = &v["body"];
    let to_bits = |arr: &serde_json::Value| -> Vec<String> {
        arr.as_array()
            .expect("arr")
            .iter()
            .map(|x| {
                let f = x.as_f64().expect("f64");
                format!("0x{:016x}", if f == 0.0 { 0.0 } else { f }.to_bits())
            })
            .collect()
    };
    let pre = json!({
        "domain": "qdp.paper_venue_run_artifact.v2", "execution_mode": b["execution_mode"],
        "adapter_is_live_sandbox": b["adapter_is_live_sandbox"],
        "execution_medium": b["execution_medium"], "clock_source": b["clock_source"],
        "strategy_spec_hash": b["strategy_spec_hash"], "instrument_id": b["instrument_id"],
        "contract_size": b["contract_size"], "venue_name": b["venue_name"],
        "sandbox_endpoint": b["sandbox_endpoint"], "workspace_id": b["workspace_id"],
        "family_id": b["family_id"], "candidate_id": b["candidate_id"], "trial_id": b["trial_id"],
        "baseline_sha256": b["baseline_sha256"],
        "attempt_ledger_entry_sha256": b["attempt_ledger_entry_sha256"],
        "attempt_run_input_sha256": b["attempt_run_input_sha256"],
        "started_at": b["started_at"], "ended_at": b["ended_at"],
        "target_digests": b["target_digests"], "decision_marks_bits": to_bits(&b["decision_marks"]),
        "decision_equities_bits": to_bits(&b["decision_equities"]),
        "stop_readback_failures": b["stop_readback_failures"],
        "reconciliation_diffs": b["reconciliation_diffs"], "gate1_input": b["gate1_input"],
    });
    v["artifact_sha256"] = json!(sha256_hex(
        canonical_json_string(&pre).expect("canon").as_bytes()
    ));
    serde_json::from_value(v).expect("remote art")
}

fn as_remote_observer_artifact(art: &PaperVenueRunArtifact) -> PaperVenueRunArtifact {
    let mut v = serde_json::to_value(art).expect("ser");
    v["body"]["execution_medium"] = json!("remote_exchange_sandbox");
    v["body"]["clock_source"] = json!("system_wall_clock");
    rehash_art_val(v)
}

fn sign_obs(
    sk: &SigningKey,
    observer_id: &str,
    run_id: &str,
    bl: &FrozenBacktestBaseline,
    art: &PaperVenueRunArtifact,
) -> SignedSandboxObservation {
    SignedSandboxObservation {
        observer_id: observer_id.into(),
        execution_medium: art.execution_medium(),
        clock_source: art.clock_source(),
        meta: AuditRunMeta {
            run_id: run_id.into(),
            workspace_id: bl.workspace_id(),
            candidate_id: bl.candidate_id().into(),
            strategy_spec_hash: art.strategy_spec_hash().into(),
            venue_name: art.venue_name().into(),
            sandbox_endpoint: art.sandbox_endpoint().into(),
            started_at: art.started_at(),
            ended_at: art.ended_at(),
        },
        gate1_input: art.gate1_input().clone(),
        target_trace_sha256: target_trace_sha256(art.target_digests()).expect("trace"),
        artifact_sha256: art.artifact_sha256().into(),
        signature_hex: String::new(),
    }
    .sign(sk)
    .expect("sign obs")
}

type CashLog = Arc<std::sync::Mutex<Vec<(i64, i64, f64, bool)>>>;

#[derive(Clone)]
struct CashAuditStrat {
    spec: StrategySpec,
    log: CashLog,
    inst: InstrumentId,
}
impl Strategy for CashAuditStrat {
    type State = ();
    fn spec(&self) -> &StrategySpec {
        &self.spec
    }
    fn init_state(&self) -> Self::State {}
    fn on_bar(&self, _st: &mut Self::State, ctx: &dyn DecisionCtx) -> TargetPortfolio {
        let pf = ctx.portfolio();
        self.log.lock().expect("lock").push((
            ctx.decision_time().as_micros(),
            pf.as_of.as_micros(),
            pf.cash,
            ctx.is_degraded(self.inst),
        ));
        TargetPortfolio::new(ctx.decision_time())
    }
}

#[tokio::test]
async fn late_events_never_observe_future_cash_and_provenance_guards_block_unattested_inputs() {
    on_every_backend("m4_1b_causal_provenance", async |store| {
        let inst = InstrumentId::from_canonical_key("sandbox:BTC-USDT-PERP");
        let spec = perp_spec();
        let tl = TrialLedger::new(store.clone());
        let gate_sk = SigningKey::from_bytes(&[7u8; 32]);
        let wrong_sk = SigningKey::from_bytes(&[9u8; 32]);
        let obs_sk = SigningKey::from_bytes(&[11u8; 32]);
        let hour = 3_600_000_000i64;

        // 1. H2: Exact R2 repro — 100k init cash, 04:00 +7k cashflow with bar0 delayed to 12:00,
        // and 08:00 frame carrying degraded signal stamped 03:00. Never see (03:00, cash=107k)!
        let mut h2_frames = build_frames(inst, 3);
        let mut b0: ClosedBarInput = *h2_frames[0].bar;
        b0.available_at = TimestampUs(BASE_TS + 12 * hour);
        h2_frames[0].bar = ClosedBar::try_new_with_domain(b0, PriceDomain::PositiveOnly).expect("b0");
        h2_frames[1].degraded_signals.push(DegradedSignal {
            instrument_id: inst,
            observed_at: TimestampUs(BASE_TS + 3 * hour),
            degraded: true,
        });
        let cf_ev = CashFlowEvent { timestamp_us: BASE_TS + 4 * hour, amount: 7_000.0 };
        let h2_now = h2_frames[2].tick.timestamp_us + 1000;
        let h2_eng = BacktestEngine::with_clock(gate_sk.verifying_key(), Arc::new(FixedClock(h2_now)));
        let h2_rcpt = issue_receipt(&tl, &gate_sk, &spec.symbol, &h2_frames, h2_now).await;
        let mk_audit = |log: CashLog| {
            erase_strategy(CashAuditStrat {
                spec: StrategySpec::new("h2-audit", 1, vec![inst], vec![], BTreeMap::new()),
                log,
                inst,
            })
        };
        let h2_inps = issue_inputs(&tl, &gate_sk, &spec.symbol, &h2_frames, h2_now).await;
        let bt_log = Arc::new(std::sync::Mutex::new(Vec::new()));
        let mut h2_req = bt_req("h2-cand", inst, spec.clone(), h2_rcpt.clone(), h2_inps.clone(), h2_frames.clone());
        h2_req.cash_flows = vec![cf_ev];
        h2_eng
            .run_dyn_strategy(mk_audit(bt_log.clone()).as_ref(), &h2_req, &tl, Some(TimestampUs(h2_now)))
            .await
            .expect("h2 bt");
        let mk_sim_cfg = |arena: &str| PaperSimConfig {
            workspace_id: WS, family_id: FAM.into(), arena_id: arena.into(),
            instrument_id: inst, instrument: spec.clone(), initial_cash: 100_000.0,
            collateral: None, lot_size: None,
        };
        let sim_log = Arc::new(std::sync::Mutex::new(Vec::new()));
        let mut sim = PaperSimEngine::with_clock(mk_sim_cfg("h2-arena"), gate_sk.verifying_key(), Arc::new(FixedClock(h2_now))).expect("sim");
        sim.register_candidate("h2-sim", mk_audit(sim_log.clone())).expect("reg");
        sim.authorize_batch_with_inputs(&h2_frames, &[cf_ev], None, &h2_inps, &ReceiptEnvelope { receipt: h2_rcpt, allow_holdout_ceremony: false }, &tl, Some(TimestampUs(h2_now))).await.expect("auth h2");
        for f in &h2_frames {
            sim.on_closed_bar(f, if f.tick.timestamp_us == cf_ev.timestamp_us { 7_000.0 } else { 0.0 }).expect("step h2");
        }
        let pv_log = Arc::new(std::sync::Mutex::new(Vec::new()));
        let pv_venue = Arc::new(InMemorySandboxVenue::new(
            "h2-sbx", SandboxEndpoint::parse("in-memory://sandbox/h2", true).expect("ep"), venue_rules(), SandboxFaults::default(),
        ));
        let pv_pva = PvAuth::issue(&tl, &gate_sk, &spec.symbol, &h2_frames, h2_now).await;
        let _ = PaperVenueRunner::new(pv_cfg(inst, venue_rules(), 100_000.0, 2), pv_venue)
            .expect("pv")
            .run_replay(mk_audit(pv_log.clone()).as_ref(), &h2_frames, None, &pv_pva.m("h2-pv"))
            .await
            .expect("pv h2");
        for (name, log, exp_cash) in [
            ("bt", bt_log.lock().expect("lock").clone(), 107_000.0),
            ("sim", sim_log.lock().expect("lock").clone(), 107_000.0),
            ("venue", pv_log.lock().expect("lock").clone(), 100_000.0),
        ] {
            assert_eq!(log.len(), 2, "{name} should decide at 08:00 and 12:00 only: {log:?}");
            assert_eq!(log[0].0, BASE_TS + 8 * hour, "{name} must clamp late 03:00 to 08:00");
            assert_eq!(log[1].0, BASE_TS + 12 * hour, "{name} second decision at 12:00");
            assert!(log.iter().all(|&(dt, as_of, _, _)| as_of <= dt && dt > BASE_TS + 3 * hour));
            assert!((log[0].2 - exp_cash).abs() < 1e-6 && log[0].3, "{name} degraded @ 08:00");
        }
        // In-frame 03:00 event on frame 0 (00:00..04:00) with 04:00 +7k cashflow MUST see as_of=00:00, cash=100k!
        let mut f0_in = build_frames(inst, 1);
        f0_in[0].degraded_signals.push(DegradedSignal {
            instrument_id: inst,
            observed_at: TimestampUs(BASE_TS + 3 * hour),
            degraded: true,
        });
        let f0_now = f0_in[0].tick.timestamp_us + 1000;
        let f0_rcpt = issue_receipt(&tl, &gate_sk, &spec.symbol, &f0_in, f0_now).await;
        let f0_inps = issue_inputs(&tl, &gate_sk, &spec.symbol, &f0_in, f0_now).await;
        let f0_log = Arc::new(std::sync::Mutex::new(Vec::new()));
        let mut f0_req = bt_req("h2-f0", inst, spec.clone(), f0_rcpt, f0_inps, f0_in);
        f0_req.cash_flows = vec![cf_ev];
        BacktestEngine::with_clock(gate_sk.verifying_key(), Arc::new(FixedClock(f0_now)))
            .run_dyn_strategy(
                erase_strategy(CashAuditStrat {
                    spec: StrategySpec::new("h2-f0", 1, vec![inst], vec![], BTreeMap::new()),
                    log: f0_log.clone(),
                    inst,
                })
                .as_ref(),
                &f0_req,
                &tl,
                Some(TimestampUs(f0_now)),
            )
            .await
            .expect("f0 bt");
        let f0_seen = f0_log.lock().expect("lock").clone();
        assert_eq!(f0_seen[0], (BASE_TS + 3 * hour, BASE_TS, 100_000.0, true));
        assert_eq!(f0_seen[1], (BASE_TS + 4 * hour, BASE_TS + 4 * hour, 107_000.0, true));

        // 2. H1: Forged/off-chain receipt_entry_sha256, config_digest tamper, and cross-trial cf arming all rejected.
        let r2 = issue_receipt(&tl, &gate_sk, &spec.symbol, &h2_frames[..2], h2_now).await;
        let forged_r = ReadReceiptV2::sign(r2.claim.clone(), r2.seq, Some("e".repeat(64)), &gate_sk).expect("s");
        let cd = accounting_config_digest_sha256(&spec, 100_000.0, None).expect("cd");
        let bd = "d".repeat(64);
        assert!(matches!(
            h2_eng.authorize_forward_attempt(
                WS, FAM, "c1", "t-forged", (&spec.symbol, spec.mode),
                &[h2_frames[0].tick.clone(), h2_frames[1].tick.clone()],
                &ReceiptEnvelope { receipt: forged_r, allow_holdout_ceremony: false },
                &cd, &bd, &tl, Some(TimestampUs(h2_now)),
            ).await,
            Err(BacktestError::ReceiptGuard(_))
        ));
        assert!(matches!(
            h2_eng.authorize_forward_attempt(
                WS, FAM, "c1", "t-bad-hex", (&spec.symbol, spec.mode),
                &[h2_frames[0].tick.clone(), h2_frames[1].tick.clone()],
                &ReceiptEnvelope { receipt: r2.clone(), allow_holdout_ceremony: false },
                "not-hex", &bd, &tl, Some(TimestampUs(h2_now)),
            ).await,
            Err(BacktestError::InvalidInput(_))
        ));
        let auth = h2_eng.authorize_forward_attempt(
            WS, FAM, "c1", "t-ok", (&spec.symbol, spec.mode),
            &[h2_frames[0].tick.clone(), h2_frames[1].tick.clone()],
            &ReceiptEnvelope { receipt: r2.clone(), allow_holdout_ceremony: false },
            &cd, &bd, &tl, Some(TimestampUs(h2_now)),
        ).await.expect("auth ok");
        // Tampered initial_cash or taker_fee_rate MUST be rejected by from_authorized!
        let auth_bad_cash = h2_eng.authorize_forward_attempt(
            WS, FAM, "c1", "t-ok-cash", (&spec.symbol, spec.mode),
            &[h2_frames[0].tick.clone(), h2_frames[1].tick.clone()],
            &ReceiptEnvelope { receipt: r2.clone(), allow_holdout_ceremony: false },
            &cd, &bd, &tl, Some(TimestampUs(h2_now)),
        ).await.expect("auth cash");
        assert!(matches!(AccountingStepper::from_authorized(spec.clone(), 99_999.0, None, auth_bad_cash), Err(BacktestError::ReceiptGuard(_))));
        let mut bad_spec = spec.clone();
        bad_spec.taker_fee_rate = 0.05;
        let auth_bad_fee = h2_eng.authorize_forward_attempt(
            WS, FAM, "c1", "t-ok-fee", (&spec.symbol, spec.mode),
            &[h2_frames[0].tick.clone(), h2_frames[1].tick.clone()],
            &ReceiptEnvelope { receipt: r2.clone(), allow_holdout_ceremony: false },
            &cd, &bd, &tl, Some(TimestampUs(h2_now)),
        ).await.expect("auth fee");
        assert!(matches!(AccountingStepper::from_authorized(bad_spec, 100_000.0, None, auth_bad_fee), Err(BacktestError::ReceiptGuard(_))));
        let mut stp = AccountingStepper::from_authorized(spec.clone(), 100_000.0, None, auth).expect("stp");
        let mut cf_stp = stp.fork_counterfactual(spec.clone()).expect("fork");
        // Second committed primary trial for the SAME candidate_id & tick MUST NOT arm cf_stp!
        let auth2 = h2_eng.authorize_forward_attempt(
            WS, FAM, "c1", "t-ok-2", (&spec.symbol, spec.mode),
            &[h2_frames[0].tick.clone(), h2_frames[1].tick.clone()],
            &ReceiptEnvelope { receipt: r2, allow_holdout_ceremony: false },
            &cd, &bd, &tl, Some(TimestampUs(h2_now)),
        ).await.expect("auth2");
        let mut stp2 = AccountingStepper::from_authorized(spec.clone(), 100_000.0, None, auth2).expect("stp2");
        let o20 = stp2.begin_bar(&h2_frames[0].tick, None, 0.0).expect("b20");
        let _ = stp2.finish_bar(&h2_frames[0].tick, o20, &[]).expect("f20");
        assert!(matches!(cf_stp.arm_cf(&stp2, &h2_frames[0].tick), Err(BacktestError::ReceiptGuard(_))));
        assert!(matches!(cf_stp.begin_bar(&h2_frames[0].tick, None, 0.0), Err(BacktestError::ReceiptGuard(_))));
        assert!(matches!(cf_stp.arm_cf(&stp, &h2_frames[0].tick), Err(BacktestError::ReceiptGuard(_))));
        let o0 = stp.begin_bar(&h2_frames[0].tick, None, 0.0).expect("b0");
        let _ = stp.finish_bar(&h2_frames[0].tick, o0, &[]).expect("f0");
        assert!(matches!(cf_stp.arm_cf(&stp, &h2_frames[1].tick), Err(BacktestError::ReceiptGuard(_))));
        cf_stp.arm_cf(&stp, &h2_frames[0].tick).expect("arm");
        let co0 = cf_stp.begin_bar(&h2_frames[0].tick, None, 0.0).expect("cb0");
        let _ = cf_stp.finish_bar_counterfactual(&h2_frames[0].tick, co0, &[], None, Some(0.0)).expect("cf0");
        assert!(matches!(cf_stp.begin_bar(&h2_frames[1].tick, None, 0.0), Err(BacktestError::ReceiptGuard(_))));

        // 3 & 4. H5 + H6: Authoritative bt_result verification + sealed LocalInMemory/Synthetic vs CatalogStore trusted observer.
        let g_frames = build_frames(inst, 96);
        let g_now = g_frames.last().expect("last").tick.timestamp_us + 1000;
        let g_strat = erase_strategy(
            DualMaFundingStrategy::try_new(base_strategy_cfg(inst, "m4-1b-v1", 3, 7)).expect("s"),
        );
        let g_rcpt = issue_receipt(&tl, &gate_sk, &spec.symbol, &g_frames, g_now).await;
        let g_inps = issue_inputs(&tl, &gate_sk, &spec.symbol, &g_frames, g_now).await;
        let g_out = BacktestEngine::with_clock(gate_sk.verifying_key(), Arc::new(FixedClock(g_now)))
            .run_dyn_strategy(g_strat.as_ref(), &bt_req("m4-1b-cand", inst, spec.clone(), g_rcpt, g_inps, g_frames.clone()), &tl, Some(TimestampUs(g_now)))
            .await
            .expect("g bt");
        let bl = g_out.freeze_baseline().expect("bl");
        let ev = Gate1Evaluator::strict();
        // Memory adapter + synthetic clock (even with official remote URL!) -> SimulatedGate1Pass ONLY; official certificate REJECTED!
        let mk_burn = |ep: &str| {
            let v = Arc::new(LiveSandboxHarness(InMemorySandboxVenue::new(
                "sbx",
                SandboxEndpoint::parse(ep, true).expect("ep"),
                venue_rules(),
                SandboxFaults::default(),
            )));
            PaperVenueRunner::new(pv_cfg(inst, venue_rules(), 100_000.0, 2), v).expect("pv")
        };
        let g_pva = PvAuth::issue(&tl, &gate_sk, &spec.symbol, &g_frames, g_now).await;
        let mem_art = mk_burn("in-memory://sandbox/local")
            .run_burn_in(g_strat.as_ref(), &g_frames, &bl, &StepObservationClock::from_frames(&g_frames), &g_pva.m("m4-1b-cand"))
            .await.expect("mem art");
        let sim_pass = ev.evaluate_simulated(store, &bl, &mem_art).await.expect("sim pass");
        assert!(sim_pass.simulated_passed && !sim_pass.is_promotion_eligible);
        assert!(matches!(ev.issue_gate1_promotion_certificate(store, &bl, &mem_art, "run-mem").await, Err(SimError::LiveEndpointRejected(_))));
        let local_remote_url_art = mk_burn("https://testnet.binancefuture.com")
            .run_burn_in(g_strat.as_ref(), &g_frames, &bl, &StepObservationClock::from_frames(&g_frames), &g_pva.m("m4-1b-cand"))
            .await.expect("rem art");
        assert_eq!(local_remote_url_art.execution_medium(), ExecutionMedium::LocalInMemory);
        assert_eq!(local_remote_url_art.clock_source(), ClockSource::Synthetic);
        let sim_rem_pass = ev.evaluate_simulated(store, &bl, &local_remote_url_art).await.expect("sim rem");
        assert!(sim_rem_pass.simulated_passed && !sim_rem_pass.is_promotion_eligible);
        assert!(matches!(ev.issue_gate1_promotion_certificate(store, &bl, &local_remote_url_art, "run-local-url").await, Err(SimError::LiveEndpointRejected(_))));
        // Persisted remote observer ledger flow: unregistered endpoint rejected; registered venue-bound observer succeeds!
        let rem_art = as_remote_observer_artifact(&local_remote_url_art);
        let rem_obs = sign_obs(&obs_sk, "obs-sbx-1", "run-rem-ok", &bl, &rem_art);
        assert!(record_sandbox_observation(store, &rem_obs).await.is_err());
        assert!(ev.issue_gate1_promotion_certificate(store, &bl, &rem_art, "run-rem-ok").await.is_err());
        register_trusted_sandbox_observer(store, &TrustedSandboxObserver {
            workspace_id: WS, venue_name: "sbx".into(),
            sandbox_endpoint: "https://testnet.binancefuture.com".into(),
            observer_id: "obs-sbx-1".into(),
            verifying_key_hex: hex::encode(obs_sk.verifying_key().to_bytes()),
        }).await.expect("reg trusted obs");
        // Wrong signer key, bad sig, or LocalInMemory/Synthetic observation rejected at persistence!
        assert!(record_sandbox_observation(store, &sign_obs(&wrong_sk, "obs-sbx-1", "run-bad-k", &bl, &rem_art)).await.is_err());
        let mut bad_sig_obs = rem_obs.clone();
        bad_sig_obs.signature_hex = "0".repeat(128);
        assert!(record_sandbox_observation(store, &bad_sig_obs).await.is_err());
        assert!(record_sandbox_observation(store, &sign_obs(&obs_sk, "obs-sbx-1", "run-mem-obs", &bl, &local_remote_url_art)).await.is_err());
        record_sandbox_observation(store, &rem_obs).await.expect("persist ok obs");
        let cert = ev.issue_gate1_promotion_certificate(store, &bl, &rem_art, "run-rem-ok").await.expect("cert");
        assert_eq!(cert.candidate_id(), "m4-1b-cand");
        assert!(ev.issue_gate1_promotion_certificate(store, &bl, &rem_art, "run-missing").await.is_err());
        // Future clock (ended_at > Utc::now()) and short wall-clock span (< 14d) both rejected!
        let fut_art = as_remote_observer_artifact(
            &mk_burn("https://testnet.binancefuture.com")
                .run_burn_in(g_strat.as_ref(), &g_frames, &bl, &FixedClock(chrono::Utc::now().timestamp_micros() + DAY_US), &g_pva.m("m4-1b-cand"))
                .await.expect("fut art"),
        );
        record_sandbox_observation(store, &sign_obs(&obs_sk, "obs-sbx-1", "run-fut", &bl, &fut_art)).await.expect("rec fut");
        assert!(ev.issue_gate1_promotion_certificate(store, &bl, &fut_art, "run-fut").await.is_err());
        let short_art = as_remote_observer_artifact(
            &mk_burn("https://testnet.binancefuture.com")
                .run_burn_in(g_strat.as_ref(), &g_frames, &bl, &FixedClock(g_now), &g_pva.m("m4-1b-cand"))
                .await.expect("short art"),
        );
        record_sandbox_observation(store, &sign_obs(&obs_sk, "obs-sbx-1", "run-short", &bl, &short_art)).await.expect("rec short");
        assert!(ev.issue_gate1_promotion_certificate(store, &bl, &short_art, "run-short").await.is_err());
        // H5 + Codex Thread 2: Tampered bt_result hash OR tampered instrument/step_funding_rates MUST be rejected!
        let rehash_bl = |mut v: serde_json::Value| -> FrozenBacktestBaseline {
            let b = &v["body"];
            let cb = b["initial_cash"].as_f64().map(|x| if x == 0.0 { 0.0 } else { x }.to_bits());
            let pre = json!({
                "domain": "qdp.frozen_backtest_baseline.v1",
                "source": b["source"], "workspace_id": b["workspace_id"], "family_id": b["family_id"],
                "candidate_id": b["candidate_id"], "trial_id": b["trial_id"], "instrument_id": b["instrument_id"],
                "instrument": b["instrument"], "initial_cash_bits": cb, "collateral": b["collateral"],
                "strategy_spec_hash": b["strategy_spec_hash"],
                "receipt_sha256": b["receipt_sha256"], "attempt_ledger_entry_sha256": b["attempt_ledger_entry_sha256"],
                "result_ledger_entry_sha256": b["result_ledger_entry_sha256"], "returns_sha256": b["returns_sha256"],
                "step_timestamps": b["step_timestamps"], "step_funding_rates": b["step_funding_rates"],
                "target_digests": b["target_digests"],
            });
            v["baseline_sha256"] = json!(sha256_hex(canonical_json_string(&pre).expect("canon").as_bytes()));
            serde_json::from_value(v).expect("offline self-consistent")
        };
        let mut bl_bad_res = serde_json::to_value(&bl).expect("ser");
        bl_bad_res["body"]["result_ledger_entry_sha256"] = json!("f".repeat(64));
        let forged_bl = rehash_bl(bl_bad_res);
        assert!(ev.evaluate_simulated(store, &forged_bl, &mem_art).await.is_err());
        assert!(ev.issue_gate1_promotion_certificate(store, &forged_bl, &rem_art, "run-rem-ok").await.is_err());
        let mut bl_bad_fee = serde_json::to_value(&bl).expect("ser");
        bl_bad_fee["body"]["instrument"]["taker_fee_rate"] = json!(0.09);
        let forged_fee_bl = rehash_bl(bl_bad_fee);
        assert!(ev.evaluate_simulated(store, &forged_fee_bl, &mem_art).await.is_err());
        let mut bl_bad_fund = serde_json::to_value(&bl).expect("ser");
        bl_bad_fund["body"]["step_funding_rates"][0] = json!(0.1234);
        assert!(ev.evaluate_simulated(store, &rehash_bl(bl_bad_fund), &mem_art).await.is_err());

        // 5. H7 + Codex Thread 1: Production AccessGateway::query_stream BBO export + negative guards.
        let q_frames = build_frames(inst, 4);
        let q_now = q_frames.last().expect("last").tick.timestamp_us + 1000;
        let q_rcpt = issue_receipt(&tl, &gate_sk, &spec.symbol, &q_frames, q_now).await;
        let quotes: Vec<(i64, IntradayQuote)> = q_frames.iter().map(|f| (
            f.tick.timestamp_us,
            IntradayQuote {
                instrument_id: inst, observed_at: TimestampUs(f.bar.close_time.as_micros() - 1000),
                mark_price: f.tick.mark_price, bid_price: Some(f.tick.trade_price * 0.99), ask_price: Some(f.tick.trade_price * 1.01),
            },
        )).collect();
        // PIT cutoff before all quotes clips every row via ClipBarrierExec -> empty export rejected!
        assert!(
            export_bbo_via_gateway(store, &gate_sk, WS, FAM, &spec.symbol, inst, &quotes, q_now, Some(BASE_TS)).await.is_err()
        );
        // Plain query_stream receipt (coverage == None) & wrong returned row symbol MUST both be rejected!
        let (gw_bbo, _tmp_bbo) = make_bbo_gateway(store, &gate_sk, &spec.symbol, &quotes, q_now).await;
        let bbo_sql = "SELECT symbol, bar_ts_us, observed_at_us, mark_price, bid_price, ask_price FROM qdp.silver.bbo_quotes ORDER BY bar_ts_us";
        let mut bbo_req = AccessRequestContext::new("quant-researcher", WS, FAM);
        bbo_req.as_of_cutoff_us = Some(q_now);
        let (plain_r, _) = gw_bbo.query_stream(&bbo_req, bbo_sql).await.expect("plain stream");
        assert!(plain_r.claim.coverage.is_none());
        let bbo_ok = GuardedBboBatch::export_from_gateway(&gw_bbo, &bbo_req, bbo_sql, &spec.symbol, inst, None, false).await.expect("gw bbo ok");
        assert!(verify_slice_receipt(
            (&ReceiptEnvelope { receipt: plain_r, allow_holdout_ceremony: false }, &gate_sk.verifying_key(), q_now, &tl),
            (WS, FAM, &spec.symbol, false),
            (q_frames[0].tick.timestamp_us, q_frames[3].tick.timestamp_us, quotes.len(), bbo_ok.digest_sha256()),
        ).await.is_err());
        assert!(gw_bbo.export_market_bbo_quotes(&bbo_req, bbo_sql, "ETH-USDT-PERP", None).await.is_err());
        assert!(gw_bbo.export_market_bbo_quotes(&bbo_req, bbo_sql, &spec.symbol, Some((BASE_TS, BASE_TS))).await.is_err());
        let (cov_r, _) = gw_bbo.export_market_bbo_quotes(&bbo_req, bbo_sql, &spec.symbol, None).await.expect("cov r");
        let cov = cov_r.claim.coverage.as_ref().expect("signed coverage");
        assert_eq!(cov.symbols, vec![spec.symbol.clone()]);
        assert_eq!(cov.bars_sha256, bbo_ok.digest_sha256());
        let bbo_wrong_k = export_bbo_via_gateway(store, &wrong_sk, WS, FAM, &spec.symbol, inst, &quotes, q_now, Some(q_now)).await.expect("wrong k");
        let bbo_wrong_fam = export_bbo_via_gateway(store, &gate_sk, WS, "other-fam", &spec.symbol, inst, &quotes, q_now, Some(q_now)).await.expect("wrong fam");
        let mut q_sim = PaperSimEngine::with_clock(mk_sim_cfg("h7-bbo"), gate_sk.verifying_key(), Arc::new(FixedClock(q_now))).expect("qsim");
        q_sim.register_candidate("c-bbo", g_strat.clone()).expect("reg");
        assert!(q_sim.bind_candidate_baseline("c-bbo", forged_fee_bl.clone(), &tl).await.is_err());
        let bar_env = ReceiptEnvelope { receipt: q_rcpt, allow_holdout_ceremony: false };
        let q_inps = issue_inputs(&tl, &gate_sk, &spec.symbol, &q_frames, q_now).await;
        assert!(q_sim.authorize_batch_with_inputs(&q_frames, &[], Some(&bbo_wrong_k), &q_inps, &bar_env, &tl, Some(TimestampUs(q_now))).await.is_err());
        assert!(q_sim.authorize_batch_with_inputs(&q_frames, &[], Some(&bbo_wrong_fam), &q_inps, &bar_env, &tl, Some(TimestampUs(q_now))).await.is_err());
        q_sim.authorize_batch_with_inputs(&q_frames, &[], Some(&bbo_ok), &q_inps, &bar_env, &tl, Some(TimestampUs(q_now))).await.expect("gateway BBO passes");
        assert!(q_sim.bind_candidate_baseline("c-bbo", forged_fee_bl, &tl).await.is_err());

        // 6. Codex Thread 3 (revised bars keep L1=0, L4>0) & Thread 4 (exhausted baseline + cashflow never blocks solvent primary).
        let mut rev_frames = build_frames(inst, 12);
        let r_now = rev_frames.last().expect("last").tick.timestamp_us + 1000;
        let short_rcpt = issue_receipt(&tl, &gate_sk, &spec.symbol, &rev_frames[..10], r_now).await;
        let short_inps = issue_inputs(&tl, &gate_sk, &spec.symbol, &rev_frames[..10], r_now).await;
        let short_bl = BacktestEngine::with_clock(gate_sk.verifying_key(), Arc::new(FixedClock(r_now)))
            .run_dyn_strategy(g_strat.as_ref(), &bt_req("rev-bl", inst, spec.clone(), short_rcpt, short_inps, rev_frames[..10].to_vec()), &tl, Some(TimestampUs(r_now)))
            .await.expect("short bl").freeze_baseline().expect("freeze");
        for f in &mut rev_frames[3..9] {
            let mut inp: ClosedBarInput = *f.bar;
            inp.close *= 0.72;
            inp.high = inp.high.max(inp.close);
            inp.low = inp.low.min(inp.close);
            inp.mark_close = Some(inp.close);
            f.bar = ClosedBar::try_new_with_domain(inp, PriceDomain::PositiveOnly).expect("rev");
            (f.tick.trade_price, f.tick.trade_high, f.tick.trade_low) = (inp.close, inp.high, inp.low);
            f.tick.mark_price = inp.close;
            f.tick.mark_low = f.tick.mark_low.min(inp.close);
        }
        let rev_rcpt = issue_receipt(&tl, &gate_sk, &spec.symbol, &rev_frames, r_now).await;
        let rev_inps = issue_inputs(&tl, &gate_sk, &spec.symbol, &rev_frames, r_now).await;
        let mut r_sim = PaperSimEngine::with_clock(mk_sim_cfg("rev-exh"), gate_sk.verifying_key(), Arc::new(FixedClock(r_now))).expect("rsim");
        r_sim.register_candidate("c-rev", g_strat.clone()).expect("reg");
        r_sim.bind_candidate_baseline("c-rev", short_bl.clone(), &tl).await.expect("bind");
        let post_cf = CashFlowEvent { timestamp_us: rev_frames[10].tick.timestamp_us, amount: 5_000.0 };
        r_sim.authorize_batch_with_inputs(&rev_frames, &[post_cf], None, &rev_inps, &ReceiptEnvelope { receipt: rev_rcpt, allow_holdout_ceremony: false }, &tl, Some(TimestampUs(r_now))).await.expect("auth rev");
        for f in &rev_frames {
            r_sim.on_closed_bar(f, if f.tick.timestamp_us == post_cf.timestamp_us { 5_000.0 } else { 0.0 }).expect("step rev");
        }
        let r_rep = r_sim.query_candidate_report("c-rev").expect("rep");
        let (mut l1, mut l4) = (0.0_f64, 0.0_f64);
        for d in &r_rep.drift_series[..10] {
            if let DriftAttribution::Bound { attr, .. } = &d.attribution {
                l1 += attr.l1_signal_logic.abs();
                l4 += attr.l4_data_revision.abs();
            }
        }
        assert!(l1 < 1e-12 && l4 > 1e-6, "revised bars must stay in L4 (l1={l1}, l4={l4})");
        assert!(matches!(r_rep.drift_series[10].attribution, DriftAttribution::Unbound { .. }));

        // 6b. MEDIUM H7: Renamed identical-logic strategy + revised bars -> WITH frozen baseline strategy: L1==0, L4>0; WITHOUT it: Unbound!
        let renamed_strat = erase_strategy(
            DualMaFundingStrategy::try_new(base_strategy_cfg(inst, "m4-1b-v1-renamed", 3, 7)).expect("ren"),
        );
        assert_ne!(renamed_strat.spec().spec_hash(), g_strat.spec().spec_hash());
        let mut rn_sim = PaperSimEngine::with_clock(mk_sim_cfg("rev-ren-with"), gate_sk.verifying_key(), Arc::new(FixedClock(r_now))).expect("rn");
        rn_sim.register_candidate("c-ren", renamed_strat.clone()).expect("reg");
        assert!(rn_sim.bind_candidate_baseline_with_strategy("c-ren", short_bl.clone(), Some(renamed_strat.clone()), &tl).await.is_err());
        rn_sim.bind_candidate_baseline_with_strategy("c-ren", short_bl.clone(), Some(g_strat.clone()), &tl).await.expect("bind with orig");
        let ren_rcpt = issue_receipt(&tl, &gate_sk, &spec.symbol, &rev_frames[..10], r_now).await;
        let ren_inps = issue_inputs(&tl, &gate_sk, &spec.symbol, &rev_frames[..10], r_now).await;
        rn_sim.authorize_batch_with_inputs(&rev_frames[..10], &[], None, &ren_inps, &ReceiptEnvelope { receipt: ren_rcpt.clone(), allow_holdout_ceremony: false }, &tl, Some(TimestampUs(r_now))).await.expect("auth rn");
        for f in &rev_frames[..10] { rn_sim.on_closed_bar(f, 0.0).expect("step rn"); }
        let rn_rep = rn_sim.query_candidate_report("c-ren").expect("rep");
        let (mut rn_l1, mut rn_l4) = (0.0_f64, 0.0_f64);
        for d in &rn_rep.drift_series {
            let DriftAttribution::Bound { attr, .. } = &d.attribution else { panic!("expected Bound"); };
            (rn_l1, rn_l4) = (rn_l1 + attr.l1_signal_logic.abs(), rn_l4 + attr.l4_data_revision.abs());
        }
        assert!(rn_l1 < 1e-12 && rn_l4 > 1e-6, "renamed strategy + revised bars must give L1=0, L4>0 (l1={rn_l1}, l4={rn_l4})");
        let mut rn_unb = PaperSimEngine::with_clock(mk_sim_cfg("rev-ren-no"), gate_sk.verifying_key(), Arc::new(FixedClock(r_now))).expect("rn2");
        rn_unb.register_candidate("c-ren", renamed_strat).expect("reg");
        rn_unb.bind_candidate_baseline("c-ren", short_bl, &tl).await.expect("bind no orig");
        rn_unb.authorize_batch_with_inputs(&rev_frames[..10], &[], None, &ren_inps, &ReceiptEnvelope { receipt: ren_rcpt, allow_holdout_ceremony: false }, &tl, Some(TimestampUs(r_now))).await.expect("auth rn2");
        for f in &rev_frames[..10] { rn_unb.on_closed_bar(f, 0.0).expect("step rn2"); }
        let rn_unb_rep = rn_unb.query_candidate_report("c-ren").expect("rep");
        assert!(rn_unb_rep.drift_series.iter().all(|d| matches!(d.attribution, DriftAttribution::Unbound { .. })));

        // 7. Codex R2: portfolio-dependent lot rounding stays in L2 (L1=0) + unaffordable CF withdrawal -> Unbound + filtered flatten keeps stop.
        struct AddPosStrat(StrategySpec, InstrumentId);
        impl Strategy for AddPosStrat {
            type State = u64;
            fn spec(&self) -> &StrategySpec { &self.0 }
            fn init_state(&self) -> u64 { 0 }
            fn on_bar(&self, st: &mut u64, ctx: &dyn DecisionCtx) -> TargetPortfolio {
                *st += 1;
                let mut t = TargetPortfolio::new(ctx.decision_time());
                let cur = ctx.portfolio().position_qty(self.1);
                let _ = t.set_sleeve_qty(self.1, "add", cur + 0.6, ExecutionPreference::Taker);
                t
            }
        }
        let pf_strat = erase_strategy(AddPosStrat(StrategySpec::new("add-pos", 1, vec![inst], vec![], BTreeMap::new()), inst));
        let mut z_spec = spec.clone();
        (
            z_spec.maker_fee_rate,
            z_spec.taker_fee_rate,
            z_spec.half_spread_bps,
            z_spec.slippage_bps,
        ) = (0.0, 0.0, 0.0, 0.0);
        let pf_frames = build_frames(inst, 4);
        let p_now = pf_frames.last().expect("last").tick.timestamp_us + 1000;
        let pf_rcpt = issue_receipt(&tl, &gate_sk, &z_spec.symbol, &pf_frames, p_now).await;
        let pf_inps = issue_inputs(&tl, &gate_sk, &z_spec.symbol, &pf_frames, p_now).await;
        let pf_bl = BacktestEngine::with_clock(gate_sk.verifying_key(), Arc::new(FixedClock(p_now)))
            .run_dyn_strategy(pf_strat.as_ref(), &bt_req("pf-lot-bl", inst, z_spec.clone(), pf_rcpt.clone(), pf_inps.clone(), pf_frames.clone()), &tl, Some(TimestampUs(p_now)))
            .await.expect("pf bl").freeze_baseline().expect("freeze");
        let mut pf_cfg = mk_sim_cfg("pf-lot");
        (pf_cfg.instrument, pf_cfg.lot_size) = (z_spec.clone(), Some(1.0));
        let mut pf_sim = PaperSimEngine::with_clock(pf_cfg, gate_sk.verifying_key(), Arc::new(FixedClock(p_now))).expect("pfsim");
        pf_sim.register_candidate("c-lot", pf_strat).expect("reg");
        pf_sim.bind_candidate_baseline("c-lot", pf_bl, &tl).await.expect("bind");
        pf_sim.authorize_batch_with_inputs(&pf_frames, &[], None, &pf_inps, &ReceiptEnvelope { receipt: pf_rcpt, allow_holdout_ceremony: false }, &tl, Some(TimestampUs(p_now))).await.expect("auth");
        for f in &pf_frames { pf_sim.on_closed_bar(f, 0.0).expect("step"); }
        let pf_rep = pf_sim.query_candidate_report("c-lot").expect("rep");
        let (mut pf_l1, mut pf_l2) = (0.0_f64, 0.0_f64);
        for d in &pf_rep.drift_series {
            if let DriftAttribution::Bound { attr, .. } = &d.attribution {
                (pf_l1, pf_l2) = (pf_l1 + attr.l1_signal_logic.abs(), pf_l2 + attr.l2_execution_slippage.abs());
            }
        }
        assert!(pf_l1 < 1e-12 && pf_l2 > 1e-6, "lot-rounding feedback must stay in L2 (l1={pf_l1}, l2={pf_l2})");

        // Carry-dependent portfolio feedback (total_equity / 100, 100->100->110, live taker fee 1% vs 0%) stays in L3 (L1=L2=L4=0)!
        struct EqQtyStrat(StrategySpec, InstrumentId);
        impl Strategy for EqQtyStrat {
            type State = ();
            fn spec(&self) -> &StrategySpec { &self.0 }
            fn init_state(&self) {}
            fn on_bar(&self, _: &mut (), ctx: &dyn DecisionCtx) -> TargetPortfolio {
                let mut t = TargetPortfolio::new(ctx.decision_time());
                let _ = t.set_sleeve_qty(self.1, "eq", ctx.portfolio().total_equity / 100.0, ExecutionPreference::Taker);
                t
            }
        }
        let eq_strat = erase_strategy(EqQtyStrat(StrategySpec::new("eq-qty", 1, vec![inst], vec![], BTreeMap::new()), inst));
        let mut c_frames = build_frames(inst, 3);
        for (i, px) in [100.0, 100.0, 110.0].into_iter().enumerate() {
            let mut inp: ClosedBarInput = *c_frames[i].bar;
            (inp.open, inp.high, inp.low, inp.close, inp.mark_close, inp.funding_rate) = (px, px, px, px, Some(px), Some(0.0));
            c_frames[i].bar = ClosedBar::try_new_with_domain(inp, PriceDomain::PositiveOnly).expect("c bar");
            (c_frames[i].tick.trade_price, c_frames[i].tick.trade_high, c_frames[i].tick.trade_low, c_frames[i].tick.mark_price, c_frames[i].tick.mark_high, c_frames[i].tick.mark_low, c_frames[i].tick.funding_rate) = (px, px, px, px, px, px, 0.0);
        }
        let c_now = c_frames.last().expect("last").tick.timestamp_us + 1000;
        let c_rcpt = issue_receipt(&tl, &gate_sk, &z_spec.symbol, &c_frames, c_now).await;
        let c_inps = issue_inputs(&tl, &gate_sk, &z_spec.symbol, &c_frames, c_now).await;
        let mut c_req = bt_req("carry-bl", inst, z_spec.clone(), c_rcpt.clone(), c_inps.clone(), c_frames.clone());
        c_req.config.initial_cash = 1_000.0;
        let c_bl = BacktestEngine::with_clock(gate_sk.verifying_key(), Arc::new(FixedClock(c_now)))
            .run_dyn_strategy(eq_strat.as_ref(), &c_req, &tl, Some(TimestampUs(c_now)))
            .await.expect("c bl").freeze_baseline().expect("freeze");
        let mut c_cfg = mk_sim_cfg("carry-l3");
        let mut live_fee = z_spec.clone();
        live_fee.taker_fee_rate = 0.01;
        (c_cfg.instrument, c_cfg.initial_cash) = (live_fee, 1_000.0);
        let mut c_sim = PaperSimEngine::with_clock(c_cfg, gate_sk.verifying_key(), Arc::new(FixedClock(c_now))).expect("csim");
        c_sim.register_candidate("c-fee", eq_strat).expect("reg");
        c_sim.bind_candidate_baseline("c-fee", c_bl, &tl).await.expect("bind");
        c_sim.authorize_batch_with_inputs(&c_frames, &[], None, &c_inps, &ReceiptEnvelope { receipt: c_rcpt, allow_holdout_ceremony: false }, &tl, Some(TimestampUs(c_now))).await.expect("auth");
        for f in &c_frames { c_sim.on_closed_bar(f, 0.0).expect("step"); }
        let c_rep = c_sim.query_candidate_report("c-fee").expect("rep");
        let mut cs = [0.0_f64; 4];
        for d in &c_rep.drift_series {
            let DriftAttribution::Bound { attr, .. } = &d.attribution else { panic!("expected Bound"); };
            (cs[0], cs[1], cs[2], cs[3]) = (cs[0] + attr.l1_signal_logic.abs(), cs[1] + attr.l2_execution_slippage.abs(), cs[2] + attr.l3_funding_and_carry.abs(), cs[3] + attr.l4_data_revision.abs());
        }
        assert!(cs[0] < 1e-12 && cs[1] < 1e-12 && cs[3] < 1e-12 && cs[2] > 1e-6, "carry feedback must stay in L3 only: {cs:?}");

        // Unaffordable CF withdrawal (solvent primary 1000 withdraws 975 while high-fee CF has <975) -> Unbound, primary advances.
        let mut hi_fee = z_spec.clone();
        hi_fee.taker_fee_rate = 0.05;
        let mut w_frames = build_frames(inst, 4);
        for f in &mut w_frames {
            let mut inp: ClosedBarInput = *f.bar;
            (inp.open, inp.high, inp.low, inp.close, inp.mark_close, inp.funding_rate) = (100.0, 100.0, 100.0, 100.0, Some(100.0), Some(0.0));
            f.bar = ClosedBar::try_new_with_domain(inp, PriceDomain::PositiveOnly).expect("flat bar");
            (f.tick.trade_price, f.tick.trade_high, f.tick.trade_low, f.tick.mark_price, f.tick.mark_high, f.tick.mark_low, f.tick.funding_rate) = (100.0, 100.0, 100.0, 100.0, 100.0, 100.0, 0.0);
        }
        struct OneShotStrat(StrategySpec, InstrumentId);
        impl Strategy for OneShotStrat {
            type State = u64;
            fn spec(&self) -> &StrategySpec { &self.0 }
            fn init_state(&self) -> u64 { 0 }
            fn on_bar(&self, st: &mut u64, ctx: &dyn DecisionCtx) -> TargetPortfolio {
                *st += 1;
                let mut t = TargetPortfolio::new(ctx.decision_time());
                let _ = t.set_sleeve_qty(self.1, "s", if *st == 1 { 10.0 } else { 0.0 }, ExecutionPreference::Taker);
                if *st == 1 { let _ = t.set_stop_loss(self.1, StopLossHint::new(50.0, true, true).expect("sl")); }
                t
            }
        }
        let os_strat = erase_strategy(OneShotStrat(StrategySpec::new("one-shot", 1, vec![inst], vec![], BTreeMap::new()), inst));
        let w_now = w_frames.last().expect("last").tick.timestamp_us + 1000;
        let w_rcpt = issue_receipt(&tl, &gate_sk, &z_spec.symbol, &w_frames, w_now).await;
        let w_inps = issue_inputs(&tl, &gate_sk, &z_spec.symbol, &w_frames, w_now).await;
        let mut w_req = bt_req("wd-bl", inst, hi_fee, w_rcpt.clone(), w_inps.clone(), w_frames.clone());
        w_req.config.initial_cash = 1_000.0;
        let w_bl = BacktestEngine::with_clock(gate_sk.verifying_key(), Arc::new(FixedClock(w_now)))
            .run_dyn_strategy(os_strat.as_ref(), &w_req, &tl, Some(TimestampUs(w_now)))
            .await.expect("w bl").freeze_baseline().expect("freeze");
        let mut w_cfg = mk_sim_cfg("wd-cf");
        (w_cfg.instrument, w_cfg.initial_cash) = (z_spec.clone(), 1_000.0);
        let mut w_sim = PaperSimEngine::with_clock(w_cfg, gate_sk.verifying_key(), Arc::new(FixedClock(w_now))).expect("wsim");
        w_sim.register_candidate("c-wd", os_strat.clone()).expect("reg");
        w_sim.bind_candidate_baseline("c-wd", w_bl, &tl).await.expect("bind");
        let wd = CashFlowEvent { timestamp_us: w_frames[2].tick.timestamp_us, amount: -975.0 };
        w_sim.authorize_batch_with_inputs(&w_frames, &[wd], None, &w_inps, &ReceiptEnvelope { receipt: w_rcpt, allow_holdout_ceremony: false }, &tl, Some(TimestampUs(w_now))).await.expect("auth wd");
        for f in &w_frames {
            w_sim.on_closed_bar(f, if f.tick.timestamp_us == wd.timestamp_us { -975.0 } else { 0.0 }).expect("solvent primary advances");
        }
        let w_rep = w_sim.query_candidate_report("c-wd").expect("rep");
        assert!(matches!(w_rep.drift_series[1].attribution, DriftAttribution::Bound { .. }));
        assert!(matches!(w_rep.drift_series[2].attribution, DriftAttribution::Unbound { .. }));
        assert!(matches!(w_rep.drift_series[3].attribution, DriftAttribution::Unbound { .. }));
        assert!(!w_rep.summary.bankrupt && (w_rep.summary.final_equity - 25.0).abs() < 1e-6);

        // Filtered flatten order below min_notional preserves existing venue protective stop.
        let mut fl_frames = w_frames[..2].to_vec();
        let mut inp1: ClosedBarInput = *fl_frames[1].bar;
        (inp1.open, inp1.high, inp1.low, inp1.close, inp1.mark_close) = (99.0, 99.0, 99.0, 99.0, Some(99.0));
        fl_frames[1].bar = ClosedBar::try_new_with_domain(inp1, PriceDomain::PositiveOnly).expect("b1");
        (fl_frames[1].tick.trade_price, fl_frames[1].tick.trade_high, fl_frames[1].tick.trade_low, fl_frames[1].tick.mark_price, fl_frames[1].tick.mark_high, fl_frames[1].tick.mark_low) = (99.0, 99.0, 99.0, 99.0, 99.0, 99.0);
        let fl_rules = VenueRules { lot_size: 1.0, min_notional: 1000.0, maker_fee_rate: 0.0, taker_fee_rate: 0.0, half_spread_bps: 0.0, slippage_bps: 0.0, ..venue_rules() };
        let fl_venue = Arc::new(InMemorySandboxVenue::new("fl-sbx", SandboxEndpoint::parse("in-memory://sandbox/fl", true).expect("ok"), fl_rules.clone(), SandboxFaults::default()));
        let fl_pva = PvAuth::issue(&tl, &gate_sk, &spec.symbol, &fl_frames, fl_frames[1].tick.timestamp_us + 1000).await;
        let fl_art = PaperVenueRunner::new(pv_cfg(inst, fl_rules, 1_000.0, 2), fl_venue.clone()).expect("pv").run_replay(os_strat.as_ref(), &fl_frames, None, &fl_pva.m("fl-os")).await.expect("run");
        assert!(fl_art.stop_readback_failures().is_empty(), "filtered flatten must keep stop: {:?}", fl_art.stop_readback_failures());
        assert_eq!(fl_art.gate1_input().stop_orders_confirmed, 2);
        let stops: Vec<MarkStopOrder> = qdp_sim::fetch_all_pages(fl_venue.as_ref(), VenueResource::MarkStops, None, 10).await.expect("stops");
        assert_eq!(stops.len(), 1);
    })
    .await;
}

#[tokio::test]
async fn apply_head_from_rejects_foreign_or_stale_primary_and_rebind_without_baseline_strategy_yields_unbound()
 {
    on_every_backend("m4_1c_staged_rebind", async |store| {
        let inst = InstrumentId::from_canonical_key("sandbox:BTC-USDT-PERP");
        let (spec, tl) = (perp_spec(), TrialLedger::new(store.clone()));
        let gate_sk = SigningKey::from_bytes(&[17u8; 32]);
        let frames = build_frames(inst, 5);
        let now = frames.last().expect("last").tick.timestamp_us + 1000;
        let ticks: Vec<MarketTick> = frames.iter().map(|f| f.tick.clone()).collect();
        let rcpt = issue_receipt(&tl, &gate_sk, &spec.symbol, &frames, now).await;
        let env = ReceiptEnvelope {
            receipt: rcpt.clone(),
            allow_holdout_ceremony: false,
        };
        let eng = BacktestEngine::with_clock(gate_sk.verifying_key(), Arc::new(FixedClock(now)));
        let (cd, bd) = (
            accounting_config_digest_sha256(&spec, 100_000.0, None).expect("cd"),
            "b".repeat(64),
        );
        let step1 = |s: &mut AccountingStepper, t: &MarketTick, qty: f64| {
            let o = s.begin_bar(t, None, 0.0).expect("begin");
            let slv = qdp_bt::SleeveTarget {
                sleeve_id: "s".into(),
                target_qty: qty,
                is_maker: false,
            };
            s.finish_bar(t, o, &[slv]).expect("finish")
        };
        let rej = |r: Result<(), BacktestError>| {
            assert!(matches!(r, Err(BacktestError::ReceiptGuard(_))))
        };
        let mut stps = Vec::new();
        for tid in ["m4-1c-trial-a", "m4-1c-trial-a", "m4-1c-trial-b"] {
            let sm = (spec.symbol.as_str(), spec.mode);
            let a = eng
                .authorize_forward_attempt(
                    WS,
                    FAM,
                    "c-id",
                    tid,
                    sm,
                    &ticks,
                    &env,
                    &cd,
                    &bd,
                    &tl,
                    Some(TimestampUs(now)),
                )
                .await
                .expect("auth");
            stps.push(
                AccountingStepper::from_authorized(spec.clone(), 100_000.0, None, a).expect("stp"),
            );
        }
        let (mut stp_a, stp_a_dup, stp_b) = (stps.remove(0), stps.remove(0), stps.remove(0));
        // 1) Cross-trial, same-trial 2nd instance, counterfactual, and unstaged primary -> rejected with zero mutation.
        let cl = |s: &AccountingStepper| s.clone_head_without_history().expect("clone");
        let (mut st_b, mut st_a2) = (cl(&stp_b), cl(&stp_a_dup));
        step1(&mut st_b, &ticks[0], 2.0);
        step1(&mut st_a2, &ticks[0], 3.0);
        let mut cf_a = stp_a.fork_counterfactual(spec.clone()).expect("cf");
        assert!(matches!(cf_a.clone_head_without_history(), Err(BacktestError::ReceiptGuard(_))));
        for bad_h in [st_b, st_a2, stp_b] {
            rej(stp_a.apply_head_from(bad_h));
        }
        assert_eq!(stp_a.position_qty(), 0.0);
        assert!((stp_a.total_equity() - 100_000.0).abs() < 1e-9);
        // 2) Valid tick 0 commit succeeds; duplicate/stale tick 0 & cf receiver rejected; bankrupt continuation succeeds.
        let (mut st_ok0, mut st_dup0) = (cl(&stp_a), cl(&stp_a));
        step1(&mut st_ok0, &ticks[0], 1.5);
        step1(&mut st_dup0, &ticks[0], 4.0);
        rej(cf_a.apply_head_from(cl(&st_dup0)));
        stp_a.apply_head_from(st_ok0).expect("valid tick 0");
        let snap0 = (stp_a.total_equity(), stp_a.position_qty(), stp_a.unit_nav());
        assert_eq!(snap0.1, 1.5);
        rej(stp_a.apply_head_from(st_dup0));
        assert_eq!(
            (stp_a.total_equity(), stp_a.position_qty(), stp_a.unit_nav()),
            snap0
        );
        // 2b) Receiver with active_tick (unfinished ticks[1]) MUST reject clone_head_without_history AND staged validate/apply with zero mutation.
        let mut st_pre1 = cl(&stp_a);
        step1(&mut st_pre1, &ticks[1], 1.5);
        let open1 = stp_a.begin_bar(&ticks[1], None, 0.0).expect("begin 1");
        let dbg_mid = format!("{stp_a:?}");
        assert!(matches!(stp_a.clone_head_without_history(), Err(BacktestError::ReceiptGuard(_))));
        rej(stp_a.validate_head_from(&st_pre1));
        rej(stp_a.apply_head_from(st_pre1));
        assert_eq!(format!("{stp_a:?}"), dbg_mid);
        let slv1 = qdp_bt::SleeveTarget {
            sleeve_id: "s".into(),
            target_qty: 1.5,
            is_maker: false,
        };
        stp_a
            .finish_bar(&ticks[1], open1, &[slv1])
            .expect("finish 1");
        let mut st_ok2 = cl(&stp_a);
        step1(&mut st_ok2, &ticks[2], 5_000_000.0);
        stp_a.validate_head_from(&st_ok2).expect("valid tick 2");
        stp_a.apply_head_from(st_ok2).expect("bankrupt tick 2");
        assert!(stp_a.is_bankrupt());
        let (mut st_bk3, mut st_bk3_dup) = (cl(&stp_a), cl(&stp_a));
        step1(&mut st_bk3, &ticks[3], 0.0);
        step1(&mut st_bk3_dup, &ticks[3], 0.0);
        stp_a.apply_head_from(st_bk3).expect("post-bankrupt tick 3");
        rej(stp_a.apply_head_from(st_bk3_dup));

        // 3) MEDIUM H7: Bind cross-spec executable bl_strat (State = ()), then rebind WITHOUT bl_strat -> all Unbound.
        let bl_s = erase_strategy(CashAuditStrat {
            spec: StrategySpec::new("unit-bl", 1, vec![inst], vec![], BTreeMap::new()),
            log: Arc::new(std::sync::Mutex::new(Vec::new())),
            inst,
        });
        let inps = issue_inputs(&tl, &gate_sk, &spec.symbol, &frames, now).await;
        let req = bt_req("rebind-bl", inst, spec.clone(), rcpt, inps.clone(), frames.clone());
        let bl = eng
            .run_dyn_strategy(bl_s.as_ref(), &req, &tl, Some(TimestampUs(now)))
            .await
            .expect("bt")
            .freeze_baseline()
            .expect("bl");
        let dm = erase_strategy(
            DualMaFundingStrategy::try_new(base_strategy_cfg(inst, "dm-cand", 2, 3)).expect("dm"),
        );
        let cfg = PaperSimConfig {
            workspace_id: WS,
            family_id: FAM.into(),
            arena_id: "m4-1c-rebind".into(),
            instrument_id: inst,
            instrument: spec.clone(),
            initial_cash: 100_000.0,
            collateral: None,
            lot_size: None,
        };
        let mut sim =
            PaperSimEngine::with_clock(cfg, gate_sk.verifying_key(), Arc::new(FixedClock(now)))
                .expect("sim");
        sim.register_candidate("c-rebind", dm).expect("reg");
        let mut bk_cfg = base_strategy_cfg(inst, "bk-cand", 2, 3);
        bk_cfg.trend_qty = 5_000_000.0;
        let bk_s = erase_strategy(DualMaFundingStrategy::try_new(bk_cfg).expect("bk"));
        sim.register_candidate("c-bk", bk_s).expect("reg bk");
        let bl_s_for_r48 = bl_s.clone();
        let bl_for_r48 = bl.clone();
        sim.bind_candidate_baseline_with_strategy("c-rebind", bl.clone(), Some(bl_s), &tl)
            .await
            .expect("bind 1");
        sim.bind_candidate_baseline("c-rebind", bl, &tl)
            .await
            .expect("rebind 2");
        sim.authorize_batch_with_inputs(&frames, &[], None, &inps, &env, &tl, Some(TimestampUs(now)))
            .await
            .expect("auth");
        for f in &frames {
            sim.on_closed_bar(f, 0.0).expect("no StateMismatch");
        }
        let rep = sim.query_candidate_report("c-rebind").expect("rep");
        let bk_rep = sim.query_candidate_report("c-bk").expect("bk rep");
        assert!(bk_rep.summary.bankrupt && bk_rep.summary.bars_processed == frames.len());
        assert_eq!(rep.summary.bars_processed, frames.len());
        assert!(
            rep.drift_series
                .iter()
                .all(|d| matches!(d.attribution, DriftAttribution::Unbound { .. }))
        );

        // 4) Codex #47: Real AccessGateway::export_attested_input_rows attests primary volume,
        // auxiliary_bars, and indicators; missing or tampered inputs rejected BEFORE strategy callback.
        let mut rich = frames[..2].to_vec();
        let r1_t = rich[1].bar.close_time;
        let aux_b = ClosedBar::try_new_with_domain(
            ClosedBarInput { instrument_id: InstrumentId(77), ..*rich[1].bar },
            PriceDomain::PositiveOnly,
        )
        .expect("aux");
        let ind_out = IndicatorOutput::new().with("ema", FieldValue::F64(1010.0));
        rich[1].auxiliary_bars.push(aux_b);
        rich[1].indicators.push(TimedIndicatorOutput {
            instrument_id: inst, spec_hash: "4".repeat(64),
            as_of_time: r1_t, available_at: r1_t, output: ind_out.clone(),
        });
        let r47_rcpt = issue_receipt(&tl, &gate_sk, &spec.symbol, &rich, now).await;
        let r47_env = ReceiptEnvelope { receipt: r47_rcpt.clone(), allow_holdout_ceremony: false };
        let tmp_gw = TempDir::new().expect("tmp");
        let qe = QueryEngine::try_new(
            QueryEngineConfig::with_spill_dir(tmp_gw.path().join("spill")),
            ObjectStoreResolver::new(),
        ).expect("qe");
        let mut gw_cfg = GatewayConfig::new("qdp", gate_sk.clone(), [29u8; 32]);
        gw_cfg.holdout_cutoff_us = Some(now + DAY_US);
        let gw = AccessGateway::new(store.clone(), qe, gw_cfg).with_clock(Arc::new(FixedClock(now)));
        let ts_dt = DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()));
        let mk_ts = |xs: Vec<i64>| Arc::new(TimestampMicrosecondArray::from_iter_values(xs).with_timezone("UTC"));
        let flds = |xs: &[(&str, DataType, bool)]| {
            Arc::new(ArrowSchema::new(xs.iter().map(|(n, d, b)| Field::new(*n, d.clone(), *b)).collect::<Vec<_>>()))
        };
        let b_sc = flds(&[
            ("symbol", DataType::Utf8, false), ("instrument_id", DataType::Int64, false),
            ("open_time_us", ts_dt.clone(), false), ("close_time_us", ts_dt.clone(), false),
            ("available_at_us", ts_dt.clone(), false), ("open", DataType::Float64, false),
            ("high", DataType::Float64, false), ("low", DataType::Float64, false),
            ("close", DataType::Float64, false), ("volume", DataType::Float64, false),
            ("turnover", DataType::Float64, true), ("mark_close", DataType::Float64, true),
            ("funding_rate", DataType::Float64, true),
        ]);
        let mk_bar = |syms: Vec<&str>, bs: &[ClosedBar]| {
            let fa = |g: fn(&ClosedBar) -> f64| Arc::new(Float64Array::from_iter_values(bs.iter().map(g)));
            let oa = |g: fn(&ClosedBar) -> Option<f64>| Arc::new(Float64Array::from_iter(bs.iter().map(g)));
            RecordBatch::try_new(b_sc.clone(), vec![
                Arc::new(StringArray::from(syms)),
                Arc::new(Int64Array::from_iter_values(bs.iter().map(|b| b.instrument_id.0))),
                mk_ts(bs.iter().map(|b| b.open_time.0).collect()),
                mk_ts(bs.iter().map(|b| b.close_time.0).collect()),
                mk_ts(bs.iter().map(|b| b.available_at.0).collect()),
                fa(|b| b.open), fa(|b| b.high), fa(|b| b.low), fa(|b| b.close), fa(|b| b.volume),
                oa(|b| b.turnover), oa(|b| b.mark_close), oa(|b| b.funding_rate),
            ]).expect("rb")
        };
        let pri_bs: Vec<_> = rich.iter().map(|f| f.bar).collect();
        let (prb, arb) = (mk_bar(vec![&spec.symbol, &spec.symbol], &pri_bs), mk_bar(vec!["AUX-77"], &[aux_b]));
        let isc = flds(&[("symbol", DataType::Utf8, false), ("instrument_id", DataType::Int64, false), ("spec_hash", DataType::Utf8, false), ("as_of_time_us", ts_dt.clone(), false), ("available_at_us", ts_dt.clone(), false), ("output_sha256", DataType::Utf8, false)]);
        let irb = RecordBatch::try_new(isc.clone(), vec![Arc::new(StringArray::from(vec![spec.symbol.as_str()])), Arc::new(Int64Array::from_iter_values([inst.0])), Arc::new(StringArray::from(vec!["4".repeat(64)])), mk_ts(vec![r1_t.0]), mk_ts(vec![r1_t.0]), Arc::new(StringArray::from(vec![ind_out.digest_hex()]))]).expect("irb");
        let p_sc = flds(&[("symbol", DataType::Utf8, false), ("instrument_id", DataType::Int64, false), ("spec_hash", DataType::Utf8, false), ("as_of_time_us", ts_dt.clone(), false), ("available_at_us", ts_dt.clone(), false), ("published_at", ts_dt, false), ("output_sha256", DataType::Utf8, false)]);
        let prb_late = RecordBatch::try_new(p_sc.clone(), vec![Arc::new(StringArray::from(vec![spec.symbol.as_str()])), Arc::new(Int64Array::from_iter_values([inst.0])), Arc::new(StringArray::from(vec!["4".repeat(64)])), mk_ts(vec![r1_t.0]), mk_ts(vec![r1_t.0]), mk_ts(vec![r1_t.0 + 3_600_000_000]), Arc::new(StringArray::from(vec![ind_out.digest_hex()]))]).expect("prb_late");
        for (fqn, pit_c, sc, rb) in [("qdp.silver.pri_bars", "available_at_us", b_sc.clone(), prb), ("qdp.silver.aux_bars", "available_at_us", b_sc, arb), ("qdp.silver.inds", "available_at_us", isc, irb), ("qdp.silver.pit_late", "published_at", p_sc, prb_late)] {
            store.register_table_owner(&TableOwner { table_fqn: fqn.into(), table_owner: "qdp-worker".into(), access_class: AccessClass::Metered, pit_time_col: pit_c.into(), license_class: LicenseClass::SyntheticPublic }).await.expect("own");
            gw.register_extra_table(fqn, Arc::new(MemTable::try_new(sc, vec![vec![rb]]).expect("mt")));
        }
        let mut g_req = AccessRequestContext::new("quant-researcher", WS, FAM);
        g_req.as_of_cutoff_us = Some(now + 7_200_000_000);
        let b_sel = "SELECT symbol, instrument_id, open_time_us, close_time_us, available_at_us, open, high, low, close, volume, turnover, mark_close, funding_rate FROM";
        let (pr, _) = gw.export_attested_input_rows(&g_req, &format!("{b_sel} qdp.silver.pri_bars"), None).await.expect("pri");
        let (ar, _) = gw.export_attested_input_rows(&g_req, &format!("{b_sel} qdp.silver.aux_bars"), None).await.expect("aux");
        let (ir, _) = gw.export_attested_input_rows(&g_req, "SELECT symbol, instrument_id, spec_hash, as_of_time_us, available_at_us, output_sha256 FROM qdp.silver.inds", None).await.expect("ind");
        assert!(gw.export_attested_input_rows(&g_req, "SELECT symbol, instrument_id, spec_hash, as_of_time_us, available_at_us, published_at, output_sha256 FROM qdp.silver.pit_late", None).await.is_err());
        let mk_e = |receipt| ReceiptEnvelope { receipt, allow_holdout_ceremony: false };
        let gw_inps = StrategyInputReceipts { primary_bars: Some(mk_e(pr)), auxiliary_bars: Some(mk_e(ar)), indicators: Some(mk_e(ir)) };
        let spy_log = Arc::new(std::sync::Mutex::new(Vec::new()));
        let spy_s = erase_strategy(CashAuditStrat { spec: StrategySpec::new("r47-spy", 1, vec![inst], vec![], BTreeMap::new()), log: spy_log.clone(), inst });
        let mut r47_sim = PaperSimEngine::with_clock(PaperSimConfig { workspace_id: WS, family_id: FAM.into(), arena_id: "r47-arena".into(), instrument_id: inst, instrument: spec.clone(), initial_cash: 100_000.0, collateral: None, lot_size: None }, gate_sk.verifying_key(), Arc::new(FixedClock(now))).expect("r47 sim");
        r47_sim.register_candidate("c-r47", spy_s.clone()).expect("reg");
        let mut bad_vol = rich.clone();
        bad_vol[0].bar = ClosedBar::try_new_with_domain(ClosedBarInput { volume: 0.0, ..*bad_vol[0].bar }, PriceDomain::PositiveOnly).expect("bv");
        let mut bad_ind = rich.clone();
        bad_ind[1].indicators[0].output = IndicatorOutput::new().with("ema", FieldValue::F64(9999.0));
        let (no_aux, no_ind) = (StrategyInputReceipts { auxiliary_bars: None, ..gw_inps.clone() }, StrategyInputReceipts { indicators: None, ..gw_inps.clone() });
        for (fs, ins) in [(&rich, &StrategyInputReceipts::default()), (&bad_vol, &gw_inps), (&rich, &no_aux), (&rich, &no_ind), (&bad_ind, &gw_inps)] {
            assert!(matches!(eng.run_dyn_strategy(spy_s.as_ref(), &bt_req("r47-bad", inst, spec.clone(), r47_rcpt.clone(), ins.clone(), fs.clone()), &tl, Some(TimestampUs(now))).await, Err(BacktestError::ReceiptGuard(_))));
            assert!(matches!(r47_sim.authorize_batch_with_inputs(fs, &[], None, ins, &r47_env, &tl, Some(TimestampUs(now))).await, Err(SimError::ReceiptGuard(_))));
        }
        assert!(spy_log.lock().expect("log").is_empty());
        let ok_req = bt_req("r47-ok", inst, spec.clone(), r47_rcpt.clone(), gw_inps.clone(), rich.clone());
        let out_ok = eng.run_dyn_strategy(spy_s.as_ref(), &ok_req, &tl, Some(TimestampUs(now))).await.expect("gw-attested bt ok");
        r47_sim.authorize_batch_with_inputs(&rich, &[], None, &gw_inps, &r47_env, &tl, Some(TimestampUs(now))).await.expect("gw-attested sim ok");
        let eng_exp = BacktestEngine::with_clock(gate_sk.verifying_key(), Arc::new(FixedClock(now + 10 * DAY_US)));
        let rec_ok = eng_exp.run_dyn_strategy(spy_s.as_ref(), &ok_req, &tl, Some(TimestampUs(now))).await.expect("expired input recovers completed result");
        assert_eq!(rec_ok.report.returns_sha256, out_ok.report.returns_sha256);
        let exp_new = bt_req("r47-exp-new", inst, spec.clone(), r47_rcpt, gw_inps, rich);
        assert!(matches!(eng_exp.run_dyn_strategy(spy_s.as_ref(), &exp_new, &tl, Some(TimestampUs(now))).await, Err(BacktestError::ReceiptGuard(_))));
        assert!(!tl.verify_ledger_chain(WS, FAM).await.expect("ch").iter().any(|e| e.payload.get("candidate_id").and_then(|v| v.as_str()) == Some("r47-exp-new")));

        // 5) Codex #48: Production RemoteMediumSeal issuance + run_live_burn_in_system_clock directly yields RemoteExchangeSandbox.
        let obs_sk = SigningKey::from_bytes(&[48u8; 32]);
        let rem_ep = SandboxEndpoint::parse("https://testnet.binancefuture.com", true).expect("ep");
        register_trusted_sandbox_observer(store, &TrustedSandboxObserver {
            workspace_id: WS, venue_name: "rem-sbx-48".into(), sandbox_endpoint: rem_ep.as_str().into(),
            observer_id: "obs-r48".into(), verifying_key_hex: hex::encode(obs_sk.verifying_key().to_bytes()),
        }).await.expect("reg obs 48");
        let sys_now = chrono::Utc::now().timestamp_micros();
        let proof = RemoteAdapterSessionProof {
            workspace_id: WS, venue_name: "rem-sbx-48".into(), sandbox_endpoint: rem_ep.as_str().into(),
            observer_id: "obs-r48".into(), session_id: "sess-48-1".into(), adapter_kind: "binance_testnet_rest_v1".into(),
            issued_at: TimestampUs(sys_now - 10_000_000), expires_at: TimestampUs(sys_now + 3_600_000_000), signature_hex: String::new(),
        }.sign(&obs_sk).expect("sign proof");
        let in_mem_48 = InMemorySandboxVenue::new("rem-sbx-48", rem_ep.clone(), venue_rules(), SandboxFaults::default());
        assert!(matches!(issue_remote_medium_seal(store, &in_mem_48, &proof).await, Err(SimError::LiveEndpointRejected(_))));
        assert!(matches!(issue_remote_medium_seal(store, &LiveSandboxHarness(in_mem_48), &proof).await, Err(SimError::LiveEndpointRejected(_))));
        let rem_ad = Arc::new(VerifiedRemoteAdapter(
            InMemorySandboxVenue::new("rem-sbx-48", rem_ep, venue_rules(), SandboxFaults::default()), OnceLock::new(),
        ));
        let mut bad_kind_p = proof.clone();
        bad_kind_p.adapter_kind = "in_memory_stub".into();
        let bad_kind_p = bad_kind_p.sign(&obs_sk).expect("s");
        assert!(matches!(issue_remote_medium_seal(store, rem_ad.as_ref(), &bad_kind_p).await, Err(SimError::LiveEndpointRejected(_))));
        let bad_sig_p = proof.clone().sign(&SigningKey::from_bytes(&[99u8; 32])).expect("s");
        assert!(matches!(issue_remote_medium_seal(store, rem_ad.as_ref(), &bad_sig_p).await, Err(SimError::ReceiptGuard(_))));
        let seal = issue_remote_medium_seal(store, rem_ad.as_ref(), &proof).await.expect("mint seal");
        rem_ad.1.set(seal).expect("attach seal");
        let r48_pva = PvAuth::issue(&tl, &gate_sk, &spec.symbol, &frames, now).await;
        let r48_sys_pva = PvAuth::issue(&tl, &gate_sk, &spec.symbol, &frames, sys_now).await;
        let rem_runner = PaperVenueRunner::new(pv_cfg(inst, venue_rules(), 100_000.0, 2), rem_ad).expect("runner");
        assert!(matches!(rem_runner.run_burn_in(bl_s_for_r48.as_ref(), &frames, &bl_for_r48, &StepObservationClock::from_frames(&frames), &r48_pva.m("r48")).await, Err(SimError::InvalidInput(_))));
        assert!(matches!(rem_runner.run_live_burn_in_system_clock(bl_s_for_r48.as_ref(), &frames, &bl_for_r48, &r48_pva.m("rebind-bl")).await, Err(SimError::ReceiptGuard(_))));
        let syn_art = rem_runner.run_burn_in(bl_s_for_r48.as_ref(), &frames, &bl_for_r48, &StepObservationClock::from_frames(&frames), &r48_pva.m("rebind-bl")).await.expect("syn");
        assert_eq!((syn_art.execution_medium(), syn_art.clock_source()), (ExecutionMedium::LocalInMemory, ClockSource::Synthetic));
        let (ev_48, sh_48) = (Gate1Evaluator::strict(), ShadowForwardLedger::new(store.clone()));
        assert!(matches!(ev_48.evaluate_and_persist_promotion(store, &sh_48, &bl_for_r48, &syn_art, "r48-syn").await, Err(SimError::LiveEndpointRejected(_))));
        let real_art = rem_runner.run_live_burn_in_system_clock(bl_s_for_r48.as_ref(), &frames, &bl_for_r48, &r48_sys_pva.m("rebind-bl")).await.expect("real live");
        assert_eq!((real_art.execution_medium(), real_art.clock_source()), (ExecutionMedium::RemoteExchangeSandbox, ClockSource::SystemWallClock));
        let real_obs = sign_obs(&obs_sk, "obs-r48", "r48-real-runner", &bl_for_r48, &real_art);
        record_sandbox_observation(store, &real_obs).await.expect("rec real obs");
        let real_v = ev_48.evaluate_and_persist_promotion(store, &sh_48, &bl_for_r48, &real_art, "r48-real-runner").await.expect("real runner evaluated");
        assert!(!real_v.passed && real_v.failure_reasons.iter().any(|r| matches!(r, Gate1FailureReason::InsufficientDuration { .. })));
        assert!(!real_v.failure_reasons.contains(&Gate1FailureReason::ReplayOnlyNotLiveBurnIn));
        assert!(!real_v.failure_reasons.iter().any(|r| matches!(r, Gate1FailureReason::NonZeroL1SignalDrift { .. })));
    })
    .await;
}

#[tokio::test]
async fn multi_input_receipts_aggregate_holdout_count_as_single_trial_bind_price_domain_and_block_unsettled_clone()
 {
    on_every_backend("m4_1d_closure", async |store| {
        let inst = InstrumentId::from_canonical_key("sandbox:BTC-USDT-PERP");
        let spec = perp_spec();
        let tl = TrialLedger::new(store.clone());
        let (gate_sk, judge_sk) = (SigningKey::from_bytes(&[61u8; 32]), SigningKey::from_bytes(&[62u8; 32]));
        let mut rich = build_frames(inst, 8);
        let li = rich.len() - 1;
        let now = rich[li].tick.timestamp_us + 20_000_000;
        let ho_cut = rich[li].bar.close_time.0 + 1_000_000; // primary bars <= ho_cut (0 holdout rows)
        let aux_ts = TimestampUs(ho_cut + 2_000_000); // aux + ind > ho_cut (1 holdout row each)
        let aux_in = ClosedBarInput { instrument_id: InstrumentId(88), available_at: aux_ts, ..*rich[li].bar };
        let aux_pos = ClosedBar::try_new_with_domain(aux_in, PriceDomain::PositiveOnly).expect("aux pos");
        let aux_sig = ClosedBar::try_new_with_domain(aux_in, PriceDomain::Signed).expect("aux sig");
        // (3) PriceDomain MUST distinguish canonical digests even with identical values/timestamps.
        assert_ne!(
            attested_input_rows_sha256(&[closed_bar_to_attested(&aux_pos)]).expect("d pos"),
            attested_input_rows_sha256(&[closed_bar_to_attested(&aux_sig)]).expect("d sig"),
        );
        let ind_out = IndicatorOutput::new().with("ema", FieldValue::F64(1025.0));
        let r3_ct = rich[li].bar.close_time;
        rich[li].auxiliary_bars.push(aux_pos);
        rich[li].indicators.push(TimedIndicatorOutput {
            instrument_id: inst, spec_hash: "5".repeat(64),
            as_of_time: r3_ct, available_at: aux_ts, output: ind_out.clone(),
        });
        let tmp_gw = TempDir::new().expect("tmp");
        let qe = QueryEngine::try_new(QueryEngineConfig::with_spill_dir(tmp_gw.path().join("spill")), ObjectStoreResolver::new()).expect("qe");
        let mut gw_cfg = GatewayConfig::new("qdp", gate_sk.clone(), [41u8; 32]);
        gw_cfg.holdout_cutoff_us = Some(ho_cut);
        let gw = AccessGateway::new(store.clone(), qe, gw_cfg).with_clock(Arc::new(FixedClock(now)));
        let ts_dt = DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()));
        let mk_ts = |xs: Vec<i64>| Arc::new(TimestampMicrosecondArray::from_iter_values(xs).with_timezone("UTC"));
        let flds = |xs: &[(&str, DataType, bool)]| Arc::new(ArrowSchema::new(xs.iter().map(|(n, d, b)| Field::new(*n, d.clone(), *b)).collect::<Vec<_>>()));
        let b_sc = flds(&[
            ("symbol", DataType::Utf8, false), ("instrument_id", DataType::Int64, false),
            ("open_time_us", ts_dt.clone(), false), ("close_time_us", ts_dt.clone(), false),
            ("available_at_us", ts_dt.clone(), false), ("open", DataType::Float64, false),
            ("high", DataType::Float64, false), ("low", DataType::Float64, false),
            ("close", DataType::Float64, false), ("volume", DataType::Float64, false),
            ("turnover", DataType::Float64, true), ("mark_close", DataType::Float64, true),
            ("funding_rate", DataType::Float64, true), ("price_domain", DataType::Utf8, false),
        ]);
        let mk_bar = |syms: Vec<&str>, bs: &[ClosedBar], doms: Vec<&str>| {
            let fa = |g: fn(&ClosedBar) -> f64| Arc::new(Float64Array::from_iter_values(bs.iter().map(g)));
            let oa = |g: fn(&ClosedBar) -> Option<f64>| Arc::new(Float64Array::from_iter(bs.iter().map(g)));
            RecordBatch::try_new(b_sc.clone(), vec![
                Arc::new(StringArray::from(syms)), Arc::new(Int64Array::from_iter_values(bs.iter().map(|b| b.instrument_id.0))),
                mk_ts(bs.iter().map(|b| b.open_time.0).collect()), mk_ts(bs.iter().map(|b| b.close_time.0).collect()),
                mk_ts(bs.iter().map(|b| b.available_at.0).collect()),
                fa(|b| b.open), fa(|b| b.high), fa(|b| b.low), fa(|b| b.close), fa(|b| b.volume),
                oa(|b| b.turnover), oa(|b| b.mark_close), oa(|b| b.funding_rate), Arc::new(StringArray::from(doms)),
            ]).expect("rb")
        };
        let isc = flds(&[
            ("symbol", DataType::Utf8, false), ("instrument_id", DataType::Int64, false),
            ("spec_hash", DataType::Utf8, false), ("as_of_time_us", ts_dt.clone(), false),
            ("available_at_us", ts_dt.clone(), false), ("output_sha256", DataType::Utf8, false),
        ]);
        let pri_bs: Vec<_> = rich.iter().map(|f| f.bar).collect();
        let neg_bar = ClosedBar::try_new_with_domain(ClosedBarInput { open: -5.0, high: -4.0, low: -6.0, close: -5.0, mark_close: Some(-5.0), ..aux_in }, PriceDomain::Signed).expect("neg");
        let irb = RecordBatch::try_new(isc.clone(), vec![
            Arc::new(StringArray::from(vec![spec.symbol.as_str()])), Arc::new(Int64Array::from_iter_values([inst.0])),
            Arc::new(StringArray::from(vec!["5".repeat(64)])), mk_ts(vec![r3_ct.0]), mk_ts(vec![aux_ts.0]),
            Arc::new(StringArray::from(vec![ind_out.digest_hex()])),
        ]).expect("irb");
        let tbls = [
            ("qdp.silver.m41d_pri", AccessClass::Protected, b_sc.clone(), mk_bar(vec![&spec.symbol; rich.len()], &pri_bs, vec!["positive_only"; rich.len()])),
            ("qdp.silver.m41d_aux", AccessClass::Protected, b_sc.clone(), mk_bar(vec!["AUX-88"], &[aux_pos], vec!["positive_only"])),
            ("qdp.silver.m41d_aux_sig", AccessClass::Protected, b_sc.clone(), mk_bar(vec!["AUX-88"], &[aux_sig], vec!["signed"])),
            ("qdp.silver.m41d_neg", AccessClass::Metered, b_sc.clone(), mk_bar(vec!["NEG-1"], &[neg_bar], vec!["signed"])),
            ("qdp.silver.m41d_ind", AccessClass::Protected, isc.clone(), irb),
        ];
        for (fqn, cls, sc, rb) in tbls {
            store.register_table_owner(&TableOwner { table_fqn: fqn.into(), table_owner: "qdp-worker".into(), access_class: cls, pit_time_col: "available_at_us".into(), license_class: LicenseClass::SyntheticPublic }).await.expect("own");
            gw.register_extra_table(fqn, Arc::new(MemTable::try_new(sc, vec![vec![rb]]).expect("mt")));
        }
        let b_sel = "SELECT symbol, instrument_id, open_time_us, close_time_us, available_at_us, open, high, low, close, volume, turnover, mark_close, funding_rate, price_domain FROM";
        let i_sel = "SELECT symbol, instrument_id, spec_hash, as_of_time_us, available_at_us, output_sha256 FROM";
        let eng = BacktestEngine::with_clock(gate_sk.verifying_key(), Arc::new(FixedClock(now)));
        let spy_log = Arc::new(std::sync::Mutex::new(Vec::new()));
        let spy_s = erase_strategy(CashAuditStrat { spec: StrategySpec::new("m41d-spy", 1, vec![inst], vec![], BTreeMap::new()), log: spy_log.clone(), inst });
        let act_s = erase_strategy(DualMaFundingStrategy::try_new(base_strategy_cfg(inst, "m41d-dm", 2, 3)).expect("dm"));
        let mk_tick_r = |fam: &str, unl: bool| {
            let (tl_c, sk_c, sym, fs) = (tl.clone(), gate_sk.clone(), spec.symbol.clone(), rich.clone());
            let fam_s = fam.to_owned();
            async move {
                let ticks: Vec<_> = fs.iter().map(|f| f.tick.clone()).collect();
                let bars: Vec<_> = ticks.iter().map(|t| t.to_attested_bar(&sym)).collect();
                let last_ts = ticks.last().expect("l").timestamp_us;
                let claim = ReadReceiptClaim {
                    workspace_id: WS, family_id: fam_s.clone(), principal: "quant-researcher".into(),
                    table_fqns: vec!["qdp.silver.m41d_pri".into()],
                    snapshot_ids: BTreeMap::from([("qdp.silver.m41d_pri".into(), Some(1))]),
                    files_digest: "a".repeat(64),
                    projected_columns: BTreeMap::from([("qdp.silver.m41d_pri".into(), vec!["available_at".into(), "close".into()])]),
                    normalized_predicate_sha256: sha256_hex(b"m41d"), effective_cutoff_us: Some(now),
                    holdout_unlocked: unl, policy_version: "qdp-access-policy-v1".into(),
                    issued_at_us: now - 1_000, expires_at_us: now + DAY_US, holdout_rows_exposed: 0,
                    coverage: Some(MarketSliceCoverage {
                        symbols: vec![sym], min_event_time_us: ticks[0].timestamp_us, max_event_time_us: last_ts,
                        max_available_at_us: last_ts, delayed_availability_rows: 0, funding_attested: true,
                        mark_attested: true, rows_scanned: bars.len() as u64, bars_sha256: attested_bars_sha256(&bars), timeline_sha256: None,
                    }),
                };
                let val = serde_json::to_value(&claim).expect("val");
                let dg = vec![sha256_hex(canonical_json_string(&val).expect("c").as_bytes()), claim.public_claim_sha256().expect("pc")];
                let e = tl_c.append((WS, fam_s.as_str(), "read_receipt"), val, dg, Some(TimestampUs(now - 1_000))).await.expect("app");
                ReadReceiptV2::sign(claim, e.seq, Some(e.entry_sha256), &sk_c).expect("sign")
            }
        };
        let mk_req = |fam: &str, cid: &str, r: ReadReceiptV2, ho: bool, ins: StrategyInputReceipts, fs: Vec<StrategyBarFrame>| StrategyBacktestRequest {
            config: BacktestConfig { workspace_id: WS, family_id: fam.into(), candidate_id: cid.into(), trial_id: None, initial_cash: 100_000.0, collateral: None, periods_per_year: 252.0 },
            instrument_id: inst, instrument: spec.clone(), receipt: ReceiptEnvelope { receipt: r, allow_holdout_ceremony: ho }, input_receipts: ins, frames: fs, cash_flows: vec![],
        };

        // (1) HIGH #47: Holdout policy enforcement + deduplicated holdout_rows_exposed aggregation + PriceDomain swap rejection.
        let mk_iv = |id: InstrumentId, cls: &str, sym: &str| InstrumentVersion {
            workspace_id: WS, instrument_id: id, venue: "fred".into(), asset_class: cls.into(),
            symbol: sym.into(), base_asset: None, quote_asset: "USD".into(), settle_asset: "USD".into(),
            calendar_id: "US".into(), contract_size: rust_decimal::Decimal::ONE, tick_size: rust_decimal::Decimal::ONE,
            qty_step: rust_decimal::Decimal::ONE, min_order_qty: rust_decimal::Decimal::ONE,
            min_notional_usd: rust_decimal::Decimal::ONE, max_leverage: rust_decimal::Decimal::ONE,
            funding_interval_h: None, copy_trading_eligible: None, margin_tiers_json: json!([]),
            fee_tiers_json: json!({}), status: "active".into(), license_class: LicenseClass::SyntheticPublic,
            listed_at: None, delisted_at: None, effective_from: TimestampUs(BASE_TS), effective_to: None,
            available_at: TimestampUs(BASE_TS), source_batch: "m41d".into(),
        };
        // Register non-rate instrument (AUX-88 as linear_perp) in CatalogStore: explicit row price_domain='signed' MUST remain allowed!
        store.upsert_instrument_version(&mk_iv(InstrumentId(88), "linear_perp", "AUX-88")).await.expect("upsert aux linear_perp");
        let fam_ho = "fam-m41d-ho";
        let tok_ho = HoldoutUnlockToken::issue(&gate_sk, "quant-researcher", WS, vec!["qdp.silver.m41d_pri".into(), "qdp.silver.m41d_aux".into(), "qdp.silver.m41d_aux_sig".into(), "qdp.silver.m41d_ind".into()], (BASE_TS, now + DAY_US), "oos-cer").expect("tok");
        let mut g_ho = AccessRequestContext::new("quant-researcher", WS, fam_ho);
        (g_ho.as_of_cutoff_us, g_ho.unlock_token) = (Some(now), Some(tok_ho));
        let (pr_ho, _) = gw.export_attested_input_rows(&g_ho, &format!("{b_sel} qdp.silver.m41d_pri"), None).await.expect("pr ho");
        let (ar_ho, _) = gw.export_attested_input_rows(&g_ho, &format!("{b_sel} qdp.silver.m41d_aux"), None).await.expect("ar ho");
        let (ar_sig, _) = gw.export_attested_input_rows_with_domain(&g_ho, &format!("{b_sel} qdp.silver.m41d_aux_sig"), None, PriceDomain::Signed).await.expect("ar sig");
        let (ar_sig_auto, _) = gw.export_attested_input_rows(&g_ho, &format!("{b_sel} qdp.silver.m41d_aux_sig"), None).await.expect("ar sig auto on registered non-rate");
        assert_eq!(ar_sig_auto.claim.coverage.as_ref().expect("cov").bars_sha256, ar_sig.claim.coverage.as_ref().expect("cov").bars_sha256);
        let (ir_ho, _) = gw.export_attested_input_rows(&g_ho, &format!("{i_sel} qdp.silver.m41d_ind"), None).await.expect("ir ho");
        // M4-1d R2 MEDIUM 2: omitting `price_domain` on a source table that has `price_domain` MUST fail (never sign as PositiveOnly)!
        let b_sel_no_pd = "SELECT symbol, instrument_id, open_time_us, close_time_us, available_at_us, open, high, low, close, volume, turnover, mark_close, funding_rate FROM";
        assert!(gw.export_attested_input_rows(&g_ho, &format!("{b_sel_no_pd} qdp.silver.m41d_aux_sig"), None).await.is_err());
        assert!(gw.export_attested_input_rows_with_domain(&g_ho, &format!("{b_sel} qdp.silver.m41d_neg"), None, PriceDomain::PositiveOnly).await.is_err());
        // Source table without `price_domain` column whose instrument is registered as `macro_rate` in CatalogStore MUST inherit Signed domain!
        let rate_id = InstrumentId(99);
        store.upsert_instrument_version(&mk_iv(rate_id, "macro_rate", "SOFR-3M")).await.expect("upsert macro_rate");
        let rate_bar = ClosedBar::try_new_with_domain(ClosedBarInput { instrument_id: rate_id, turnover: None, mark_close: None, funding_rate: None, ..*rich[0].bar }, PriceDomain::Signed).expect("rate");
        let r_sc = flds(&[
            ("symbol", DataType::Utf8, false), ("instrument_id", DataType::Int64, false),
            ("open_time_us", ts_dt.clone(), false), ("close_time_us", ts_dt.clone(), false),
            ("available_at_us", ts_dt.clone(), false), ("open", DataType::Float64, false),
            ("high", DataType::Float64, false), ("low", DataType::Float64, false),
            ("close", DataType::Float64, false), ("volume", DataType::Float64, false),
        ]);
        let r_rb = RecordBatch::try_new(r_sc.clone(), vec![
            Arc::new(StringArray::from(vec!["SOFR-3M"])), Arc::new(Int64Array::from_iter_values([rate_id.0])),
            mk_ts(vec![rate_bar.open_time.0]), mk_ts(vec![rate_bar.close_time.0]), mk_ts(vec![rate_bar.available_at.0]),
            Arc::new(Float64Array::from_iter_values([rate_bar.open])), Arc::new(Float64Array::from_iter_values([rate_bar.high])),
            Arc::new(Float64Array::from_iter_values([rate_bar.low])), Arc::new(Float64Array::from_iter_values([rate_bar.close])),
            Arc::new(Float64Array::from_iter_values([rate_bar.volume])),
        ]).expect("rate rb");
        store.register_table_owner(&TableOwner { table_fqn: "qdp.silver.m41d_rate".into(), table_owner: "qdp-worker".into(), access_class: AccessClass::Metered, pit_time_col: "available_at_us".into(), license_class: LicenseClass::SyntheticPublic }).await.expect("own rate");
        gw.register_extra_table("qdp.silver.m41d_rate", Arc::new(MemTable::try_new(r_sc, vec![vec![r_rb]]).expect("mt rate")));
        let r_sql = "SELECT symbol, instrument_id, open_time_us, close_time_us, available_at_us, open, high, low, close, volume FROM qdp.silver.m41d_rate";
        let (rr_sig, _) = gw.export_attested_input_rows(&g_ho, r_sql, None).await.expect("catalog Signed");
        assert_eq!(rr_sig.claim.coverage.as_ref().expect("cov").bars_sha256, attested_input_rows_sha256(&[closed_bar_to_attested(&rate_bar)]).expect("d"));
        assert!(gw.export_attested_input_rows_with_domain(&g_ho, r_sql, None, PriceDomain::PositiveOnly).await.is_err());
        assert_eq!((pr_ho.claim.holdout_rows_exposed, ar_ho.claim.holdout_rows_exposed, ir_ho.claim.holdout_rows_exposed), (0, 1, 1));
        let tick_no_ho = mk_tick_r(fam_ho, false).await;
        let tick_ho = mk_tick_r(fam_ho, true).await;
        let mk_in = |ho_a: bool, ar: &ReadReceiptV2| StrategyInputReceipts {
            primary_bars: Some(ReceiptEnvelope { receipt: pr_ho.clone(), allow_holdout_ceremony: ho_a }),
            auxiliary_bars: Some(ReceiptEnvelope { receipt: ar.clone(), allow_holdout_ceremony: ho_a }),
            indicators: Some(ReceiptEnvelope { receipt: ir_ho.clone(), allow_holdout_ceremony: ho_a }),
        };
        let mut sim_ho = PaperSimEngine::with_clock(PaperSimConfig { workspace_id: WS, family_id: fam_ho.into(), arena_id: "m41d-ho".into(), instrument_id: inst, instrument: spec.clone(), initial_cash: 100_000.0, collateral: None, lot_size: None }, gate_sk.verifying_key(), Arc::new(FixedClock(now))).expect("sim");
        sim_ho.register_candidate("c-ho", spy_s.clone()).expect("reg");
        // Aux ceremony override or holdout_rows_exposed > 0 when trial allow_holdout_ceremony = false MUST reject with 0 callbacks!
        for ins_bad in [mk_in(true, &ar_ho), mk_in(false, &ar_ho)] {
            assert!(matches!(eng.run_dyn_strategy(spy_s.as_ref(), &mk_req(fam_ho, "ho-bad", tick_no_ho.clone(), false, ins_bad.clone(), rich.clone()), &tl, Some(TimestampUs(now))).await, Err(BacktestError::ReceiptGuard(_))));
            assert!(matches!(sim_ho.authorize_batch_with_inputs(&rich, &[], None, &ins_bad, &ReceiptEnvelope { receipt: tick_no_ho.clone(), allow_holdout_ceremony: false }, &tl, Some(TimestampUs(now))).await, Err(SimError::ReceiptGuard(_))));
        }
        // PriceDomain swap (Signed aux bar against PositiveOnly receipt) MUST reject before callback on BT & Paper-Sim!
        let mut rich_sig = rich.clone();
        rich_sig[li].auxiliary_bars[0] = aux_sig;
        let ins_ho_pos = mk_in(true, &ar_ho);
        assert!(matches!(eng.run_dyn_strategy(spy_s.as_ref(), &mk_req(fam_ho, "dom-bad", tick_ho.clone(), true, ins_ho_pos.clone(), rich_sig.clone()), &tl, Some(TimestampUs(now))).await, Err(BacktestError::ReceiptGuard(_))));
        assert!(matches!(sim_ho.authorize_batch_with_inputs(&rich_sig, &[], None, &ins_ho_pos, &ReceiptEnvelope { receipt: tick_ho.clone(), allow_holdout_ceremony: true }, &tl, Some(TimestampUs(now))).await, Err(SimError::ReceiptGuard(_))));
        assert!(spy_log.lock().expect("log").is_empty());
        // Positive holdout ceremony (M4-1d R2 MEDIUM 1): ordinary 0-exposure primary tick receipt (holdout_unlocked=false) + unlocked aux/ind receipts succeeds on BT, Paper-Sim, & TrialJudge!
        let ins_ho_sig = mk_in(true, &ar_sig);
        let ho_out = eng.run_dyn_strategy(act_s.as_ref(), &mk_req(fam_ho, "ho-ok", tick_no_ho.clone(), true, ins_ho_sig.clone(), rich_sig.clone()), &tl, Some(TimestampUs(now))).await.expect("ho ok with ordinary primary tick");
        sim_ho.authorize_batch_with_inputs(&rich_sig, &[], None, &ins_ho_sig, &ReceiptEnvelope { receipt: tick_no_ho.clone(), allow_holdout_ceremony: true }, &tl, Some(TimestampUs(now))).await.expect("sim ho ok with ordinary primary tick");
        let ch_ho = tl.verify_ledger_chain(WS, fam_ho).await.expect("ch ho");
        let att_ho = ch_ho.iter().find(|e| e.kind == "evaluation" && e.payload.get("phase").and_then(|v| v.as_str()) == Some("bt_attempt") && e.payload.get("candidate_id").and_then(|v| v.as_str()) == Some("ho-ok")).expect("att ho");
        assert_eq!(att_ho.payload.get("holdout_rows_exposed").and_then(|v| v.as_u64()), Some(2));
        // TrialJudge rejects holdout-exposed trial when allow_holdout_ceremony = false, and accepts with ceremony = true!
        let mut judge = TrialJudge::new(tl.clone(), gate_sk.verifying_key(), judge_sk.clone(), JudgeConfig::default(), LordPlusPlus::new(0.025, 0.05).expect("lord"));
        let ho_rcpts = vec![ReceiptAttestation::from(tick_no_ho.clone()), ReceiptAttestation::from(pr_ho.clone()), ReceiptAttestation::from(ar_sig), ReceiptAttestation::from(ir_ho.clone())];
        assert!(matches!(judge.judge_candidate(CandidateEvaluationInput { workspace_id: WS, family_id: fam_ho.into(), candidate_id: "ho-ok".into(), trial_id: Some(ho_out.report.trial_id.clone()), candidate_returns: ho_out.report.returns.clone(), family_returns: vec![ho_out.report.returns.clone()], incumbent_returns: vec![], crisis_mask: None, receipts: ho_rcpts.clone(), allow_holdout_ceremony: false, recorded_at: Some(TimestampUs(now + 1)) }).await, Err(JudgeError::ReceiptRejected(_))));
        let j_ho = judge.judge_candidate(CandidateEvaluationInput { workspace_id: WS, family_id: fam_ho.into(), candidate_id: "ho-ok".into(), trial_id: Some(ho_out.report.trial_id.clone()), candidate_returns: ho_out.report.returns.clone(), family_returns: vec![ho_out.report.returns.clone()], incumbent_returns: vec![], crisis_mask: None, receipts: ho_rcpts, allow_holdout_ceremony: true, recorded_at: Some(TimestampUs(now + 2)) }).await.expect("judge ho ok");
        assert!(j_ho.proof_bundle.allow_holdout_ceremony);
        verify_proof_bundle(&j_ho.proof_bundle, &gate_sk.verifying_key(), &judge.judge_verifying_key()).expect("verify ho bundle");
        // M4-1d R2 HIGH: authorize_forward_attempt_with_inputs idempotency MUST compare canonical deduplicated extra receipt set & holdout_rows_exposed!
        let ho_ticks: Vec<_> = rich.iter().map(|f| f.tick.clone()).collect();
        let ho_cd = accounting_config_digest_sha256(&spec, 100_000.0, None).expect("cd");
        let ho_bd = sha256_hex(b"m41d-idem-bd");
        let (t_ho_e, ar_e, ir_e, pr_e) = (
            ReceiptEnvelope { receipt: tick_no_ho.clone(), allow_holdout_ceremony: true },
            ReceiptEnvelope { receipt: ar_ho.clone(), allow_holdout_ceremony: true },
            ReceiptEnvelope { receipt: ir_ho.clone(), allow_holdout_ceremony: true },
            ReceiptEnvelope { receipt: pr_ho.clone(), allow_holdout_ceremony: true },
        );
        let a_id1 = eng.authorize_forward_attempt_with_inputs((WS, fam_ho, "c-idem", "t-idem-ex"), ((&spec.symbol, spec.mode), &ho_ticks), (&t_ho_e, &[&ar_e, &ir_e, &ar_e]), (&ho_cd, &ho_bd), &tl, Some(TimestampUs(now + 3))).await.expect("idem first");
        let a_id2 = eng.authorize_forward_attempt_with_inputs((WS, fam_ho, "c-idem", "t-idem-ex"), ((&spec.symbol, spec.mode), &ho_ticks), (&t_ho_e, &[&ir_e, &ar_e]), (&ho_cd, &ho_bd), &tl, Some(TimestampUs(now + 3))).await.expect("idem reordered reuse");
        assert_eq!(a_id1.attempt_ledger_entry_sha256(), a_id2.attempt_ledger_entry_sha256());
        for bad_ex in [&[&ar_e][..], &[&ir_e][..], &[&ar_e, &ir_e, &pr_e][..]] {
            assert!(matches!(eng.authorize_forward_attempt_with_inputs((WS, fam_ho, "c-idem", "t-idem-ex"), ((&spec.symbol, spec.mode), &ho_ticks), (&t_ho_e, bad_ex), (&ho_cd, &ho_bd), &tl, Some(TimestampUs(now + 3))).await, Err(BacktestError::IdempotencyConflict(_))));
        }
        assert!(matches!(eng.authorize_forward_attempt_with_inputs((WS, fam_ho, "c-idem", "t-idem-ex"), ((&spec.symbol, spec.mode), &ho_ticks), (&t_ho_e, &[]), (&ho_cd, &ho_bd), &tl, Some(TimestampUs(now + 3))).await, Err(BacktestError::ReceiptGuard(_))));

        // (2) MEDIUM 1 #47: 1 backtest using 4 receipts -> trials_in_family == 1; + 1 stray unreferenced 5th receipt -> trials_in_family == 2!
        let mut gw_no_ho_cfg = GatewayConfig::new("qdp", gate_sk.clone(), [42u8; 32]);
        gw_no_ho_cfg.holdout_cutoff_us = Some(now + DAY_US);
        let qe2 = QueryEngine::try_new(QueryEngineConfig::with_spill_dir(tmp_gw.path().join("spill2")), ObjectStoreResolver::new()).expect("qe2");
        let gw2 = AccessGateway::new(store.clone(), qe2, gw_no_ho_cfg).with_clock(Arc::new(FixedClock(now)));
        for (fqn, sc, rb) in [("qdp.silver.m41d_c_pri", b_sc.clone(), mk_bar(vec![&spec.symbol; rich.len()], &pri_bs, vec!["positive_only"; rich.len()])), ("qdp.silver.m41d_c_aux", b_sc.clone(), mk_bar(vec!["AUX-88"], &[aux_pos], vec!["positive_only"])), ("qdp.silver.m41d_c_ind", isc, RecordBatch::try_new(flds(&[("symbol", DataType::Utf8, false), ("instrument_id", DataType::Int64, false), ("spec_hash", DataType::Utf8, false), ("as_of_time_us", DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())), false), ("available_at_us", DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())), false), ("output_sha256", DataType::Utf8, false)]), vec![Arc::new(StringArray::from(vec![spec.symbol.as_str()])), Arc::new(Int64Array::from_iter_values([inst.0])), Arc::new(StringArray::from(vec!["5".repeat(64)])), mk_ts(vec![r3_ct.0]), mk_ts(vec![aux_ts.0]), Arc::new(StringArray::from(vec![ind_out.digest_hex()]))]).expect("i2"))] {
            store.register_table_owner(&TableOwner { table_fqn: fqn.into(), table_owner: "qdp-worker".into(), access_class: AccessClass::Metered, pit_time_col: "available_at_us".into(), license_class: LicenseClass::SyntheticPublic }).await.expect("own2");
            gw2.register_extra_table(fqn, Arc::new(MemTable::try_new(sc, vec![vec![rb]]).expect("mt2")));
        }
        for (fam_c, add_stray, exp_trials) in [("fam-m41d-1trial", false, 1usize), ("fam-m41d-2trials", true, 2usize)] {
            let mut g_c = AccessRequestContext::new("quant-researcher", WS, fam_c);
            g_c.as_of_cutoff_us = Some(now);
            let (r_p, _) = gw2.export_attested_input_rows(&g_c, &format!("{b_sel} qdp.silver.m41d_c_pri"), None).await.expect("p");
            let (r_a, _) = gw2.export_attested_input_rows(&g_c, &format!("{b_sel} qdp.silver.m41d_c_aux"), None).await.expect("a");
            let (r_i, _) = gw2.export_attested_input_rows(&g_c, &format!("{i_sel} qdp.silver.m41d_c_ind"), None).await.expect("i");
            let r_t = mk_tick_r(fam_c, false).await;
            if add_stray {
                let _ = gw2.export_attested_input_rows(&g_c, &format!("{b_sel} qdp.silver.m41d_c_pri"), None).await.expect("stray 5th");
            }
            let ins_c = StrategyInputReceipts {
                primary_bars: Some(ReceiptEnvelope { receipt: r_p.clone(), allow_holdout_ceremony: false }),
                auxiliary_bars: Some(ReceiptEnvelope { receipt: r_a.clone(), allow_holdout_ceremony: false }),
                indicators: Some(ReceiptEnvelope { receipt: r_i.clone(), allow_holdout_ceremony: false }),
            };
            let out_c = eng.run_dyn_strategy(act_s.as_ref(), &mk_req(fam_c, "cand-1", r_t.clone(), false, ins_c.clone(), rich.clone()), &tl, Some(TimestampUs(now))).await.expect("bt c");
            // Fake ceremony (allow_holdout_ceremony=true with ZERO unlocked receipts across primary & extras) MUST reject!
            let ins_fake_cer = StrategyInputReceipts {
                primary_bars: Some(ReceiptEnvelope { receipt: r_p.clone(), allow_holdout_ceremony: true }),
                auxiliary_bars: Some(ReceiptEnvelope { receipt: r_a.clone(), allow_holdout_ceremony: true }),
                indicators: Some(ReceiptEnvelope { receipt: r_i.clone(), allow_holdout_ceremony: true }),
            };
            assert!(matches!(eng.run_dyn_strategy(spy_s.as_ref(), &mk_req(fam_c, "cand-fake-cer", r_t.clone(), true, ins_fake_cer, rich.clone()), &tl, Some(TimestampUs(now))).await, Err(BacktestError::ReceiptGuard(_))));
            let j_c = judge.judge_candidate(CandidateEvaluationInput { workspace_id: WS, family_id: fam_c.into(), candidate_id: "cand-1".into(), trial_id: Some(out_c.report.trial_id.clone()), candidate_returns: out_c.report.returns.clone(), family_returns: vec![out_c.report.returns.clone()], incumbent_returns: vec![], crisis_mask: None, receipts: vec![ReceiptAttestation::from(r_t), ReceiptAttestation::from(r_p), ReceiptAttestation::from(r_a), ReceiptAttestation::from(r_i)], allow_holdout_ceremony: false, recorded_at: Some(TimestampUs(now + 10)) }).await.expect("judge c");
            assert_eq!(j_c.stats.trials_in_family, exp_trials);
            verify_proof_bundle(&j_c.proof_bundle, &gate_sk.verifying_key(), &judge.judge_verifying_key()).expect("verify c");
        }

        // (4) MEDIUM 3: clone_head_without_history directly rejects unsettled active_tick (and cf stepper) before any copy is produced!
        let fam_cl = "fam-m41d-clone";
        let ticks: Vec<_> = rich.iter().map(|f| f.tick.clone()).collect();
        let r_cl = mk_tick_r(fam_cl, false).await;
        let cfg_dig = accounting_config_digest_sha256(&spec, 100_000.0, None).expect("dig");
        let mut forged_ex = ar_ho.clone();
        forged_ex.claim.holdout_rows_exposed = 0;
        let forged_env = ReceiptEnvelope { receipt: forged_ex, allow_holdout_ceremony: false };
        let pri_env = ReceiptEnvelope { receipt: r_cl, allow_holdout_ceremony: false };
        assert!(matches!(eng.authorize_forward_attempt_with_inputs((WS, fam_cl, "c-cl", "t-forged-ex"), ((&spec.symbol, spec.mode), &ticks), (&pri_env, &[&forged_env]), (&cfg_dig, &sha256_hex(b"cl-bad")), &tl, Some(TimestampUs(now))).await, Err(BacktestError::ReceiptGuard(_))));
        assert!(!tl.verify_ledger_chain(WS, fam_cl).await.expect("ch").iter().any(|e| e.kind == "evaluation"));
        let auth = eng.authorize_forward_attempt(WS, fam_cl, "c-cl", "t-cl", (&spec.symbol, spec.mode), &ticks, &pri_env, &cfg_dig, &sha256_hex(b"cl"), &tl, Some(TimestampUs(now))).await.expect("auth cl");
        let mut stp = AccountingStepper::from_authorized(spec.clone(), 100_000.0, None, auth).expect("stp");
        let cf = stp.fork_counterfactual(spec).expect("cf");
        assert!(matches!(cf.clone_head_without_history(), Err(BacktestError::ReceiptGuard(_))));
        let o0 = stp.begin_bar(&ticks[0], None, 0.0).expect("b0");
        stp.finish_bar(&ticks[0], o0, &[]).expect("f0");
        let o1 = stp.begin_bar(&ticks[1], None, 0.0).expect("b1");
        let snap_mid = format!("{stp:?}");
        assert!(matches!(stp.clone_head_without_history(), Err(BacktestError::ReceiptGuard(_))));
        assert_eq!(format!("{stp:?}"), snap_mid);
        stp.finish_bar(&ticks[1], o1, &[]).expect("f1");
        let mut st2 = stp.clone_head_without_history().expect("clone after finish_bar");
        let o2 = st2.begin_bar(&ticks[2], None, 0.0).expect("b2");
        st2.finish_bar(&ticks[2], o2, &[]).expect("f2");
        stp.apply_head_from(st2).expect("apply tick 2");
    })
    .await;
}

#[tokio::test]
async fn backtest_slot_reordered_same_receipt_set_reuses_trial_and_int32_macro_rate_resolves_signed_domain()
 {
    use arrow::array::{Int32Array, UInt64Array};

    on_every_backend("m4_1e_closure", async |store| {
        let (inst, spec, tl, gate_sk) = (InstrumentId::from_canonical_key("sandbox:BTC-USDT-PERP"), perp_spec(), TrialLedger::new(store.clone()), SigningKey::from_bytes(&[71u8; 32]));
        let mut rich = build_frames(inst, 6);
        rich.iter_mut().for_each(|f| f.auxiliary_bars.push(f.bar));
        let now = rich.last().expect("l").tick.timestamp_us + 20_000_000;
        let tmp = TempDir::new().expect("tmp");
        let qe = QueryEngine::try_new(QueryEngineConfig::with_spill_dir(tmp.path().join("spill")), ObjectStoreResolver::new()).expect("qe");
        let gw = AccessGateway::new(store.clone(), qe, GatewayConfig::new("qdp", gate_sk.clone(), [42u8; 32])).with_clock(Arc::new(FixedClock(now)));
        let ts_dt = DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()));
        let mk_ts = |xs: Vec<i64>| Arc::new(TimestampMicrosecondArray::from_iter_values(xs).with_timezone("UTC"));
        let flds = |xs: &[(&str, DataType, bool)]| Arc::new(ArrowSchema::new(xs.iter().map(|(n, d, b)| Field::new(*n, d.clone(), *b)).collect::<Vec<_>>()));

        // (1) MEDIUM 1: two distinct receipts A/B over identical attested bars; B/A slot swap reuses trial (even across expiry), A/C or A/A conflicts.
        let b_sc = flds(&[
            ("symbol", DataType::Utf8, false), ("instrument_id", DataType::Int64, false), ("open_time_us", ts_dt.clone(), false),
            ("close_time_us", ts_dt.clone(), false), ("available_at_us", ts_dt.clone(), false), ("open", DataType::Float64, false),
            ("high", DataType::Float64, false), ("low", DataType::Float64, false), ("close", DataType::Float64, false), ("volume", DataType::Float64, false),
            ("turnover", DataType::Float64, true), ("mark_close", DataType::Float64, true), ("funding_rate", DataType::Float64, true), ("price_domain", DataType::Utf8, false),
        ]);
        let bs: Vec<_> = rich.iter().map(|f| f.bar).collect();
        let fa = |g: fn(&ClosedBar) -> f64| Arc::new(Float64Array::from_iter_values(bs.iter().map(g)));
        let oa = |g: fn(&ClosedBar) -> Option<f64>| Arc::new(Float64Array::from_iter(bs.iter().map(g)));
        let b_rb = RecordBatch::try_new(b_sc.clone(), vec![
            Arc::new(StringArray::from(vec![spec.symbol.as_str(); bs.len()])), Arc::new(Int64Array::from_iter_values(bs.iter().map(|b| b.instrument_id.0))),
            mk_ts(bs.iter().map(|b| b.open_time.0).collect()), mk_ts(bs.iter().map(|b| b.close_time.0).collect()), mk_ts(bs.iter().map(|b| b.available_at.0).collect()),
            fa(|b| b.open), fa(|b| b.high), fa(|b| b.low), fa(|b| b.close), fa(|b| b.volume),
            oa(|b| b.turnover), oa(|b| b.mark_close), oa(|b| b.funding_rate), Arc::new(StringArray::from(vec!["positive_only"; bs.len()])),
        ]).expect("b_rb");
        let (tbl, fam) = ("qdp.silver.m41e_bars", "fam-m41e-bt");
        store.register_table_owner(&TableOwner { table_fqn: tbl.into(), table_owner: "qdp-worker".into(), access_class: AccessClass::Metered, pit_time_col: "available_at_us".into(), license_class: LicenseClass::SyntheticPublic }).await.expect("own");
        gw.register_extra_table(tbl, Arc::new(MemTable::try_new(b_sc, vec![vec![b_rb]]).expect("mt")));
        let mut g_req = AccessRequestContext::new("quant-researcher", WS, fam);
        g_req.as_of_cutoff_us = Some(now);
        let b_sql = format!("SELECT symbol, instrument_id, open_time_us, close_time_us, available_at_us, open, high, low, close, volume, turnover, mark_close, funding_rate, price_domain FROM {tbl}");
        let ((r_a, _), (r_b, _), (r_c, _)) = (
            gw.export_attested_input_rows(&g_req, &b_sql, None).await.expect("r_a"),
            gw.export_attested_input_rows(&g_req, &b_sql, None).await.expect("r_b"),
            gw.export_attested_input_rows(&g_req, &b_sql, None).await.expect("r_c"),
        );
        assert!(r_a.ledger_entry_sha256 != r_b.ledger_entry_sha256 && r_b.ledger_entry_sha256 != r_c.ledger_entry_sha256);
        let ticks: Vec<_> = rich.iter().map(|f| f.tick.clone()).collect();
        let abars: Vec<_> = ticks.iter().map(|t| t.to_attested_bar(&spec.symbol)).collect();
        let last_ts = ticks.last().expect("l").timestamp_us;
        let t_claim = ReadReceiptClaim {
            workspace_id: WS, family_id: fam.into(), principal: "quant-researcher".into(),
            table_fqns: vec![tbl.into()], snapshot_ids: BTreeMap::from([(tbl.into(), Some(1))]), files_digest: "b".repeat(64),
            projected_columns: BTreeMap::from([(tbl.into(), vec!["available_at".into(), "close".into()])]),
            normalized_predicate_sha256: sha256_hex(b"m41e"), effective_cutoff_us: Some(now), holdout_unlocked: false,
            policy_version: "qdp-access-policy-v1".into(), issued_at_us: now - 1_000, expires_at_us: now + DAY_US, holdout_rows_exposed: 0,
            coverage: Some(MarketSliceCoverage { symbols: vec![spec.symbol.clone()], min_event_time_us: ticks[0].timestamp_us, max_event_time_us: last_ts, max_available_at_us: last_ts, delayed_availability_rows: 0, funding_attested: true, mark_attested: true, rows_scanned: abars.len() as u64, bars_sha256: attested_bars_sha256(&abars), timeline_sha256: None }),
        };
        let tv = serde_json::to_value(&t_claim).expect("tv");
        let te = tl.append((WS, fam, "read_receipt"), tv.clone(), vec![sha256_hex(canonical_json_string(&tv).expect("c").as_bytes()), t_claim.public_claim_sha256().expect("pc")], Some(TimestampUs(now - 1_000))).await.expect("te");
        let r_t = ReadReceiptV2::sign(t_claim, te.seq, Some(te.entry_sha256), &gate_sk).expect("rt");
        let strat = erase_strategy(DualMaFundingStrategy::try_new(base_strategy_cfg(inst, "m41e-dm", 2, 3)).expect("dm"));
        let mk_req = |p: &ReadReceiptV2, a: &ReadReceiptV2| StrategyBacktestRequest {
            config: BacktestConfig { workspace_id: WS, family_id: fam.into(), candidate_id: "c-m41e".into(), trial_id: Some("t-m41e-set".into()), initial_cash: 100_000.0, collateral: None, periods_per_year: 252.0 },
            instrument_id: inst, instrument: spec.clone(), receipt: ReceiptEnvelope { receipt: r_t.clone(), allow_holdout_ceremony: false },
            input_receipts: StrategyInputReceipts { primary_bars: Some(ReceiptEnvelope { receipt: p.clone(), allow_holdout_ceremony: false }), auxiliary_bars: Some(ReceiptEnvelope { receipt: a.clone(), allow_holdout_ceremony: false }), indicators: None },
            frames: rich.clone(), cash_flows: vec![],
        };
        let eng = BacktestEngine::with_clock(gate_sk.verifying_key(), Arc::new(FixedClock(now)));
        let out_ab = eng.run_dyn_strategy(strat.as_ref(), &mk_req(&r_a, &r_b), &tl, Some(TimestampUs(now))).await.expect("ab ok");
        let n_ledger = tl.verify_ledger_chain(WS, fam).await.expect("ch").len();
        let out_ba = eng.run_dyn_strategy(strat.as_ref(), &mk_req(&r_b, &r_a), &tl, Some(TimestampUs(now + 10))).await.expect("ba swap reuses");
        assert_eq!((&out_ba.report.ledger_entry_sha256, &out_ba.report.attempt_ledger_entry_sha256), (&out_ab.report.ledger_entry_sha256, &out_ab.report.attempt_ledger_entry_sha256));
        let eng_exp = BacktestEngine::with_clock(gate_sk.verifying_key(), Arc::new(FixedClock(now + 2 * DAY_US)));
        let out_exp = eng_exp.run_dyn_strategy(strat.as_ref(), &mk_req(&r_b, &r_a), &tl, Some(TimestampUs(now + 2 * DAY_US))).await.expect("ba recovers across expiry");
        assert_eq!(out_exp.report.ledger_entry_sha256, out_ab.report.ledger_entry_sha256);
        assert!(matches!(eng.run_dyn_strategy(strat.as_ref(), &mk_req(&r_a, &r_c), &tl, Some(TimestampUs(now + 20))).await, Err(BacktestError::IdempotencyConflict(_))));
        assert!(matches!(eng.run_dyn_strategy(strat.as_ref(), &mk_req(&r_a, &r_a), &tl, Some(TimestampUs(now + 30))).await, Err(BacktestError::IdempotencyConflict(_))));
        assert_eq!(tl.verify_ledger_chain(WS, fam).await.expect("ch2").len(), n_ledger);

        // (2) MEDIUM 2: Int32 macro_rate instrument_id resolves Signed identically to Int64; overflow / non-int types fail closed.
        let rate_id = InstrumentId(197);
        store.upsert_instrument_version(&InstrumentVersion {
            workspace_id: WS, instrument_id: rate_id, venue: "fred".into(), asset_class: "macro_rate".into(),
            symbol: "SOFR-3M".into(), base_asset: None, quote_asset: "USD".into(), settle_asset: "USD".into(),
            calendar_id: "US".into(), contract_size: rust_decimal::Decimal::ONE, tick_size: rust_decimal::Decimal::ONE,
            qty_step: rust_decimal::Decimal::ONE, min_order_qty: rust_decimal::Decimal::ONE, min_notional_usd: rust_decimal::Decimal::ONE,
            max_leverage: rust_decimal::Decimal::ONE, funding_interval_h: None, copy_trading_eligible: None,
            margin_tiers_json: json!([]), fee_tiers_json: json!({}), status: "active".into(), license_class: LicenseClass::SyntheticPublic,
            listed_at: None, delisted_at: None, effective_from: TimestampUs(BASE_TS), effective_to: None, available_at: TimestampUs(BASE_TS), source_batch: "m41e".into(),
        }).await.expect("upsert 197");
        let rbar = ClosedBar::try_new_with_domain(ClosedBarInput { instrument_id: rate_id, turnover: None, mark_close: None, funding_rate: None, ..*rich[0].bar }, PriceDomain::Signed).expect("rbar");
        let reg_rate = |fqn: &str, id_dt: DataType, id_col: arrow::array::ArrayRef| {
            let sc = flds(&[
                ("symbol", DataType::Utf8, false), ("instrument_id", id_dt, false), ("open_time_us", ts_dt.clone(), false),
                ("close_time_us", ts_dt.clone(), false), ("available_at_us", ts_dt.clone(), false), ("open", DataType::Float64, false),
                ("high", DataType::Float64, false), ("low", DataType::Float64, false), ("close", DataType::Float64, false), ("volume", DataType::Float64, false),
            ]);
            let rb = RecordBatch::try_new(sc.clone(), vec![
                Arc::new(StringArray::from(vec!["SOFR-3M"])), id_col, mk_ts(vec![rbar.open_time.0]), mk_ts(vec![rbar.close_time.0]), mk_ts(vec![rbar.available_at.0]),
                Arc::new(Float64Array::from_iter_values([rbar.open])), Arc::new(Float64Array::from_iter_values([rbar.high])),
                Arc::new(Float64Array::from_iter_values([rbar.low])), Arc::new(Float64Array::from_iter_values([rbar.close])), Arc::new(Float64Array::from_iter_values([rbar.volume])),
            ]).expect("rb");
            (fqn.to_owned(), sc, rb)
        };
        for (fqn, sc, rb) in [
            reg_rate("qdp.silver.m41e_r64", DataType::Int64, Arc::new(Int64Array::from_iter_values([197i64]))),
            reg_rate("qdp.silver.m41e_r32", DataType::Int32, Arc::new(Int32Array::from_iter_values([197i32]))),
            reg_rate("qdp.silver.m41e_ovf", DataType::UInt64, Arc::new(UInt64Array::from_iter_values([u64::MAX]))),
            reg_rate("qdp.silver.m41e_str", DataType::Utf8, Arc::new(StringArray::from(vec!["197"]))),
        ] {
            store.register_table_owner(&TableOwner { table_fqn: fqn.clone(), table_owner: "qdp-worker".into(), access_class: AccessClass::Metered, pit_time_col: "available_at_us".into(), license_class: LicenseClass::SyntheticPublic }).await.expect("own r");
            gw.register_extra_table(&fqn, Arc::new(MemTable::try_new(sc, vec![vec![rb]]).expect("mt r")));
        }
        let rsel = "SELECT symbol, instrument_id, open_time_us, close_time_us, available_at_us, open, high, low, close, volume FROM";
        let ((r64, rows64), (r32, rows32), exp_row) = (
            gw.export_attested_input_rows(&g_req, &format!("{rsel} qdp.silver.m41e_r64"), None).await.expect("i64 Signed"),
            gw.export_attested_input_rows(&g_req, &format!("{rsel} qdp.silver.m41e_r32"), None).await.expect("i32 Signed"),
            vec![closed_bar_to_attested(&rbar)],
        );
        assert!(rows64 == exp_row && rows32 == exp_row);
        assert_eq!(r32.claim.coverage.as_ref().expect("c32").bars_sha256, r64.claim.coverage.as_ref().expect("c64").bars_sha256);
        assert_eq!(r32.claim.coverage.as_ref().expect("c32").bars_sha256, attested_input_rows_sha256(&exp_row).expect("dig"));
        assert!(gw.export_attested_input_rows_with_domain(&g_req, &format!("{rsel} qdp.silver.m41e_r32"), None, PriceDomain::PositiveOnly).await.is_err());
        assert!(gw.export_attested_input_rows(&g_req, &format!("{rsel} qdp.silver.m41e_ovf"), None).await.is_err());
        assert!(gw.export_attested_input_rows(&g_req, &format!("{rsel} qdp.silver.m41e_str"), None).await.is_err());

        // (3) Codex #53 (P1): Paper-Venue verifies all input receipts & commits bt_attempt BEFORE any strategy callback or venue order!
        use qdp_bt::YieldCollateral;
        use qdp_sim::paper_venue::PaperVenueMetering;
        struct SpyOrd(StrategySpec, InstrumentId, Arc<std::sync::atomic::AtomicUsize>);
        impl Strategy for SpyOrd {
            type State = ();
            fn spec(&self) -> &StrategySpec { &self.0 }
            fn init_state(&self) {}
            fn on_bar(&self, _: &mut (), ctx: &dyn DecisionCtx) -> TargetPortfolio {
                self.2.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                let mut t = TargetPortfolio::new(ctx.decision_time());
                let _ = t.set_sleeve_qty(self.1, "s", 1.0, ExecutionPreference::Taker);
                t
            }
        }
        let (vk, calls) = (gate_sk.verifying_key(), Arc::new(std::sync::atomic::AtomicUsize::new(0)));
        let spy = erase_strategy(SpyOrd(StrategySpec::new("pv53", 1, vec![inst], vec![], BTreeMap::new()), inst, calls.clone()));
        let mk_v = || Arc::new(InMemorySandboxVenue::new("pv53", SandboxEndpoint::parse("in-memory://sandbox/pv53", true).expect("ep"), venue_rules(), SandboxFaults::default()));
        let (rt_env, ra_env, rb_env, rc_env) = (
            ReceiptEnvelope { receipt: r_t.clone(), allow_holdout_ceremony: false },
            ReceiptEnvelope { receipt: r_a.clone(), allow_holdout_ceremony: false },
            ReceiptEnvelope { receipt: r_b.clone(), allow_holdout_ceremony: false },
            ReceiptEnvelope { receipt: r_c.clone(), allow_holdout_ceremony: false },
        );
        let ins_empty = StrategyInputReceipts::default();
        let ins_ab = StrategyInputReceipts { primary_bars: Some(ra_env.clone()), auxiliary_bars: Some(rb_env.clone()), indicators: None };
        let ins_ba = StrategyInputReceipts { primary_bars: Some(rb_env.clone()), auxiliary_bars: Some(ra_env.clone()), indicators: None };
        let ins_ac = StrategyInputReceipts { primary_bars: Some(ra_env.clone()), auxiliary_bars: Some(rc_env.clone()), indicators: None };
        let m0 = PaperVenueMetering { workspace_id: WS, family_id: fam, candidate_id: "pv53-c", trial_id: None, gate_vk: &vk, receipt: &rt_env, input_receipts: &ins_empty, ledger: &tl, clock: Arc::new(FixedClock(now)), at: Some(TimestampUs(now)) };
        let (v_bad, n_pre) = (mk_v(), tl.verify_ledger_chain(WS, fam).await.expect("ch").len());
        let r_bad = PaperVenueRunner::new(pv_cfg(inst, venue_rules(), 100_000.0, 2), v_bad.clone()).expect("r");
        let mut bad_fs = rich.clone();
        bad_fs[0].bar = ClosedBar::try_new_with_domain(ClosedBarInput { volume: bad_fs[0].bar.volume + 7.0, ..*bad_fs[0].bar }, PriceDomain::PositiveOnly).expect("b");
        assert!(matches!(r_bad.run_replay(spy.as_ref(), &rich, None, &PaperVenueMetering { trial_id: Some("pv-b1"), ..m0.clone() }).await, Err(SimError::ReceiptGuard(_))));
        assert!(matches!(r_bad.run_replay(spy.as_ref(), &bad_fs, None, &PaperVenueMetering { trial_id: Some("pv-b2"), input_receipts: &ins_ab, ..m0.clone() }).await, Err(SimError::ReceiptGuard(_))));
        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 0);
        assert!(qdp_sim::fetch_all_pages::<VenueFill>(v_bad.as_ref(), VenueResource::Fills, None, 10).await.expect("fills").is_empty());
        assert_eq!(tl.verify_ledger_chain(WS, fam).await.expect("ch").len(), n_pre);
        let art_ab = PaperVenueRunner::new(pv_cfg(inst, venue_rules(), 100_000.0, 2), mk_v()).expect("r").run_replay(spy.as_ref(), &rich, None, &PaperVenueMetering { trial_id: Some("pv-t1"), input_receipts: &ins_ab, ..m0.clone() }).await.expect("ab");
        assert!(calls.load(std::sync::atomic::Ordering::SeqCst) > 0);
        let art_ba = PaperVenueRunner::new(pv_cfg(inst, venue_rules(), 100_000.0, 2), mk_v()).expect("r").run_replay(spy.as_ref(), &rich, None, &PaperVenueMetering { trial_id: Some("pv-t1"), input_receipts: &ins_ba, ..m0.clone() }).await.expect("ba");
        assert_eq!(art_ba.attempt_ledger_entry_sha256(), art_ab.attempt_ledger_entry_sha256());
        assert!(matches!(PaperVenueRunner::new(pv_cfg(inst, venue_rules(), 100_000.0, 2), mk_v()).expect("r").run_replay(spy.as_ref(), &rich, None, &PaperVenueMetering { trial_id: Some("pv-t1"), input_receipts: &ins_ac, ..m0.clone() }).await, Err(SimError::IdempotencyConflict(_))));
        // Codex #55 (P1): explicit trial_id with a different StrategySpec MUST conflict BEFORE invoking the second strategy!
        let alt_calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let spy_alt = erase_strategy(SpyOrd(StrategySpec::new("pv53-alt", 1, vec![inst], vec![], BTreeMap::new()), inst, alt_calls.clone()));
        assert!(matches!(PaperVenueRunner::new(pv_cfg(inst, venue_rules(), 100_000.0, 2), mk_v()).expect("r").run_replay(spy_alt.as_ref(), &rich, None, &PaperVenueMetering { trial_id: Some("pv-t1"), input_receipts: &ins_ab, ..m0.clone() }).await, Err(SimError::IdempotencyConflict(_))));
        assert_eq!(alt_calls.load(std::sync::atomic::Ordering::SeqCst), 0);
        // Isolated family verifies TrialJudge counts multi-receipt Paper-Venue run as 1 trial (never 3).
        let fam53 = "fam-m41e-pv53";
        let mut g53 = AccessRequestContext::new("quant-researcher", WS, fam53);
        g53.as_of_cutoff_us = Some(now);
        let ((r53_a, _), (r53_b, _)) = (gw.export_attested_input_rows(&g53, &b_sql, None).await.expect("a"), gw.export_attested_input_rows(&g53, &b_sql, None).await.expect("b"));
        let mut tc53 = r_t.claim.clone();
        tc53.family_id = fam53.into();
        let tv53 = serde_json::to_value(&tc53).expect("tv");
        let te53 = tl.append((WS, fam53, "read_receipt"), tv53.clone(), vec![sha256_hex(canonical_json_string(&tv53).expect("c").as_bytes()), tc53.public_claim_sha256().expect("pc")], Some(TimestampUs(now - 1_000))).await.expect("te");
        let r53_t = ReadReceiptV2::sign(tc53, te53.seq, Some(te53.entry_sha256), &gate_sk).expect("rt53");
        let (rt53_e, ins53) = (ReceiptEnvelope { receipt: r53_t.clone(), allow_holdout_ceremony: false }, StrategyInputReceipts { primary_bars: Some(ReceiptEnvelope { receipt: r53_a.clone(), allow_holdout_ceremony: false }), auxiliary_bars: Some(ReceiptEnvelope { receipt: r53_b.clone(), allow_holdout_ceremony: false }), indicators: None });
        let _ = PaperVenueRunner::new(pv_cfg(inst, venue_rules(), 100_000.0, 2), mk_v()).expect("r").run_replay(spy.as_ref(), &rich, None, &PaperVenueMetering { workspace_id: WS, family_id: fam53, candidate_id: "pv53-c", trial_id: Some("pv53-1"), gate_vk: &vk, receipt: &rt53_e, input_receipts: &ins53, ledger: &tl, clock: Arc::new(FixedClock(now)), at: Some(TimestampUs(now)) }).await.expect("pv53 ok");
        let (r53_bt_p, _) = gw.export_attested_input_rows(&g53, &b_sql, None).await.expect("bt p");
        let te53_2 = tl.append((WS, fam53, "read_receipt"), tv53.clone(), vec![sha256_hex(canonical_json_string(&tv53).expect("c").as_bytes()), r53_t.claim.public_claim_sha256().expect("pc")], Some(TimestampUs(now - 900))).await.expect("te2");
        let r53_t2 = ReadReceiptV2::sign(r53_t.claim.clone(), te53_2.seq, Some(te53_2.entry_sha256), &gate_sk).expect("rt2");
        let bt53_out = eng.run_dyn_strategy(strat.as_ref(), &StrategyBacktestRequest { config: BacktestConfig { workspace_id: WS, family_id: fam53.into(), candidate_id: "bt53-c".into(), trial_id: Some("bt53-1".into()), initial_cash: 100_000.0, collateral: None, periods_per_year: 252.0 }, instrument_id: inst, instrument: spec.clone(), receipt: ReceiptEnvelope { receipt: r53_t2.clone(), allow_holdout_ceremony: false }, input_receipts: StrategyInputReceipts { primary_bars: Some(ReceiptEnvelope { receipt: r53_bt_p.clone(), allow_holdout_ceremony: false }), auxiliary_bars: Some(ReceiptEnvelope { receipt: r53_bt_p.clone(), allow_holdout_ceremony: false }), indicators: None }, frames: rich.clone(), cash_flows: vec![] }, &tl, Some(TimestampUs(now))).await.expect("bt53");
        let mut judge = TrialJudge::new(tl.clone(), vk, SigningKey::from_bytes(&[84u8; 32]), JudgeConfig::default(), LordPlusPlus::new(0.025, 0.05).expect("lord"));
        let jv = judge.judge_candidate(CandidateEvaluationInput { workspace_id: WS, family_id: fam53.into(), candidate_id: "bt53-c".into(), trial_id: Some("bt53-1".into()), candidate_returns: bt53_out.report.returns.clone(), family_returns: vec![bt53_out.report.returns.clone()], incumbent_returns: vec![], crisis_mask: None, receipts: vec![ReceiptAttestation::from(r53_t2), ReceiptAttestation::from(r53_bt_p)], allow_holdout_ceremony: false, recorded_at: Some(TimestampUs(now + 10)) }).await.expect("judge pv");
        // 5 read_receipts across 1 Paper-Venue trial (3 receipts) + 1 Backtest trial (2 receipts) => exactly 2 trials, 0 stray unconsumed receipts!
        assert_eq!(jv.stats.trials_in_family, 2);

        // (4) Codex #54 (P2): Flat strategy, unchanged prices, cash=1000, collateral=1000, yield 0.0 -> 0.365 => L1=0, L2=0, L3=0.0005, L4=0!
        struct FlatS(StrategySpec);
        impl Strategy for FlatS {
            type State = ();
            fn spec(&self) -> &StrategySpec { &self.0 }
            fn init_state(&self) {}
            fn on_bar(&self, _: &mut (), ctx: &dyn DecisionCtx) -> TargetPortfolio { TargetPortfolio::new(ctx.decision_time()) }
        }
        let flat_s = erase_strategy(FlatS(StrategySpec::new("flat-54", 1, vec![inst], vec![], BTreeMap::new())));
        let (mut c_fs, h8) = (build_frames(inst, 3), 8 * 3_600_000_000i64);
        for (i, f) in c_fs.iter_mut().enumerate() {
            let ct = BASE_TS + ((i as i64) + 1) * h8;
            f.bar = ClosedBar::try_new_with_domain(ClosedBarInput { open_time: TimestampUs(ct - h8), close_time: TimestampUs(ct), available_at: TimestampUs(ct), open: 100.0, high: 100.0, low: 100.0, close: 100.0, volume: 10.0, turnover: Some(1000.0), mark_close: Some(100.0), funding_rate: Some(0.0), ..*f.bar }, PriceDomain::PositiveOnly).expect("cb");
            f.tick = MarketTick { timestamp_us: ct, trade_price: 100.0, trade_high: 100.0, trade_low: 100.0, mark_price: 100.0, mark_high: 100.0, mark_low: 100.0, funding_rate: 0.0 };
        }
        let c_now = c_fs[2].tick.timestamp_us + 1000;
        let (c_rcpt, c_ins) = (issue_receipt(&tl, &gate_sk, &spec.symbol, &c_fs, c_now).await, issue_inputs(&tl, &gate_sk, &spec.symbol, &c_fs, c_now).await);
        let bl_col = YieldCollateral { asset: "TBILL".into(), balance: 1_000.0, annual_yield_rate: 0.0, haircut: 0.05 };
        let live_col = YieldCollateral { annual_yield_rate: 0.365, ..bl_col.clone() };
        let mut c_req = bt_req("carry-54", inst, spec.clone(), c_rcpt.clone(), c_ins.clone(), c_fs.clone());
        (c_req.config.initial_cash, c_req.config.collateral) = (1_000.0, Some(bl_col.clone()));
        let c_bl = BacktestEngine::with_clock(vk, Arc::new(FixedClock(c_now))).run_dyn_strategy(flat_s.as_ref(), &c_req, &tl, Some(TimestampUs(c_now))).await.expect("bt54").freeze_baseline().expect("bl54");
        assert_eq!(c_bl.collateral(), Some(&bl_col));
        let mut bad_v = serde_json::to_value(&c_bl).expect("ser");
        bad_v["body"]["collateral"]["annual_yield_rate"] = json!(0.365);
        assert!(serde_json::from_value::<FrozenBacktestBaseline>(bad_v).is_err());
        let mut sim = PaperSimEngine::with_clock(PaperSimConfig { workspace_id: WS, family_id: FAM.into(), arena_id: "carry-54".into(), instrument_id: inst, instrument: spec.clone(), initial_cash: 1_000.0, collateral: Some(live_col), lot_size: None }, vk, Arc::new(FixedClock(c_now))).expect("sim54");
        sim.register_candidate("carry-54", flat_s).expect("reg");
        sim.bind_candidate_baseline("carry-54", c_bl, &tl).await.expect("bind");
        sim.authorize_batch_with_inputs(&c_fs, &[], None, &c_ins, &ReceiptEnvelope { receipt: c_rcpt.clone(), allow_holdout_ceremony: false }, &tl, Some(TimestampUs(c_now))).await.expect("auth54");
        for f in &c_fs { sim.on_closed_bar(f, 0.0).expect("step54"); }
        let DriftAttribution::Bound { attr, .. } = &sim.query_candidate_report("carry-54").expect("rep54").drift_series[2].attribution else { panic!("expected Bound") };
        assert!(attr.l1_signal_logic.abs() < 1e-12 && attr.l2_execution_slippage.abs() < 1e-12 && attr.l4_data_revision.abs() < 1e-12);
        assert!((attr.l3_funding_and_carry - 0.0005).abs() < 1e-12, "expected L3=0.0005, got {attr:?}");
        // Codex #56 (P2): negative-cash collateral-funded live account (-100 cash + 1100 collateral) bound to cash-only baseline (1000 cash, None collateral) MUST start and attribute carry cleanly to L3!
        let mut c0_req = bt_req("carry-56", inst, spec.clone(), c_rcpt.clone(), c_ins.clone(), c_fs.clone());
        (c0_req.config.initial_cash, c0_req.config.collateral) = (1_000.0, None);
        let flat_s2 = erase_strategy(FlatS(StrategySpec::new("flat-54", 1, vec![inst], vec![], BTreeMap::new())));
        let c0_bl = BacktestEngine::with_clock(vk, Arc::new(FixedClock(c_now))).run_dyn_strategy(flat_s2.as_ref(), &c0_req, &tl, Some(TimestampUs(c_now))).await.expect("bt56").freeze_baseline().expect("bl56");
        let neg_col = YieldCollateral { asset: "TBILL".into(), balance: 1_100.0, annual_yield_rate: 0.365, haircut: 0.05 };
        let mut sim56 = PaperSimEngine::with_clock(PaperSimConfig { workspace_id: WS, family_id: FAM.into(), arena_id: "carry-56".into(), instrument_id: inst, instrument: spec.clone(), initial_cash: -100.0, collateral: Some(neg_col), lot_size: None }, vk, Arc::new(FixedClock(c_now))).expect("sim56");
        sim56.register_candidate("carry-56", flat_s2).expect("reg56");
        sim56.bind_candidate_baseline("carry-56", c0_bl, &tl).await.expect("bind56");
        sim56.authorize_batch_with_inputs(&c_fs, &[], None, &c_ins, &ReceiptEnvelope { receipt: c_rcpt, allow_holdout_ceremony: false }, &tl, Some(TimestampUs(c_now))).await.expect("auth56");
        for f in &c_fs { sim56.on_closed_bar(f, 0.0).expect("step56"); }
        let DriftAttribution::Bound { attr: a56, .. } = &sim56.query_candidate_report("carry-56").expect("rep56").drift_series[2].attribution else { panic!("expected Bound 56") };
        assert!(a56.l1_signal_logic.abs() < 1e-12 && a56.l2_execution_slippage.abs() < 1e-12 && a56.l4_data_revision.abs() < 1e-12 && (a56.l3_funding_and_carry - 0.0011).abs() < 1e-12);

        // (5) M4-1e R2 HIGH + MEDIUM 1: SystemClock burn-in rejects expired receipts with 0 callbacks/orders/ledger writes;
        // Paper-Venue & Gate 1 bind candidate_id, trial_id, execution_mode, and batch_digest against TrialLedger.
        let bl_r2 = out_ab.freeze_baseline().expect("bl r2");
        let (sc_calls, sc_raw) = (Arc::new(std::sync::atomic::AtomicUsize::new(0)), InMemorySandboxVenue::new("pv-r2", SandboxEndpoint::parse("in-memory://sandbox/pvr2", true).expect("ep"), venue_rules(), SandboxFaults::default()));
        let spy_r2 = erase_strategy(SpyOrd(StrategySpec::new("pv-r2-s", 1, vec![inst], vec![], BTreeMap::new()), inst, sc_calls.clone()));
        let mut r2_req = mk_req(&r_a, &r_b);
        (r2_req.config.candidate_id, r2_req.config.trial_id) = ("c-r2-spy".into(), Some("t-r2-spy".into()));
        let bl_spy = eng.run_dyn_strategy(spy_r2.as_ref(), &r2_req, &tl, Some(TimestampUs(now))).await.expect("bt spy").freeze_baseline().expect("bl spy");
        sc_calls.store(0, std::sync::atomic::Ordering::SeqCst);
        let sc_live = Arc::new(LiveSandboxHarness(sc_raw));
        let sc_runner = PaperVenueRunner::new(pv_cfg(inst, venue_rules(), 100_000.0, 2), sc_live.clone()).expect("r2 run");
        let n_r2 = tl.verify_ledger_chain(WS, fam).await.expect("ch").len();
        let m_spy = PaperVenueMetering { candidate_id: "c-r2-spy", input_receipts: &ins_ab, ..m0.clone() };
        assert!(matches!(sc_runner.run_live_burn_in_system_clock(spy_r2.as_ref(), &rich, &bl_spy, &m_spy).await, Err(SimError::ReceiptGuard(_))));
        assert!(matches!(sc_runner.run_burn_in(spy_r2.as_ref(), &rich, &bl_spy, &StepObservationClock::from_frames(&rich), &PaperVenueMetering { candidate_id: "wrong-cand", ..m_spy.clone() }).await, Err(SimError::InvalidInput(_))));
        assert_eq!(sc_calls.load(std::sync::atomic::Ordering::SeqCst), 0);
        assert!(qdp_sim::fetch_all_pages::<VenueFill>(sc_live.as_ref(), VenueResource::Fills, None, 10).await.expect("fills").is_empty());
        assert_eq!(tl.verify_ledger_chain(WS, fam).await.expect("ch").len(), n_r2);
        let bi_r2 = PaperVenueRunner::new(pv_cfg(inst, venue_rules(), 100_000.0, 2), Arc::new(LiveSandboxHarness(InMemorySandboxVenue::new("pv-r2", SandboxEndpoint::parse("in-memory://sandbox/pvr2-ok", true).expect("ep"), venue_rules(), SandboxFaults::default())))).expect("bi").run_burn_in(strat.as_ref(), &rich, &bl_r2, &StepObservationClock::from_frames(&rich), &PaperVenueMetering { candidate_id: "c-m41e", input_receipts: &ins_ab, ..m0.clone() }).await.expect("bi ok");
        let rep_r2 = PaperVenueRunner::new(pv_cfg(inst, venue_rules(), 100_000.0, 2), mk_v()).expect("rep").run_replay(strat.as_ref(), &rich, Some(&bl_r2), &PaperVenueMetering { candidate_id: "c-m41e", input_receipts: &ins_ab, ..m0.clone() }).await.expect("rep ok");
        let ev_r2 = Gate1Evaluator::strict();
        ev_r2.evaluate_simulated(store, &bl_r2, &bi_r2).await.expect("genuine bi attempt accepted");
        for (bad_sha, bad_tid) in [
            (art_ab.attempt_ledger_entry_sha256(), art_ab.trial_id()), // other candidate pv53-c
            (bl_r2.attempt_ledger_entry_sha256(), bl_r2.trial_id()),   // same candidate backtest attempt
            (rep_r2.attempt_ledger_entry_sha256(), rep_r2.trial_id()), // same candidate DeterministicReplay attempt
        ] {
            let mut v = serde_json::to_value(&bi_r2).expect("ser");
            (v["body"]["attempt_ledger_entry_sha256"], v["body"]["trial_id"]) = (json!(bad_sha), json!(bad_tid));
            assert!(matches!(ev_r2.evaluate_simulated(store, &bl_r2, &rehash_art_val(v)).await, Err(SimError::ReceiptGuard(_))));
        }

        // (6) M4-1e R2 MEDIUM 2: Identical collateral (1000 @ 0.365), only initial_cash changed (1000 -> 2000) => r_obs_bt == 0.0005, L4 == 0!
        let flat_s3 = erase_strategy(FlatS(StrategySpec::new("flat-r2-cash", 1, vec![inst], vec![], BTreeMap::new())));
        let same_col = YieldCollateral { asset: "TBILL".into(), balance: 1_000.0, annual_yield_rate: 0.365, haircut: 0.05 };
        let (c3_rcpt, c3_ins) = (issue_receipt(&tl, &gate_sk, &perp_spec().symbol, &c_fs, c_now).await, issue_inputs(&tl, &gate_sk, &perp_spec().symbol, &c_fs, c_now).await);
        let mut c3_req = bt_req("carry-r2-cash", inst, perp_spec(), c3_rcpt.clone(), c3_ins.clone(), c_fs.clone());
        (c3_req.config.initial_cash, c3_req.config.collateral) = (1_000.0, Some(same_col.clone()));
        let c3_bl = BacktestEngine::with_clock(vk, Arc::new(FixedClock(c_now))).run_dyn_strategy(flat_s3.as_ref(), &c3_req, &tl, Some(TimestampUs(c_now))).await.expect("bt r2").freeze_baseline().expect("bl r2");
        let mut sim_r2 = PaperSimEngine::with_clock(PaperSimConfig { workspace_id: WS, family_id: FAM.into(), arena_id: "carry-r2-cash".into(), instrument_id: inst, instrument: perp_spec(), initial_cash: 2_000.0, collateral: Some(same_col), lot_size: None }, vk, Arc::new(FixedClock(c_now))).expect("sim r2");
        sim_r2.register_candidate("carry-r2-cash", flat_s3).expect("reg r2");
        sim_r2.bind_candidate_baseline("carry-r2-cash", c3_bl, &tl).await.expect("bind r2");
        sim_r2.authorize_batch_with_inputs(&c_fs, &[], None, &c3_ins, &ReceiptEnvelope { receipt: c3_rcpt, allow_holdout_ceremony: false }, &tl, Some(TimestampUs(c_now))).await.expect("auth r2");
        for f in &c_fs { sim_r2.on_closed_bar(f, 0.0).expect("step r2"); }
        let DriftAttribution::Bound { attr: ar2, sources: sr2 } = &sim_r2.query_candidate_report("carry-r2-cash").expect("rep r2").drift_series[2].attribution else { panic!("expected Bound r2") };
        assert!((sr2.r_l0_ideal_baseline - 0.0005).abs() < 1e-12 && (sr2.r_obs_bt_delay_degraded - 0.0005).abs() < 1e-12);
        assert!(ar2.l1_signal_logic.abs() < 1e-12 && ar2.l2_execution_slippage.abs() < 1e-12 && ar2.l4_data_revision.abs() < 1e-12);
        assert!((ar2.l3_funding_and_carry - (1.0 / 3_000.0 - 0.0005)).abs() < 1e-12, "got {ar2:?}");
    })
    .await;
}
