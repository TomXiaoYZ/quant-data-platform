//! Dual-backend (SQLite + PG16) contract tests for `apps/qdp-bt`:
//! mandatory on-chain `ReadReceiptV2` guard (trusted clock, gateway-signed coverage & holdout),
//! `bt_attempt` + `bt_result` commitments, 7 cross-asset accounting primitives, and bankruptcy.

use std::{collections::BTreeMap, sync::Arc, time::Duration};

use ed25519_dalek::SigningKey;
use qdp_access::{
    MarketSliceCoverage, ReadReceiptClaim, ReadReceiptV2, TrialLedger, attested_bars_sha256,
    canonical_json_string, sha256_hex,
};
use qdp_bt::{
    AssetMode, BacktestConfig, BacktestEngine, BacktestError, BacktestRequest, CashFlowEvent,
    FixedClock, InstrumentSpec, MarginTier, MarketTick, ProtectiveStop, ReceiptEnvelope,
    SleeveTarget, YieldCollateral, tiered_maintenance_margin,
};
use qdp_catalog::{CatalogDbConfig, CatalogStore};
use qdp_core::TimestampUs;
use serde_json::json;
use tempfile::TempDir;
use uuid::Uuid;

const WS: Uuid = Uuid::from_u128(0x0195_b001_0002_7003_8004_0005_0006_0007);
const FAM: &str = "fam-m3-3-bt";
const HOUR_US: i64 = 3_600_000_000;
const DAY_US: i64 = 86_400_000_000;
const BASE_TS: i64 = 1_704_067_200_000_000;

async fn on_every_backend(test: &str, check: impl AsyncFn(&CatalogStore)) {
    let dir = TempDir::new().expect("tmp");
    let url = format!("sqlite://{}?mode=rwc", dir.path().join("bt.db").display());
    let sq = CatalogStore::connect(&url).await.expect("sqlite");
    sq.run_migrations().await.expect("sqlite mig");
    check(&sq).await;
    sq.close().await;

    let Ok(pg_url) = std::env::var("QDP_TEST_PG_URL") else {
        eprintln!("QDP_TEST_PG_URL unset: PG16 leg of `{test}` skipped");
        return;
    };
    let db = format!("qdp_bt_it_{test}");
    let (base, _) = pg_url.rsplit_once('/').expect("pg db");
    let admin = CatalogStore::connect(&pg_url).await.expect("pg admin");
    let drop_sql = format!("DROP DATABASE IF EXISTS {db} WITH (FORCE)");
    admin.execute_sql(&drop_sql).await.expect("drop stale");
    admin
        .execute_sql(&format!("CREATE DATABASE {db}"))
        .await
        .expect("create db");
    let pool = CatalogDbConfig::new(format!("{base}/{db}"))
        .max_connections(8)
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

#[allow(clippy::too_many_arguments)]
async fn issue_receipt(
    ledger: Option<&TrialLedger>,
    key: &SigningKey,
    symbol: &str,
    ticks: &[MarketTick],
    cutoff_us: Option<i64>,
    holdout_unlocked: bool,
    holdout_rows_exposed: u64,
    issued_at_us: i64,
    expires_at_us: i64,
    with_coverage: bool,
) -> ReadReceiptV2 {
    let bars: Vec<_> = ticks.iter().map(|t| t.to_attested_bar(symbol)).collect();
    let coverage = with_coverage.then(|| MarketSliceCoverage {
        symbols: vec![symbol.into()],
        min_event_time_us: ticks.first().map_or(BASE_TS, |t| t.timestamp_us),
        max_event_time_us: ticks.last().map_or(BASE_TS, |t| t.timestamp_us),
        max_available_at_us: ticks.last().map_or(BASE_TS, |t| t.timestamp_us),
        delayed_availability_rows: 0,
        funding_attested: true,
        mark_attested: true,
        rows_scanned: ticks.len() as u64,
        bars_sha256: attested_bars_sha256(&bars),
        timeline_sha256: None,
    });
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
        effective_cutoff_us: cutoff_us,
        holdout_unlocked,
        policy_version: "qdp-access-policy-v1".into(),
        issued_at_us,
        expires_at_us,
        holdout_rows_exposed,
        coverage,
    };
    let (seq, sha) = if let Some(l) = ledger {
        let v = serde_json::to_value(&claim).expect("val");
        let dg = vec![
            sha256_hex(canonical_json_string(&v).expect("c").as_bytes()),
            claim.public_claim_sha256().expect("pc"),
        ];
        let e = l
            .append(
                (WS, FAM, "read_receipt"),
                v,
                dg,
                Some(TimestampUs::from_micros(issued_at_us)),
            )
            .await
            .expect("append read_receipt");
        (e.seq, Some(e.entry_sha256))
    } else {
        (1, Some("c".repeat(64)))
    };
    ReadReceiptV2::sign(claim, seq, sha, key).expect("sign receipt")
}

fn perp_spec(tiers: Vec<MarginTier>) -> InstrumentSpec {
    InstrumentSpec {
        symbol: "BTC-USDT-PERP".into(),
        mode: AssetMode::LinearPerp,
        contract_size: 10.0,
        funding_interval_h: 8,
        margin_tiers: tiers,
        bankruptcy_fee_rate: 0.005,
        maker_fee_rate: 0.0002,
        taker_fee_rate: 0.001,
        half_spread_bps: 0.0,
        slippage_bps: 0.0,
    }
}

fn tick(ts: i64, trade: f64, mark: f64, mark_low: f64, trade_low: f64, funding: f64) -> MarketTick {
    MarketTick {
        timestamp_us: ts,
        trade_price: trade,
        trade_high: trade.max(mark),
        trade_low,
        mark_price: mark,
        mark_high: mark.max(trade),
        mark_low,
        funding_rate: funding,
    }
}

fn assert_close(got: f64, expected: f64, eps: f64, label: &str) {
    assert!(
        (got - expected).abs() <= eps,
        "{label}: got {got:.12}, expected {expected:.12}, diff {:.12}",
        (got - expected).abs()
    );
}

fn slv(id: &str, q: f64, m: bool) -> SleeveTarget {
    SleeveTarget {
        sleeve_id: id.into(),
        target_qty: q,
        is_maker: m,
    }
}

async fn issue_std(
    ledger: &TrialLedger,
    sk: &SigningKey,
    sym: &str,
    ticks: &[MarketTick],
    cut: Option<i64>,
    now: i64,
) -> ReadReceiptV2 {
    issue_receipt(
        Some(ledger),
        sk,
        sym,
        ticks,
        cut,
        false,
        0,
        now - 10,
        now + DAY_US,
        true,
    )
    .await
}

#[tokio::test]
async fn receipt_guard_and_seven_cross_asset_primitives_match_exact_accounting() {
    on_every_backend("primitives", async |store| {
        let ledger = TrialLedger::new(store.clone());
        let gate_key = SigningKey::from_bytes(&[11u8; 32]);
        let wrong_key = SigningKey::from_bytes(&[99u8; 32]);
        let now = BASE_TS + 5 * DAY_US;
        let engine =
            BacktestEngine::with_clock(gate_key.verifying_key(), Arc::new(FixedClock(now)));
        let ts_now = Some(TimestampUs::from_micros(now));
        let cut = Some(BASE_TS + 10 * DAY_US);

        let base_ticks = vec![
            tick(BASE_TS, 100.0, 100.0, 100.0, 100.0, 0.0),
            tick(BASE_TS + HOUR_US, 105.0, 105.0, 104.0, 104.0, 0.0),
        ];
        let mk_req = |cid: &str,
                      spec: InstrumentSpec,
                      receipt: ReadReceiptV2,
                      cer: bool,
                      ticks: Vec<MarketTick>,
                      sleeves: Vec<Vec<SleeveTarget>>| BacktestRequest {
            config: BacktestConfig {
                workspace_id: WS,
                family_id: FAM.into(),
                candidate_id: cid.into(),
                trial_id: None,
                initial_cash: 100_000.0,
                collateral: None,
                periods_per_year: 252.0,
            },
            instrument: spec,
            receipt: ReceiptEnvelope {
                receipt,
                allow_holdout_ceremony: cer,
            },
            ticks,
            sleeve_targets: sleeves,
            protective_stops: vec![],
            cash_flows: vec![],
        };

        // --- 0. Guard rejection matrix (fail-closed: zero evaluation entries written) ---
        let one_tier = vec![MarginTier {
            max_notional: f64::INFINITY,
            mmr: 0.01,
        }];
        let sym = "BTC-USDT-PERP";
        // Off-chain/detached receipt (signed by real gate_key, NOT written to ledger) must fail!
        let detached = issue_receipt(
            None,
            &gate_key,
            sym,
            &base_ticks,
            cut,
            false,
            0,
            now - 10,
            now + DAY_US,
            true,
        )
        .await;
        // Wrong key, expired (against trusted clock!), gateway-signed exposed > 0, wrong symbol,
        // missing coverage, tampered bar price, holdout unlocked outside ceremony, ceremony without unlock.
        let bad_cases = vec![
            (detached, false, sym, base_ticks.clone()),
            (
                issue_receipt(
                    None,
                    &wrong_key,
                    sym,
                    &base_ticks,
                    cut,
                    false,
                    0,
                    now - 10,
                    now + DAY_US,
                    true,
                )
                .await,
                false,
                sym,
                base_ticks.clone(),
            ),
            (
                issue_receipt(
                    None,
                    &gate_key,
                    sym,
                    &base_ticks,
                    cut,
                    false,
                    0,
                    now - DAY_US,
                    now - 1,
                    true,
                )
                .await,
                false,
                sym,
                base_ticks.clone(),
            ),
            (
                issue_receipt(
                    None,
                    &gate_key,
                    sym,
                    &base_ticks,
                    cut,
                    false,
                    1,
                    now - 10,
                    now + DAY_US,
                    true,
                )
                .await,
                false,
                sym,
                base_ticks.clone(),
            ),
            (
                issue_receipt(
                    None,
                    &gate_key,
                    "ETH-USDT-PERP",
                    &base_ticks,
                    cut,
                    false,
                    0,
                    now - 10,
                    now + DAY_US,
                    true,
                )
                .await,
                false,
                sym,
                base_ticks.clone(),
            ),
            (
                issue_receipt(
                    None,
                    &gate_key,
                    sym,
                    &base_ticks,
                    cut,
                    false,
                    0,
                    now - 10,
                    now + DAY_US,
                    false,
                )
                .await,
                false,
                sym,
                base_ticks.clone(),
            ),
            (
                issue_receipt(
                    None,
                    &gate_key,
                    sym,
                    &base_ticks,
                    cut,
                    true,
                    0,
                    now - 10,
                    now + DAY_US,
                    true,
                )
                .await,
                false,
                sym,
                base_ticks.clone(),
            ),
            (
                issue_receipt(
                    None,
                    &gate_key,
                    sym,
                    &base_ticks,
                    cut,
                    false,
                    0,
                    now - 10,
                    now + DAY_US,
                    true,
                )
                .await,
                true,
                sym,
                base_ticks.clone(),
            ),
            (
                issue_receipt(
                    None,
                    &gate_key,
                    sym,
                    &base_ticks,
                    Some(BASE_TS + 10),
                    false,
                    0,
                    now - 10,
                    now + DAY_US,
                    true,
                )
                .await,
                false,
                sym,
                base_ticks.clone(),
            ),
            ({
                let r = issue_receipt(
                    None,
                    &gate_key,
                    sym,
                    &base_ticks,
                    cut,
                    false,
                    0,
                    now - 10,
                    now + DAY_US,
                    true,
                )
                .await;
                let mut tampered = base_ticks.clone();
                tampered[1].trade_price = 106.0;
                (r, false, sym, tampered)
            }),
        ];
        for (rcpt, cer, _s, ticks) in bad_cases {
            let req = mk_req(
                "cand-bad",
                perp_spec(one_tier.clone()),
                rcpt,
                cer,
                ticks,
                vec![vec![slv("s1", 1.0, true)]; 2],
            );
            let err = engine
                .run(&req, &ledger, ts_now)
                .await
                .expect_err("must reject bad receipt");
            assert!(matches!(err, BacktestError::ReceiptGuard(_)));
        }
        assert_eq!(ledger.list_entries(WS, FAM).await.expect("list").len(), 0);

        // --- Primitive 1 (Spot & Perp PnL) + Primitive 2 (8h MarkPrice Funding) + Primitive 6 (Netting) ---
        let p126_ticks = vec![
            tick(BASE_TS + 4 * HOUR_US, 100.0, 100.0, 100.0, 100.0, 0.01),
            tick(BASE_TS + 6 * HOUR_US, 100.0, 100.0, 100.0, 100.0, 0.01),
            tick(BASE_TS + 8 * HOUR_US, 120.0, 110.0, 109.0, 109.0, 0.001),
        ];
        let p126_rcpt = issue_receipt(
            Some(&ledger),
            &gate_key,
            sym,
            &p126_ticks,
            cut,
            false,
            0,
            now - 10,
            now + DAY_US,
            true,
        )
        .await;
        let req_p126 = mk_req(
            "cand-p126",
            perp_spec(one_tier.clone()),
            p126_rcpt.clone(),
            false,
            p126_ticks.clone(),
            vec![
                vec![slv("a", 5.0, false), slv("b", -5.0, false)],
                vec![slv("a", 5.0, true), slv("b", -2.0, true)],
                vec![slv("a", 5.0, true), slv("b", -2.0, true)],
            ],
        );
        // Reject duplicate timestamps & unmatched cash flows before writing attempt.
        let mut bad_cf = req_p126.clone();
        bad_cf.cash_flows = vec![CashFlowEvent {
            timestamp_us: BASE_TS + 1234,
            amount: 50.0,
        }];
        assert!(matches!(
            engine.run(&bad_cf, &ledger, ts_now).await,
            Err(BacktestError::InvalidInput(_))
        ));
        // Reject perpetual tick gaps that straddle/skip an 8h funding boundary while trading (07:00 -> 09:00 and daily 24h).
        for gap_ticks in [
            vec![
                tick(BASE_TS + 7 * HOUR_US, 100.0, 100.0, 100.0, 100.0, 0.01),
                tick(BASE_TS + 9 * HOUR_US, 100.0, 100.0, 100.0, 100.0, 0.01),
            ],
            vec![
                tick(BASE_TS, 100.0, 100.0, 100.0, 100.0, 0.01),
                tick(BASE_TS + DAY_US, 100.0, 100.0, 100.0, 100.0, 0.01),
            ],
        ] {
            let mut gap_req = req_p126.clone();
            gap_req.ticks = gap_ticks;
            gap_req.sleeve_targets = vec![vec![slv("a", 1.0, true)]; 2];
            assert!(matches!(
                engine.run(&gap_req, &ledger, ts_now).await,
                Err(BacktestError::InvalidInput(_))
            ));
        }

        let rep_p126 = engine.run(&req_p126, &ledger, ts_now).await.expect("p126");
        assert!(
            rep_p126.attempt_ledger_entry_sha256.is_some()
                && rep_p126.result_ledger_entry_sha256.is_some()
        );
        assert_close(
            rep_p126.steps[0].net_traded_qty,
            0.0,
            1e-12,
            "netted qty step 0",
        );
        assert_close(
            rep_p126.steps[0].fee_paid,
            0.0,
            1e-12,
            "zero fee on opposite hedge",
        );
        assert_close(
            rep_p126.steps[1].funding_cashflow,
            0.0,
            1e-12,
            "no funding off-hour",
        );
        assert_close(rep_p126.steps[1].fee_paid, 0.6, 1e-12, "net +3 maker fee");
        assert_close(
            rep_p126.steps[2].funding_cashflow,
            -3.3,
            1e-12,
            "8h MarkPrice funding",
        );
        assert_close(
            rep_p126.final_equity,
            100_000.0 - 0.6 + 300.0 - 3.3,
            1e-9,
            "p126 equity",
        );

        // Spot mode (contract_size = 1.0, funding_interval_h = 0).
        let mut spot_spec = perp_spec(vec![]);
        (
            spot_spec.mode,
            spot_spec.contract_size,
            spot_spec.funding_interval_h,
            spot_spec.maker_fee_rate,
        ) = (AssetMode::Spot, 1.0, 0, 0.0);
        let spot_ticks = vec![
            tick(BASE_TS, 50.0, 50.0, 50.0, 50.0, 0.05),
            tick(BASE_TS + 8 * HOUR_US, 55.0, 55.0, 55.0, 55.0, 0.05),
        ];
        let spot_rcpt = issue_std(&ledger, &gate_key, sym, &spot_ticks, cut, now).await;
        let mut req_spot = mk_req(
            "cand-spot",
            spot_spec,
            spot_rcpt,
            false,
            spot_ticks,
            vec![vec![slv("sp", 20.0, true)]; 2],
        );
        req_spot.config.initial_cash = 10_000.0;
        let rep_spot = engine.run(&req_spot, &ledger, ts_now).await.expect("spot");
        assert_close(rep_spot.total_funding_pnl, 0.0, 1e-12, "spot zero funding");
        assert_close(rep_spot.final_equity, 10_100.0, 1e-9, "spot PnL");

        // Negative-price (`PriceDomain::Signed`) instrument: slippage & fees must strictly cost cash, never credit it.
        let mut neg_spec = perp_spec(vec![]);
        (
            neg_spec.mode,
            neg_spec.contract_size,
            neg_spec.funding_interval_h,
        ) = (AssetMode::Spot, 1.0, 0);
        (
            neg_spec.taker_fee_rate,
            neg_spec.half_spread_bps,
            neg_spec.slippage_bps,
        ) = (0.01, 0.0, 100.0);
        let flat = |ts, p| tick(ts, p, p, p, p, 0.0);
        let stop_b = |p| {
            Some(ProtectiveStop {
                trigger_mark_price: p,
                is_long_stop_below: true,
            })
        };
        let neg_t = vec![flat(BASE_TS, -10.0), flat(BASE_TS + HOUR_US, -10.0)];
        let neg_r = issue_std(&ledger, &gate_key, sym, &neg_t, cut, now).await;
        let mut req_neg = mk_req(
            "cand-neg-price",
            neg_spec,
            neg_r,
            false,
            neg_t,
            vec![vec![slv("n", 1.0, false)], vec![slv("n", 0.0, false)]],
        );
        req_neg.config.initial_cash = 100.0;
        let rep_neg = engine.run(&req_neg, &ledger, ts_now).await.expect("neg");
        assert_close(rep_neg.total_fees_paid, 0.20, 1e-12, "neg fees");
        assert_close(rep_neg.final_equity, 99.60, 1e-12, "neg equity");

        // --- Primitive 3 (Dual-Track Anti-Wick & Gap-Aware Stop) + Primitive 4 (Tiered MMR Liquidation) ---
        let tiers = MarginTier::parse_json(&json!([
            {"max_notional": 100_000.0, "mmr": 0.01},
            {"max_notional": 500_000.0, "mmr": 0.025},
            {"max_notional": null, "mmr": 0.05}
        ]))
        .expect("tiers");
        assert_close(
            tiered_maintenance_margin(250_000.0, &tiers).expect("mm"),
            4_750.0,
            1e-9,
            "mm",
        );
        let mut liq_spec = perp_spec(tiers);
        (liq_spec.maker_fee_rate, liq_spec.taker_fee_rate) = (0.0, 0.0);
        let p34_t = vec![
            flat(BASE_TS + HOUR_US, 1000.0),
            tick(BASE_TS + 2 * HOUR_US, 990.0, 990.0, 980.0, 300.0, 0.0),
            tick(BASE_TS + 3 * HOUR_US, 970.0, 972.0, 970.0, 970.0, 0.0),
        ];
        let p34_r = issue_std(&ledger, &gate_key, sym, &p34_t, cut, now).await;
        let mut req_p34 = mk_req(
            "cand-p34",
            liq_spec,
            p34_r,
            false,
            p34_t,
            vec![vec![slv("s", 25.0, true)]; 3],
        );
        (req_p34.config.initial_cash, req_p34.protective_stops) =
            (10_000.0, vec![None, stop_b(950.0), None]);
        let rep_p34 = engine.run(&req_p34, &ledger, ts_now).await.expect("p34");
        assert_eq!(
            (
                rep_p34.protective_stops_triggered,
                rep_p34.liquidations.len()
            ),
            (0, 1)
        );
        assert_close(
            rep_p34.liquidations[0].maintenance_margin,
            4_562.5,
            1e-9,
            "tiered MM",
        );
        assert_close(
            rep_p34.final_equity,
            2_500.0 - 242_500.0 * 0.005,
            1e-9,
            "post-liq eq",
        );
        assert!(rep_p34.breached_25pct_dd && rep_p34.breached_35pct_dd && !rep_p34.bankrupt);
        // Protective stop triggers on MarkPrice (`mark_low=80 <= 90`) but fills on TradePrice (`100 - slip`), not mark threshold.
        let mut ps_spec = perp_spec(one_tier.clone());
        (
            ps_spec.contract_size,
            ps_spec.maker_fee_rate,
            ps_spec.taker_fee_rate,
        ) = (1.0, 0.0, 0.0);
        (ps_spec.half_spread_bps, ps_spec.slippage_bps) = (5.0, 5.0);
        let ps_t = vec![
            flat(BASE_TS + HOUR_US, 100.0),
            tick(BASE_TS + 2 * HOUR_US, 100.0, 100.0, 80.0, 100.0, 0.0),
        ];
        let ps_r = issue_std(&ledger, &gate_key, sym, &ps_t, cut, now).await;
        let mut req_ps = mk_req(
            "cand-stop-trade-track",
            ps_spec,
            ps_r,
            false,
            ps_t,
            vec![vec![slv("s", 1.0, true)], vec![]],
        );
        (req_ps.config.initial_cash, req_ps.protective_stops) = (1_000.0, vec![None, stop_b(90.0)]);
        let rep_ps = engine.run(&req_ps, &ledger, ts_now).await.expect("stop");
        assert_eq!(
            (rep_ps.protective_stops_triggered, rep_ps.liquidations.len()),
            (1, 0)
        );
        assert_close(
            rep_ps.final_equity,
            999.9,
            1e-9,
            "stop fills on trade_price",
        );
        // Unattested funding_rate must be rejected for LinearPerp.
        let mut nf_r = issue_std(&ledger, &gate_key, sym, &base_ticks, cut, now).await;
        nf_r.claim.coverage.as_mut().expect("cov").funding_attested = false;
        let nf_r = ReadReceiptV2::sign(nf_r.claim, nf_r.seq, nf_r.ledger_entry_sha256, &gate_key)
            .expect("s");
        let nf_req = mk_req(
            "cand-no-funding",
            perp_spec(one_tier.clone()),
            nf_r,
            false,
            base_ticks.clone(),
            vec![vec![]; base_ticks.len()],
        );
        assert!(matches!(
            engine.run(&nf_req, &ledger, ts_now).await,
            Err(BacktestError::ReceiptGuard(_))
        ));

        // --- HIGH 6: Gap-down insolvency + bankruptcy-fee wipeout + post-bankruptcy reopen blocked ---
        let mut bk_spec = perp_spec(one_tier.clone());
        (
            bk_spec.contract_size,
            bk_spec.maker_fee_rate,
            bk_spec.taker_fee_rate,
            bk_spec.bankruptcy_fee_rate,
        ) = (1.0, 0.0, 0.0, 0.0);
        let bk_t = vec![
            flat(BASE_TS + HOUR_US, 100.0),
            flat(BASE_TS + 2 * HOUR_US, 80.0),
            flat(BASE_TS + 3 * HOUR_US, 85.0),
        ];
        let bk_r = issue_std(&ledger, &gate_key, sym, &bk_t, cut, now).await;
        let mut req_bk = mk_req(
            "cand-bankrupt-gap",
            bk_spec.clone(),
            bk_r,
            false,
            bk_t,
            vec![
                vec![slv("s", 10.0, true)],
                vec![slv("s", 10.0, true)],
                vec![slv("s", 5.0, true)],
            ],
        );
        req_bk.config.initial_cash = 100.0;
        let rep_bk = engine.run(&req_bk, &ledger, ts_now).await.expect("gap bk");
        assert!(rep_bk.bankrupt && rep_bk.breached_25pct_dd && rep_bk.breached_35pct_dd);
        assert_close(rep_bk.final_equity, 0.0, 1e-12, "eq");
        assert_close(rep_bk.final_unit_nav, 0.0, 1e-12, "nav");
        assert_close(rep_bk.bankruptcy_deficit, 100.0, 1e-12, "def");
        assert_close(rep_bk.max_drawdown, -1.0, 1e-12, "dd");
        assert_eq!(rep_bk.returns.len(), 2);
        assert_close(rep_bk.returns[1], -1.0, 1e-12, "wipeout");
        let s1 = &rep_bk.steps[1];
        assert_close(
            s1.total_equity - s1.bankruptcy_deficit,
            s1.cash,
            1e-12,
            "rec",
        );
        assert_close(rep_bk.steps[2].position_qty, 0.0, 1e-12, "reopen");
        assert_close(rep_bk.steps[2].net_traded_qty, 0.0, 1e-12, "zero tr");

        // Bankruptcy caused by liquidation taker fee + bankruptcy fee.
        (bk_spec.bankruptcy_fee_rate, bk_spec.taker_fee_rate) = (0.005, 0.001);
        let bf_t = vec![
            flat(BASE_TS + HOUR_US, 100.0),
            flat(BASE_TS + 2 * HOUR_US, 90.2),
        ];
        let bf_r = issue_std(&ledger, &gate_key, sym, &bf_t, cut, now).await;
        let mut req_bf = mk_req(
            "cand-bankrupt-fee",
            bk_spec,
            bf_r,
            false,
            bf_t,
            vec![vec![slv("s", 10.0, true)]; 2],
        );
        req_bf.config.initial_cash = 100.0;
        let rep_bf = engine.run(&req_bf, &ledger, ts_now).await.expect("bfee bk");
        assert!(rep_bf.bankrupt);
        assert_close(rep_bf.final_unit_nav, 0.0, 1e-12, "bfee nav");
        assert_close(rep_bf.total_fees_paid, 902.0 * 0.001, 1e-9, "liq fee");
        assert_close(
            rep_bf.bankruptcy_deficit,
            902.0 * 0.006 - 2.0,
            1e-9,
            "bfee def",
        );

        // --- Primitive 5 (Yield Collateral + Haircut) + Primitive 7 (Unit NAV Cash-Flow Immunity) ---
        let mut yield_spec = perp_spec(one_tier);
        yield_spec.maker_fee_rate = 0.0;
        let p57_t = vec![
            flat(BASE_TS, 100.0),
            flat(BASE_TS + DAY_US, 100.0),
            flat(BASE_TS + 2 * DAY_US, 100.0),
        ];
        let p57_r = issue_std(&ledger, &gate_key, sym, &p57_t, cut, now).await;
        let mut req_p57 = mk_req("cand-p57", yield_spec, p57_r, false, p57_t, vec![vec![]; 3]);
        (req_p57.config.initial_cash, req_p57.config.periods_per_year) = (0.0, 365.0);
        req_p57.config.collateral = Some(YieldCollateral {
            asset: "USDY".into(),
            balance: 100_000.0,
            annual_yield_rate: 0.073,
            haircut: 0.10,
        });
        req_p57.cash_flows = vec![
            CashFlowEvent {
                timestamp_us: BASE_TS + DAY_US,
                amount: 500_000.0,
            },
            CashFlowEvent {
                timestamp_us: BASE_TS + 2 * DAY_US,
                amount: -200_000.0,
            },
        ];
        let rep_p57 = engine.run(&req_p57, &ledger, ts_now).await.expect("p57");
        let ac = assert_close;
        ac(
            rep_p57.steps[0].effective_margin_equity,
            90_000.0,
            1e-9,
            "hc",
        );
        ac(rep_p57.steps[1].yield_accrued, 20.0, 1e-9, "y1");
        ac(rep_p57.steps[1].unit_nav, 1.0002, 1e-12, "nav+500k");
        let exp_s = 100_000.0 + 500_000.0 / 1.0002;
        ac(
            rep_p57.steps[2].unit_nav,
            (500_000.0 + 100_040.004) / exp_s,
            1e-12,
            "nav-200k",
        );

        // Parallel Rayon batch determinism + paired bt_attempt/bt_result ledger chain verification.
        // Explicit fresh trial_ids: identical requests without one replay idempotently (no new entries).
        let mut reqs = [req_p126, req_p34, req_p57];
        for (i, r) in reqs.iter_mut().enumerate() {
            r.config.trial_id = Some(format!("batch-{i}"));
        }
        let batch = engine
            .run_batch_parallel(&reqs, &ledger, ts_now)
            .await
            .expect("batch");
        assert_eq!(batch.len(), 3);
        ac(batch[0].final_equity, rep_p126.final_equity, 1e-12, "b0");
        ac(batch[1].final_equity, rep_p34.final_equity, 1e-12, "b1");
        ac(batch[2].final_unit_nav, rep_p57.final_unit_nav, 1e-12, "b2");

        let chain = ledger.verify_ledger_chain(WS, FAM).await.expect("chain");
        let phase = |p: &str| {
            chain
                .iter()
                .filter(|e| e.payload.get("phase").and_then(|v| v.as_str()) == Some(p))
                .count()
        };
        assert_eq!(chain.len(), 31);
        assert_eq!(chain.iter().filter(|e| e.kind == "read_receipt").count(), 9);
        assert_eq!((phase("bt_attempt"), phase("bt_result")), (11, 11));
    })
    .await;
}

#[tokio::test]
async fn idempotent_backtest_retry_preserves_trial_count_and_rejects_modified_payload() {
    on_every_backend("idempotent", async |store| {
        let ledger = TrialLedger::new(store.clone());
        let gate_key = SigningKey::from_bytes(&[12u8; 32]);
        let now = BASE_TS + 5 * DAY_US;
        let engine =
            BacktestEngine::with_clock(gate_key.verifying_key(), Arc::new(FixedClock(now)));
        let ts = Some(TimestampUs::from_micros(now));
        let sym = "BTC-USDT-PERP";
        let ticks = vec![
            tick(BASE_TS, 100.0, 100.0, 100.0, 100.0, 0.0),
            tick(BASE_TS + HOUR_US, 105.0, 105.0, 104.0, 104.0, 0.0),
        ];
        let rcpt = issue_std(
            &ledger,
            &gate_key,
            sym,
            &ticks,
            Some(BASE_TS + 10 * DAY_US),
            now,
        )
        .await;
        let one_tier = vec![MarginTier {
            max_notional: f64::INFINITY,
            mmr: 0.01,
        }];
        let req = BacktestRequest {
            config: BacktestConfig {
                workspace_id: WS,
                family_id: FAM.into(),
                candidate_id: "cand-idem".into(),
                trial_id: None,
                initial_cash: 100_000.0,
                collateral: None,
                periods_per_year: 252.0,
            },
            instrument: perp_spec(one_tier),
            receipt: ReceiptEnvelope {
                receipt: rcpt,
                allow_holdout_ceremony: false,
            },
            ticks,
            sleeve_targets: vec![vec![slv("a", 1.0, true)]; 2],
            protective_stops: vec![],
            cash_flows: vec![],
        };
        let count = async || ledger.list_entries(WS, FAM).await.expect("list").len();
        let r1 = engine.run(&req, &ledger, ts).await.expect("first run");
        let n1 = count().await;
        assert_eq!(n1, 3, "read_receipt + bt_attempt + bt_result");
        assert!(
            r1.trial_id.starts_with("bt:") && r1.trial_id.len() == 3 + 64,
            "deterministic trial_id"
        );
        let entries = ledger.list_entries(WS, FAM).await.expect("list");
        let att = entries
            .iter()
            .find(|e| e.payload["phase"] == "bt_attempt")
            .expect("attempt");
        assert!(qdp_access::is_sha256_hex(
            att.payload["request_sha256"]
                .as_str()
                .expect("request_sha256")
        ));
        assert_eq!(
            att.entry_sha256.as_str(),
            r1.attempt_ledger_entry_sha256.as_deref().expect("a")
        );

        // Identical retry (implicit or explicit trial_id, later clock) replays with zero new ledger entries.
        let mut req_tid = req.clone();
        req_tid.config.trial_id = Some(r1.trial_id.clone());
        for (i, rq) in [&req, &req_tid].into_iter().enumerate() {
            let r = engine
                .run(
                    rq,
                    &ledger,
                    Some(TimestampUs::from_micros(now + 1 + i as i64)),
                )
                .await
                .expect("replay");
            assert_eq!(
                (
                    &r.trial_id,
                    &r.attempt_ledger_entry_sha256,
                    &r.result_ledger_entry_sha256
                ),
                (
                    &r1.trial_id,
                    &r1.attempt_ledger_entry_sha256,
                    &r1.result_ledger_entry_sha256
                )
            );
            assert_eq!(r.final_equity.to_bits(), r1.final_equity.to_bits());
        }
        let batch = engine
            .run_batch_parallel(&[req.clone(), req_tid.clone()], &ledger, ts)
            .await
            .expect("batch replay");
        assert!(
            batch
                .iter()
                .all(|r| r.result_ledger_entry_sha256 == r1.result_ledger_entry_sha256)
        );
        assert_eq!(
            count().await,
            n1,
            "replays must not inflate the trial count"
        );

        // Same trial_id with any modified input (cash, sleeves, ticks) MUST fail closed with IdempotencyConflict.
        let mut m_cash = req_tid.clone();
        m_cash.config.initial_cash = 100_001.0;
        let mut m_slv = req_tid.clone();
        m_slv.sleeve_targets[1][0].target_qty = 2.0;
        let mut m_fee = req_tid.clone();
        m_fee.instrument.taker_fee_rate = 0.0011;
        for bad in [m_cash, m_slv, m_fee] {
            assert!(matches!(
                engine.run(&bad, &ledger, ts).await,
                Err(BacktestError::IdempotencyConflict(ref t)) if t == &r1.trial_id
            ));
        }
        assert_eq!(count().await, n1);
        // Without an explicit trial_id a modified request derives a fresh deterministic trial.
        let mut alt = req.clone();
        alt.config.initial_cash = 100_001.0;
        let r_alt = engine.run(&alt, &ledger, ts).await.expect("fresh trial");
        assert_ne!(r_alt.trial_id, r1.trial_id);
        assert_eq!(count().await, n1 + 2);
        assert_eq!(
            ledger
                .verify_ledger_chain(WS, FAM)
                .await
                .expect("chain")
                .len(),
            n1 + 2
        );

        // Extreme finite inputs that overflow intermediate PnL/fee arithmetic (e.g. Inf * 0 = NaN)
        // must fail closed without committing a poisoned `bt_result` (keeping only `bt_attempt`).
        let ovf_ticks = vec![
            tick(BASE_TS, 100.0, 100.0, 100.0, 100.0, 0.0),
            tick(BASE_TS + HOUR_US, 100.0, 100.0, 100.0, 100.0, 0.0),
        ];
        let ovf_rcpt = issue_std(
            &ledger,
            &gate_key,
            "BTC-USDT",
            &ovf_ticks,
            Some(BASE_TS + 10 * DAY_US),
            now,
        )
        .await;
        let ovf_req = BacktestRequest {
            config: BacktestConfig {
                workspace_id: WS,
                family_id: FAM.into(),
                candidate_id: "cand-overflow".into(),
                trial_id: Some("bt-overflow-1e308".into()),
                initial_cash: 100_000.0,
                collateral: None,
                periods_per_year: 252.0,
            },
            instrument: InstrumentSpec {
                symbol: "BTC-USDT".into(),
                mode: AssetMode::Spot,
                contract_size: 10.0,
                funding_interval_h: 0,
                margin_tiers: vec![],
                bankruptcy_fee_rate: 0.0,
                maker_fee_rate: 0.0,
                taker_fee_rate: 0.0,
                half_spread_bps: 0.0,
                slippage_bps: 0.0,
            },
            receipt: ReceiptEnvelope {
                receipt: ovf_rcpt,
                allow_holdout_ceremony: false,
            },
            ticks: ovf_ticks,
            sleeve_targets: vec![vec![slv("a", 1e308, false)]; 2],
            protective_stops: vec![],
            cash_flows: vec![],
        };
        assert!(matches!(
            engine.run(&ovf_req, &ledger, ts).await,
            Err(BacktestError::InvalidInput(_))
        ));
        let post_ovf = ledger.verify_ledger_chain(WS, FAM).await.expect("chain");
        let has_phase = |p: &str| {
            post_ovf
                .iter()
                .any(|e| e.payload["trial_id"] == "bt-overflow-1e308" && e.payload["phase"] == p)
        };
        assert!(has_phase("bt_attempt") && !has_phase("bt_result"));
    })
    .await;
}

#[tokio::test]
async fn completed_idempotent_backtest_recovers_across_receipt_expiry_without_recomputing() {
    on_every_backend("idem_expiry", async |store| {
        let ledger = TrialLedger::new(store.clone());
        let gate_key = SigningKey::from_bytes(&[15u8; 32]);
        let now = BASE_TS + 5 * DAY_US;
        let engine =
            BacktestEngine::with_clock(gate_key.verifying_key(), Arc::new(FixedClock(now)));
        let ts = Some(TimestampUs::from_micros(now));
        let sym = "BTC-USDT-PERP";
        let ticks = vec![
            tick(BASE_TS, 100.0, 100.0, 100.0, 100.0, 0.0),
            tick(BASE_TS + HOUR_US, 105.0, 105.0, 104.0, 104.0, 0.0),
            tick(BASE_TS + 2 * HOUR_US, 108.0, 109.0, 107.0, 108.0, 0.0),
        ];
        let rcpt = issue_std(
            &ledger,
            &gate_key,
            sym,
            &ticks,
            Some(BASE_TS + 10 * DAY_US),
            now,
        )
        .await;
        let exp_plus_1 = rcpt.claim.expires_at_us + 1;
        let one_tier = vec![MarginTier {
            max_notional: f64::INFINITY,
            mmr: 0.01,
        }];
        let req = BacktestRequest {
            config: BacktestConfig {
                workspace_id: WS,
                family_id: FAM.into(),
                candidate_id: "cand-expiry-ok".into(),
                trial_id: None,
                initial_cash: 100_000.0,
                collateral: None,
                periods_per_year: 252.0,
            },
            instrument: perp_spec(one_tier),
            receipt: ReceiptEnvelope {
                receipt: rcpt,
                allow_holdout_ceremony: false,
            },
            ticks,
            sleeve_targets: vec![vec![slv("a", 1.0, true)]; 3],
            protective_stops: vec![],
            cash_flows: vec![],
        };
        let r1 = engine.run(&req, &ledger, ts).await.expect("initial run");
        // Also record an incomplete attempt before expiry (no bt_result committed).
        let mut inc_req = req.clone();
        inc_req.config.candidate_id = "cand-incomplete".into();
        inc_req.config.trial_id = Some("bt-incomplete".into());
        engine
            .record_attempt(&inc_req, &ledger, ts)
            .await
            .expect("attempt");
        let n_before = ledger.list_entries(WS, FAM).await.expect("list").len();
        assert_eq!(
            n_before, 4,
            "1 read + 1 completed pair + 1 incomplete attempt"
        );

        // Advance trusted clock to 1us past receipt expiry: completed request recovers directly!
        let expired_engine =
            BacktestEngine::with_clock(gate_key.verifying_key(), Arc::new(FixedClock(exp_plus_1)));
        let mut req_tid = req.clone();
        req_tid.config.trial_id = Some(r1.trial_id.clone());
        for rq in [&req, &req_tid] {
            let rec = expired_engine
                .run(rq, &ledger, ts)
                .await
                .expect("recover post-expiry");
            assert_eq!(
                rec, r1,
                "recovered report must match original committed report exactly"
            );
        }
        assert_eq!(
            ledger.list_entries(WS, FAM).await.expect("list").len(),
            n_before
        );

        // Fresh unexecuted request AND incomplete attempt MUST still fail closed with expired.
        let mut fresh = req.clone();
        fresh.config.initial_cash = 100_001.0;
        for rej_req in [&fresh, &inc_req] {
            let err = expired_engine
                .run(rej_req, &ledger, ts)
                .await
                .expect_err("must reject expired");
            assert!(
                matches!(err, BacktestError::ReceiptGuard(ref m) if m == "expired"),
                "{err:?}"
            );
        }
        // Conflicting payload on completed trial_id still fails closed with IdempotencyConflict.
        let mut conflict = req_tid.clone();
        conflict.config.initial_cash = 100_001.0;
        assert!(matches!(
            expired_engine.run(&conflict, &ledger, ts).await,
            Err(BacktestError::IdempotencyConflict(ref t)) if t == &r1.trial_id
        ));
        assert_eq!(
            ledger.list_entries(WS, FAM).await.expect("list").len(),
            n_before
        );
    })
    .await;
}
