//! Contract tests for `apps/qdp-bt`: mandatory `ReadReceiptV2` guard and exact accounting
//! verification across all 7 cross-asset backtest primitives.

use std::collections::BTreeMap;

use ed25519_dalek::SigningKey;
use qdp_access::{ReadReceiptClaim, ReadReceiptV2, TrialLedger};
use qdp_bt::{
    AssetMode, BacktestConfig, BacktestEngine, BacktestError, BacktestRequest, CashFlowEvent,
    InstrumentSpec, MarginTier, MarketTick, ProtectiveStop, ReceiptEnvelope, SleeveTarget,
    YieldCollateral, tiered_maintenance_margin,
};
use qdp_catalog::CatalogStore;
use qdp_core::TimestampUs;
use serde_json::json;
use tempfile::TempDir;
use uuid::Uuid;

const WS: Uuid = Uuid::from_u128(0x0195_b001_0002_7003_8004_0005_0006_0007);
const FAM: &str = "fam-m3-3-bt";
const HOUR_US: i64 = 3_600_000_000;
const DAY_US: i64 = 86_400_000_000;
const BASE_TS: i64 = 1_704_067_200_000_000; // 2024-01-01T00:00:00Z (exact 8h & UTC day boundary)

fn sign_receipt(key: &SigningKey, cutoff_us: Option<i64>, holdout_unlocked: bool) -> ReadReceiptV2 {
    let claim = ReadReceiptClaim {
        principal: "quant-researcher".into(),
        workspace_id: WS,
        family_id: FAM.into(),
        table_fqns: vec!["qdp.market.bars".into()],
        snapshot_ids: BTreeMap::from([("qdp.market.bars".into(), Some(1))]),
        files_digest: "a".repeat(64),
        projected_columns: BTreeMap::from([(
            "qdp.market.bars".into(),
            vec!["available_at".into(), "close".into()],
        )]),
        normalized_predicate_sha256: "b".repeat(64),
        effective_cutoff_us: cutoff_us,
        holdout_unlocked,
        policy_version: "qdp-access-policy-v1".into(),
    };
    ReadReceiptV2::sign(claim, 1, None, key).expect("sign receipt")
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

#[tokio::test]
async fn receipt_guard_and_seven_cross_asset_primitives_match_exact_accounting() {
    let gate_key = SigningKey::from_bytes(&[11u8; 32]);
    let wrong_key = SigningKey::from_bytes(&[99u8; 32]);
    let engine = BacktestEngine::new(gate_key.verifying_key());

    let valid_receipt = sign_receipt(&gate_key, Some(BASE_TS + 10 * DAY_US), false);
    let base_ticks = vec![
        tick(BASE_TS, 100.0, 100.0, 100.0, 100.0, 0.0),
        tick(BASE_TS + HOUR_US, 105.0, 105.0, 104.0, 104.0, 0.0),
    ];
    let base_sleeves = vec![
        vec![SleeveTarget {
            sleeve_id: "s1".into(),
            target_qty: 1.0,
            is_maker: true,
        }],
        vec![SleeveTarget {
            sleeve_id: "s1".into(),
            target_qty: 1.0,
            is_maker: true,
        }],
    ];
    let mk_req = |env: ReceiptEnvelope, ticks: Vec<MarketTick>| BacktestRequest {
        config: BacktestConfig {
            workspace_id: WS,
            family_id: FAM.into(),
            candidate_id: "cand-guard".into(),
            initial_cash: 100_000.0,
            collateral: None,
            periods_per_year: 252.0,
        },
        instrument: perp_spec(vec![MarginTier {
            max_notional: f64::INFINITY,
            mmr: 0.01,
        }]),
        receipt: env,
        ticks,
        sleeve_targets: base_sleeves.clone(),
        protective_stops: vec![],
        cash_flows: vec![],
    };

    // --- 0. Receipt Guard rejection matrix (fail-closed) ---
    // (a) Forged Ed25519 signature rejected.
    let forged = sign_receipt(&wrong_key, Some(BASE_TS + 10 * DAY_US), false);
    let err = engine
        .run(&mk_req(
            ReceiptEnvelope {
                receipt: forged,
                holdout_rows_exposed: 0,
                allow_holdout_ceremony: false,
                expires_at_us: None,
                now_us: BASE_TS,
            },
            base_ticks.clone(),
        ))
        .expect_err("forged receipt must be rejected");
    assert!(matches!(err, BacktestError::ReceiptGuard(_)));

    // (b) Expired receipt rejected.
    let err = engine
        .run(&mk_req(
            ReceiptEnvelope {
                receipt: valid_receipt.clone(),
                holdout_rows_exposed: 0,
                allow_holdout_ceremony: false,
                expires_at_us: Some(BASE_TS - 1),
                now_us: BASE_TS,
            },
            base_ticks.clone(),
        ))
        .expect_err("expired receipt must be rejected");
    assert!(matches!(err, BacktestError::ReceiptGuard(_)));

    // (c) Non-zero holdout_rows_exposed rejected outside ceremony.
    let err = engine
        .run(&mk_req(
            ReceiptEnvelope {
                receipt: valid_receipt.clone(),
                holdout_rows_exposed: 1,
                allow_holdout_ceremony: false,
                expires_at_us: None,
                now_us: BASE_TS,
            },
            base_ticks.clone(),
        ))
        .expect_err("exposed holdout rows must be rejected");
    assert!(matches!(err, BacktestError::ReceiptGuard(_)));

    // (d) holdout_unlocked == true rejected outside ceremony.
    let unlocked = sign_receipt(&gate_key, Some(BASE_TS + 10 * DAY_US), true);
    let err = engine
        .run(&mk_req(
            ReceiptEnvelope {
                receipt: unlocked,
                holdout_rows_exposed: 0,
                allow_holdout_ceremony: false,
                expires_at_us: None,
                now_us: BASE_TS,
            },
            base_ticks.clone(),
        ))
        .expect_err("holdout_unlocked must be rejected outside ceremony");
    assert!(matches!(err, BacktestError::ReceiptGuard(_)));

    // (e) Bar timestamp beyond effective_cutoff_us rejected.
    let short_cutoff = sign_receipt(&gate_key, Some(BASE_TS + 10), false);
    let err = engine
        .run(&mk_req(
            ReceiptEnvelope {
                receipt: short_cutoff,
                holdout_rows_exposed: 0,
                allow_holdout_ceremony: false,
                expires_at_us: None,
                now_us: BASE_TS,
            },
            base_ticks.clone(),
        ))
        .expect_err("bar beyond effective_cutoff_us must be rejected");
    assert!(matches!(err, BacktestError::ReceiptGuard(_)));

    let ok_env = ReceiptEnvelope {
        receipt: valid_receipt.clone(),
        holdout_rows_exposed: 0,
        allow_holdout_ceremony: false,
        expires_at_us: Some(BASE_TS + 20 * DAY_US),
        now_us: BASE_TS,
    };

    // --- Primitive 1 (Spot & LinearPerp PnL) + Primitive 2 (8h MarkPrice Funding) + Primitive 6 (Multi-sleeve Netting) ---
    // Step 0 (04:00Z, non-8h): Sleeve A +5, Sleeve B -5 -> net 0 -> 0 fee, 0 slippage, 0 funding.
    // Step 1 (06:00Z, non-8h): Sleeve A +5, Sleeve B -2 -> net +3 at trade=100, maker_fee=0.0002, cs=10 -> fee = 3*10*100*0.0002 = 6.0.
    // Step 2 (08:00Z, exact 8h boundary!): trade=120, mark=110, funding_rate=+0.001.
    //   PnL = 3 * 10 * (110 - 100) = +300.0.
    //   Funding settled strictly on MarkPrice (110, NOT trade=120): -3 * 10 * 110 * 0.001 = -3.30.
    let ticks_p126 = vec![
        tick(BASE_TS + 4 * HOUR_US, 100.0, 100.0, 100.0, 100.0, 0.01),
        tick(BASE_TS + 6 * HOUR_US, 100.0, 100.0, 100.0, 100.0, 0.01),
        tick(BASE_TS + 8 * HOUR_US, 120.0, 110.0, 109.0, 109.0, 0.001),
    ];
    let sleeves_p126 = vec![
        vec![
            SleeveTarget {
                sleeve_id: "alpha_long".into(),
                target_qty: 5.0,
                is_maker: false,
            },
            SleeveTarget {
                sleeve_id: "beta_short".into(),
                target_qty: -5.0,
                is_maker: false,
            },
        ],
        vec![
            SleeveTarget {
                sleeve_id: "alpha_long".into(),
                target_qty: 5.0,
                is_maker: true,
            },
            SleeveTarget {
                sleeve_id: "beta_short".into(),
                target_qty: -2.0,
                is_maker: true,
            },
        ],
        vec![
            SleeveTarget {
                sleeve_id: "alpha_long".into(),
                target_qty: 5.0,
                is_maker: true,
            },
            SleeveTarget {
                sleeve_id: "beta_short".into(),
                target_qty: -2.0,
                is_maker: true,
            },
        ],
    ];
    let req_p126 = BacktestRequest {
        config: BacktestConfig {
            workspace_id: WS,
            family_id: FAM.into(),
            candidate_id: "cand-p126".into(),
            initial_cash: 100_000.0,
            collateral: None,
            periods_per_year: 252.0,
        },
        instrument: perp_spec(vec![MarginTier {
            max_notional: f64::INFINITY,
            mmr: 0.01,
        }]),
        receipt: ok_env.clone(),
        ticks: ticks_p126,
        sleeve_targets: sleeves_p126,
        protective_stops: vec![],
        cash_flows: vec![],
    };
    let rep_p126 = engine.run(&req_p126).expect("p126 run");
    // Exact zero fee & zero traded qty on equal-opposite sleeve hedge at step 0.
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
        "p126 final equity",
    );

    // Spot mode verification (contract_size = 1.0, funding_interval_h = 0).
    let mut spot_spec = perp_spec(vec![]);
    spot_spec.mode = AssetMode::Spot;
    spot_spec.contract_size = 1.0;
    spot_spec.funding_interval_h = 0;
    spot_spec.maker_fee_rate = 0.0;
    let rep_spot = engine
        .run(&BacktestRequest {
            config: BacktestConfig {
                workspace_id: WS,
                family_id: FAM.into(),
                candidate_id: "cand-spot".into(),
                initial_cash: 10_000.0,
                collateral: None,
                periods_per_year: 252.0,
            },
            instrument: spot_spec,
            receipt: ok_env.clone(),
            ticks: vec![
                tick(BASE_TS, 50.0, 50.0, 50.0, 50.0, 0.05),
                tick(BASE_TS + 8 * HOUR_US, 55.0, 55.0, 55.0, 55.0, 0.05),
            ],
            sleeve_targets: vec![
                vec![SleeveTarget {
                    sleeve_id: "spot".into(),
                    target_qty: 20.0,
                    is_maker: true,
                }],
                vec![SleeveTarget {
                    sleeve_id: "spot".into(),
                    target_qty: 20.0,
                    is_maker: true,
                }],
            ],
            protective_stops: vec![],
            cash_flows: vec![],
        })
        .expect("spot run");
    assert_close(
        rep_spot.total_funding_pnl,
        0.0,
        1e-12,
        "spot has zero funding",
    );
    assert_close(rep_spot.final_equity, 10_100.0, 1e-9, "spot PnL");

    // --- Primitive 3 (Dual-Track MarkPrice Anti-Wick) + Primitive 4 (Tiered MMR Liquidation) ---
    let tiers_json = json!([
        {"max_notional": 100_000.0, "mmr": 0.01},
        {"max_notional": 500_000.0, "mmr": 0.025},
        {"max_notional": null, "mmr": 0.05}
    ]);
    let tiers = MarginTier::parse_json(&tiers_json).expect("parse tiers");
    assert_close(
        tiered_maintenance_margin(250_000.0, &tiers).expect("mm"),
        100_000.0 * 0.01 + 150_000.0 * 0.025,
        1e-9,
        "tiered MMR hand check",
    );

    // Anti-wick: price=1000, qty=25, cs=10 -> notional=250_000 (bracket 2 of tiered MMR).
    //   Step 0 (1000): open qty=25 (maker fee 0).
    //   Step 1 (flash wick): trade_low=300 (-70% wick!), mark_low=980, mark=990.
    //     worst_margin_eq = 10_000 + 250*(980-1000) = 5_000 >= MM(245_000) = 4_625 -> SAFE!
    //     Protective stop at mark=950 also NOT hit because mark_low=980 > 950.
    //     End of step 1: cash = 10_000 + 250*(990-1000) = 7_500.
    //   Step 2 (real mark drop): mark_low=970 -> worst_margin_eq = 7_500 + 250*(970-990) = 2_500
    //     notional = 242_500 -> MM = 100k*0.01 + 142.5k*0.025 = 4_562.5 > 2_500 -> LIQUIDATED!
    let mut liq_spec = perp_spec(tiers.clone());
    liq_spec.maker_fee_rate = 0.0;
    liq_spec.bankruptcy_fee_rate = 0.005;
    let req_p34 = BacktestRequest {
        config: BacktestConfig {
            workspace_id: WS,
            family_id: FAM.into(),
            candidate_id: "cand-p34".into(),
            initial_cash: 10_000.0,
            collateral: None,
            periods_per_year: 252.0,
        },
        instrument: liq_spec,
        receipt: ok_env.clone(),
        ticks: vec![
            tick(BASE_TS + HOUR_US, 1000.0, 1000.0, 1000.0, 1000.0, 0.0),
            tick(BASE_TS + 2 * HOUR_US, 990.0, 990.0, 980.0, 300.0, 0.0),
            tick(BASE_TS + 3 * HOUR_US, 972.0, 972.0, 970.0, 970.0, 0.0),
        ],
        sleeve_targets: vec![
            vec![SleeveTarget {
                sleeve_id: "s".into(),
                target_qty: 25.0,
                is_maker: true,
            }],
            vec![SleeveTarget {
                sleeve_id: "s".into(),
                target_qty: 25.0,
                is_maker: true,
            }],
            vec![SleeveTarget {
                sleeve_id: "s".into(),
                target_qty: 25.0,
                is_maker: true,
            }],
        ],
        protective_stops: vec![
            None,
            Some(ProtectiveStop {
                trigger_mark_price: 950.0,
                is_long_stop_below: true,
            }),
            None,
        ],
        cash_flows: vec![],
    };
    let rep_p34 = engine.run(&req_p34).expect("p34 run");
    assert_eq!(
        rep_p34.protective_stops_triggered, 0,
        "trade wick must NOT trigger MarkPrice stop"
    );
    assert_eq!(
        rep_p34.liquidations.len(),
        1,
        "tiered MM breach must trigger liquidation"
    );
    let liq = &rep_p34.liquidations[0];
    assert_eq!(liq.timestamp_us, BASE_TS + 3 * HOUR_US);
    assert_close(
        liq.maintenance_margin,
        4_562.5,
        1e-9,
        "tiered MM at liquidation",
    );
    assert_close(
        liq.effective_margin_equity,
        2_500.0,
        1e-9,
        "equity at liquidation",
    );
    let expected_bfee = 242_500.0 * 0.005;
    assert_close(liq.bankruptcy_fee, expected_bfee, 1e-9, "bankruptcy fee");
    assert_close(
        rep_p34.final_equity,
        2_500.0 - expected_bfee,
        1e-9,
        "post-liquidation equity",
    );
    assert!(rep_p34.breached_25pct_dd && rep_p34.breached_35pct_dd);

    // Real MarkPrice protective stop trigger check: mark_low hits 950 -> stop executes before liquidation.
    let mut stop_req = req_p34.clone();
    stop_req.ticks[1].mark_low = 950.0;
    let rep_stop = engine.run(&stop_req).expect("protective stop run");
    assert_eq!(rep_stop.protective_stops_triggered, 1);
    assert_eq!(rep_stop.liquidations.len(), 0);

    // --- Primitive 5 (Yield Collateral Daily Accrual + Haircut) + Primitive 7 (Unit NAV Cash-Flow Immunity) ---
    // Initial: cash = 0, yield collateral = 100_000 @ 7.3% APY (daily rate = 0.0002), haircut = 0.10.
    // Day 0: equity = 100_000, eff_margin = 90_000, unit_nav = 1.0.
    // Day 1: daily yield = +20.0 -> collateral = 100_020.0, unit_nav = 1.0002.
    //   Also huge external deposit of +500_000 at Day 1 -> unit_nav MUST remain 1.0002 (zero jump!).
    // Day 2: daily yield = 100_020.0 * 0.0002 = +20.004 -> collateral = 100_040.004,
    //   huge withdrawal of -200_000 -> unit_nav advances smoothly only from daily yield, zero CF jump!
    let mut yield_spec = perp_spec(vec![MarginTier {
        max_notional: f64::INFINITY,
        mmr: 0.01,
    }]);
    yield_spec.maker_fee_rate = 0.0;
    let req_p57 = BacktestRequest {
        config: BacktestConfig {
            workspace_id: WS,
            family_id: FAM.into(),
            candidate_id: "cand-p57".into(),
            initial_cash: 0.0,
            collateral: Some(YieldCollateral {
                asset: "USDY".into(),
                balance: 100_000.0,
                annual_yield_rate: 0.073,
                haircut: 0.10,
            }),
            periods_per_year: 365.0,
        },
        instrument: yield_spec,
        receipt: ok_env.clone(),
        ticks: vec![
            tick(BASE_TS, 100.0, 100.0, 100.0, 100.0, 0.0),
            tick(BASE_TS + DAY_US, 100.0, 100.0, 100.0, 100.0, 0.0),
            tick(BASE_TS + 2 * DAY_US, 100.0, 100.0, 100.0, 100.0, 0.0),
        ],
        sleeve_targets: vec![vec![], vec![], vec![]],
        protective_stops: vec![],
        cash_flows: vec![
            CashFlowEvent {
                timestamp_us: BASE_TS + DAY_US,
                amount: 500_000.0,
            },
            CashFlowEvent {
                timestamp_us: BASE_TS + 2 * DAY_US,
                amount: -200_000.0,
            },
        ],
    };
    let rep_p57 = engine.run(&req_p57).expect("p57 run");
    assert_close(
        rep_p57.steps[0].effective_margin_equity,
        90_000.0,
        1e-9,
        "haircut 10% margin",
    );
    assert_close(
        rep_p57.steps[1].yield_accrued,
        20.0,
        1e-9,
        "day 1 daily yield",
    );
    assert_close(
        rep_p57.steps[1].unit_nav,
        1.0002,
        1e-12,
        "unit_nav immune to +500k deposit",
    );
    assert_close(
        rep_p57.steps[2].yield_accrued,
        20.004,
        1e-9,
        "day 2 compounded yield",
    );
    // At Day 2 before withdrawal, equity = 500_000 + 100_040.004; shares = 100_000 + 500_000 / 1.0002.
    let expected_shares_d1 = 100_000.0 + 500_000.0 / 1.0002;
    let expected_nav_d2 = (500_000.0 + 100_040.004) / expected_shares_d1;
    assert_close(
        rep_p57.steps[2].unit_nav,
        expected_nav_d2,
        1e-12,
        "unit_nav immune to -200k withdrawal",
    );

    // --- Parallel Rayon batch determinism + shared TrialLedger atomic append ---
    let batch_reports = engine
        .run_batch_parallel(&[req_p126.clone(), req_p34.clone(), req_p57.clone()])
        .expect("rayon batch");
    assert_eq!(batch_reports.len(), 3);
    assert_close(
        batch_reports[0].final_equity,
        rep_p126.final_equity,
        1e-12,
        "batch[0]",
    );
    assert_close(
        batch_reports[1].final_equity,
        rep_p34.final_equity,
        1e-12,
        "batch[1]",
    );
    assert_close(
        batch_reports[2].final_unit_nav,
        rep_p57.final_unit_nav,
        1e-12,
        "batch[2]",
    );

    let tmp = TempDir::new().expect("tmp");
    let url = format!("sqlite://{}?mode=rwc", tmp.path().join("bt.db").display());
    let store = CatalogStore::connect(&url).await.expect("sqlite");
    store.run_migrations().await.expect("migrations");
    let ledger = TrialLedger::new(store.clone());
    let recorded = engine
        .run_and_record(&req_p126, &ledger, Some(TimestampUs::from_micros(BASE_TS)))
        .await
        .expect("run_and_record");
    assert!(recorded.ledger_entry_sha256.is_some());
    let chain = ledger
        .verify_ledger_chain(WS, FAM)
        .await
        .expect("verify chain");
    assert_eq!(chain.len(), 1);
    assert_eq!(chain[0].kind, "evaluation");
    store.close().await;
}
