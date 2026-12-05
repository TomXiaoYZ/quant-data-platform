//! Contract tests for `apps/qdp-bt`: mandatory `ReadReceiptV2` guard, pre-execution ledger
//! metering, and exact accounting across all 7 cross-asset backtest primitives.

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
const BASE_TS: i64 = 1_704_067_200_000_000;

fn sign_receipt(
    key: &SigningKey,
    cutoff_us: Option<i64>,
    holdout_unlocked: bool,
    metered: bool,
) -> ReadReceiptV2 {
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
    };
    let (seq, sha) = if metered {
        (1, Some("c".repeat(64)))
    } else {
        (0, None)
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

#[tokio::test]
async fn receipt_guard_and_seven_cross_asset_primitives_match_exact_accounting() {
    let tmp = TempDir::new().expect("tmp");
    let url = format!("sqlite://{}?mode=rwc", tmp.path().join("bt.db").display());
    let store = CatalogStore::connect(&url).await.expect("sqlite");
    store.run_migrations().await.expect("migrations");
    let ledger = TrialLedger::new(store.clone());

    let gate_key = SigningKey::from_bytes(&[11u8; 32]);
    let wrong_key = SigningKey::from_bytes(&[99u8; 32]);
    let engine = BacktestEngine::new(gate_key.verifying_key());
    let ts_now = Some(TimestampUs::from_micros(BASE_TS));

    let valid_receipt = sign_receipt(&gate_key, Some(BASE_TS + 10 * DAY_US), false, true);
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

    // --- 0. Receipt Guard rejection matrix (fail-closed, zero ledger writes on reject) ---
    let bad_cases = vec![
        // (a) Forged Ed25519 signature
        ReceiptEnvelope {
            receipt: sign_receipt(&wrong_key, Some(BASE_TS + 10 * DAY_US), false, true),
            holdout_rows_exposed: 0,
            allow_holdout_ceremony: false,
            expires_at_us: None,
            now_us: BASE_TS,
        },
        // (b) Unmetered receipt (missing ledger_entry_sha256 / seq=0)
        ReceiptEnvelope {
            receipt: sign_receipt(&gate_key, Some(BASE_TS + 10 * DAY_US), false, false),
            holdout_rows_exposed: 0,
            allow_holdout_ceremony: false,
            expires_at_us: None,
            now_us: BASE_TS,
        },
        // (c) Expired receipt
        ReceiptEnvelope {
            receipt: valid_receipt.clone(),
            holdout_rows_exposed: 0,
            allow_holdout_ceremony: false,
            expires_at_us: Some(BASE_TS - 1),
            now_us: BASE_TS,
        },
        // (d) Exposed holdout rows outside ceremony
        ReceiptEnvelope {
            receipt: valid_receipt.clone(),
            holdout_rows_exposed: 1,
            allow_holdout_ceremony: false,
            expires_at_us: None,
            now_us: BASE_TS,
        },
        // (e) holdout_unlocked without ceremony flag
        ReceiptEnvelope {
            receipt: sign_receipt(&gate_key, Some(BASE_TS + 10 * DAY_US), true, true),
            holdout_rows_exposed: 0,
            allow_holdout_ceremony: false,
            expires_at_us: None,
            now_us: BASE_TS,
        },
        // (f) Unsigned ceremony flag cannot bypass restricted receipt
        ReceiptEnvelope {
            receipt: valid_receipt.clone(),
            holdout_rows_exposed: 0,
            allow_holdout_ceremony: true,
            expires_at_us: None,
            now_us: BASE_TS,
        },
        // (g) Bar timestamp exceeds receipt effective_cutoff_us
        ReceiptEnvelope {
            receipt: sign_receipt(&gate_key, Some(BASE_TS + 10), false, true),
            holdout_rows_exposed: 0,
            allow_holdout_ceremony: false,
            expires_at_us: None,
            now_us: BASE_TS,
        },
    ];
    for env in bad_cases {
        let err = engine
            .run(&mk_req(env, base_ticks.clone()), &ledger, ts_now)
            .await
            .expect_err("invalid receipt must fail closed");
        assert!(matches!(err, BacktestError::ReceiptGuard(_)));
    }
    // Duplicate timestamps must also be rejected (prevents double funding/cashflow settlement).
    let ok_env = ReceiptEnvelope {
        receipt: valid_receipt.clone(),
        holdout_rows_exposed: 0,
        allow_holdout_ceremony: false,
        expires_at_us: Some(BASE_TS + 20 * DAY_US),
        now_us: BASE_TS,
    };
    let dup_ticks = vec![
        tick(BASE_TS, 100.0, 100.0, 100.0, 100.0, 0.0),
        tick(BASE_TS, 101.0, 101.0, 101.0, 101.0, 0.0),
    ];
    assert!(matches!(
        engine
            .run(&mk_req(ok_env.clone(), dup_ticks), &ledger, ts_now)
            .await,
        Err(BacktestError::InvalidInput(_))
    ));
    assert_eq!(ledger.list_entries(WS, FAM).await.expect("list").len(), 0);

    // --- Primitive 1 (Spot & Perp PnL) + Primitive 2 (8h MarkPrice Funding) + Primitive 6 (Netting) ---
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
        ticks: vec![
            tick(BASE_TS + 4 * HOUR_US, 100.0, 100.0, 100.0, 100.0, 0.01),
            tick(BASE_TS + 6 * HOUR_US, 100.0, 100.0, 100.0, 100.0, 0.01),
            tick(BASE_TS + 8 * HOUR_US, 120.0, 110.0, 109.0, 109.0, 0.001),
        ],
        sleeve_targets: vec![
            vec![
                SleeveTarget {
                    sleeve_id: "a".into(),
                    target_qty: 5.0,
                    is_maker: false,
                },
                SleeveTarget {
                    sleeve_id: "b".into(),
                    target_qty: -5.0,
                    is_maker: false,
                },
            ],
            vec![
                SleeveTarget {
                    sleeve_id: "a".into(),
                    target_qty: 5.0,
                    is_maker: true,
                },
                SleeveTarget {
                    sleeve_id: "b".into(),
                    target_qty: -2.0,
                    is_maker: true,
                },
            ],
            vec![
                SleeveTarget {
                    sleeve_id: "a".into(),
                    target_qty: 5.0,
                    is_maker: true,
                },
                SleeveTarget {
                    sleeve_id: "b".into(),
                    target_qty: -2.0,
                    is_maker: true,
                },
            ],
        ],
        protective_stops: vec![],
        cash_flows: vec![],
    };
    let rep_p126 = engine.run(&req_p126, &ledger, ts_now).await.expect("p126");
    assert!(rep_p126.ledger_entry_sha256.is_some());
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
    spot_spec.mode = AssetMode::Spot;
    spot_spec.contract_size = 1.0;
    spot_spec.funding_interval_h = 0;
    spot_spec.maker_fee_rate = 0.0;
    let rep_spot = engine
        .run(
            &BacktestRequest {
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
                        sleeve_id: "sp".into(),
                        target_qty: 20.0,
                        is_maker: true,
                    }],
                    vec![SleeveTarget {
                        sleeve_id: "sp".into(),
                        target_qty: 20.0,
                        is_maker: true,
                    }],
                ],
                protective_stops: vec![],
                cash_flows: vec![],
            },
            &ledger,
            ts_now,
        )
        .await
        .expect("spot");
    assert_close(rep_spot.total_funding_pnl, 0.0, 1e-12, "spot zero funding");
    assert_close(rep_spot.final_equity, 10_100.0, 1e-9, "spot PnL");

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
        "tiered MMR",
    );
    let mut liq_spec = perp_spec(tiers);
    liq_spec.maker_fee_rate = 0.0;
    liq_spec.taker_fee_rate = 0.0;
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
    let rep_p34 = engine.run(&req_p34, &ledger, ts_now).await.expect("p34");
    assert_eq!(
        rep_p34.protective_stops_triggered, 0,
        "trade wick must NOT trigger MarkPrice stop"
    );
    assert_eq!(rep_p34.liquidations.len(), 1);
    let liq = &rep_p34.liquidations[0];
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
    assert_close(
        rep_p34.final_equity,
        2_500.0 - 242_500.0 * 0.005,
        1e-9,
        "post-liq equity",
    );
    assert!(rep_p34.breached_25pct_dd && rep_p34.breached_35pct_dd);

    // Gap-aware trade-track stop fill: entered at 100, stop at 95, gap down trade=80 / mark=90 -> loss 20/unit.
    let mut gap_spec = perp_spec(vec![MarginTier {
        max_notional: f64::INFINITY,
        mmr: 0.01,
    }]);
    gap_spec.contract_size = 1.0;
    gap_spec.maker_fee_rate = 0.0;
    gap_spec.taker_fee_rate = 0.0;
    let rep_gap = engine
        .run(
            &BacktestRequest {
                config: BacktestConfig {
                    workspace_id: WS,
                    family_id: FAM.into(),
                    candidate_id: "cand-gap-stop".into(),
                    initial_cash: 1_000.0,
                    collateral: None,
                    periods_per_year: 252.0,
                },
                instrument: gap_spec.clone(),
                receipt: ok_env.clone(),
                ticks: vec![
                    tick(BASE_TS + HOUR_US, 100.0, 100.0, 100.0, 100.0, 0.0),
                    tick(BASE_TS + 2 * HOUR_US, 80.0, 90.0, 88.0, 80.0, 0.0),
                ],
                sleeve_targets: vec![
                    vec![SleeveTarget {
                        sleeve_id: "s".into(),
                        target_qty: 1.0,
                        is_maker: true,
                    }],
                    vec![SleeveTarget {
                        sleeve_id: "s".into(),
                        target_qty: 1.0,
                        is_maker: true,
                    }],
                ],
                protective_stops: vec![
                    None,
                    Some(ProtectiveStop {
                        trigger_mark_price: 95.0,
                        is_long_stop_below: true,
                    }),
                ],
                cash_flows: vec![],
            },
            &ledger,
            ts_now,
        )
        .await
        .expect("gap stop");
    assert_eq!(rep_gap.protective_stops_triggered, 1);
    assert_close(
        rep_gap.final_equity,
        980.0,
        1e-9,
        "gap stop fills on trade track (80)",
    );

    // Post-trade maintenance margin enforcement: single-tick 25x over-levered open gets liquidated immediately.
    let mut over_spec = gap_spec;
    over_spec.margin_tiers = vec![MarginTier {
        max_notional: f64::INFINITY,
        mmr: 0.05,
    }];
    let rep_over = engine
        .run(
            &BacktestRequest {
                config: BacktestConfig {
                    workspace_id: WS,
                    family_id: FAM.into(),
                    candidate_id: "cand-overlev".into(),
                    initial_cash: 100.0,
                    collateral: None,
                    periods_per_year: 252.0,
                },
                instrument: over_spec,
                receipt: ok_env.clone(),
                ticks: vec![tick(BASE_TS + HOUR_US, 100.0, 100.0, 100.0, 100.0, 0.0)],
                sleeve_targets: vec![vec![SleeveTarget {
                    sleeve_id: "s".into(),
                    target_qty: 25.0,
                    is_maker: true,
                }]],
                protective_stops: vec![],
                cash_flows: vec![],
            },
            &ledger,
            ts_now,
        )
        .await
        .expect("overlev");
    assert_eq!(rep_over.liquidations.len(), 1);
    assert_close(
        rep_over.steps[0].position_qty,
        0.0,
        1e-12,
        "over-levered pos liquidated",
    );

    // --- Primitive 5 (Yield Collateral + Haircut) + Primitive 7 (Unit NAV Cash-Flow Immunity) ---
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
        receipt: ok_env,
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
    let rep_p57 = engine.run(&req_p57, &ledger, ts_now).await.expect("p57");
    assert_close(
        rep_p57.steps[0].effective_margin_equity,
        90_000.0,
        1e-9,
        "haircut 10% margin",
    );
    assert_close(rep_p57.steps[1].yield_accrued, 20.0, 1e-9, "day 1 yield");
    assert_close(
        rep_p57.steps[1].unit_nav,
        1.0002,
        1e-12,
        "unit_nav immune to +500k deposit",
    );
    let exp_shares_d1 = 100_000.0 + 500_000.0 / 1.0002;
    assert_close(
        rep_p57.steps[2].unit_nav,
        (500_000.0 + 100_040.004) / exp_shares_d1,
        1e-12,
        "unit_nav immune to -200k withdrawal",
    );

    // Parallel Rayon batch determinism + pre-execution ledger metering verification.
    let batch = engine
        .run_batch_parallel(
            &[req_p126.clone(), req_p34.clone(), req_p57.clone()],
            &ledger,
            ts_now,
        )
        .await
        .expect("rayon batch");
    assert_eq!(batch.len(), 3);
    assert_close(
        batch[0].final_equity,
        rep_p126.final_equity,
        1e-12,
        "batch[0]",
    );
    assert_close(
        batch[1].final_equity,
        rep_p34.final_equity,
        1e-12,
        "batch[1]",
    );
    assert_close(
        batch[2].final_unit_nav,
        rep_p57.final_unit_nav,
        1e-12,
        "batch[2]",
    );

    let chain = ledger
        .verify_ledger_chain(WS, FAM)
        .await
        .expect("verify chain");
    assert_eq!(chain.len(), 9);
    assert!(chain.iter().all(|e| e.kind == "evaluation"));
    store.close().await;
}
