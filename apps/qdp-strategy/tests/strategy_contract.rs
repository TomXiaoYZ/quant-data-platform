//! Contract tests for `apps/qdp-strategy`:
//! - Construction-time causal truncation in `GuardedDecisionCtx`
//! - Non-finite rejection & `-0.0` normalization
//! - Deterministic lexicographic `TargetPortfolio` netting & SHA-256 digest
//! - Random two-split checkpoint-resume byte-identical equivalence (`assert_strategy_checkpoint_equivalence`)

use std::collections::BTreeMap;

use qdp_core::{ClosedBar, ClosedBarInput, InstrumentId, PriceDomain, TimestampUs};
use qdp_indicators::{FieldValue, IndicatorOutput};
use qdp_strategy::{
    DecisionCtx, DegradedSignal, DualMaFundingConfig, DualMaFundingStrategy, ExecutionPreference,
    GuardedDecisionCtx, PortfolioSnapshot, StopLossHint, StrategyError, TargetPortfolio,
    TimedIndicatorOutput, assert_strategy_checkpoint_equivalence, erase_strategy,
    random_split_pairs,
};

const BASE_TS: i64 = 1_704_067_200_000_000;
const HOUR_US: i64 = 3_600_000_000;

fn make_bar(inst: InstrumentId, idx: usize, close: f64, funding: f64) -> ClosedBar {
    let open_t = BASE_TS + (idx as i64) * HOUR_US;
    let close_t = open_t + HOUR_US;
    ClosedBar::try_new_with_domain(
        ClosedBarInput {
            instrument_id: inst,
            open_time: TimestampUs(open_t),
            close_time: TimestampUs(close_t),
            available_at: TimestampUs(close_t),
            open: close * 0.999,
            high: close * 1.005,
            low: close * 0.995,
            close,
            volume: 100.0 + idx as f64,
            turnover: Some((100.0 + idx as f64) * close),
            mark_close: Some(close * 1.0005),
            funding_rate: Some(funding),
        },
        PriceDomain::PositiveOnly,
    )
    .expect("valid closed bar")
}

#[test]
fn decision_ctx_blocks_future_bars_and_strategy_passes_checkpoint_equivalence() {
    let inst = InstrumentId::from_canonical_key("binance:BTC-USDT-PERP");
    let fast_hash = "1".repeat(64);
    let slow_hash = "2".repeat(64);

    // 1. Construction-time causal truncation: feed past, current, and future bars/indicators/degraded.
    let past_bar = make_bar(inst, 0, 100.0, 0.0001);
    let curr_bar = make_bar(inst, 1, 105.0, -0.0); // includes -0.0 funding to test normalization
    let future_bar = make_bar(inst, 2, 999.0, 0.05);
    let delayed_bar = ClosedBar::try_new_with_domain(
        ClosedBarInput {
            instrument_id: inst,
            open_time: TimestampUs(BASE_TS + HOUR_US),
            close_time: TimestampUs(BASE_TS + 2 * HOUR_US),
            // close_time == decision_time, but available_at is strictly in the future!
            available_at: TimestampUs(BASE_TS + 2 * HOUR_US + 1),
            open: 105.0,
            high: 500.0,
            low: 105.0,
            close: 500.0,
            volume: 10.0,
            turnover: None,
            mark_close: Some(500.0),
            funding_rate: Some(0.0),
        },
        PriceDomain::PositiveOnly,
    )
    .expect("delayed bar");

    let decision_time = curr_bar.close_time;
    let portfolio = PortfolioSnapshot::empty(decision_time, 100_000.0).expect("portfolio");

    let indicators = vec![
        TimedIndicatorOutput {
            instrument_id: inst,
            spec_hash: fast_hash.clone(),
            as_of_time: decision_time,
            available_at: decision_time,
            output: IndicatorOutput::new()
                .with("value", FieldValue::F64(-0.0))
                .with("nan_field", FieldValue::F64(f64::NAN)),
        },
        // Future indicator must be physically dropped at construction time.
        TimedIndicatorOutput {
            instrument_id: inst,
            spec_hash: fast_hash.clone(),
            as_of_time: TimestampUs(decision_time.as_micros() + 1),
            available_at: TimestampUs(decision_time.as_micros() + 1),
            output: IndicatorOutput::new().with("value", FieldValue::F64(9999.0)),
        },
        // Future-only indicator spec must not be visible at all.
        TimedIndicatorOutput {
            instrument_id: inst,
            spec_hash: slow_hash.clone(),
            as_of_time: decision_time,
            available_at: TimestampUs(decision_time.as_micros() + 10),
            output: IndicatorOutput::new().with("value", FieldValue::F64(8888.0)),
        },
    ];

    let degraded_signals = vec![
        DegradedSignal {
            instrument_id: inst,
            observed_at: decision_time,
            degraded: false,
        },
        DegradedSignal {
            instrument_id: inst,
            observed_at: TimestampUs(decision_time.as_micros() + 1),
            degraded: true,
        },
    ];

    let ctx = GuardedDecisionCtx::new(
        decision_time,
        portfolio,
        &[past_bar, curr_bar, future_bar, delayed_bar],
        &indicators,
        &degraded_signals,
    )
    .expect("guarded ctx");

    assert_eq!(ctx.decision_time(), decision_time);
    assert_eq!(ctx.dropped_future_bars(), 2);
    assert_eq!(ctx.dropped_future_indicators(), 2);
    assert_eq!(ctx.dropped_future_degraded(), 1);

    let visible_bar = ctx.last_bar(inst).expect("visible bar");
    assert_eq!(visible_bar.close_time, decision_time);
    assert_eq!(visible_bar.close, 105.0);
    // `-0.0` normalized to `+0.0` bit-for-bit.
    assert_eq!(
        visible_bar.funding_rate.expect("funding").to_bits(),
        0.0_f64.to_bits()
    );
    assert_eq!(
        ctx.indicator(inst, &fast_hash, "value")
            .and_then(FieldValue::as_f64)
            .map(f64::to_bits),
        Some(0.0_f64.to_bits())
    );
    assert_eq!(
        ctx.indicator(inst, &fast_hash, "nan_field"),
        Some(&FieldValue::Null)
    );
    assert_eq!(ctx.indicator(inst, &slow_hash, "value"), None);
    assert!(!ctx.is_degraded(inst));

    // Future portfolio snapshot & non-finite cash rejected at construction time.
    let future_pf =
        PortfolioSnapshot::empty(TimestampUs(decision_time.as_micros() + 1), 1000.0).expect("pf");
    assert!(matches!(
        GuardedDecisionCtx::new(decision_time, future_pf, &[], &[], &[]),
        Err(StrategyError::FuturePortfolioSnapshot { .. })
    ));
    assert!(matches!(
        PortfolioSnapshot::empty(decision_time, f64::NAN),
        Err(StrategyError::NonFiniteValue { .. })
    ));

    // 2. Build 160-bar realistic regime-switching sequence and verify random 2-split
    //    checkpoint-resume equivalence on the public clean-room strategy.
    let strat = DualMaFundingStrategy::try_new(DualMaFundingConfig {
        strategy_id: "public-dual-ma-funding-v1".into(),
        instrument_id: inst,
        fast_period: 5,
        slow_period: 15,
        max_abs_funding_rate: 0.0005,
        trend_qty: 1.5,
        carry_qty: 0.25,
        stop_loss_pct: 0.04,
        fast_indicator_hash: None,
        slow_indicator_hash: None,
    })
    .expect("valid strategy");

    let mut all_bars = Vec::with_capacity(160);
    for i in 0..160 {
        let wave = ((i as f64) * 0.14).sin() * 12.0 + ((i as f64) * 0.03).cos() * 5.0;
        let close = 100.0 + wave + (i as f64) * 0.08;
        let funding = if i % 9 == 0 {
            0.0008
        } else if i % 11 == 0 {
            -0.0007
        } else {
            0.0001
        };
        all_bars.push(make_bar(inst, i, close, funding));
    }

    // Deliberately pass the ENTIRE bar slice (including future bars!) into each GuardedDecisionCtx
    // to prove construction-time truncation isolates each step identically.
    let mut ctxs = Vec::with_capacity(all_bars.len());
    for (i, b) in all_bars.iter().enumerate() {
        let pf = PortfolioSnapshot::empty(b.close_time, 100_000.0).expect("pf");
        let deg = [DegradedSignal {
            instrument_id: inst,
            observed_at: b.close_time,
            degraded: i == 77,
        }];
        let gctx = GuardedDecisionCtx::new(b.close_time, pf, &all_bars, &[], &deg).expect("gctx");
        assert_eq!(gctx.dropped_future_bars(), all_bars.len() - 1 - i);
        ctxs.push(gctx);
    }

    let dyn_strat = erase_strategy(strat);
    let splits = random_split_pairs(ctxs.len(), 12, 0x2026_1206_u64);
    assert_strategy_checkpoint_equivalence(dyn_strat.as_ref(), &ctxs, &splits);

    // Also verify checkpoint tamper & spec mismatch rejection.
    let mut st = dyn_strat.init_state();
    let out = dyn_strat.on_bar(&mut st, &ctxs[0]).expect("on_bar");
    assert_eq!(out.decision_time, ctxs[0].decision_time());
    let mut ckpt = dyn_strat.dump_state(&st).expect("dump");
    let last = ckpt.len() - 1;
    ckpt[last] ^= 0xff;
    assert!(matches!(
        dyn_strat.load_state(&ckpt),
        Err(StrategyError::CorruptCheckpoint(_))
    ));
}

#[test]
fn target_portfolio_is_deterministic_across_insertion_orders_and_nets_sleeves() {
    let inst_a = InstrumentId(10);
    let inst_b = InstrumentId(20);
    let t = TimestampUs(BASE_TS);

    let mut p1 = TargetPortfolio::new(t);
    p1.set_sleeve_qty(inst_b, "trend", 2.0, ExecutionPreference::Taker)
        .expect("s1");
    p1.set_sleeve_qty(inst_b, "carry", -0.5, ExecutionPreference::Maker)
        .expect("s2");
    p1.set_sleeve_weight(inst_a, "macro", 0.25, ExecutionPreference::Maker)
        .expect("s3");
    p1.set_stop_loss(inst_b, StopLossHint::new(95.0, true, true).expect("sl"))
        .expect("set sl");

    // Insert in reverse order with `-0.0` / equivalent values.
    let mut p2 = TargetPortfolio::new(t);
    p2.set_sleeve_weight(inst_a, "macro", 0.25, ExecutionPreference::Maker)
        .expect("s3");
    p2.set_sleeve_qty(inst_b, "carry", -0.5, ExecutionPreference::Maker)
        .expect("s2");
    p2.set_sleeve_qty(inst_b, "trend", 2.0, ExecutionPreference::Taker)
        .expect("s1");
    p2.set_stop_loss(inst_b, StopLossHint::new(95.0, true, true).expect("sl"))
        .expect("set sl");

    assert_eq!(
        p1.canonical_sha256().expect("h1"),
        p2.canonical_sha256().expect("h2")
    );
    assert_eq!(
        p1.net_quantity(inst_b, 100.0, 1.0, 100_000.0).expect("net"),
        1.5
    );
    assert_eq!(
        p1.net_quantity(inst_a, 50.0, 10.0, 100_000.0)
            .expect("net_w"),
        50.0
    );
    assert!(p1.is_any_taker(inst_b));
    assert!(!p1.is_any_taker(inst_a));

    // Reject non-finite target qty and non-positive stop price.
    assert!(matches!(
        p1.set_sleeve_qty(inst_a, "bad", f64::INFINITY, ExecutionPreference::Taker),
        Err(StrategyError::NonFiniteValue { .. })
    ));
    assert!(matches!(
        StopLossHint::new(0.0, true, true),
        Err(StrategyError::InvalidParameter { .. })
    ));

    // Spec hash is deterministic across unsorted input vectors.
    let s1 = qdp_strategy::StrategySpec::new(
        "demo",
        1,
        vec![inst_b, inst_a],
        vec!["b".into(), "a".into()],
        BTreeMap::from([("k".into(), "v".into())]),
    );
    let s2 = qdp_strategy::StrategySpec::new(
        "demo",
        1,
        vec![inst_a, inst_b, inst_a],
        vec!["a".into(), "b".into()],
        BTreeMap::from([("k".into(), "v".into())]),
    );
    assert_eq!(s1.spec_hash(), s2.spec_hash());

    // Swapping fast/slow indicator roles must produce distinct strategy spec hashes.
    let mut cfg_a = DualMaFundingConfig {
        strategy_id: "role-hash-test".into(),
        instrument_id: inst_a,
        fast_period: 3,
        slow_period: 8,
        max_abs_funding_rate: 0.001,
        trend_qty: 1.0,
        carry_qty: 0.25,
        stop_loss_pct: 0.05,
        fast_indicator_hash: Some("a".repeat(64)),
        slow_indicator_hash: Some("b".repeat(64)),
    };
    let strat_a = DualMaFundingStrategy::try_new(cfg_a.clone()).expect("strat_a");
    std::mem::swap(
        &mut cfg_a.fast_indicator_hash,
        &mut cfg_a.slow_indicator_hash,
    );
    let strat_b = DualMaFundingStrategy::try_new(cfg_a.clone()).expect("strat_b");
    assert_ne!(
        qdp_strategy::Strategy::spec(&strat_a).spec_hash(),
        qdp_strategy::Strategy::spec(&strat_b).spec_hash()
    );

    // Parameters differing below 12 decimal places must still yield distinct spec hashes.
    let mut cfg_p1 = cfg_a.clone();
    cfg_p1.max_abs_funding_rate = 0.0008000000001;
    let mut cfg_p2 = cfg_a;
    cfg_p2.max_abs_funding_rate = 0.0008000000002;
    let sp1 = DualMaFundingStrategy::try_new(cfg_p1).expect("p1");
    let sp2 = DualMaFundingStrategy::try_new(cfg_p2).expect("p2");
    assert_ne!(
        qdp_strategy::Strategy::spec(&sp1).spec_hash(),
        qdp_strategy::Strategy::spec(&sp2).spec_hash()
    );

    // M3: StrategySpec is immutable and serde deserialization recomputes & validates spec_hash.
    let orig = qdp_strategy::StrategySpec::new(
        "immutable-spec",
        1,
        vec![inst_a],
        vec![],
        BTreeMap::from([("period".into(), "5".into())]),
    );
    assert_eq!(orig.strategy_id(), "immutable-spec");
    assert_eq!(orig.version(), 1);
    assert_eq!(orig.instruments(), &[inst_a]);
    assert_eq!(orig.params().get("period").map(String::as_str), Some("5"));
    let mut raw = Vec::new();
    ciborium::into_writer(&orig, &mut raw).expect("ser spec");
    let roundtrip: qdp_strategy::StrategySpec =
        ciborium::from_reader(raw.as_slice()).expect("de spec");
    assert_eq!(roundtrip, orig);
    // Tamper parameter `"5"` -> `"9"` while leaving `spec_hash` untouched -> MUST fail deserialization.
    let mut tampered = raw.clone();
    let pos = tampered
        .windows(2)
        .position(|w| w == b"\x615")
        .expect("find '5'");
    tampered[pos + 1] = b'9';
    assert!(
        ciborium::from_reader::<qdp_strategy::StrategySpec, _>(tampered.as_slice()).is_err(),
        "tampered parameter with stale spec_hash must be rejected on deserialization"
    );
}
