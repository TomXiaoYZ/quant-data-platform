//! [M4-3] Contract tests for 100% deterministic cross-asset synthetic market & planted-signal generator.

use chrono::{DateTime, NaiveDate, Utc};
use qdp_core::{SessionKind, TradingCalendar, XnysCalendar};
use qdp_ingest::{
    CorporateActionKind, DEFAULT_SYNTHETIC_SEED, MarketRegime, PLANTED_DECOY_COUNT,
    SyntheticAssetKind, SyntheticConfig, generate_synthetic_market,
};
use std::collections::{BTreeMap, BTreeSet};

fn sample_sharpe(series: &[f64]) -> f64 {
    let n = series.len() as f64;
    let mean = series.iter().sum::<f64>() / n;
    let var = series.iter().map(|&x| (x - mean).powi(2)).sum::<f64>() / (n - 1.0);
    mean / var.sqrt()
}

fn pearson_corr(x: &[f64], y: &[f64]) -> f64 {
    let n = x.len() as f64;
    let mx = x.iter().sum::<f64>() / n;
    let my = y.iter().sum::<f64>() / n;
    let mut num = 0.0;
    let mut vx = 0.0;
    let mut vy = 0.0;
    for (&a, &b) in x.iter().zip(y.iter()) {
        let da = a - mx;
        let db = b - my;
        num += da * db;
        vx += da * da;
        vy += db * db;
    }
    num / (vx.sqrt() * vy.sqrt())
}

#[test]
fn deterministic_cross_asset_synthetic_and_planted_signals() {
    let cfg = SyntheticConfig::with_seed(DEFAULT_SYNTHETIC_SEED);
    let ds1 = generate_synthetic_market(&cfg);
    let ds2 = generate_synthetic_market(&cfg);

    // 1. Byte-for-byte determinism for identical seed, and distinct output for different seed.
    let h1 = ds1.canonical_sha256().expect("sha256 ds1");
    let h2 = ds2.canonical_sha256().expect("sha256 ds2");
    assert_eq!(h1, h2, "identical seed must be byte-for-byte deterministic");
    assert_eq!(ds1, ds2);

    let ds_other = generate_synthetic_market(&SyntheticConfig::with_seed(99));
    let h_other = ds_other.canonical_sha256().expect("sha256 ds_other");
    assert_ne!(h1, h_other, "different seed must generate distinct data");

    // 2. Universe structure: 6 linear perpetuals + 4 US equities/ETFs.
    assert_eq!(ds1.perp_instruments().len(), 6);
    assert_eq!(ds1.equity_instruments().len(), 4);
    assert_eq!(ds1.instruments.len(), 10);
    assert_eq!(ds1.perp_bars.len(), cfg.history_days * 3 * 6);
    assert!(ds1.equity_bars.len() > 450 * 4);

    // Verify all bars have finite, positive OHLCV and consistent high/low bounds.
    for bar in ds1.perp_bars.iter().chain(ds1.equity_bars.iter()) {
        assert!(bar.open.is_finite() && bar.open > 0.0);
        assert!(bar.close.is_finite() && bar.close > 0.0);
        assert!(bar.high >= bar.open.max(bar.close) - 1e-6);
        assert!(bar.low <= bar.open.min(bar.close) + 1e-6);
        assert!(bar.mark_high >= bar.mark_close - 1e-6);
        assert!(bar.mark_low <= bar.mark_close + 1e-6);
        assert!(bar.volume.is_finite() && bar.volume > 0.0);
    }

    // 3. Cross-asset factor covariance structure: BTC-ETH positive, SPY-QQQ positive, SPY-TLT negative.
    let returns_by_symbol = |bars: &[qdp_ingest::SyntheticBar]| -> BTreeMap<String, Vec<f64>> {
        let mut by_sym: BTreeMap<String, Vec<f64>> = BTreeMap::new();
        for b in bars {
            by_sym
                .entry(b.symbol.clone())
                .or_default()
                .push(b.adj_close);
        }
        by_sym
            .into_iter()
            .map(|(sym, px)| {
                let rets = px.windows(2).map(|w| (w[1] / w[0]).ln()).collect();
                (sym, rets)
            })
            .collect()
    };
    let perp_rets = returns_by_symbol(&ds1.perp_bars);
    let eq_rets = returns_by_symbol(&ds1.equity_bars);
    let corr_btc_eth = pearson_corr(&perp_rets["SYN-BTC-PERP"], &perp_rets["SYN-ETH-PERP"]);
    let corr_spy_qqq = pearson_corr(&eq_rets["SYN-SPY"], &eq_rets["SYN-QQQ"]);
    let corr_spy_tlt = pearson_corr(&eq_rets["SYN-SPY"], &eq_rets["SYN-TLT"]);
    assert!(
        corr_btc_eth > 0.55,
        "expected strong positive crypto factor correlation, got {corr_btc_eth:.3}"
    );
    assert!(
        corr_spy_qqq > 0.65,
        "expected strong positive equity factor correlation, got {corr_spy_qqq:.3}"
    );
    assert!(
        corr_spy_tlt < -0.25,
        "expected negative equity-bond macro correlation, got {corr_spy_tlt:.3}"
    );

    // 4. Regime switching + OU 8h funding rate & Mark/Trade basis in CrowdedBull regime.
    let mut regimes_seen = BTreeSet::new();
    let mut crowded_fundings = Vec::new();
    let mut crowded_bases = Vec::new();
    let mut calm_fundings = Vec::new();
    for bar in &ds1.perp_bars {
        regimes_seen.insert(bar.regime);
        match bar.regime {
            MarketRegime::CrowdedBull => {
                crowded_fundings.push(bar.funding_rate);
                crowded_bases.push((bar.mark_close - bar.close) / bar.close);
            }
            MarketRegime::Calm => calm_fundings.push(bar.funding_rate),
            MarketRegime::StressCrash => {}
        }
    }
    assert_eq!(
        regimes_seen.len(),
        3,
        "all three market regimes must appear"
    );
    let mean_crowded_funding =
        crowded_fundings.iter().sum::<f64>() / (crowded_fundings.len() as f64);
    let mean_calm_funding = calm_fundings.iter().sum::<f64>() / (calm_fundings.len() as f64);
    let mean_crowded_basis = crowded_bases.iter().sum::<f64>() / (crowded_bases.len() as f64);
    assert!(
        mean_crowded_funding > 0.0003 && mean_crowded_funding > mean_calm_funding * 2.0,
        "crowded bull regime must sustain elevated positive 8h funding: crowded={mean_crowded_funding:.6}, calm={mean_calm_funding:.6}"
    );
    assert!(
        mean_crowded_basis > 0.0005,
        "crowded bull regime must sustain positive mark/trade basis: {mean_crowded_basis:.6}"
    );

    // 5. XNYS calendar compliance (holidays excluded, early closes marked) + 2:1 split & cash dividends.
    let xnys = XnysCalendar;
    let mut early_close_count = 0usize;
    let mut eq_dates = BTreeSet::new();
    for bar in &ds1.equity_bars {
        assert_eq!(bar.kind, SyntheticAssetKind::EquityEtf);
        let dt = DateTime::<Utc>::from_timestamp_micros(bar.timestamp_us).expect("valid ts");
        let date = dt.date_naive();
        assert!(
            xnys.is_session(date),
            "equity bar on non-XNYS date {date} must not exist"
        );
        assert!(
            bar.available_at_us > bar.timestamp_us,
            "equity daily bar available_at must lag session close by 20m"
        );
        if bar.session_kind == Some(SessionKind::EarlyClose) {
            early_close_count += 1;
        }
        eq_dates.insert(date);
    }
    assert!(
        early_close_count >= 12,
        "expected XNYS early-close sessions across 2y"
    );
    // Verify specific NYSE holidays (e.g. 2024-01-01 New Year's, 2024-07-04 Independence Day) are absent.
    assert!(!eq_dates.contains(&NaiveDate::from_ymd_opt(2024, 1, 1).expect("d")));
    assert!(!eq_dates.contains(&NaiveDate::from_ymd_opt(2024, 7, 4).expect("d")));
    assert!(!eq_dates.contains(&NaiveDate::from_ymd_opt(2024, 12, 25).expect("d")));

    let splits: Vec<_> = ds1
        .corporate_actions
        .iter()
        .filter(|e| {
            matches!(
                e.action,
                CorporateActionKind::StockSplit {
                    numerator: 2,
                    denominator: 1
                }
            )
        })
        .collect();
    let dividends: Vec<_> = ds1
        .corporate_actions
        .iter()
        .filter(|e| matches!(e.action, CorporateActionKind::CashDividend { .. }))
        .collect();
    assert_eq!(
        splits.len(),
        1,
        "expected exactly 1 deterministic 2:1 stock split"
    );
    assert_eq!(splits[0].symbol, "SYN-NVDA");
    assert!(
        dividends.len() >= 16,
        "expected quarterly cash dividends across 4 equities"
    );

    // 6. Planted Signal Benchmark: 1 true causal signal + 100 random-walk decoys.
    assert!(ds1.benchmark.true_signal.is_true_signal);
    assert_eq!(ds1.benchmark.decoy_signals.len(), PLANTED_DECOY_COUNT);
    let true_sr = sample_sharpe(&ds1.benchmark.true_signal.returns);
    let max_decoy_sr = ds1
        .benchmark
        .decoy_signals
        .iter()
        .map(|d| {
            assert!(!d.is_true_signal);
            assert_eq!(d.returns.len(), ds1.benchmark.true_signal.returns.len());
            sample_sharpe(&d.returns)
        })
        .fold(f64::NEG_INFINITY, f64::max);
    assert!(
        true_sr > 0.22 && true_sr > max_decoy_sr * 2.0,
        "true planted signal Sharpe ({true_sr:.4}) must strongly exceed max random-walk decoy ({max_decoy_sr:.4})"
    );

    // 7. Explicit OU basis memory (positive lag-1 residual autocorrelation) & history->stream continuity.
    let btc_bars: Vec<_> = ds1
        .perp_bars
        .iter()
        .filter(|b| b.symbol == "SYN-BTC-PERP")
        .collect();
    let basis_resids: Vec<f64> = btc_bars
        .iter()
        .map(|b| ((b.mark_close - b.close) / b.close) * 10_000.0 - 25_000.0 * b.funding_rate)
        .collect();
    let basis_ac1 = pearson_corr(&basis_resids[..basis_resids.len() - 1], &basis_resids[1..]);
    assert!(
        basis_ac1 > 0.35,
        "expected significant positive lag-1 autocorrelation for OU basis residual, got {basis_ac1:.3}"
    );
    let last_hist_btc = btc_bars.last().expect("last btc bar");
    let last_hist_basis_bps =
        ((last_hist_btc.mark_close - last_hist_btc.close) / last_hist_btc.close) * 10_000.0;
    let cursor_basis_bps = ds1.stream_cursor.perp_basis_bps()[0];
    assert!(
        (last_hist_basis_bps - cursor_basis_bps).abs() < 0.5,
        "cursor OU basis ({cursor_basis_bps:.3} bps) must match terminal historical bar ({last_hist_basis_bps:.3} bps)"
    );

    // 8. Continuous real-time stream cursor determinism & OU basis continuity.
    let mut c1 = ds1.stream_cursor.clone();
    let mut c2 = ds2.stream_cursor.clone();
    let tick1_a = c1.next_perp_tick();
    let tick1_b = c2.next_perp_tick();
    assert_eq!(tick1_a.len(), 6);
    assert_eq!(
        tick1_a, tick1_b,
        "stream cursor ticks must be deterministic"
    );
    assert_eq!(c1.tick_seq(), 1);
    let tick1_basis_bps =
        ((tick1_a[0].mark_close - tick1_a[0].close) / tick1_a[0].close) * 10_000.0;
    assert!(
        (tick1_basis_bps - c1.perp_basis_bps()[0]).abs() < 0.5,
        "live stream tick basis must reflect updated OU cursor state"
    );
}
