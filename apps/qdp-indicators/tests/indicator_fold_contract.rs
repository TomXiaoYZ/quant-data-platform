//! Contract tests for the single-fold kernel: checkpoint-resume byte equivalence, numeric
//! reference oracles with deterministic `Null` edges, and parallel backfill parity.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use qdp_core::{AsOfCtx, ClosedBar, ClosedBarInput, InstrumentId, PriceDomain, TimestampUs};
use qdp_indicators::{
    AnnualizedFundingRate, AsOfSeries, Atr, BackfillRunner, BasisBps, ChangeKind, CtxProvider,
    DonchianChannel, DynIndicator, Ema, EquivalenceError, FieldKind, FieldValue, Indicator,
    IndicatorError, IndicatorOutput, IndicatorRegistry, IndicatorSpecMeta, NoAsOf, RefPrice, Rma,
    RollingBetaCorr, Sma, WelfordStd, assert_checkpoint_equivalence, check_checkpoint_equivalence,
    erase, random_split_pairs,
};
use serde::{Deserialize, Serialize};

const HOUR: i64 = 3_600_000_000;
const N: usize = 1_200;

/// SplitMix64 stream of uniform `[0, 1)` doubles.
struct Rng(u64);

impl Rng {
    fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    fn unit(&mut self) -> f64 {
        (self.next_u64() >> 11) as f64 / (1u64 << 53) as f64
    }
}

fn ts(i: usize) -> TimestampUs {
    TimestampUs(i as i64 * HOUR)
}

#[allow(clippy::too_many_arguments)]
fn ohlc(
    id: InstrumentId,
    i: usize,
    open: f64,
    high: f64,
    low: f64,
    close: f64,
    mark_close: Option<f64>,
    funding_rate: Option<f64>,
) -> ClosedBar {
    let input = ClosedBarInput {
        instrument_id: id,
        open_time: ts(i),
        close_time: ts(i + 1),
        available_at: ts(i + 1),
        open,
        high,
        low,
        close,
        volume: 1.0,
        turnover: None,
        mark_close,
        funding_rate,
    };
    ClosedBar::try_new_with_domain(input, PriceDomain::Signed).expect("valid synthetic bar")
}

fn close_bar(id: InstrumentId, i: usize, close: f64) -> ClosedBar {
    ohlc(id, i, close, close, close, close, None, None)
}

/// Cross-regime closes: trend, flat zero-variance plateau, violent gaps, `1e9 + 1e-3` offsets with a
/// flat stretch, a signed segment crossing (and touching) zero, then a positive tail. The regime
/// schedule scales with `n`, so short series still visit every regime.
fn regime_closes(n: usize, rng: &mut Rng) -> Vec<f64> {
    let mut closes = Vec::with_capacity(n);
    let mut prev = 100.0;
    for i in 0..n {
        let k = i * N / n;
        let r = rng.unit();
        let c = match k {
            0..200 => prev * (1.0 + 0.02 * (r - 0.5)),
            200..300 => 105.0,
            300..450 if k.is_multiple_of(25) => prev * if r < 0.5 { 1.6 } else { 0.45 },
            300..450 => prev * (1.0 + 0.03 * (r - 0.5)),
            450..650 => 1e9 + 1e-3 * (rng.next_u64() % 2_000) as f64,
            650..700 => 1e9 + 1e-3,
            700..950 if k.is_multiple_of(50) => 0.0,
            700..950 => -0.5 + 2.0 * (k - 700) as f64 / 250.0 + 0.3 * (r - 0.5),
            _ => 50.0 + 5.0 * (r - 0.5),
        };
        closes.push(c);
        prev = c;
    }
    closes
}

/// Bars plus a point-in-time context: a benchmark (from bar 40, with non-finite holes) and a spot
/// reference (from bar 20, with zero prints).
fn regime_fixture(id: InstrumentId, n: usize, seed: u64) -> (Vec<ClosedBar>, AsOfSeries) {
    let mut rng = Rng(seed);
    let closes = regime_closes(n, &mut rng);
    let mut ctx = AsOfSeries::new();
    let mut bars = Vec::with_capacity(n);
    for (i, &c) in closes.iter().enumerate() {
        let open = if i == 0 { c } else { closes[i - 1] };
        let flat = open == c && (200..300).contains(&(i * N / n));
        let wick = if flat { 0.0 } else { 0.002 * c.abs().max(1.0) };
        let (hi, lo) = (open.max(c) + wick, open.min(c) - wick);
        let mark = match i {
            _ if i.is_multiple_of(37) => None,
            _ if i.is_multiple_of(113) => Some(0.0),
            _ => Some(c + 0.001 * c.abs().max(1.0) * (rng.unit() - 0.5)),
        };
        let funding = (i.is_multiple_of(8)).then(|| 1e-4 * (rng.unit() - 0.3));
        bars.push(ohlc(id, i, open, hi, lo, c, mark, funding));
        if i >= 40 {
            let bench = if i.is_multiple_of(97) {
                f64::NAN
            } else {
                0.5 * c + 10.0 + rng.unit() - 0.5
            };
            ctx.insert_f64("bench", "close", ts(i + 1), bench);
        }
        if i >= 20 {
            let spot = if i.is_multiple_of(89) {
                0.0
            } else {
                c * (1.0 - 3e-4)
            };
            ctx.insert_f64("spot", "px", ts(i + 1), spot);
        }
    }
    (bars, ctx)
}

fn builtin_suite() -> Vec<Arc<dyn DynIndicator>> {
    let spot = RefPrice::AsOf {
        source: "spot".into(),
        field: "px".into(),
    };
    let built: Result<Vec<Arc<dyn DynIndicator>>, IndicatorError> = (|| {
        Ok(vec![
            erase(Sma::new(20)?),
            erase(Ema::new(20)?),
            erase(Rma::new(14)?),
            erase(WelfordStd::new(20)?),
            erase(Atr::new(14)?),
            erase(DonchianChannel::new(20)?),
            erase(RollingBetaCorr::new(
                30,
                ChangeKind::Difference,
                "bench",
                "close",
            )?),
            erase(RollingBetaCorr::new(
                30,
                ChangeKind::SimpleReturn,
                "bench",
                "close",
            )?),
            erase(AnnualizedFundingRate::new(9, 8)?),
            erase(BasisBps::new(24, RefPrice::MarkClose)?),
            erase(BasisBps::new(24, spot)?),
        ])
    })();
    built.expect("valid built-in parameters")
}

fn single_pass(
    ind: &dyn DynIndicator,
    bars: &[ClosedBar],
    ctx: &dyn CtxProvider,
) -> Vec<IndicatorOutput> {
    let mut state = ind.init_state();
    bars.iter()
        .map(|b| {
            let view = ctx.ctx_for(b);
            ind.update(&mut state, b, view.as_ref()).expect("own state")
        })
        .collect()
}

fn f(out: &IndicatorOutput, field: &str) -> Option<f64> {
    out.get(field).and_then(FieldValue::as_f64)
}

fn assert_close(got: Option<f64>, want: f64, tol: f64, what: &str) {
    let got = got.unwrap_or_else(|| panic!("{what}: expected {want}, got Null"));
    let scale = want.abs().max(1.0);
    assert!(
        (got - want).abs() <= tol * scale,
        "{what}: got {got}, want {want}"
    );
}

fn assert_null(out: &IndicatorOutput, field: &str, what: &str) {
    assert_eq!(out.get(field), Some(&FieldValue::Null), "{what}: {field}");
}

#[test]
fn all_builtin_indicators_pass_1000_bar_random_double_split_checkpoint_equivalence() {
    let mut registry = IndicatorRegistry::new();
    let suite = builtin_suite();
    for (fixture, seed) in [(7, 11u64), (8, 0xDEAD_BEEF)] {
        let (bars, ctx) = regime_fixture(InstrumentId(fixture), N, seed);
        for (k, ind) in suite.iter().enumerate() {
            registry.register(Arc::clone(ind));
            let warmup = ind.spec().warmup_bars();
            let mut splits = random_split_pairs(N, 24, seed ^ (k as u64 + 1));
            splits.extend([(1, 2), (1, N - 1), (N - 2, N - 1), (warmup - 1, warmup)]);
            splits.extend([(warmup, warmup + 1), (450, 650), (649, 700)]);
            let distinct: BTreeSet<_> = splits.iter().collect();
            assert!(
                distinct.len() >= 20,
                "{}: too few distinct splits",
                ind.spec().name()
            );

            let compared = check_checkpoint_equivalence(ind.as_ref(), &bars, &ctx, &splits)
                .unwrap_or_else(|e| panic!("{e}"));
            assert_eq!(compared, splits.len() * N);
            assert_checkpoint_equivalence(ind.as_ref(), &bars, &ctx, &splits);

            // Every declared field is exercised with defined values, and none escapes as
            // non-finite or negative zero.
            let outs = single_pass(ind.as_ref(), &bars, &ctx);
            for (field, kind) in ind.spec().outputs() {
                let values: Vec<_> = outs.iter().filter_map(|o| o.get(field)).collect();
                assert_eq!(values.len(), N, "{field} missing on some bars");
                assert!(values.iter().any(|v| !v.is_null()), "{field} never defined");
                assert!(values.iter().all(|v| kind.admits(v)), "{field} kind drift");
            }
            for v in outs.iter().flat_map(|o| o.fields.values()) {
                if let FieldValue::F64(x) = v {
                    assert!(x.is_finite() && x.to_bits() != (-0.0f64).to_bits(), "{x}");
                }
            }
        }
    }
    assert_eq!(registry.len(), suite.len(), "spec hashes must be distinct");
}

/// Resumes a run on a state that silently drops a field when serialized: the proof must catch it.
#[derive(Clone, Default, Serialize, Deserialize)]
struct LeakyState {
    count: u64,
    #[serde(skip)]
    sum: f64,
}

struct Leaky(IndicatorSpecMeta);

impl Indicator for Leaky {
    type State = LeakyState;
    fn spec(&self) -> &IndicatorSpecMeta {
        &self.0
    }
    fn init_state(&self) -> LeakyState {
        LeakyState::default()
    }
    fn update(&self, s: &mut LeakyState, bar: &ClosedBar, _: &dyn AsOfCtx) -> IndicatorOutput {
        s.count += 1;
        s.sum += bar.close;
        IndicatorOutput::new().with_f64("mean", Some(s.sum / s.count as f64))
    }
}

#[test]
fn equivalence_proof_rejects_lossy_state_and_malformed_inputs() {
    let (bars, ctx) = regime_fixture(InstrumentId(3), N, 5);
    let outs = BTreeMap::from([("mean".to_owned(), FieldKind::F64)]);
    let leaky = erase(Leaky(IndicatorSpecMeta::new(
        "leaky",
        1,
        1,
        BTreeMap::new(),
        outs,
    )));
    let err = check_checkpoint_equivalence(leaky.as_ref(), &bars, &ctx, &[(10, 20)]);
    assert!(
        matches!(err, Err(EquivalenceError::OutputDiverged { index: 10, .. })),
        "{err:?}"
    );

    let sma = erase(Sma::new(5).expect("valid"));
    let short = check_checkpoint_equivalence(sma.as_ref(), &bars[..999], &ctx, &[(1, 2)]);
    assert_eq!(
        short,
        Err(EquivalenceError::TooShort {
            min: 1000,
            got: 999
        })
    );
    let none = check_checkpoint_equivalence(sma.as_ref(), &bars, &ctx, &[]);
    assert_eq!(none, Err(EquivalenceError::NoSplits));
    for bad in [(0, 5), (5, 5), (6, 5), (5, N)] {
        let res = check_checkpoint_equivalence(sma.as_ref(), &bars, &ctx, &[bad]);
        assert!(
            matches!(res, Err(EquivalenceError::BadSplit { .. })),
            "{bad:?}"
        );
    }
    for (t1, t2) in random_split_pairs(N, 500, 42) {
        assert!(1 <= t1 && t1 < t2 && t2 < N);
    }
    assert!(random_split_pairs(2, 5, 1).is_empty());
}

/// Exact oracle for windows of `1e9 + q * 2^-23` values: `q` sums are exact in `i128`.
struct ExactWindow {
    n: i128,
    sum: i128,
    sum_sq: i128,
}

const SCALE: f64 = 8_388_608.0; // 2^23: the ulp of doubles in [2^29, 2^30) is 2^-23.

fn exact_window(xs: &[f64]) -> ExactWindow {
    let qs: Vec<i128> = xs.iter().map(|x| ((x - 1e9) * SCALE) as i128).collect();
    ExactWindow {
        n: qs.len() as i128,
        sum: qs.iter().sum(),
        sum_sq: qs.iter().map(|q| q * q).sum(),
    }
}

impl ExactWindow {
    fn mean(&self) -> f64 {
        1e9 + self.sum as f64 / self.n as f64 / SCALE
    }
    /// Sample variance numerator `n * sum(q^2) - sum(q)^2`, exact.
    fn var_num(&self) -> i128 {
        self.n * self.sum_sq - self.sum * self.sum
    }
    fn std(&self) -> f64 {
        (self.var_num() as f64 / (self.n * (self.n - 1)) as f64).sqrt() / SCALE
    }
}

fn welford_and_sma_match_exact_large_offset_oracle() {
    let id = InstrumentId(1);
    let mut rng = Rng(99);
    let xs: Vec<f64> = (0..400)
        .map(|i| match i {
            150..190 => 1e9 + 1e-3,
            _ => 1e9 + 1e-3 * (rng.next_u64() % 5_000) as f64,
        })
        .collect();
    let bars: Vec<_> = xs
        .iter()
        .enumerate()
        .map(|(i, &x)| close_bar(id, i, x))
        .collect();
    let period = 20;
    let std_outs = single_pass(
        erase(WelfordStd::new(period).expect("valid")).as_ref(),
        &bars,
        &NoAsOf,
    );
    let sma_outs = single_pass(
        erase(Sma::new(period).expect("valid")).as_ref(),
        &bars,
        &NoAsOf,
    );
    let ulp = 1.0 / SCALE;
    let mut zero_var_windows = 0;
    for i in 0..xs.len() {
        if i + 1 < period {
            for field in ["mean", "std", "zscore"] {
                assert_null(&std_outs[i], field, "welford warmup");
            }
            assert_null(&sma_outs[i], "sma", "sma warmup");
            continue;
        }
        let w = exact_window(&xs[i + 1 - period..=i]);
        let mean = f(&std_outs[i], "mean").expect("mean");
        assert!(
            (mean - w.mean()).abs() <= 2.0 * ulp,
            "bar {i}: mean {mean} vs {}",
            w.mean()
        );
        let sma = f(&sma_outs[i], "sma").expect("sma");
        assert!(
            (sma - w.mean()).abs() <= 2.0 * ulp,
            "bar {i}: sma {sma} vs {}",
            w.mean()
        );
        let std = f(&std_outs[i], "std").expect("std");
        if w.var_num() == 0 {
            zero_var_windows += 1;
            assert_eq!(std.to_bits(), 0.0f64.to_bits(), "bar {i}: flat std");
            assert_null(&std_outs[i], "zscore", "zero variance");
        } else {
            assert!(
                (std - w.std()).abs() <= 1e-9 * w.std(),
                "bar {i}: std {std} vs {}",
                w.std()
            );
            let z_ref = (xs[i] - w.mean()) / w.std();
            assert_close(f(&std_outs[i], "zscore"), z_ref, 1e-6, "zscore");
        }
    }
    assert!(
        zero_var_windows >= 20,
        "flat plateau must yield zero-variance windows"
    );

    // The oracle is sensitive: the textbook one-pass `E[x^2] - E[x]^2` collapses on this data.
    let w = &xs[300..320];
    let n = w.len() as f64;
    let naive_var =
        (w.iter().map(|x| x * x).sum::<f64>() - w.iter().sum::<f64>().powi(2) / n) / (n - 1.0);
    let exact = exact_window(w).std().powi(2);
    assert!(
        (naive_var - exact).abs() > 1e-3 * exact,
        "naive {naive_var} vs {exact}"
    );
}

fn smoothers_atr_and_donchian_match_hand_and_reference_values() {
    let id = InstrumentId(2);
    let bars: Vec<_> = [1.0, 2.0, 3.0, 4.0, 5.0]
        .iter()
        .enumerate()
        .map(|(i, &c)| close_bar(id, i, c))
        .collect();
    let ema = single_pass(erase(Ema::new(3).expect("valid")).as_ref(), &bars, &NoAsOf);
    let rma = single_pass(erase(Rma::new(3).expect("valid")).as_ref(), &bars, &NoAsOf);
    for i in 0..2 {
        assert_null(&ema[i], "ema", "ema warmup");
        assert_null(&rma[i], "rma", "rma warmup");
    }
    let want_ema = [2.0, 3.0, 4.0];
    let want_rma = [
        2.0,
        2.0 + 2.0 / 3.0,
        2.0 + 2.0 / 3.0 + (5.0 - 2.0 - 2.0 / 3.0) / 3.0,
    ];
    for k in 0..3 {
        assert_close(f(&ema[k + 2], "ema"), want_ema[k], 1e-15, "ema");
        assert_close(f(&rma[k + 2], "rma"), want_rma[k], 1e-15, "rma");
    }

    // Reference recursions over the cross-regime series (positive head and signed segment).
    let (bars, _) = regime_fixture(InstrumentId(4), N, 21);
    for (period, alpha, ind) in [
        (20, 2.0 / 21.0, erase(Ema::new(20).expect("valid"))),
        (14, 1.0 / 14.0, erase(Rma::new(14).expect("valid"))),
    ] {
        let outs = single_pass(ind.as_ref(), &bars, &NoAsOf);
        let field = ind.spec().name().to_owned();
        let seed: f64 = bars[..period].iter().map(|b| b.close).sum::<f64>() / period as f64;
        let mut v = seed;
        assert_close(f(&outs[period - 1], &field), seed, 1e-12, "seed");
        for i in period..N {
            v += alpha * (bars[i].close - v);
            assert_close(f(&outs[i], &field), v, 1e-12, &field);
        }
    }

    let hand = [
        (9.0, 10.0, 8.0, 9.0),
        (9.0, 11.0, 9.0, 10.0),
        (13.0, 15.0, 13.0, 14.0),
        (14.0, 14.0, 5.0, 6.0),
        (7.0, 8.0, 6.0, 7.5),
    ];
    let bars: Vec<_> = hand
        .iter()
        .enumerate()
        .map(|(i, &(o, h, l, c))| ohlc(id, i, o, h, l, c, None, None))
        .collect();
    let atr = single_pass(erase(Atr::new(2).expect("valid")).as_ref(), &bars, &NoAsOf);
    assert_null(&atr[0], "atr", "atr warmup");
    let trs = [2.0, 2.0, 5.0, 9.0, 2.0];
    for (i, tr) in trs.iter().enumerate() {
        assert_close(f(&atr[i], "tr"), *tr, 0.0, "tr");
    }
    for (i, want) in [(1, 2.0), (2, 3.5), (3, 6.25), (4, 4.125)] {
        assert_close(f(&atr[i], "atr"), want, 1e-15, "atr");
    }

    let don = erase(DonchianChannel::new(2).expect("valid"));
    assert_eq!(don.spec().warmup_bars(), 3);
    let outs = single_pass(don.as_ref(), &bars, &NoAsOf);
    for field in ["upper", "lower", "mid", "band_state"] {
        assert_null(&outs[0], field, "donchian warmup");
    }
    assert_null(&outs[1], "band_state", "no prior channel yet");
    let want = [
        (1, 11.0, 8.0, None),
        (2, 15.0, 9.0, Some("upper_break")),
        (3, 15.0, 5.0, Some("lower_break")),
        (4, 14.0, 5.0, Some("inside")),
    ];
    for (i, upper, lower, tag) in want {
        assert_close(f(&outs[i], "upper"), upper, 0.0, "upper");
        assert_close(f(&outs[i], "lower"), lower, 0.0, "lower");
        assert_close(f(&outs[i], "mid"), (upper + lower) / 2.0, 0.0, "mid");
        if let Some(tag) = tag {
            assert_eq!(
                outs[i].get("band_state"),
                Some(&FieldValue::tag(tag)),
                "bar {i}"
            );
        }
    }
}

fn cross_asset_indicators_match_reference_values() {
    let id = InstrumentId(5);
    let mut rng = Rng(17);
    let mut ctx = AsOfSeries::new();
    let mut bench = Vec::new();
    let mut b = 3.0;
    for i in 0..80 {
        b += match i {
            40..52 => 0.0, // flat benchmark: zero variance
            _ => rng.unit() - 0.5,
        };
        bench.push(b);
        if i >= 3 {
            ctx.insert_f64("bench", "close", ts(i + 1), b);
        }
    }
    let bars: Vec<_> = bench
        .iter()
        .enumerate()
        .map(|(i, &b)| close_bar(id, i, if i < 60 { 7.0 + 2.0 * b } else { 1.0 - 0.5 * b }))
        .collect();
    let period = 5;
    let ind = erase(
        RollingBetaCorr::new(period, ChangeKind::Difference, "bench", "close").expect("valid"),
    );
    let outs = single_pass(ind.as_ref(), &bars, &ctx);
    // No benchmark before bar 3, the first pair forms at bar 4, the window fills at bar 8.
    for (i, out) in outs.iter().enumerate().take(8) {
        assert_null(out, "beta", &format!("beta warmup {i}"));
        assert_null(out, "corr", &format!("corr warmup {i}"));
    }
    for out in &outs[8..40] {
        assert_close(f(out, "beta"), 2.0, 1e-9, "beta");
        assert_close(f(out, "corr"), 1.0, 1e-12, "corr");
    }
    for out in &outs[45..52] {
        assert_null(out, "beta", "flat benchmark");
        assert_null(out, "corr", "flat benchmark");
    }
    for out in &outs[66..80] {
        assert_close(f(out, "beta"), -0.5, 1e-9, "beta");
        assert_close(f(out, "corr"), -1.0, 1e-12, "corr");
    }

    let funding = [Some(1e-4), None, Some(2e-4), Some(3e-4), Some(-6e-4)];
    let fbars: Vec<_> = funding
        .iter()
        .enumerate()
        .map(|(i, r)| ohlc(id, i, 1.0, 1.0, 1.0, 1.0, None, *r))
        .collect();
    let fr8 = single_pass(
        erase(AnnualizedFundingRate::new(3, 8).expect("valid")).as_ref(),
        &fbars,
        &NoAsOf,
    );
    let fr1 = single_pass(
        erase(AnnualizedFundingRate::new(3, 1).expect("valid")).as_ref(),
        &fbars,
        &NoAsOf,
    );
    for out in &fr8[..3] {
        assert_null(out, "funding_mean", "funding warmup");
        assert_null(out, "annualized", "funding warmup");
    }
    assert_close(f(&fr8[3], "funding_mean"), 2e-4, 1e-12, "funding mean");
    assert_close(
        f(&fr8[3], "annualized"),
        2e-4 * 1095.0,
        1e-12,
        "annualized 8h",
    );
    assert_close(
        f(&fr1[3], "annualized"),
        2e-4 * 8760.0,
        1e-12,
        "annualized 1h",
    );
    assert_close(
        f(&fr8[4], "annualized"),
        (-1e-4 / 3.0) * 1095.0,
        1e-12,
        "negative",
    );

    let marks = [
        (101.0, Some(100.0)),
        (5.0, Some(0.0)),
        (5.0, None),
        (-1.9, Some(-2.0)),
    ];
    let bbars: Vec<_> = marks
        .iter()
        .enumerate()
        .map(|(i, &(c, m))| ohlc(id, i, c, c, c, c, m, None))
        .collect();
    let basis = single_pass(
        erase(BasisBps::new(2, RefPrice::MarkClose).expect("valid")).as_ref(),
        &bbars,
        &NoAsOf,
    );
    assert_close(f(&basis[0], "basis_bps"), 100.0, 1e-12, "basis");
    assert_null(&basis[0], "basis_mean_bps", "basis warmup");
    for (i, what) in [(1, "zero reference"), (2, "missing reference")] {
        assert_null(&basis[i], "basis_bps", what);
        assert_null(&basis[i], "basis_mean_bps", what);
    }
    assert_close(f(&basis[3], "basis_bps"), 500.0, 1e-9, "signed reference");
    assert_close(f(&basis[3], "basis_mean_bps"), 300.0, 1e-9, "basis mean");
}

#[test]
fn warmup_zero_division_and_welford_stability_match_reference_oracles() {
    welford_and_sma_match_exact_large_offset_oracle();
    smoothers_atr_and_donchian_match_hand_and_reference_values();
    cross_asset_indicators_match_reference_values();

    let invalid: [Result<(), IndicatorError>; 7] = [
        Sma::new(0).map(drop),
        Ema::new(0).map(drop),
        Rma::new(0).map(drop),
        WelfordStd::new(1).map(drop),
        Atr::new(0).map(drop),
        RollingBetaCorr::new(1, ChangeKind::Difference, "b", "c").map(drop),
        AnnualizedFundingRate::new(3, 3).map(drop),
    ];
    for res in invalid {
        assert!(
            matches!(res, Err(IndicatorError::InvalidParam { .. })),
            "{res:?}"
        );
    }
    assert!(DonchianChannel::new(0).is_err() && BasisBps::new(0, RefPrice::MarkClose).is_err());

    // Dotted source/field names stay distinct identities (no `a.b` + `c` == `a` + `b.c`).
    let hash = |s: &str, f: &str| -> Result<[String; 2], IndicatorError> {
        let asof = RefPrice::AsOf {
            source: s.into(),
            field: f.into(),
        };
        let beta = RollingBetaCorr::new(5, ChangeKind::Difference, s, f)?;
        Ok([
            beta.spec().spec_hash(),
            BasisBps::new(5, asof)?.spec().spec_hash(),
        ])
    };
    assert_ne!(hash("a.b", "c"), hash("a", "b.c"));

    let mut ring = qdp_indicators::window::Ring::default();
    ring.push(1.0f64, 0);
    assert!(
        ring.is_empty(),
        "zero-capacity ring holds nothing and terminates"
    );
}

#[test]
fn field_values_normalize_non_finite_and_negative_zero_at_every_boundary() {
    for v in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
        assert_eq!(FieldValue::f64_or_null(v), FieldValue::Null);
        assert!(matches!(FieldValue::f64_or_null(v), FieldValue::Null));
    }
    let FieldValue::F64(z) = FieldValue::f64_or_null(-0.0) else {
        panic!("-0.0 is finite");
    };
    assert_eq!(z.to_bits(), 0.0f64.to_bits());

    // Raw variants built directly still compare, hash and deserialize in normalized form.
    let raw = IndicatorOutput::new()
        .with("a", FieldValue::F64(f64::NAN))
        .with("b", FieldValue::F64(-0.0))
        .with("c", FieldValue::tag("inside"));
    let clean = IndicatorOutput::new()
        .with("a", FieldValue::Null)
        .with_f64("b", Some(0.0))
        .with("c", FieldValue::tag("inside"));
    assert_eq!(raw, clean);
    assert_eq!(raw.canonical_bytes(), clean.canonical_bytes());
    assert_eq!(raw.digest_hex(), clean.digest_hex());
    assert_eq!(raw.digest_hex().len(), 64);
    let mut bytes = Vec::new();
    ciborium::into_writer(&raw, &mut bytes).expect("encode");
    let back: IndicatorOutput = ciborium::from_reader(bytes.as_slice()).expect("decode");
    assert!(matches!(back.get("a"), Some(FieldValue::Null)));
    assert!(matches!(back.get("b"), Some(FieldValue::F64(x)) if x.to_bits() == 0));
    assert_ne!(
        IndicatorOutput::new()
            .with("x", FieldValue::I64(1))
            .canonical_bytes(),
        IndicatorOutput::new()
            .with_f64("x", Some(1.0))
            .canonical_bytes()
    );
}

#[test]
fn checkpoint_bytes_reject_foreign_corrupt_and_truncated_input() {
    let (bars, ctx) = regime_fixture(InstrumentId(6), 200, 3);
    let sma = erase(Sma::new(20).expect("valid"));
    let ema = erase(Ema::new(20).expect("valid"));
    let mut state = sma.init_state();
    for b in &bars[..100] {
        sma.update(&mut state, b, ctx.ctx_for(b).as_ref())
            .expect("own state");
    }
    let bytes = sma.dump_state(&state).expect("dump");
    let mut registry = IndicatorRegistry::new();
    let hash = registry.register(Arc::clone(&sma));
    registry.register(Arc::clone(&ema));
    assert_eq!(
        qdp_indicators::checkpoint_spec_hash(&bytes),
        Ok(hash.clone())
    );
    assert_eq!(registry.dump_state(&hash, &state), Ok(bytes.clone()));

    assert!(matches!(
        ema.load_state(&bytes),
        Err(IndicatorError::SpecMismatch { .. })
    ));
    let sma21 = erase(Sma::new(21).expect("valid"));
    assert!(matches!(
        sma21.load_state(&bytes),
        Err(IndicatorError::SpecMismatch { .. })
    ));
    let mut flipped = bytes.clone();
    let last = flipped.len() - 1;
    flipped[last] ^= 0x01;
    assert!(matches!(
        sma.load_state(&flipped),
        Err(IndicatorError::CorruptCheckpoint(_))
    ));
    for cut in [0, 7, 71, bytes.len() - 1] {
        let res = sma.load_state(&bytes[..cut]);
        assert!(
            matches!(res, Err(IndicatorError::CorruptCheckpoint(_))),
            "cut {cut}"
        );
    }
    let mut magic = bytes.clone();
    magic[0] = b'X';
    assert!(matches!(
        sma.load_state(&magic),
        Err(IndicatorError::CorruptCheckpoint(_))
    ));

    let mut foreign = ema.init_state();
    let res = sma.update(&mut foreign, &bars[0], &*ctx.ctx_for(&bars[0]));
    assert!(matches!(res, Err(IndicatorError::StateMismatch { .. })));
    assert!(matches!(
        sma.dump_state(&foreign),
        Err(IndicatorError::StateMismatch { .. })
    ));
    assert!(matches!(
        IndicatorRegistry::new().load_state(&bytes),
        Err(IndicatorError::UnknownSpec(_))
    ));

    // The registry resolves the indicator from the checkpoint header and resumes identically.
    let (resolved, mut restored) = registry.load_state(&bytes).expect("registered");
    assert_eq!(resolved.spec().spec_hash(), hash);
    let reference = single_pass(sma.as_ref(), &bars, &ctx);
    for (i, b) in bars.iter().enumerate().skip(100) {
        let out = resolved
            .update(&mut restored, b, ctx.ctx_for(b).as_ref())
            .expect("own state");
        assert_eq!(
            out.canonical_bytes(),
            reference[i].canonical_bytes(),
            "bar {i}"
        );
    }
}

#[test]
fn rayon_parallel_backfill_matches_sequential_fold_byte_for_byte() {
    const INSTRUMENTS: i64 = 64;
    let mut per_inst: BTreeMap<InstrumentId, Vec<ClosedBar>> = BTreeMap::new();
    let mut ctx = AsOfSeries::new();
    for k in 0..INSTRUMENTS {
        let id = InstrumentId::from_canonical_key(&format!("synthetic:inst-{k}"));
        let (bars, series) = regime_fixture(id, 150 + 7 * k as usize, 1_000 + k as u64);
        if k == 0 {
            ctx = series; // one shared benchmark/spot timeline for every instrument
        }
        per_inst.insert(id, bars);
    }
    // Interleave all instruments and shuffle deterministically (Fisher-Yates).
    let mut all: Vec<ClosedBar> = per_inst.values().flatten().copied().collect();
    let mut rng = Rng(77);
    for i in (1..all.len()).rev() {
        let j = (rng.next_u64() % (i as u64 + 1)) as usize;
        all.swap(i, j);
    }
    let cut = |b: &ClosedBar| b.open_time < ts(100);
    let (head, tail): (Vec<ClosedBar>, Vec<ClosedBar>) = all.iter().partition(|b| cut(b));
    let pool = rayon::ThreadPoolBuilder::new()
        .num_threads(8)
        .build()
        .expect("pool");

    for ind in builtin_suite() {
        let runner = BackfillRunner::new(ind.as_ref(), &ctx);
        let none = BTreeMap::new();
        let full = pool
            .install(|| runner.run(&all, &none))
            .expect("parallel run");
        assert_eq!(
            full,
            runner.run_sequential(&all, &none).expect("sequential run")
        );

        // Independent reference: each instrument folded alone, in time order, on one thread.
        let mut rows = Vec::new();
        let mut checkpoints = BTreeMap::new();
        for (id, bars) in &per_inst {
            let mut state = ind.init_state();
            for (b, out) in bars.iter().zip(single_pass(ind.as_ref(), bars, &ctx)) {
                rows.push((*id, b.open_time, out.canonical_bytes()));
            }
            for b in bars {
                ind.update(&mut state, b, ctx.ctx_for(b).as_ref())
                    .expect("own state");
            }
            checkpoints.insert(*id, ind.dump_state(&state).expect("dump"));
        }
        let flat = |o: &qdp_indicators::BackfillOutput| -> Vec<_> {
            let canon = |r: &qdp_indicators::FeatureRow| {
                (r.instrument_id, r.open_time, r.output.canonical_bytes())
            };
            o.rows.iter().map(canon).collect()
        };
        assert_eq!(flat(&full), rows, "{}: rows", ind.spec().name());
        assert_eq!(
            full.checkpoints,
            checkpoints,
            "{}: checkpoints",
            ind.spec().name()
        );

        // Resume from mid-run checkpoints: head, then tail on the head's checkpoints.
        let first = pool.install(|| runner.run(&head, &none)).expect("head run");
        let second = pool
            .install(|| runner.run(&tail, &first.checkpoints))
            .expect("tail run");
        let mut resumed = flat(&first);
        resumed.extend(flat(&second));
        resumed.sort_by_key(|r| (r.0, r.1));
        assert_eq!(resumed, rows, "{}: resumed rows", ind.spec().name());
        assert_eq!(
            second.checkpoints,
            checkpoints,
            "{}: resumed checkpoints",
            ind.spec().name()
        );

        let batch = full.to_record_batch(ind.spec()).expect("arrow export");
        let seq_batch = runner
            .run_sequential(&all, &none)
            .and_then(|o| o.to_record_batch(ind.spec()))
            .expect("arrow export");
        assert_eq!(batch, seq_batch);
        assert_eq!(batch.num_rows(), all.len());
        assert_eq!(batch.num_columns(), 2 + ind.spec().outputs().len());
    }

    // Repeated open_time within one instrument is rejected before any fold runs.
    let sma = erase(Sma::new(3).expect("valid"));
    let runner = BackfillRunner::new(sma.as_ref(), &NoAsOf);
    let mut dup = per_inst.values().next().expect("instrument").clone();
    dup.push(dup[5]);
    let err = runner.run(&dup, &BTreeMap::new());
    assert!(
        matches!(err, Err(IndicatorError::NonMonotonicBars { .. })),
        "{err:?}"
    );
}
