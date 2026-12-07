//! 100% deterministic cross-asset synthetic market & planted-signal benchmark generator.
//!
//! Zero bytes of third-party commercial market data: every bar, 8h perpetual funding rate,
//! Mark/Trade basis, `XNYS` holiday/early-close equity session, `2:1` stock split, cash dividend,
//! real-time stream tick, and 1-true + 100-decoy planted signal return series is derived
//! deterministically from a `u64` seed (default `42`).

use chrono::{Duration, NaiveDate, TimeZone, Utc};
use qdp_core::{SessionKind, TimestampUs, TradingCalendar, XnysCalendar};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

/// Default deterministic seed for `qdp demo` and `qdp-demo`.
pub const DEFAULT_SYNTHETIC_SEED: u64 = 42;
/// Default historical span in calendar days (2 years).
pub const DEFAULT_HISTORY_DAYS: usize = 730;
/// 8-hour perpetual bar duration in microseconds.
pub const PERP_BAR_US: i64 = 8 * 3_600_000_000;
/// Default number of pure random-walk decoy signals in the Planted Signal Benchmark.
pub const PLANTED_DECOY_COUNT: usize = 100;
/// Deterministic history start date (2024-01-01 00:00:00 UTC) so XNYS holidays & early closes
/// are 100% reproducible across wall-clock dates.
pub const DEFAULT_START_YEAR: i32 = 2024;
pub const DEFAULT_START_MONTH: u32 = 1;
pub const DEFAULT_START_DAY: u32 = 1;

/// Asset class of a synthetic instrument.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SyntheticAssetKind {
    LinearPerp,
    EquityEtf,
}

/// Latent Markov market regime driving factor drift, volatility, jump intensity, and OU funding.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum MarketRegime {
    Calm,
    CrowdedBull,
    StressCrash,
}

impl MarketRegime {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Calm => "CALM",
            Self::CrowdedBull => "CROWDED_BULL",
            Self::StressCrash => "STRESS_CRASH",
        }
    }
}

/// Static specification of one synthetic instrument.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SyntheticInstrument {
    pub symbol: String,
    pub kind: SyntheticAssetKind,
    pub calendar: String,
    pub initial_price: f64,
    pub beta_crypto: f64,
    pub beta_macro: f64,
    pub annual_vol: f64,
    pub idio_vol: f64,
    pub base_volume: f64,
}

/// One closed synthetic OHLCV bar (8h for perpetuals, 1d `XNYS` for equities/ETFs).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SyntheticBar {
    pub id: i64,
    pub symbol: String,
    pub kind: SyntheticAssetKind,
    pub regime: MarketRegime,
    pub timestamp_us: i64,
    pub available_at_us: i64,
    pub open: f64,
    pub high: f64,
    pub low: f64,
    pub close: f64,
    pub adj_close: f64,
    pub volume: f64,
    pub mark_close: f64,
    pub mark_high: f64,
    pub mark_low: f64,
    pub funding_rate: f64,
    pub session_kind: Option<SessionKind>,
    pub split_factor: f64,
    pub cash_dividend: f64,
}

/// Deterministic corporate action event injected into synthetic equity history.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum CorporateActionKind {
    StockSplit { numerator: u32, denominator: u32 },
    CashDividend { amount_per_share: f64 },
}

/// Recorded corporate action on a specific `XNYS` trading date.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CorporateActionEvent {
    pub symbol: String,
    pub ex_date: String,
    pub available_at_us: i64,
    pub action: CorporateActionKind,
}

/// One signal return series in the Planted Signal Benchmark.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PlantedSignalSeries {
    pub signal_id: String,
    pub is_true_signal: bool,
    pub description: String,
    pub returns: Vec<f64>,
}

/// Built-in Planted Signal Benchmark: 1 true causal carry/trend composite signal + 100 decoys.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PlantedSignalBenchmark {
    pub seed: u64,
    pub reference_symbol: String,
    pub bar_timestamps_us: Vec<i64>,
    pub true_signal: PlantedSignalSeries,
    pub decoy_signals: Vec<PlantedSignalSeries>,
}

/// Generator configuration.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SyntheticConfig {
    pub seed: u64,
    pub history_days: usize,
    pub start_date: NaiveDate,
    pub decoy_count: usize,
}

impl Default for SyntheticConfig {
    fn default() -> Self {
        Self::with_seed(DEFAULT_SYNTHETIC_SEED)
    }
}

impl SyntheticConfig {
    pub fn with_seed(seed: u64) -> Self {
        let start_date =
            NaiveDate::from_ymd_opt(DEFAULT_START_YEAR, DEFAULT_START_MONTH, DEFAULT_START_DAY)
                .unwrap_or(NaiveDate::MIN);
        Self {
            seed,
            history_days: DEFAULT_HISTORY_DAYS,
            start_date,
            decoy_count: PLANTED_DECOY_COUNT,
        }
    }
}

/// Full generated synthetic dataset (2y history + corporate actions + planted signal benchmark)
/// plus the terminal cursor state for continuous real-time streaming.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SyntheticMarketDataset {
    pub config: SyntheticConfig,
    pub instruments: Vec<SyntheticInstrument>,
    pub perp_bars: Vec<SyntheticBar>,
    pub equity_bars: Vec<SyntheticBar>,
    pub corporate_actions: Vec<CorporateActionEvent>,
    pub benchmark: PlantedSignalBenchmark,
    pub stream_cursor: SyntheticStreamCursor,
}

impl SyntheticMarketDataset {
    /// Canonical SHA-256 digest of the entire generated dataset (for byte-exact determinism checks).
    pub fn canonical_sha256(&self) -> Result<String, serde_json::Error> {
        let bytes = serde_json::to_vec(self)?;
        let digest = Sha256::digest(bytes);
        Ok(encode_hex(&digest))
    }

    pub fn perp_instruments(&self) -> Vec<&SyntheticInstrument> {
        self.instruments
            .iter()
            .filter(|i| i.kind == SyntheticAssetKind::LinearPerp)
            .collect()
    }

    pub fn equity_instruments(&self) -> Vec<&SyntheticInstrument> {
        self.instruments
            .iter()
            .filter(|i| i.kind == SyntheticAssetKind::EquityEtf)
            .collect()
    }
}

/// Stateful deterministic cursor that continues the synthetic perpetual real-time stream
/// seamlessly from the end of historical generation.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SyntheticStreamCursor {
    rng: DeterministicRng,
    regime: MarketRegime,
    next_timestamp_us: i64,
    next_bar_id: i64,
    perp_specs: Vec<SyntheticInstrument>,
    perp_prices: Vec<f64>,
    perp_fundings: Vec<f64>,
    perp_basis_bps: Vec<f64>,
    perp_fast_ema: Vec<SmaSeededEma>,
    perp_slow_ema: Vec<SmaSeededEma>,
    tick_seq: u64,
}

/// SMA-seeded EMA matching `qdp_indicators::Ema` (warmup over first `period` closes,
/// then `alpha = 2 / (period + 1)`) without introducing a `crates -> apps` dependency.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
struct SmaSeededEma {
    period: usize,
    count: usize,
    sum: f64,
    value: Option<f64>,
}

impl SmaSeededEma {
    fn new(period: usize) -> Self {
        Self {
            period,
            count: 0,
            sum: 0.0,
            value: None,
        }
    }

    fn step(&mut self, price: f64) -> Option<f64> {
        self.count += 1;
        if let Some(prev) = self.value {
            let alpha = 2.0 / ((self.period + 1) as f64);
            let next = alpha * price + (1.0 - alpha) * prev;
            self.value = Some(next);
            self.value
        } else {
            self.sum += price;
            if self.count == self.period {
                self.value = Some(self.sum / (self.period as f64));
            }
            self.value
        }
    }

    fn current(&self) -> Option<f64> {
        self.value
    }
}

impl SyntheticStreamCursor {
    /// Advances the real-time stream by one 8h step and returns the 6 sealed synthetic perp bars.
    pub fn next_perp_tick(&mut self) -> Vec<SyntheticBar> {
        let ts = self.next_timestamp_us;
        self.next_timestamp_us += PERP_BAR_US;
        self.tick_seq += 1;
        self.regime = next_regime(&mut self.rng, self.regime);

        let dt = 1.0_f64 / (365.0 * 3.0);
        let sqrt_dt = dt.sqrt();
        let z_macro = self.rng.next_normal();
        let z_crypto = self.rng.next_normal();
        let (reg_drift, reg_vol_mult, jump_lambda, jump_mu, jump_sig, funding_theta) =
            regime_params(self.regime);

        let mut out = Vec::with_capacity(self.perp_specs.len());
        for i in 0..self.perp_specs.len() {
            let spec = &self.perp_specs[i];
            let prev_close = self.perp_prices[i];
            let prev_funding = self.perp_fundings[i];
            let prev_basis_bps = self.perp_basis_bps[i];
            let lagged_trend = match (
                self.perp_fast_ema[i].current(),
                self.perp_slow_ema[i].current(),
            ) {
                (Some(f), Some(s)) if f >= s => 1.0,
                (Some(_), Some(_)) => -1.0,
                _ => 0.0,
            };
            let causal_edge = planted_causal_edge(lagged_trend, prev_funding);

            let (bar, next_basis_bps) = step_perp_bar(
                &mut self.rng,
                PerpStepInput {
                    bar_id: self.next_bar_id,
                    spec,
                    regime: self.regime,
                    timestamp_us: ts,
                    prev_close,
                    prev_funding,
                    prev_basis_bps,
                    z_macro,
                    z_crypto,
                    dt,
                    sqrt_dt,
                    reg_drift,
                    reg_vol_mult,
                    jump_lambda,
                    jump_mu,
                    jump_sig,
                    funding_theta,
                    causal_edge,
                },
            );
            self.next_bar_id += 1;
            self.perp_prices[i] = bar.close;
            self.perp_fundings[i] = bar.funding_rate;
            self.perp_basis_bps[i] = next_basis_bps;
            self.perp_fast_ema[i].step(bar.close);
            self.perp_slow_ema[i].step(bar.close);
            out.push(bar);
        }
        out
    }

    /// Exposes current per-perpetual OU basis state (in bps) for state-continuity verification.
    pub fn perp_basis_bps(&self) -> &[f64] {
        &self.perp_basis_bps
    }

    pub fn tick_seq(&self) -> u64 {
        self.tick_seq
    }

    pub fn next_timestamp_us(&self) -> i64 {
        self.next_timestamp_us
    }
}

/// Deterministic `Xoshiro256++` seeded via `SplitMix64` (zero external RNG dependencies).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct DeterministicRng {
    s: [u64; 4],
    spare_normal: Option<u64>,
}

impl DeterministicRng {
    fn from_seed(seed: u64) -> Self {
        let mut z = seed;
        let mut splitmix = || {
            z = z.wrapping_add(0x9E37_79B9_7F4A_7C15);
            let mut x = z;
            x = (x ^ (x >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
            x = (x ^ (x >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
            x ^ (x >> 31)
        };
        let mut s = [splitmix(), splitmix(), splitmix(), splitmix()];
        if s == [0, 0, 0, 0] {
            s[0] = 1;
        }
        Self {
            s,
            spare_normal: None,
        }
    }

    fn next_u64(&mut self) -> u64 {
        let res = (self.s[0].wrapping_add(self.s[3]))
            .rotate_left(23)
            .wrapping_add(self.s[0]);
        let t = self.s[1] << 17;
        self.s[2] ^= self.s[0];
        self.s[3] ^= self.s[1];
        self.s[1] ^= self.s[2];
        self.s[0] ^= self.s[3];
        self.s[2] ^= t;
        self.s[3] = self.s[3].rotate_left(45);
        res
    }

    /// Uniform float in `(0, 1)`.
    fn next_f64(&mut self) -> f64 {
        let u = (self.next_u64() >> 11) as f64 * (1.0 / ((1u64 << 53) as f64));
        u.clamp(1e-12, 1.0 - 1e-12)
    }

    /// Standard normal `N(0, 1)` via Box-Muller transform.
    fn next_normal(&mut self) -> f64 {
        if let Some(bits) = self.spare_normal.take() {
            return f64::from_bits(bits);
        }
        let u1 = self.next_f64();
        let u2 = self.next_f64();
        let r = (-2.0 * u1.ln()).sqrt();
        let theta = 2.0 * std::f64::consts::PI * u2;
        let z0 = r * theta.cos();
        let z1 = r * theta.sin();
        self.spare_normal = Some(z1.to_bits());
        z0
    }

    /// Poisson count via Knuth algorithm (exact for small `lambda`).
    fn next_poisson(&mut self, lambda: f64) -> u32 {
        if lambda <= 0.0 {
            return 0;
        }
        let limit = (-lambda).exp();
        let mut k = 0u32;
        let mut p = 1.0;
        while p > limit && k < 16 {
            k += 1;
            p *= self.next_f64();
        }
        k.saturating_sub(1)
    }
}

/// Default 10-instrument cross-asset universe: 6 linear perpetuals + 4 US equities/ETFs.
pub fn default_synthetic_universe() -> Vec<SyntheticInstrument> {
    let mk = |symbol: &str,
              kind: SyntheticAssetKind,
              initial_price,
              beta_crypto,
              beta_macro,
              annual_vol,
              idio_vol,
              base_volume| SyntheticInstrument {
        symbol: symbol.into(),
        kind,
        calendar: match kind {
            SyntheticAssetKind::LinearPerp => "CRYPTO_24X7".into(),
            SyntheticAssetKind::EquityEtf => "XNYS".into(),
        },
        initial_price,
        beta_crypto,
        beta_macro,
        annual_vol,
        idio_vol,
        base_volume,
    };
    use SyntheticAssetKind::{EquityEtf as Eq, LinearPerp as Perp};
    vec![
        mk(
            "SYN-BTC-PERP",
            Perp,
            42_000.0,
            1.00,
            0.30,
            0.58,
            0.18,
            1_850.0,
        ),
        mk(
            "SYN-ETH-PERP",
            Perp,
            2_400.0,
            1.15,
            0.28,
            0.68,
            0.22,
            14_200.0,
        ),
        mk(
            "SYN-SOL-PERP",
            Perp,
            110.0,
            1.32,
            0.25,
            0.84,
            0.30,
            185_000.0,
        ),
        mk(
            "SYN-AVAX-PERP",
            Perp,
            36.0,
            1.24,
            0.22,
            0.80,
            0.28,
            420_000.0,
        ),
        mk(
            "SYN-ARB-PERP",
            Perp,
            1.65,
            1.18,
            0.20,
            0.86,
            0.32,
            8_500_000.0,
        ),
        mk(
            "SYN-LINK-PERP",
            Perp,
            16.5,
            1.10,
            0.24,
            0.74,
            0.26,
            980_000.0,
        ),
        mk("SYN-SPY", Eq, 475.0, 0.15, 0.95, 0.16, 0.05, 62_000_000.0),
        mk("SYN-QQQ", Eq, 405.0, 0.22, 1.12, 0.21, 0.08, 44_000_000.0),
        mk("SYN-NVDA", Eq, 520.0, 0.26, 1.25, 0.40, 0.22, 38_000_000.0),
        mk("SYN-TLT", Eq, 95.0, -0.08, -0.52, 0.15, 0.07, 28_000_000.0),
    ]
}

/// Generates the complete 2-year cross-asset synthetic dataset, corporate actions,
/// Planted Signal Benchmark, and live stream cursor deterministically from `cfg`.
pub fn generate_synthetic_market(cfg: &SyntheticConfig) -> SyntheticMarketDataset {
    let instruments = default_synthetic_universe();
    let perp_specs: Vec<SyntheticInstrument> = instruments
        .iter()
        .filter(|i| i.kind == SyntheticAssetKind::LinearPerp)
        .cloned()
        .collect();
    let eq_specs: Vec<SyntheticInstrument> = instruments
        .iter()
        .filter(|i| i.kind == SyntheticAssetKind::EquityEtf)
        .cloned()
        .collect();

    let mut rng = DeterministicRng::from_seed(cfg.seed);
    let mut regime = MarketRegime::Calm;

    let perp_steps = cfg.history_days * 3;
    let start_dt = Utc.from_utc_datetime(
        &cfg.start_date
            .and_hms_opt(0, 0, 0)
            .unwrap_or_else(|| NaiveDate::MIN.and_hms_opt(0, 0, 0).unwrap_or_default()),
    );
    let start_us = TimestampUs::from_datetime_utc(start_dt).0;

    let mut perp_prices: Vec<f64> = perp_specs.iter().map(|s| s.initial_price).collect();
    let mut perp_fundings: Vec<f64> = vec![0.0001; perp_specs.len()];
    let mut perp_basis_bps: Vec<f64> = vec![2.5; perp_specs.len()];
    let mut perp_fast_ema: Vec<SmaSeededEma> = (0..perp_specs.len())
        .map(|_| SmaSeededEma::new(8))
        .collect();
    let mut perp_slow_ema: Vec<SmaSeededEma> = (0..perp_specs.len())
        .map(|_| SmaSeededEma::new(21))
        .collect();

    let mut eq_raw_prices: Vec<f64> = eq_specs.iter().map(|s| s.initial_price).collect();
    let mut eq_adj_prices: Vec<f64> = eq_specs.iter().map(|s| s.initial_price).collect();
    let mut eq_cum_split: Vec<f64> = vec![1.0; eq_specs.len()];

    let mut perp_bars = Vec::with_capacity(perp_steps * perp_specs.len());
    let mut equity_bars = Vec::with_capacity(cfg.history_days * eq_specs.len());
    let mut corporate_actions = Vec::new();

    // Daily aggregated latent factors so equities share factor covariance with crypto perps.
    let mut daily_macro_z = vec![0.0_f64; cfg.history_days];
    let mut daily_crypto_z = vec![0.0_f64; cfg.history_days];
    let mut daily_regime = vec![MarketRegime::Calm; cfg.history_days];

    // Causal benchmark series computed strictly on SYN-BTC-PERP lagged state (zero lookahead).
    let mut bench_timestamps = Vec::with_capacity(perp_steps);
    let mut true_signal_returns = Vec::with_capacity(perp_steps);

    let dt_perp = 1.0_f64 / (365.0 * 3.0);
    let sqrt_dt_perp = dt_perp.sqrt();
    let mut next_bar_id: i64 = 1;

    for step in 0..perp_steps {
        let day_idx = step / 3;
        let ts = start_us + (step as i64) * PERP_BAR_US;
        regime = next_regime(&mut rng, regime);
        daily_regime[day_idx] = regime;

        let z_macro = rng.next_normal();
        let z_crypto = rng.next_normal();
        daily_macro_z[day_idx] += z_macro / 3.0_f64.sqrt();
        daily_crypto_z[day_idx] += z_crypto / 3.0_f64.sqrt();

        let (reg_drift, reg_vol_mult, jump_lambda, jump_mu, jump_sig, funding_theta) =
            regime_params(regime);

        for i in 0..perp_specs.len() {
            let spec = &perp_specs[i];
            let prev_close = perp_prices[i];
            let prev_funding = perp_fundings[i];
            let prev_basis_bps = perp_basis_bps[i];
            let lagged_trend = match (perp_fast_ema[i].current(), perp_slow_ema[i].current()) {
                (Some(f), Some(s)) if f >= s => 1.0,
                (Some(_), Some(_)) => -1.0,
                _ => 0.0,
            };
            let causal_edge = planted_causal_edge(lagged_trend, prev_funding);

            let (bar, next_basis_bps) = step_perp_bar(
                &mut rng,
                PerpStepInput {
                    bar_id: next_bar_id,
                    spec,
                    regime,
                    timestamp_us: ts,
                    prev_close,
                    prev_funding,
                    prev_basis_bps,
                    z_macro,
                    z_crypto,
                    dt: dt_perp,
                    sqrt_dt: sqrt_dt_perp,
                    reg_drift,
                    reg_vol_mult,
                    jump_lambda,
                    jump_mu,
                    jump_sig,
                    funding_theta,
                    causal_edge,
                },
            );
            next_bar_id += 1;

            if i == 0 {
                // Strictly causal 1-bar-lagged composite carry/trend signal on SYN-BTC-PERP:
                // position decided from (prev_fast_ema, prev_slow_ema, prev_funding) BEFORE bar.close,
                // settling the full 8h funding rate per bar.
                let pos = causal_carry_trend_position(lagged_trend, prev_funding);
                let realized_ret = (bar.close - prev_close) / prev_close;
                let net_ret = pos * realized_ret - pos * bar.funding_rate;
                bench_timestamps.push(bar.timestamp_us);
                true_signal_returns.push(round6(net_ret));
            }

            perp_prices[i] = bar.close;
            perp_fundings[i] = bar.funding_rate;
            perp_basis_bps[i] = next_basis_bps;
            perp_fast_ema[i].step(bar.close);
            perp_slow_ema[i].step(bar.close);
            perp_bars.push(bar);
        }
    }

    // Generate US equity/ETF daily bars strictly on XNYS trading days with deterministic 2:1 split & dividends.
    let xnys = XnysCalendar;
    let dt_eq = 1.0_f64 / 252.0;
    let sqrt_dt_eq = dt_eq.sqrt();
    let mut eq_bar_id: i64 = 1;
    let mut session_count = 0usize;
    let split_session_idx = (cfg.history_days / 3).max(20);

    for day_idx in 0..cfg.history_days {
        let date = cfg.start_date + Duration::days(day_idx as i64);
        let Some((_open_ts, close_ts, session_kind)) = xnys.session_bounds(date) else {
            continue;
        };
        let available_at = xnys
            .daily_bar_available_at(date)
            .map_or(close_ts.0 + 1_200_000_000, |t| t.0);
        session_count += 1;

        let reg = daily_regime[day_idx];
        let (_, reg_vol_mult, jump_lambda, jump_mu, jump_sig, _) = regime_params(reg);
        let z_macro = daily_macro_z[day_idx];
        let z_crypto = daily_crypto_z[day_idx];

        for i in 0..eq_specs.len() {
            let spec = &eq_specs[i];
            let mut split_factor = 1.0;
            let mut cash_dividend = 0.0;

            // Deterministic 2:1 stock split on SYN-NVDA at split_session_idx.
            if spec.symbol == "SYN-NVDA" && session_count == split_session_idx {
                split_factor = 2.0;
                eq_raw_prices[i] /= 2.0;
                eq_cum_split[i] *= 2.0;
                corporate_actions.push(CorporateActionEvent {
                    symbol: spec.symbol.clone(),
                    ex_date: date.to_string(),
                    available_at_us: available_at,
                    action: CorporateActionKind::StockSplit {
                        numerator: 2,
                        denominator: 1,
                    },
                });
            }

            // Deterministic quarterly cash dividends (~every 63 XNYS sessions).
            if session_count.is_multiple_of(63) {
                let div_yield_q = match spec.symbol.as_str() {
                    "SYN-SPY" => 0.0035,
                    "SYN-QQQ" => 0.0018,
                    "SYN-NVDA" => 0.0005,
                    "SYN-TLT" => 0.0090,
                    _ => 0.0020,
                };
                cash_dividend = round4((eq_raw_prices[i] * div_yield_q).max(0.05));
                corporate_actions.push(CorporateActionEvent {
                    symbol: spec.symbol.clone(),
                    ex_date: date.to_string(),
                    available_at_us: available_at,
                    action: CorporateActionKind::CashDividend {
                        amount_per_share: cash_dividend,
                    },
                });
            }

            let prev_raw = eq_raw_prices[i];
            let prev_adj = eq_adj_prices[i];
            let z_idio = rng.next_normal();
            let factor_shock = spec.beta_macro * z_macro + spec.beta_crypto * z_crypto;
            let sigma = spec.annual_vol * reg_vol_mult;
            let drift = 0.07 - 0.5 * sigma * sigma;

            let n_jumps = rng.next_poisson(jump_lambda * 0.45 * dt_eq * 252.0 / 365.0);
            let mut jump = 0.0;
            for _ in 0..n_jumps {
                jump += jump_mu * 0.4 + jump_sig * 0.4 * rng.next_normal();
            }

            let log_ret = drift * dt_eq
                + (sigma * factor_shock + spec.idio_vol * z_idio) * sqrt_dt_eq * 0.65
                + jump;
            let total_ret_factor = log_ret.clamp(-0.22, 0.22).exp();

            let open_gap = (rng.next_normal() * sigma * sqrt_dt_eq * 0.25).clamp(-0.04, 0.04);
            let open = round4((prev_raw * open_gap.exp()).max(0.5));
            let close_pre_div = (prev_raw * total_ret_factor).max(0.5);
            let close = round4((close_pre_div - cash_dividend).max(0.5));
            let adj_close = round4((prev_adj * total_ret_factor).max(0.5));

            let spread = (sigma * sqrt_dt_eq * (0.45 + 0.35 * rng.next_f64())).min(0.12);
            let high = round4(open.max(close) * (1.0 + spread));
            let low = round4((open.min(close) * (1.0 - spread)).max(0.25));
            let vol_scale = if session_kind == SessionKind::EarlyClose {
                0.55
            } else {
                1.0
            };
            let volume = round4(
                spec.base_volume
                    * eq_cum_split[i]
                    * vol_scale
                    * (0.75 + 0.5 * rng.next_f64())
                    * reg_vol_mult,
            );

            eq_raw_prices[i] = close;
            eq_adj_prices[i] = adj_close;

            equity_bars.push(SyntheticBar {
                id: eq_bar_id,
                symbol: spec.symbol.clone(),
                kind: SyntheticAssetKind::EquityEtf,
                regime: reg,
                timestamp_us: close_ts.0,
                available_at_us: available_at,
                open,
                high,
                low,
                close,
                adj_close,
                volume,
                mark_close: close,
                mark_high: high,
                mark_low: low,
                funding_rate: 0.0,
                session_kind: Some(session_kind),
                split_factor,
                cash_dividend,
            });
            eq_bar_id += 1;
        }
    }

    // Build 100 pure random-walk decoy signals on the same bar horizon.
    let mut decoy_rng = DeterministicRng::from_seed(cfg.seed ^ 0xA5A5_5A5A_1357_9BDF);
    let mut decoy_signals = Vec::with_capacity(cfg.decoy_count);
    let n_obs = true_signal_returns.len();
    for idx in 1..=cfg.decoy_count {
        let mut rets = Vec::with_capacity(n_obs);
        for _ in 0..n_obs {
            // Zero-mean pure random walk return series (annualized vol ~20%, true Sharpe = 0).
            let r = decoy_rng.next_normal() * 0.008;
            rets.push(round6(r));
        }
        decoy_signals.push(PlantedSignalSeries {
            signal_id: format!("decoy_rw_{idx:03}"),
            is_true_signal: false,
            description: format!("Pure random-walk decoy factor #{idx:03} (true Sharpe = 0.0)"),
            returns: rets,
        });
    }

    let benchmark = PlantedSignalBenchmark {
        seed: cfg.seed,
        reference_symbol: "SYN-BTC-PERP".into(),
        bar_timestamps_us: bench_timestamps,
        true_signal: PlantedSignalSeries {
            signal_id: "planted_true_carry_trend".into(),
            is_true_signal: true,
            description: "Causal 1-bar-lagged carry/trend composite signal on SYN-BTC-PERP".into(),
            returns: true_signal_returns,
        },
        decoy_signals,
    };

    let stream_cursor = SyntheticStreamCursor {
        rng,
        regime,
        next_timestamp_us: start_us + (perp_steps as i64) * PERP_BAR_US,
        next_bar_id,
        perp_specs,
        perp_prices,
        perp_fundings,
        perp_basis_bps,
        perp_fast_ema,
        perp_slow_ema,
        tick_seq: 0,
    };

    SyntheticMarketDataset {
        config: cfg.clone(),
        instruments,
        perp_bars,
        equity_bars,
        corporate_actions,
        benchmark,
        stream_cursor,
    }
}

struct PerpStepInput<'a> {
    bar_id: i64,
    spec: &'a SyntheticInstrument,
    regime: MarketRegime,
    timestamp_us: i64,
    prev_close: f64,
    prev_funding: f64,
    prev_basis_bps: f64,
    z_macro: f64,
    z_crypto: f64,
    dt: f64,
    sqrt_dt: f64,
    reg_drift: f64,
    reg_vol_mult: f64,
    jump_lambda: f64,
    jump_mu: f64,
    jump_sig: f64,
    funding_theta: f64,
    causal_edge: f64,
}

fn step_perp_bar(rng: &mut DeterministicRng, inp: PerpStepInput<'_>) -> (SyntheticBar, f64) {
    let z_idio = rng.next_normal();
    let factor = inp.spec.beta_crypto * inp.z_crypto + inp.spec.beta_macro * inp.z_macro;
    let sigma = inp.spec.annual_vol * inp.reg_vol_mult;
    let drift = inp.reg_drift - 0.5 * sigma * sigma;

    let n_jumps = rng.next_poisson(inp.jump_lambda * inp.dt);
    let mut jump = 0.0;
    for _ in 0..n_jumps {
        jump += inp.jump_mu + inp.jump_sig * rng.next_normal();
    }

    let log_ret = drift * inp.dt
        + (sigma * factor * 0.55 + inp.spec.idio_vol * z_idio) * inp.sqrt_dt
        + jump
        + inp.causal_edge;

    let open = round4(inp.prev_close);
    let close = round4((inp.prev_close * log_ret.clamp(-0.30, 0.30).exp()).max(0.05));
    let spread = (sigma * inp.sqrt_dt * (0.40 + 0.35 * rng.next_f64())).min(0.15);
    let high = round4(open.max(close) * (1.0 + spread));
    let low = round4((open.min(close) * (1.0 - spread)).max(0.02));

    // Ornstein-Uhlenbeck 8h funding rate: df = kappa * (theta - f) + sigma_f * eps
    let kappa = 0.28;
    let sigma_f = 0.00008;
    let funding_rate = round6(
        (inp.prev_funding
            + kappa * (inp.funding_theta - inp.prev_funding)
            + sigma_f * rng.next_normal())
        .clamp(-0.0025, 0.0035),
    );

    // Explicit stateful Ornstein-Uhlenbeck Mark/Trade basis (in bps) reverting toward
    // the funding-rate-driven equilibrium `25_000 * funding_rate` (2.5x funding in bps).
    let kappa_basis = 0.30;
    let sigma_basis_bps = 2.4;
    let theta_basis_bps = funding_rate * 25_000.0;
    let next_basis_bps = (inp.prev_basis_bps
        + kappa_basis * (theta_basis_bps - inp.prev_basis_bps)
        + sigma_basis_bps * rng.next_normal())
    .clamp(-150.0, 150.0);
    let basis = next_basis_bps / 10_000.0;
    let mark_close = round4((close * (1.0 + basis)).max(0.05));
    let mark_high = round4(high.max(mark_close) * (1.0 + 0.0005));
    let mark_low = round4((low.min(mark_close) * (1.0 - 0.0005)).max(0.02));
    let volume = round4(inp.spec.base_volume * (0.7 + 0.6 * rng.next_f64()) * inp.reg_vol_mult);

    let bar = SyntheticBar {
        id: inp.bar_id,
        symbol: inp.spec.symbol.clone(),
        kind: SyntheticAssetKind::LinearPerp,
        regime: inp.regime,
        timestamp_us: inp.timestamp_us,
        available_at_us: inp.timestamp_us,
        open,
        high,
        low,
        close,
        adj_close: close,
        volume,
        mark_close,
        mark_high,
        mark_low,
        funding_rate,
        session_kind: None,
        split_factor: 1.0,
        cash_dividend: 0.0,
    };
    (bar, next_basis_bps)
}

fn next_regime(rng: &mut DeterministicRng, cur: MarketRegime) -> MarketRegime {
    let u = rng.next_f64();
    match cur {
        MarketRegime::Calm => {
            if u < 0.94 {
                MarketRegime::Calm
            } else if u < 0.985 {
                MarketRegime::CrowdedBull
            } else {
                MarketRegime::StressCrash
            }
        }
        MarketRegime::CrowdedBull => {
            if u < 0.92 {
                MarketRegime::CrowdedBull
            } else if u < 0.97 {
                MarketRegime::Calm
            } else {
                MarketRegime::StressCrash
            }
        }
        MarketRegime::StressCrash => {
            if u < 0.85 {
                MarketRegime::StressCrash
            } else if u < 0.96 {
                MarketRegime::Calm
            } else {
                MarketRegime::CrowdedBull
            }
        }
    }
}

/// Returns `(annual_drift, vol_mult, jump_lambda_per_year, jump_mu, jump_sigma, funding_theta_8h)`.
fn regime_params(regime: MarketRegime) -> (f64, f64, f64, f64, f64, f64) {
    match regime {
        MarketRegime::Calm => (0.08, 0.85, 2.0, 0.00, 0.020, 0.00010),
        MarketRegime::CrowdedBull => (0.32, 1.05, 4.0, 0.012, 0.025, 0.00055),
        MarketRegime::StressCrash => (-0.45, 1.75, 14.0, -0.032, 0.045, -0.00025),
    }
}

/// Strictly causal 1-bar-lagged carry/trend position in `{-1.0, -0.5, 0.0, 0.5, +1.0}`.
pub fn causal_carry_trend_position(lagged_trend: f64, prev_funding: f64) -> f64 {
    if lagged_trend == 0.0 {
        0.0
    } else if lagged_trend > 0.0 && prev_funding > -0.0001 {
        1.0
    } else if lagged_trend < 0.0 && prev_funding < 0.0002 {
        -1.0
    } else {
        0.5 * lagged_trend
    }
}

/// Modest causal drift planted into the synthetic market aligned with the 1-bar-lagged
/// carry/trend composite signal so `LORD++` / `DSR` reliably identifies the true signal
/// while rejecting 100 zero-mean random-walk decoys.
fn planted_causal_edge(lagged_trend: f64, prev_funding: f64) -> f64 {
    let pos = causal_carry_trend_position(lagged_trend, prev_funding);
    pos * 0.0102
}

fn round4(v: f64) -> f64 {
    (v * 10_000.0).round() / 10_000.0
}

fn round6(v: f64) -> f64 {
    (v * 1_000_000.0).round() / 1_000_000.0
}

fn encode_hex(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        out.push(HEX[(b >> 4) as usize] as char);
        out.push(HEX[(b & 0x0f) as usize] as char);
    }
    out
}
