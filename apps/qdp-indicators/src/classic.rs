//! Textbook single-series indicators on `close` (and the OHLC envelope for ATR and Donchian).

use qdp_core::{AsOfCtx, ClosedBar};
use serde::{Deserialize, Serialize};

use crate::kernel::{Indicator, IndicatorError};
use crate::value::{FieldKind, FieldValue, IndicatorOutput, IndicatorSpecMeta};
use crate::window::{Ring, Smoother, check_period, full_mean, moments, outputs, params};

fn period_spec(name: &str, period: usize, warmup: usize, fields: &[&str]) -> IndicatorSpecMeta {
    let outs = fields.iter().map(|f| (f.to_string(), FieldKind::F64));
    IndicatorSpecMeta::new(
        name,
        1,
        warmup,
        params([("period", period.to_string())]),
        outs.collect(),
    )
}

/// Simple moving average of the last `period` closes.
#[derive(Debug, Clone)]
pub struct Sma {
    period: usize,
    spec: IndicatorSpecMeta,
}

impl Sma {
    pub fn new(period: usize) -> Result<Self, IndicatorError> {
        let period = check_period("sma", period, 1)?;
        let spec = period_spec("sma", period, period, &["sma"]);
        Ok(Self { period, spec })
    }
}

impl Indicator for Sma {
    type State = Ring<f64>;

    fn spec(&self) -> &IndicatorSpecMeta {
        &self.spec
    }

    fn init_state(&self) -> Self::State {
        Ring::default()
    }

    fn update(&self, ring: &mut Ring<f64>, bar: &ClosedBar, _: &dyn AsOfCtx) -> IndicatorOutput {
        ring.push(bar.close, self.period);
        IndicatorOutput::new().with_f64("sma", full_mean(ring, self.period))
    }
}

/// SMA-seeded exponential average shared by [`Ema`] and [`Rma`].
#[derive(Debug, Clone)]
struct Smoothed {
    field: &'static str,
    period: usize,
    alpha: f64,
    spec: IndicatorSpecMeta,
}

impl Smoothed {
    fn new(field: &'static str, period: usize, alpha_num: f64, alpha_den_add: usize) -> Self {
        let alpha = alpha_num / (period + alpha_den_add) as f64;
        let spec = period_spec(field, period, period, &[field]);
        Self {
            field,
            period,
            alpha,
            spec,
        }
    }

    fn update(&self, s: &mut Smoother, bar: &ClosedBar) -> IndicatorOutput {
        let v = s.step(bar.close, self.period, self.alpha);
        IndicatorOutput::new().with_f64(self.field, v)
    }
}

/// Exponential moving average: SMA seed over the first `period` closes, then
/// `alpha = 2 / (period + 1)`.
#[derive(Debug, Clone)]
pub struct Ema(Smoothed);

impl Ema {
    pub fn new(period: usize) -> Result<Self, IndicatorError> {
        let period = check_period("ema", period, 1)?;
        Ok(Self(Smoothed::new("ema", period, 2.0, 1)))
    }
}

/// Wilder's running moving average: SMA seed, then `alpha = 1 / period`.
#[derive(Debug, Clone)]
pub struct Rma(Smoothed);

impl Rma {
    pub fn new(period: usize) -> Result<Self, IndicatorError> {
        let period = check_period("rma", period, 1)?;
        Ok(Self(Smoothed::new("rma", period, 1.0, 0)))
    }
}

macro_rules! smoothed_indicator {
    ($t:ty) => {
        impl Indicator for $t {
            type State = Smoother;

            fn spec(&self) -> &IndicatorSpecMeta {
                &self.0.spec
            }

            fn init_state(&self) -> Smoother {
                Smoother::default()
            }

            fn update(
                &self,
                s: &mut Smoother,
                bar: &ClosedBar,
                _: &dyn AsOfCtx,
            ) -> IndicatorOutput {
                self.0.update(s, bar)
            }
        }
    };
}

smoothed_indicator!(Ema);
smoothed_indicator!(Rma);

/// Rolling mean, sample standard deviation (`n - 1`) and z-score of the latest close over the last
/// `period` closes, via a shifted Welford pass. Zero variance leaves `zscore` null.
#[derive(Debug, Clone)]
pub struct WelfordStd {
    period: usize,
    spec: IndicatorSpecMeta,
}

impl WelfordStd {
    pub fn new(period: usize) -> Result<Self, IndicatorError> {
        let period = check_period("welford_std", period, 2)?;
        let spec = period_spec("welford_std", period, period, &["mean", "std", "zscore"]);
        Ok(Self { period, spec })
    }
}

impl Indicator for WelfordStd {
    type State = Ring<f64>;

    fn spec(&self) -> &IndicatorSpecMeta {
        &self.spec
    }

    fn init_state(&self) -> Self::State {
        Ring::default()
    }

    fn update(&self, ring: &mut Ring<f64>, bar: &ClosedBar, _: &dyn AsOfCtx) -> IndicatorOutput {
        ring.push(bar.close, self.period);
        let m = moments(ring.iter()).filter(|_| ring.is_full(self.period));
        let std = m.map(|m| (m.m2.max(0.0) / (m.n - 1) as f64).sqrt());
        let z = m
            .zip(std)
            .filter(|(m, _)| m.m2 > 0.0)
            .map(|(m, s)| (bar.close - m.mean) / s);
        IndicatorOutput::new()
            .with_f64("mean", m.map(|m| m.mean))
            .with_f64("std", std)
            .with_f64("zscore", z)
    }
}

/// Wilder average true range: the first true range is `high - low`, the ATR is the SMA of the first
/// `period` true ranges and then a Wilder (`1 / period`) recursion.
#[derive(Debug, Clone)]
pub struct Atr {
    period: usize,
    spec: IndicatorSpecMeta,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct AtrState {
    prev_close: Option<f64>,
    smooth: Smoother,
}

impl Atr {
    pub fn new(period: usize) -> Result<Self, IndicatorError> {
        let period = check_period("atr", period, 1)?;
        let spec = period_spec("atr", period, period, &["atr", "tr"]);
        Ok(Self { period, spec })
    }
}

impl Indicator for Atr {
    type State = AtrState;

    fn spec(&self) -> &IndicatorSpecMeta {
        &self.spec
    }

    fn init_state(&self) -> AtrState {
        AtrState::default()
    }

    fn update(&self, s: &mut AtrState, bar: &ClosedBar, _: &dyn AsOfCtx) -> IndicatorOutput {
        let range = bar.high - bar.low;
        let tr = match s.prev_close {
            Some(pc) => range.max((bar.high - pc).abs()).max((bar.low - pc).abs()),
            None => range,
        };
        s.prev_close = Some(bar.close);
        let atr = s.smooth.step(tr, self.period, 1.0 / self.period as f64);
        IndicatorOutput::new()
            .with_f64("atr", atr)
            .with_f64("tr", Some(tr))
    }
}

/// Donchian channel over the last `period` highs/lows plus a discrete `band_state` tag comparing
/// the close with the channel as of the previous bar: `upper_break`, `lower_break` or `inside`.
#[derive(Debug, Clone)]
pub struct DonchianChannel {
    period: usize,
    spec: IndicatorSpecMeta,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct DonchianState {
    ring: Ring<(f64, f64)>,
    prev_band: Option<(f64, f64)>,
}

impl DonchianChannel {
    pub fn new(period: usize) -> Result<Self, IndicatorError> {
        let period = check_period("donchian", period, 1)?;
        let mut outs = outputs([
            ("upper", FieldKind::F64),
            ("lower", FieldKind::F64),
            ("mid", FieldKind::F64),
        ]);
        outs.insert("band_state".into(), FieldKind::Tag);
        let p = params([("period", period.to_string())]);
        let spec = IndicatorSpecMeta::new("donchian", 1, period + 1, p, outs);
        Ok(Self { period, spec })
    }
}

impl Indicator for DonchianChannel {
    type State = DonchianState;

    fn spec(&self) -> &IndicatorSpecMeta {
        &self.spec
    }

    fn init_state(&self) -> DonchianState {
        DonchianState::default()
    }

    fn update(&self, s: &mut DonchianState, bar: &ClosedBar, _: &dyn AsOfCtx) -> IndicatorOutput {
        let band_state = match s.prev_band {
            Some((upper, _)) if bar.close > upper => FieldValue::tag("upper_break"),
            Some((_, lower)) if bar.close < lower => FieldValue::tag("lower_break"),
            Some(_) => FieldValue::tag("inside"),
            None => FieldValue::Null,
        };
        s.ring.push((bar.high, bar.low), self.period);
        s.prev_band = s.ring.is_full(self.period).then(|| {
            let upper = s.ring.iter().map(|(h, _)| h).fold(f64::MIN, f64::max);
            let lower = s.ring.iter().map(|(_, l)| l).fold(f64::MAX, f64::min);
            (upper, lower)
        });
        let band = s.prev_band;
        IndicatorOutput::new()
            .with_f64("upper", band.map(|b| b.0))
            .with_f64("lower", band.map(|b| b.1))
            .with_f64("mid", band.map(|(u, l)| (u + l) / 2.0))
            .with("band_state", band_state)
    }
}
