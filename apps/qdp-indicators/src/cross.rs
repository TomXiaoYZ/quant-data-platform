//! Cross-asset and derivatives indicators: rolling beta/correlation against a point-in-time
//! benchmark, annualized perpetual funding and basis in basis points.

use qdp_core::{AsOfCtx, ClosedBar};
use serde::{Deserialize, Serialize};

use crate::kernel::{Indicator, IndicatorError};
use crate::value::{FieldKind, IndicatorOutput, IndicatorSpecMeta};
use crate::window::{Ring, check_period, co_moments, full_mean, outputs, params};

fn finite(v: Option<f64>) -> Option<f64> {
    v.filter(|v| v.is_finite())
}

/// How consecutive levels turn into the per-bar changes the regression runs on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ChangeKind {
    /// `x_t / x_{t-1} - 1`; undefined (skipped) when the previous level is not positive.
    SimpleReturn,
    /// `x_t - x_{t-1}`; suits [`qdp_core::PriceDomain::Signed`] series such as rates and spreads.
    Difference,
}

impl ChangeKind {
    fn change(self, prev: f64, cur: f64) -> Option<f64> {
        match self {
            Self::SimpleReturn => (prev > 0.0).then(|| cur / prev - 1.0),
            Self::Difference => Some(cur - prev),
        }
    }
}

/// Rolling Pearson correlation and beta (`cov(x, b) / var(b)`) of the instrument's close changes
/// against a benchmark read through [`AsOfCtx::get_asof_f64`]. A bar whose own or previous
/// benchmark point is missing or non-finite contributes no pair and emits `Null`.
#[derive(Debug, Clone)]
pub struct RollingBetaCorr {
    period: usize,
    kind: ChangeKind,
    source: String,
    field: String,
    spec: IndicatorSpecMeta,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct BetaCorrState {
    prev: Option<(f64, f64)>,
    pairs: Ring<(f64, f64)>,
}

impl RollingBetaCorr {
    pub fn new(
        period: usize,
        kind: ChangeKind,
        source: &str,
        field: &str,
    ) -> Result<Self, IndicatorError> {
        let period = check_period("rolling_beta_corr", period, 2)?;
        let kind_name = match kind {
            ChangeKind::SimpleReturn => "simple_return",
            ChangeKind::Difference => "difference",
        };
        let p = params([
            ("period", period.to_string()),
            ("change", kind_name.to_owned()),
            ("benchmark_source", source.to_owned()),
            ("benchmark_field", field.to_owned()),
        ]);
        let outs = outputs([("beta", FieldKind::F64), ("corr", FieldKind::F64)]);
        let spec = IndicatorSpecMeta::new("rolling_beta_corr", 1, period + 1, p, outs);
        Ok(Self {
            period,
            kind,
            source: source.to_owned(),
            field: field.to_owned(),
            spec,
        })
    }
}

impl Indicator for RollingBetaCorr {
    type State = BetaCorrState;

    fn spec(&self) -> &IndicatorSpecMeta {
        &self.spec
    }

    fn init_state(&self) -> BetaCorrState {
        BetaCorrState::default()
    }

    fn update(&self, s: &mut BetaCorrState, bar: &ClosedBar, ctx: &dyn AsOfCtx) -> IndicatorOutput {
        let bench = finite(ctx.get_asof_f64(&self.source, &self.field));
        let cur = bench.map(|b| (bar.close, b));
        let pair = s.prev.zip(cur).and_then(|((px, pb), (cx, cb))| {
            Some((self.kind.change(px, cx)?, self.kind.change(pb, cb)?))
        });
        s.prev = cur;
        let stats = pair.and_then(|p| {
            s.pairs.push(p, self.period);
            s.pairs
                .is_full(self.period)
                .then(|| co_moments(s.pairs.iter()))?
        });
        let beta = stats.and_then(|(_, _, m2b, cxb)| (m2b > 0.0).then(|| cxb / m2b));
        let corr = stats.and_then(|(_, m2x, m2b, cxb)| {
            (m2x > 0.0 && m2b > 0.0).then(|| (cxb / (m2x * m2b).sqrt()).clamp(-1.0, 1.0))
        });
        IndicatorOutput::new()
            .with_f64("beta", beta)
            .with_f64("corr", corr)
    }
}

/// Perpetual funding: rolling mean of the last `period` funding prints (`bar.funding_rate`, bars
/// without a print add nothing) and its annualization `mean * 8760 / settlement_hours`.
#[derive(Debug, Clone)]
pub struct AnnualizedFundingRate {
    period: usize,
    per_year: f64,
    spec: IndicatorSpecMeta,
}

impl AnnualizedFundingRate {
    /// `settlement_hours` must be one of 1, 2, 4 or 8.
    pub fn new(period: usize, settlement_hours: u32) -> Result<Self, IndicatorError> {
        let period = check_period("annualized_funding_rate", period, 1)?;
        if ![1, 2, 4, 8].contains(&settlement_hours) {
            return Err(IndicatorError::InvalidParam {
                indicator: "annualized_funding_rate",
                reason: format!("settlement_hours must be 1, 2, 4 or 8, got {settlement_hours}"),
            });
        }
        let p = params([
            ("period", period.to_string()),
            ("settlement_hours", settlement_hours.to_string()),
        ]);
        let outs = outputs([
            ("annualized", FieldKind::F64),
            ("funding_mean", FieldKind::F64),
        ]);
        let spec = IndicatorSpecMeta::new("annualized_funding_rate", 1, period, p, outs);
        let per_year = 8760.0 / f64::from(settlement_hours);
        Ok(Self {
            period,
            per_year,
            spec,
        })
    }
}

impl Indicator for AnnualizedFundingRate {
    type State = Ring<f64>;

    fn spec(&self) -> &IndicatorSpecMeta {
        &self.spec
    }

    fn init_state(&self) -> Ring<f64> {
        Ring::default()
    }

    fn update(&self, ring: &mut Ring<f64>, bar: &ClosedBar, _: &dyn AsOfCtx) -> IndicatorOutput {
        if let Some(rate) = finite(bar.funding_rate) {
            ring.push(rate, self.period);
        }
        let mean = full_mean(ring, self.period);
        IndicatorOutput::new()
            .with_f64("annualized", mean.map(|m| m * self.per_year))
            .with_f64("funding_mean", mean)
    }
}

/// Reference price the basis is measured against.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RefPrice {
    /// The bar's own `mark_close`.
    MarkClose,
    /// A point-in-time value read through [`AsOfCtx::get_asof_f64`].
    AsOf { source: String, field: String },
}

/// Basis `(close - ref) / |ref| * 10_000` in bps plus the rolling mean of the last `period` defined
/// observations. A missing, non-finite or zero reference makes `basis_bps` null and adds nothing.
#[derive(Debug, Clone)]
pub struct BasisBps {
    period: usize,
    reference: RefPrice,
    spec: IndicatorSpecMeta,
}

impl BasisBps {
    pub fn new(period: usize, reference: RefPrice) -> Result<Self, IndicatorError> {
        let period = check_period("basis_bps", period, 1)?;
        // Source and field are separate length-prefixed params, so dotted names cannot collide.
        let p = match &reference {
            RefPrice::MarkClose => params([
                ("period", period.to_string()),
                ("reference", "mark_close".to_owned()),
            ]),
            RefPrice::AsOf { source, field } => params([
                ("period", period.to_string()),
                ("reference", "asof".to_owned()),
                ("reference_source", source.clone()),
                ("reference_field", field.clone()),
            ]),
        };
        let outs = outputs([
            ("basis_bps", FieldKind::F64),
            ("basis_mean_bps", FieldKind::F64),
        ]);
        let spec = IndicatorSpecMeta::new("basis_bps", 1, period, p, outs);
        Ok(Self {
            period,
            reference,
            spec,
        })
    }
}

impl Indicator for BasisBps {
    type State = Ring<f64>;

    fn spec(&self) -> &IndicatorSpecMeta {
        &self.spec
    }

    fn init_state(&self) -> Ring<f64> {
        Ring::default()
    }

    fn update(&self, ring: &mut Ring<f64>, bar: &ClosedBar, ctx: &dyn AsOfCtx) -> IndicatorOutput {
        let reference = match &self.reference {
            RefPrice::MarkClose => bar.mark_close,
            RefPrice::AsOf { source, field } => ctx.get_asof_f64(source, field),
        };
        let basis = finite(reference)
            .filter(|r| *r != 0.0)
            .map(|r| (bar.close - r) / r.abs() * 10_000.0)
            .filter(|b| b.is_finite());
        if let Some(b) = basis {
            ring.push(b, self.period);
        }
        IndicatorOutput::new()
            .with_f64("basis_bps", basis)
            .with_f64("basis_mean_bps", full_mean(ring, self.period))
    }
}
