use std::ops::Deref;

use serde::{Deserialize, Serialize};

use crate::{CoreInvariantError, InstrumentId, TimestampUs};

/// Unvalidated payload for constructing a [`ClosedBar`].
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct ClosedBarInput {
    pub instrument_id: InstrumentId,
    pub open_time: TimestampUs,
    pub close_time: TimestampUs,
    pub available_at: TimestampUs,
    pub open: f64,
    pub high: f64,
    pub low: f64,
    pub close: f64,
    pub volume: f64,
    pub turnover: Option<f64>,
    pub mark_close: Option<f64>,
    pub funding_rate: Option<f64>,
}

/// Sign domain a price series lives in; every bar constructor must name one explicitly.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PriceDomain {
    /// Strictly positive prices (equities, crypto spot, FX rates).
    PositiveOnly,
    /// Zero and negative values allowed (yields, spreads, policy rates, energy futures).
    Signed,
}

/// Immutable validated sealed bar permitted in indicator folds and backtests.
/// The wire form names its [`PriceDomain`], so signed bars round-trip through the same validation.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
#[serde(try_from = "ClosedBarWire")]
pub struct ClosedBar {
    #[serde(flatten)]
    bar: ClosedBarInput,
    price_domain: PriceDomain,
}

#[derive(Deserialize)]
struct ClosedBarWire {
    #[serde(flatten)]
    bar: ClosedBarInput,
    price_domain: PriceDomain,
}

impl TryFrom<ClosedBarWire> for ClosedBar {
    type Error = CoreInvariantError;
    fn try_from(wire: ClosedBarWire) -> Result<Self, Self::Error> {
        Self::try_new_with_domain(wire.bar, wire.price_domain)
    }
}

impl ClosedBar {
    /// Positive-price entry point kept for existing callers; same as [`PriceDomain::PositiveOnly`].
    pub fn try_new(input: ClosedBarInput) -> Result<Self, CoreInvariantError> {
        Self::try_new_with_domain(input, PriceDomain::PositiveOnly)
    }

    /// Validates finiteness, the bitemporal window, the price sign domain and the OHLC envelope.
    pub fn try_new_with_domain(
        input: ClosedBarInput,
        domain: PriceDomain,
    ) -> Result<Self, CoreInvariantError> {
        let vals = [
            ("open", Some(input.open)),
            ("high", Some(input.high)),
            ("low", Some(input.low)),
            ("close", Some(input.close)),
            ("volume", Some(input.volume)),
            ("turnover", input.turnover),
            ("mark_close", input.mark_close),
            ("funding_rate", input.funding_rate),
        ];
        for (field, opt) in vals {
            if opt.is_some_and(|v| !v.is_finite()) {
                return Err(CoreInvariantError::NonFiniteValue { field });
            }
        }
        if input.close_time <= input.open_time {
            let (open_time, close_time) = (input.open_time.0, input.close_time.0);
            return Err(CoreInvariantError::InvalidBarWindow {
                open_time,
                close_time,
            });
        }
        if input.available_at < input.close_time {
            let (close_time, available_at) = (input.close_time.0, input.available_at.0);
            return Err(CoreInvariantError::AvailableBeforeClose {
                close_time,
                available_at,
            });
        }
        if domain == PriceDomain::PositiveOnly && input.low <= 0.0 {
            return Err(CoreInvariantError::NonPositivePrice { low: input.low });
        }
        if input.low > input.open.min(input.close) || input.high < input.open.max(input.close) {
            return Err(CoreInvariantError::InvalidOhlcEnvelope {
                open: input.open,
                high: input.high,
                low: input.low,
                close: input.close,
            });
        }
        if input.volume < 0.0 {
            return Err(CoreInvariantError::NegativeVolume {
                volume: input.volume,
            });
        }
        Ok(Self {
            bar: input,
            price_domain: domain,
        })
    }

    pub fn price_domain(&self) -> PriceDomain {
        self.price_domain
    }
}

impl Deref for ClosedBar {
    type Target = ClosedBarInput;
    fn deref(&self) -> &Self::Target {
        &self.bar
    }
}

impl TryFrom<ClosedBarInput> for ClosedBar {
    type Error = CoreInvariantError;
    fn try_from(input: ClosedBarInput) -> Result<Self, Self::Error> {
        Self::try_new(input)
    }
}

/// Intraday unsealed snapshot for live dashboards only; physically isolated from [`ClosedBar`].
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct PartialBar {
    pub instrument_id: InstrumentId,
    pub open_time: TimestampUs,
    pub observed_at: TimestampUs,
    pub last_price: f64,
    pub mark_price: Option<f64>,
    pub bid_price: Option<f64>,
    pub ask_price: Option<f64>,
}

impl PartialBar {
    /// Seals the window into a [`ClosedBar`]; the snapshot quotes must also fit `domain`.
    pub fn seal_with_domain(
        &self,
        input: ClosedBarInput,
        domain: PriceDomain,
    ) -> Result<ClosedBar, CoreInvariantError> {
        let quotes = [
            ("last_price", Some(self.last_price)),
            ("mark_price", self.mark_price),
            ("bid_price", self.bid_price),
            ("ask_price", self.ask_price),
        ];
        for (field, price) in quotes.into_iter().filter_map(|(f, p)| Some((f, p?))) {
            if !price.is_finite() {
                return Err(CoreInvariantError::NonFiniteValue { field });
            }
            if domain == PriceDomain::PositiveOnly && price <= 0.0 {
                return Err(CoreInvariantError::NonPositivePrice { low: price });
            }
        }
        ClosedBar::try_new_with_domain(input, domain)
    }
}
