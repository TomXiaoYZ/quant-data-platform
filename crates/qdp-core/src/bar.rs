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

/// Immutable validated sealed bar permitted in indicator folds and backtests.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
#[serde(try_from = "ClosedBarInput")]
pub struct ClosedBar(ClosedBarInput);

impl ClosedBar {
    pub fn try_new(input: ClosedBarInput) -> Result<Self, CoreInvariantError> {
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
        if input.low <= 0.0 {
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
        Ok(Self(input))
    }
}

impl Deref for ClosedBar {
    type Target = ClosedBarInput;
    fn deref(&self) -> &Self::Target {
        &self.0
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
