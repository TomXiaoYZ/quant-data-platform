use thiserror::Error;

/// Strong-typed domain invariant violations at external construction/parsing boundaries.
#[derive(Debug, Clone, PartialEq, Error)]
pub enum CoreInvariantError {
    #[error("close_time ({close_time}) must be strictly greater than open_time ({open_time})")]
    InvalidBarWindow { open_time: i64, close_time: i64 },
    #[error("available_at ({available_at}) must be >= close_time ({close_time})")]
    AvailableBeforeClose { close_time: i64, available_at: i64 },
    #[error("field `{field}` must be finite")]
    NonFiniteValue { field: &'static str },
    #[error("price field `{field}` must be strictly positive, got {value}")]
    NonPositivePrice { field: &'static str, value: f64 },
    #[error("bar OHLC envelope violated: low={low}, open={open}, close={close}, high={high}")]
    InvalidOhlcEnvelope {
        open: f64,
        high: f64,
        low: f64,
        close: f64,
    },
    #[error("bar volume must be non-negative, got {volume}")]
    NegativeVolume { volume: f64 },
    #[error("bar turnover must be non-negative, got {turnover}")]
    NegativeTurnover { turnover: f64 },
    #[error("sealed bar `{field}` does not match the partial bar being sealed")]
    SealMismatch { field: &'static str },
    #[error("observed_at ({observed_at}) must be >= open_time ({open_time})")]
    ObservedBeforeOpen { open_time: i64, observed_at: i64 },
    #[error("unknown license class: `{0}`")]
    UnknownLicenseClass(String),
}
