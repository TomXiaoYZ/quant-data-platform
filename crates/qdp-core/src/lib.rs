//! Core domain primitives, bitemporal bar invariants, and trading calendars.

pub mod asof;
pub mod bar;
pub mod calendar;
pub mod error;
pub mod telemetry;
pub mod types;

pub use asof::{AsOfCtx, InMemoryAsOfCtx};
pub use bar::{ClosedBar, ClosedBarInput, PartialBar, PriceDomain};
pub use calendar::{
    Crypto24x7Calendar, SessionKind, TradingCalendar, UsFedFilingCalendar, XnysCalendar,
};
pub use error::CoreInvariantError;
pub use types::{InstrumentId, LicenseClass, TimestampUs};
