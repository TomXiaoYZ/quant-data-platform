//! Single-fold incremental indicator kernel and state checkpoints.
//!
//! Every indicator implements [`Indicator::update`], the one execution path shared by historical
//! backfill ([`BackfillRunner`], Rayon-parallel across instruments), backtests, paper and live
//! runs. State checkpoints are self-describing bytes bound to the indicator's spec hash, and
//! [`assert_checkpoint_equivalence`] proves that resuming from them is byte-identical to an
//! uninterrupted run. The built-in library holds public textbook indicators only.

mod backfill;
mod classic;
mod cross;
mod ctx;
mod equivalence;
mod kernel;
mod value;
pub mod window;

pub use backfill::{BackfillOutput, BackfillRunner, FeatureRow};
pub use classic::{Atr, AtrState, DonchianChannel, DonchianState, Ema, Rma, Sma, WelfordStd};
pub use cross::{
    AnnualizedFundingRate, BasisBps, BetaCorrState, ChangeKind, RefPrice, RollingBetaCorr,
};
pub use ctx::{AsOfSeries, CtxProvider, NoAsOf};
pub use equivalence::{
    EquivalenceError, MIN_EQUIVALENCE_BARS, assert_checkpoint_equivalence,
    check_checkpoint_equivalence, random_split_pairs,
};
pub use kernel::{
    DynIndicator, DynState, Indicator, IndicatorError, IndicatorRegistry, checkpoint_spec_hash,
    decode_checkpoint, encode_checkpoint, erase,
};
pub use value::{FieldKind, FieldValue, IndicatorOutput, IndicatorSpecMeta};
