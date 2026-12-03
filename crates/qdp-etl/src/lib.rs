//! Streaming batch ETL kernels: SCD2 instrument master, 18-type corporate-action
//! adjustment with Trino-equivalent `HALF_UP` decimal casts, bounded-memory XBRL
//! fundamentals, and dual-order lossless SEC RLE with backfill materialization.

pub mod actions;
pub mod decimal;
pub mod gold;
pub mod rle;
pub mod scd2;
pub mod xbrl;

use chrono::{Datelike, NaiveDate};
use serde::Serialize;
use serde_json::ser::Formatter;
use sha2::{Digest, Sha256};

pub use actions::{
    ActionClass, ActionType, CorporateAction, NormalizedActions, RawAction, normalize_actions,
};
pub use decimal::{format_decimal, trino_double_to_decimal};
pub use gold::{
    DailyBar, GoldRow, adjustment_factor, build_equity_daily_adj, gold_rows_to_record_batch,
};
pub use rle::{
    RleOutcome, SecRow, SecVersionTable, invariant_hashes, rle_compress, utc_key, verify_invariants,
};
pub use scd2::{
    AssetSnapshot, InstrumentKind, InstrumentVersion, Scd2Builder, SymbolContinuity,
    resolve_action_instruments, synthetic_instrument_id,
};
pub use xbrl::{AcceptedIndex, XbrlStats, XbrlStreamConfig, stream_companyfacts_partition};

#[derive(Debug, thiserror::Error)]
pub enum EtlError {
    #[error("不支持的公司行动类型: `{0}`")]
    UnknownActionType(String),
    #[error("invalid strict YYYY-MM-DD date `{0}`")]
    InvalidDate(String),
    #[error("reorganization `{action_id}` ratio {ratio} has no matching same-day split")]
    ReorgRatioMismatch { action_id: String, ratio: f64 },
    #[error("reorganization `{0}` must have ratio == 1 and cash == 0")]
    InvalidReorganization(String),
    #[error("trading calendar has no session for {0}")]
    MissingSession(NaiveDate),
    #[error("value {value} is not representable as Decimal128({precision},{scale})")]
    DecimalOverflow {
        value: f64,
        precision: u8,
        scale: i8,
    },
    #[error("SEC CIK `{0}` must be ASCII digits within (0, 9999999999]")]
    InvalidCik(String),
    #[error("同日 SEC 端点内容冲突: `{0}` on {1}")]
    SameDayConflict(String, NaiveDate),
    #[error("RLE invariant hash mismatch for group `{0}`")]
    RleInvariantMismatch(String),
    #[error("xbrl stream: {0}")]
    Xbrl(String),
    #[error(transparent)]
    Arrow(#[from] arrow::error::ArrowError),
    #[error(transparent)]
    Json(#[from] serde_json::Error),
}

/// Strict `YYYY-MM-DD` parse: the formatted round trip must equal the input and the year
/// must lie within 1900..=2100 (`chrono` alone accepts `2026-3-1`).
pub fn parse_strict_date(s: &str) -> Result<NaiveDate, EtlError> {
    NaiveDate::parse_from_str(s, "%Y-%m-%d")
        .ok()
        .filter(|d| d.format("%Y-%m-%d").to_string() == s && (1900..=2100).contains(&d.year()))
        .ok_or_else(|| EtlError::InvalidDate(s.to_owned()))
}

/// SEC CIK guard: ASCII digits in `(0, 9_999_999_999]`, left zero-padded to 10 digits.
pub fn normalize_cik(raw: &str) -> Result<String, EtlError> {
    let bad = || EtlError::InvalidCik(raw.to_owned());
    if raw.is_empty() || !raw.bytes().all(|b| b.is_ascii_digit()) {
        return Err(bad());
    }
    match raw.parse::<u64>() {
        Ok(n) if (1..=9_999_999_999).contains(&n) => Ok(format!("{n:010}")),
        _ => Err(bad()),
    }
}

pub fn sha256_hex(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

/// Python `json.dumps` default array formatting: `", "` separators and `ensure_ascii`.
struct PyFormatter;

impl Formatter for PyFormatter {
    fn begin_array_value<W: ?Sized + std::io::Write>(
        &mut self,
        w: &mut W,
        first: bool,
    ) -> std::io::Result<()> {
        if first { Ok(()) } else { w.write_all(b", ") }
    }
    fn write_string_fragment<W: ?Sized + std::io::Write>(
        &mut self,
        w: &mut W,
        fragment: &str,
    ) -> std::io::Result<()> {
        for ch in fragment.chars() {
            if ch.is_ascii() {
                w.write_all(&[ch as u8])?;
            } else {
                for unit in ch.encode_utf16(&mut [0u16; 2]) {
                    write!(w, "\\u{unit:04x}")?;
                }
            }
        }
        Ok(())
    }
}

/// Byte-exact equivalent of Python `json.dumps(value)` for invariant and cache-key hashing.
pub fn py_json_dumps<T: Serialize + ?Sized>(value: &T) -> Result<String, EtlError> {
    let mut out = Vec::new();
    value.serialize(&mut serde_json::Serializer::with_formatter(
        &mut out,
        PyFormatter,
    ))?;
    String::from_utf8(out).map_err(|e| EtlError::Xbrl(e.to_string()))
}
