//! Output values, field schemas and spec metadata shared by every indicator.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

/// One output field value. `F64` must be finite and never `-0.0`: use [`FieldValue::f64_or_null`]
/// (deserialization, equality and canonical bytes normalize the same way, so `NaN`/`Inf` read
/// as `Null` and `-0.0` as `0.0` even when a caller builds the variant directly).
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(from = "FieldValueWire")]
pub enum FieldValue {
    F64(f64),
    I64(i64),
    Bool(bool),
    /// Discrete state band label (trend phase, volatility regime, channel position).
    Tag(String),
    Null,
}

#[derive(Deserialize)]
enum FieldValueWire {
    F64(f64),
    I64(i64),
    Bool(bool),
    Tag(String),
    Null,
}

impl From<FieldValueWire> for FieldValue {
    fn from(w: FieldValueWire) -> Self {
        match w {
            FieldValueWire::F64(v) => Self::f64_or_null(v),
            FieldValueWire::I64(v) => Self::I64(v),
            FieldValueWire::Bool(v) => Self::Bool(v),
            FieldValueWire::Tag(v) => Self::Tag(v),
            FieldValueWire::Null => Self::Null,
        }
    }
}

/// Normalized comparison key: non-finite floats fold into `Null`, `-0.0` into `0.0`.
#[derive(PartialEq, Eq)]
enum Canon<'a> {
    Null,
    F64(u64),
    I64(i64),
    Bool(bool),
    Tag(&'a str),
}

impl FieldValue {
    /// The only sanctioned float constructor: `NaN`/`±Inf` become `Null`, `-0.0` becomes `0.0`.
    pub fn f64_or_null(v: f64) -> Self {
        match canonical_f64(v) {
            Some(v) => Self::F64(v),
            None => Self::Null,
        }
    }

    /// `None` (undefined math, window not full) maps to `Null`, values go through [`Self::f64_or_null`].
    pub fn from_opt_f64(v: Option<f64>) -> Self {
        v.map_or(Self::Null, Self::f64_or_null)
    }

    pub fn tag(label: &str) -> Self {
        Self::Tag(label.to_owned())
    }

    pub fn is_null(&self) -> bool {
        matches!(self.canon(), Canon::Null)
    }

    /// The finite float payload, if this is a (normalized) `F64`.
    pub fn as_f64(&self) -> Option<f64> {
        match self.canon() {
            Canon::F64(bits) => Some(f64::from_bits(bits)),
            _ => None,
        }
    }

    fn canon(&self) -> Canon<'_> {
        match self {
            Self::F64(v) => canonical_f64(*v).map_or(Canon::Null, |v| Canon::F64(v.to_bits())),
            Self::I64(v) => Canon::I64(*v),
            Self::Bool(v) => Canon::Bool(*v),
            Self::Tag(v) => Canon::Tag(v),
            Self::Null => Canon::Null,
        }
    }

    fn write_canonical(&self, out: &mut Vec<u8>) {
        match self.canon() {
            Canon::Null => out.push(0),
            Canon::F64(bits) => {
                out.push(1);
                out.extend_from_slice(&bits.to_be_bytes());
            }
            Canon::I64(v) => {
                out.push(2);
                out.extend_from_slice(&v.to_be_bytes());
            }
            Canon::Bool(v) => out.extend_from_slice(&[3, u8::from(v)]),
            Canon::Tag(s) => {
                out.push(4);
                write_str(out, s);
            }
        }
    }
}

impl PartialEq for FieldValue {
    fn eq(&self, other: &Self) -> bool {
        self.canon() == other.canon()
    }
}

impl Eq for FieldValue {}

fn canonical_f64(v: f64) -> Option<f64> {
    // `v + 0.0` turns `-0.0` into `+0.0` and leaves every other finite value untouched.
    v.is_finite().then_some(v + 0.0)
}

fn write_str(out: &mut Vec<u8>, s: &str) {
    out.extend_from_slice(&(s.len() as u64).to_be_bytes());
    out.extend_from_slice(s.as_bytes());
}

pub(crate) fn hex(bytes: &[u8]) -> String {
    const DIGITS: &[u8; 16] = b"0123456789abcdef";
    let mut s = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        s.push(char::from(DIGITS[usize::from(b >> 4)]));
        s.push(char::from(DIGITS[usize::from(b & 0x0f)]));
    }
    s
}

/// One bar's output: field names in fixed lexicographic order, so hashes are deterministic.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct IndicatorOutput {
    pub fields: BTreeMap<String, FieldValue>,
}

impl IndicatorOutput {
    pub fn new() -> Self {
        Self::default()
    }

    /// Builder-style insert; replaces an existing field of the same name.
    pub fn with(mut self, name: &str, value: FieldValue) -> Self {
        self.fields.insert(name.to_owned(), value);
        self
    }

    /// Builder-style float insert through [`FieldValue::from_opt_f64`].
    pub fn with_f64(self, name: &str, value: Option<f64>) -> Self {
        self.with(name, FieldValue::from_opt_f64(value))
    }

    pub fn get(&self, name: &str) -> Option<&FieldValue> {
        self.fields.get(name)
    }

    /// Canonical byte form: `u64` field count, then per field a length-prefixed name, a one-byte
    /// type code and a big-endian payload. Normalized, so equal outputs give equal bytes.
    pub fn canonical_bytes(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(16 + self.fields.len() * 24);
        out.extend_from_slice(&(self.fields.len() as u64).to_be_bytes());
        for (name, value) in &self.fields {
            write_str(&mut out, name);
            value.write_canonical(&mut out);
        }
        out
    }

    /// Lower-case hex SHA-256 of [`Self::canonical_bytes`].
    pub fn digest_hex(&self) -> String {
        hex(&Sha256::digest(self.canonical_bytes()))
    }
}

/// Declared type of an output field; `Null` is allowed in every kind.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FieldKind {
    F64,
    I64,
    Bool,
    Tag,
}

impl FieldKind {
    fn code(self) -> u8 {
        match self {
            Self::F64 => 1,
            Self::I64 => 2,
            Self::Bool => 3,
            Self::Tag => 4,
        }
    }

    /// Whether `value` fits this declared kind (`Null` always does).
    pub fn admits(self, value: &FieldValue) -> bool {
        matches!(
            (self, value.canon()),
            (_, Canon::Null)
                | (Self::F64, Canon::F64(_))
                | (Self::I64, Canon::I64(_))
                | (Self::Bool, Canon::Bool(_))
                | (Self::Tag, Canon::Tag(_))
        )
    }
}

/// Immutable identity of a configured indicator; [`Self::spec_hash`] covers every field, so two
/// instances share a hash exactly when they compute the same thing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IndicatorSpecMeta {
    name: String,
    version: u32,
    warmup_bars: usize,
    params: BTreeMap<String, String>,
    outputs: BTreeMap<String, FieldKind>,
    hash: [u8; 32],
}

impl IndicatorSpecMeta {
    /// `warmup_bars` is how many bars must be consumed before every output field can be non-null.
    pub fn new(
        name: &str,
        version: u32,
        warmup_bars: usize,
        params: BTreeMap<String, String>,
        outputs: BTreeMap<String, FieldKind>,
    ) -> Self {
        let mut buf = Vec::new();
        write_str(&mut buf, "qdp-indicator-spec/v1");
        write_str(&mut buf, name);
        buf.extend_from_slice(&version.to_be_bytes());
        buf.extend_from_slice(&(warmup_bars as u64).to_be_bytes());
        buf.extend_from_slice(&(params.len() as u64).to_be_bytes());
        for (k, v) in &params {
            write_str(&mut buf, k);
            write_str(&mut buf, v);
        }
        buf.extend_from_slice(&(outputs.len() as u64).to_be_bytes());
        for (k, kind) in &outputs {
            write_str(&mut buf, k);
            buf.push(kind.code());
        }
        Self {
            name: name.to_owned(),
            version,
            warmup_bars,
            params,
            outputs,
            hash: Sha256::digest(&buf).into(),
        }
    }

    pub fn name(&self) -> &str {
        &self.name
    }
    pub fn version(&self) -> u32 {
        self.version
    }
    pub fn warmup_bars(&self) -> usize {
        self.warmup_bars
    }
    pub fn params(&self) -> &BTreeMap<String, String> {
        &self.params
    }
    pub fn outputs(&self) -> &BTreeMap<String, FieldKind> {
        &self.outputs
    }
    pub fn spec_hash_bytes(&self) -> &[u8; 32] {
        &self.hash
    }
    /// Lower-case hex SHA-256 over name, version, warmup, params and output schema.
    pub fn spec_hash(&self) -> String {
        hex(&self.hash)
    }
}
