use std::fmt;
use std::str::FromStr;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::CoreInvariantError;

/// UTC timestamp in integer microseconds since the Unix epoch.
#[derive(
    Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
)]
pub struct TimestampUs(pub i64);

impl TimestampUs {
    pub const fn from_micros(us: i64) -> Self {
        Self(us)
    }
    pub const fn as_micros(self) -> i64 {
        self.0
    }
    pub fn from_datetime_utc(dt: DateTime<Utc>) -> Self {
        Self(dt.timestamp_micros())
    }
    pub fn to_datetime_utc(self) -> Option<DateTime<Utc>> {
        DateTime::from_timestamp_micros(self.0)
    }
    pub fn checked_add_secs(self, secs: i64) -> Option<Self> {
        secs.checked_mul(1_000_000)
            .and_then(|d| self.0.checked_add(d))
            .map(Self)
    }
}

impl From<DateTime<Utc>> for TimestampUs {
    fn from(dt: DateTime<Utc>) -> Self {
        Self::from_datetime_utc(dt)
    }
}

/// Deterministic 63-bit non-negative instrument ID: big-endian SHA-256[0..8] & i64::MAX.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct InstrumentId(pub i64);

impl InstrumentId {
    pub fn from_canonical_key(key: &str) -> Self {
        let d = Sha256::digest(key.as_bytes());
        let raw = u64::from_be_bytes([d[0], d[1], d[2], d[3], d[4], d[5], d[6], d[7]]);
        Self((raw & (i64::MAX as u64)) as i64)
    }
    pub const fn as_i64(self) -> i64 {
        self.0
    }
}

/// Data redistribution license classification enforced at export gates.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LicenseClass {
    SyntheticPublic,
    PublicRedistributable,
    InternalResearchOnly,
    PersonalNonRedistributable,
    Unknown,
}

impl LicenseClass {
    pub const fn export_allowed(&self) -> bool {
        matches!(self, Self::SyntheticPublic | Self::PublicRedistributable)
    }
    pub const fn as_str(&self) -> &'static str {
        match self {
            Self::SyntheticPublic => "synthetic_public",
            Self::PublicRedistributable => "public_redistributable",
            Self::InternalResearchOnly => "internal_research_only",
            Self::PersonalNonRedistributable => "personal_non_redistributable",
            Self::Unknown => "unknown",
        }
    }
}

impl fmt::Display for LicenseClass {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for LicenseClass {
    type Err = CoreInvariantError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "synthetic_public" | "SyntheticPublic" => Ok(Self::SyntheticPublic),
            "public_redistributable" | "PublicRedistributable" => Ok(Self::PublicRedistributable),
            "internal_research_only" | "InternalResearchOnly" => Ok(Self::InternalResearchOnly),
            "personal_non_redistributable" | "PersonalNonRedistributable" => {
                Ok(Self::PersonalNonRedistributable)
            }
            "unknown" | "Unknown" => Ok(Self::Unknown),
            other => Err(CoreInvariantError::UnknownLicenseClass(other.to_owned())),
        }
    }
}
