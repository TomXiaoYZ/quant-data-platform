//! Core streaming ingestion domain types, boundary validators, clocks, and sink contracts.

use std::sync::atomic::{AtomicI64, Ordering};
use std::time::Duration;

use arrow::record_batch::RecordBatch;
use async_trait::async_trait;
use chrono::Utc;
use qdp_core::{
    ClosedBar, ClosedBarInput, CoreInvariantError, InstrumentId, PriceDomain, TimestampUs,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

const MIN_US: i64 = -62_167_219_200_000_000;
const MAX_US: i64 = 253_402_300_799_999_999;

fn bad(field: &'static str, detail: &str) -> IngestError {
    IngestError::InvalidPayload {
        field,
        detail: detail.into(),
    }
}

#[derive(Debug, thiserror::Error)]
pub enum IngestError {
    #[error("invalid shard config: shard_id={shard_id}, total_shards={total_shards}")]
    InvalidShardConfig { shard_id: u32, total_shards: u32 },
    #[error("invalid payload `{field}`: {detail}")]
    InvalidPayload { field: &'static str, detail: String },
    #[error(transparent)]
    BarInvariant(#[from] CoreInvariantError),
    #[error("watermark gap: expected {expected_open_us}us, got {actual_open_us}us")]
    WatermarkGap {
        expected_open_us: i64,
        actual_open_us: i64,
    },
    #[error("monotonic watermark violation: current {current_us}us > proposed {proposed_us}us")]
    WatermarkRegression { current_us: i64, proposed_us: i64 },
    #[error("connector error: {0}")]
    Connector(String),
    #[error(transparent)]
    Catalog(#[from] qdp_catalog::CatalogError),
    #[error(transparent)]
    Database(#[from] sqlx::Error),
    #[error(transparent)]
    Arrow(#[from] arrow::error::ArrowError),
    #[error(transparent)]
    Json(#[from] serde_json::Error),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum IntervalCode {
    #[serde(rename = "1m")]
    M1,
    #[serde(rename = "1h")]
    H1,
    #[serde(rename = "4h")]
    H4,
    #[serde(rename = "1d")]
    D1,
}

impl IntervalCode {
    const fn spec(self) -> (&'static str, i64) {
        match self {
            Self::M1 => ("1m", 60_000_000),
            Self::H1 => ("1h", 3_600_000_000),
            Self::H4 => ("4h", 14_400_000_000),
            Self::D1 => ("1d", 86_400_000_000),
        }
    }
    pub const fn as_str(self) -> &'static str {
        self.spec().0
    }
    pub const fn duration_us(self) -> i64 {
        self.spec().1
    }
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct StreamKey {
    pub source: String,
    pub venue: String,
    pub symbol: String,
    pub interval: IntervalCode,
}

impl StreamKey {
    pub fn new(
        source: impl Into<String>,
        venue: impl Into<String>,
        symbol: impl Into<String>,
        interval: IntervalCode,
    ) -> Self {
        Self {
            source: source.into(),
            venue: venue.into(),
            symbol: symbol.into(),
            interval,
        }
    }
    pub fn instrument_id(&self) -> InstrumentId {
        InstrumentId::from_canonical_key(&format!("{}:{}", self.venue, self.symbol))
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct VenueCapabilities {
    pub max_bars_per_rest_page: usize,
    pub max_backfill_span: Option<Duration>,
    pub finality_lag: Duration,
    pub heartbeat_timeout: Duration,
    pub price_domain: PriceDomain,
}
impl Default for VenueCapabilities {
    fn default() -> Self {
        Self {
            max_bars_per_rest_page: 500,
            max_backfill_span: None,
            finality_lag: Duration::from_secs(30),
            heartbeat_timeout: Duration::from_secs(15),
            price_domain: PriceDomain::PositiveOnly,
        }
    }
}
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum StreamHealthState {
    #[default]
    Healthy,
    CatchingUp,
    DataDegraded,
}
impl StreamHealthState {
    pub const fn as_db_str(self) -> &'static str {
        match self {
            Self::Healthy => "HEALTHY",
            Self::CatchingUp => "BACKFILLING",
            Self::DataDegraded => "DATA_DEGRADED",
        }
    }
    pub fn from_db_str(raw: &str) -> Result<Self, IngestError> {
        match raw {
            "HEALTHY" => Ok(Self::Healthy),
            "INIT" | "BACKFILLING" => Ok(Self::CatchingUp),
            "DATA_DEGRADED" | "ERROR" => Ok(Self::DataDegraded),
            other => Err(bad("health_state", other)),
        }
    }
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HealthTransition {
    pub key: StreamKey,
    pub from: StreamHealthState,
    pub to: StreamHealthState,
    pub reason: String,
    pub at: TimestampUs,
    pub sealed_upto: Option<TimestampUs>,
    pub open_gap_count: u32,
}
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct StreamMetricsSnapshot {
    pub state: StreamHealthState,
    pub sealed_upto: Option<TimestampUs>,
    pub bars_sealed: u64,
    pub revisions_emitted: u64,
    pub ws_messages_received: u64,
    pub ws_bad_packets: u64,
    pub ws_mismatches: u64,
    pub open_gap_count: u32,
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RawBarPayload {
    pub symbol: String,
    pub open_time_us: i64,
    pub close_time_us: i64,
    pub open: f64,
    pub high: f64,
    pub low: f64,
    pub close: f64,
    pub volume: f64,
    pub turnover: Option<f64>,
    pub mark_close: Option<f64>,
    pub funding_rate: Option<f64>,
    pub seq: Option<u64>,
    pub is_closed: bool,
}

impl RawBarPayload {
    /// Boundary ①: validates external WS/REST fields, cadence, price domain, and causality.
    pub fn validate_into_sealed(
        &self,
        key: &StreamKey,
        domain: PriceDomain,
        available_at: TimestampUs,
    ) -> Result<SealedBarRecord, IngestError> {
        let in_rng = |t| (MIN_US..=MAX_US).contains(&t);
        if self.symbol.trim().is_empty() || self.symbol.trim() != key.symbol {
            return Err(bad("symbol", "empty or mismatched symbol"));
        }
        if !in_rng(self.open_time_us) || !in_rng(self.close_time_us) {
            return Err(bad("open_time_us", "timestamp out of UTC range"));
        }
        if self.close_time_us.checked_sub(self.open_time_us) != Some(key.interval.duration_us()) {
            return Err(bad("close_time_us", "duration mismatch"));
        }
        let bar = ClosedBar::try_new_with_domain(
            ClosedBarInput {
                instrument_id: key.instrument_id(),
                open_time: TimestampUs(self.open_time_us),
                close_time: TimestampUs(self.close_time_us),
                available_at,
                open: self.open,
                high: self.high,
                low: self.low,
                close: self.close,
                volume: self.volume,
                turnover: self.turnover,
                mark_close: self.mark_close,
                funding_rate: self.funding_rate,
            },
            domain,
        )?;
        let content_sha256 = compute_bar_content_sha256(&bar);
        Ok(SealedBarRecord {
            key: key.clone(),
            content_sha256,
            bar,
            revision_seq: 0,
        })
    }
}

#[derive(Debug, Clone, PartialEq)]
pub enum WsStreamEvent {
    Bar(RawBarPayload),
    Heartbeat { at_us: i64 },
    Disconnected { reason: String },
    Malformed { detail: String },
}

#[derive(Debug, Clone, PartialEq)]
pub struct SealedBarRecord {
    pub key: StreamKey,
    pub bar: ClosedBar,
    pub revision_seq: u64,
    pub content_sha256: String,
}
#[derive(Debug, Clone, PartialEq)]
pub struct RevisionRecord {
    pub key: StreamKey,
    pub revision_seq: u64,
    pub old_content_sha256: String,
    pub new_content_sha256: String,
    pub old_bar: ClosedBar,
    pub new_bar: ClosedBar,
    pub detected_at: TimestampUs,
}
#[derive(Debug, Clone)]
pub struct IngestBatch {
    pub idempotency_key: String,
    pub key: StreamKey,
    pub records: RecordBatch,
    pub sealed_upto: Option<TimestampUs>,
}
#[derive(Debug, Clone)]
pub struct RevisionBatch {
    pub idempotency_key: String,
    pub key: StreamKey,
    pub detected_at: TimestampUs,
    pub revisions: Vec<RevisionRecord>,
    pub record_batch: RecordBatch,
}
pub trait IngestClock: Send + Sync {
    fn now_us(&self) -> TimestampUs;
}
#[derive(Debug, Default, Clone, Copy)]
pub struct SystemClock;
impl IngestClock for SystemClock {
    fn now_us(&self) -> TimestampUs {
        TimestampUs::from_datetime_utc(Utc::now())
    }
}
#[derive(Debug)]
pub struct AtomicClock(AtomicI64);
impl AtomicClock {
    pub fn new(initial: TimestampUs) -> Self {
        Self(AtomicI64::new(initial.0))
    }
    pub fn set(&self, ts: TimestampUs) {
        self.0.store(ts.0, Ordering::SeqCst);
    }
}
impl IngestClock for AtomicClock {
    fn now_us(&self) -> TimestampUs {
        TimestampUs(self.0.load(Ordering::SeqCst))
    }
}
/// Sink contract for sealed bars and bitemporal revision replays.
///
/// Delivery is at-least-once across crash or watermark-commit boundaries: implementations
/// must deduplicate by `idempotency_key` and natural row identity
/// `(key, event_time_us, revision_seq)` so re-published bars never duplicate rows.
#[async_trait]
pub trait IngestSink: Send + Sync {
    async fn write_sealed_batch(&self, batch: IngestBatch) -> Result<(), IngestError>;
    async fn write_revision_batch(&self, batch: RevisionBatch) -> Result<(), IngestError>;
}

/// Deterministic SHA-256 hex key over stream identity and ordered `(open_time, revision_seq, sha256)` entries.
pub fn compute_batch_idempotency_key<'a>(
    domain: &str,
    k: &StreamKey,
    entries: impl IntoIterator<Item = (i64, u64, &'a str)>,
) -> String {
    let mut h = Sha256::new();
    for s in [
        domain,
        ":",
        &k.source,
        "\0",
        &k.venue,
        "\0",
        &k.symbol,
        "\0",
        k.interval.as_str(),
    ] {
        h.update(s.as_bytes());
    }
    for (open_us, rseq, sha) in entries {
        h.update(open_us.to_le_bytes());
        h.update(rseq.to_le_bytes());
        h.update(sha.as_bytes());
    }
    h.finalize().iter().map(|x| format!("{x:02x}")).collect()
}
/// Canonical SHA-256 hex digest over bar event window & OHLCV values (independent of `available_at`).
pub fn compute_bar_content_sha256(b: &ClosedBar) -> String {
    let f = |v: f64| (if v == 0.0 { 0.0 } else { v }).to_le_bytes();
    let mut h = Sha256::new();
    h.update(b"qdp.bar.v1:");
    for t in [b.open_time.0, b.close_time.0] {
        h.update(t.to_le_bytes());
    }
    for v in [b.open, b.high, b.low, b.close, b.volume] {
        h.update(f(v));
    }
    for o in [b.turnover, b.mark_close, b.funding_rate] {
        h.update([u8::from(o.is_some())]);
        if let Some(v) = o {
            h.update(f(v));
        }
    }
    h.finalize().iter().map(|x| format!("{x:02x}")).collect()
}
