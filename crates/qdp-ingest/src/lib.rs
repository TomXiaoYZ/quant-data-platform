//! Stateless horizontally sharded 7x24 WS+REST stream ingestion kernel with monotonic
//! authoritative seal watermarks, `DATA_DEGRADED` recovery FSM, dynamic capability-driven
//! backfill pagination, and bitemporal historical revision replay; plus deterministic batch
//! REST connectors for equity daily bars and SEC EDGAR.

pub mod batch;
pub mod connector;
pub mod engine;
pub mod equity_batch;
pub mod sec;
pub mod shard;
pub mod synthetic;
pub mod types;
pub mod wal;
pub mod watermark;

pub use batch::{revisions_to_record_batch, sealed_bar_arrow_schema, sealed_bars_to_record_batch};
pub use connector::{HttpWsVenueConnector, RestBarsPage, StreamVenueConnector, WsWireFrame};
pub use engine::{BackfillReport, StreamWorker, StreamWorkerConfig};
pub use equity_batch::{EquityBatchClient, EquityBatchOutcome, RawDailyBar};
pub use sec::{
    CikSync, CompanyfactsOutcome, MAX_SEC_BODY_BYTES, RawSecResponse, SecClient, SecRateLimiter,
    SubmissionsMeta, normalize_ciks, submissions_meta, write_checkpoint,
};
pub use shard::{SHARD_HASH_DOMAIN, ShardAssignment, shard_for};
pub use synthetic::{
    CorporateActionEvent, CorporateActionKind, DEFAULT_HISTORY_DAYS, DEFAULT_SYNTHETIC_SEED,
    MarketRegime, PERP_BAR_US, PLANTED_DECOY_COUNT, PlantedSignalBenchmark, PlantedSignalSeries,
    SyntheticAssetKind, SyntheticBar, SyntheticConfig, SyntheticInstrument, SyntheticMarketDataset,
    SyntheticStreamCursor, causal_carry_trend_position, default_synthetic_universe,
    generate_synthetic_market,
};
pub use types::{
    AtomicClock, HealthTransition, IngestBatch, IngestClock, IngestError, IngestSink, IntervalCode,
    RawBarPayload, RevisionBatch, RevisionRecord, SealedBarRecord, StreamHealthState, StreamKey,
    StreamMetricsSnapshot, SystemClock, VenueCapabilities, WsStreamEvent,
    compute_bar_content_sha256, compute_batch_idempotency_key,
};
pub use wal::{ObjectStoreWalSink, WalSinkConfig};
pub use watermark::{SealedWindowEntry, WatermarkRecord, WatermarkStore};
