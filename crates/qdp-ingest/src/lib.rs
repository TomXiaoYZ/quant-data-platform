//! Stateless horizontally sharded 7x24 WS+REST stream ingestion kernel with monotonic
//! authoritative seal watermarks, `DATA_DEGRADED` recovery FSM, dynamic capability-driven
//! backfill pagination, and bitemporal historical revision replay.

pub mod batch;
pub mod connector;
pub mod engine;
pub mod shard;
pub mod types;
pub mod wal;
pub mod watermark;

pub use batch::{revisions_to_record_batch, sealed_bar_arrow_schema, sealed_bars_to_record_batch};
pub use connector::{HttpWsVenueConnector, RestBarsPage, StreamVenueConnector, WsWireFrame};
pub use engine::{BackfillReport, StreamWorker, StreamWorkerConfig};
pub use shard::{SHARD_HASH_DOMAIN, ShardAssignment, shard_for};
pub use types::{
    AtomicClock, HealthTransition, IngestBatch, IngestClock, IngestError, IngestSink, IntervalCode,
    RawBarPayload, RevisionBatch, RevisionRecord, SealedBarRecord, StreamHealthState, StreamKey,
    StreamMetricsSnapshot, SystemClock, VenueCapabilities, WsStreamEvent,
    compute_bar_content_sha256, compute_batch_idempotency_key,
};
pub use wal::{ObjectStoreWalSink, WalSinkConfig};
pub use watermark::{SealedWindowEntry, WatermarkRecord, WatermarkStore};
