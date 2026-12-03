//! Object-storage WAL sink: buffers sealed and revision batches for at most one flush window
//! (default 60 s, or a row / byte threshold, or a graceful [`ObjectStoreWalSink::flush`]) and writes
//! each window as one immutable Arrow IPC segment straight to an `ObjectStore`; no local disk holds
//! the only copy of hot data, so any node can take over (RPO <= one flush window).
//!
//! Crash-safe order: `put` the object, `head` it to verify the stored length, and only then register
//! it in `stream_wal_segments` under its idempotency key. Any failure keeps the buffer and returns the
//! error, so the caller does not advance `sealed_upto` past rows that are not durable.

use std::sync::Arc;
use std::time::Duration;

use arrow::record_batch::RecordBatch;
use async_trait::async_trait;
use object_store::{ObjectStore, ObjectStoreExt, path::Path};
use qdp_catalog::{CatalogError, CatalogStore, StreamTableSpec, WalSegment, encode_wal_segment};
use sha2::{Digest, Sha256};
use tokio::sync::{Mutex, Notify};
use tokio_util::sync::CancellationToken;

use crate::{IngestBatch, IngestClock, IngestError, IngestSink, RevisionBatch};

/// Where and how often one stream table's WAL is flushed.
#[derive(Debug, Clone)]
pub struct WalSinkConfig {
    /// Lake table (`namespace.table`) whose `stream_wal_segments` rows this sink appends.
    pub table_fqn: String,
    /// `s3://`, `gs://` or `file://` prefix; segments land at `{base_uri}/{table_fqn}/{key}.arrow`.
    pub base_uri: String,
    pub shard: i32,
    pub flush_interval: Duration,
    pub max_rows: usize,
    pub max_bytes: usize,
    pub spec: StreamTableSpec,
}

impl WalSinkConfig {
    pub fn new(table_fqn: impl Into<String>, base_uri: impl Into<String>) -> Self {
        Self {
            table_fqn: table_fqn.into(),
            base_uri: base_uri.into(),
            shard: 0,
            flush_interval: Duration::from_secs(60),
            max_rows: 200_000,
            max_bytes: 64 << 20,
            spec: StreamTableSpec::sealed_bars(),
        }
    }
}

#[derive(Default)]
struct Pending {
    batches: Vec<RecordBatch>,
    keys: Vec<String>,
    rows: usize,
    bytes: usize,
    opened_us: Option<i64>,
}

/// [`IngestSink`] writing 1-minute immutable WAL segments to object storage.
pub struct ObjectStoreWalSink {
    cfg: WalSinkConfig,
    store: Arc<dyn ObjectStore>,
    catalog: CatalogStore,
    clock: Arc<dyn IngestClock>,
    buf: Mutex<Pending>,
    opened: Notify,
}

fn storage(e: impl std::fmt::Display) -> IngestError {
    IngestError::Catalog(CatalogError::Storage(e.to_string()))
}

impl ObjectStoreWalSink {
    pub fn new(
        cfg: WalSinkConfig,
        store: Arc<dyn ObjectStore>,
        catalog: CatalogStore,
        clock: Arc<dyn IngestClock>,
    ) -> Self {
        Self {
            cfg,
            store,
            catalog,
            clock,
            buf: Mutex::new(Pending::default()),
            opened: Notify::new(),
        }
    }

    /// Graceful flush of the open window; `None` when it was empty.
    pub async fn flush(&self) -> Result<Option<WalSegment>, IngestError> {
        let mut p = self.buf.lock().await;
        self.flush_locked(&mut p).await
    }

    /// Flushes each window at its own deadline (`first append + flush_interval`) until cancelled,
    /// then flushes once more; an append into an empty buffer wakes the flusher to re-arm.
    pub async fn run_periodic_flush(&self, cancel: CancellationToken) -> Result<(), IngestError> {
        let win = self.cfg.flush_interval.as_micros() as i64;
        loop {
            let opened = self.buf.lock().await.opened_us;
            let left = opened
                .map_or(win, |t| t + win - self.clock.now_us().0)
                .max(0);
            tokio::select! {
                () = cancel.cancelled() => return self.flush().await.map(drop),
                () = self.opened.notified() => {}
                () = tokio::time::sleep(Duration::from_micros(left as u64)) => {
                    let mut p = self.buf.lock().await;
                    if self.due(&p) {
                        self.flush_locked(&mut p).await?;
                    }
                }
            }
        }
    }

    fn due(&self, p: &Pending) -> bool {
        let win = self.cfg.flush_interval.as_micros() as i64;
        p.opened_us
            .is_some_and(|t| self.clock.now_us().0.saturating_sub(t) >= win)
    }

    async fn append(&self, key: String, batch: RecordBatch) -> Result<(), IngestError> {
        let mut p = self.buf.lock().await;
        if self.due(&p) {
            self.flush_locked(&mut p).await?;
        }
        if batch.num_rows() == 0 || p.keys.contains(&key) {
            return Ok(());
        }
        if p.opened_us.is_none() {
            p.opened_us = Some(self.clock.now_us().0);
            self.opened.notify_one();
        }
        (p.rows, p.bytes) = (
            p.rows + batch.num_rows(),
            p.bytes + batch.get_array_memory_size(),
        );
        p.batches.push(batch);
        p.keys.push(key);
        if p.rows >= self.cfg.max_rows || p.bytes >= self.cfg.max_bytes {
            self.flush_locked(&mut p).await?;
        }
        Ok(())
    }

    async fn flush_locked(&self, p: &mut Pending) -> Result<Option<WalSegment>, IngestError> {
        if p.batches.is_empty() {
            return Ok(None);
        }
        let enc = encode_wal_segment(&p.batches, &self.cfg.spec)?;
        let mut h = Sha256::new();
        h.update(format!("qdp.wal.v1:{}", self.cfg.table_fqn));
        for k in &p.keys {
            h.update([0]);
            h.update(k.as_bytes());
        }
        let key: String = h.finalize().iter().map(|x| format!("{x:02x}")).collect();
        let base = self.cfg.base_uri.trim_end_matches('/');
        let uri = format!("{base}/{}/{key}.arrow", self.cfg.table_fqn);
        let url = url::Url::parse(&uri).map_err(storage)?;
        let path = Path::from_url_path(url.path()).map_err(storage)?;
        let len = enc.bytes.len();
        self.store
            .put(&path, enc.bytes.into())
            .await
            .map_err(storage)?;
        let stored = self.store.head(&path).await.map_err(storage)?.size;
        if stored != len as u64 {
            return Err(storage(format!(
                "WAL put of {uri} stored {stored} of {len} bytes"
            )));
        }
        let seg = WalSegment {
            table_fqn: self.cfg.table_fqn.clone(),
            shard: self.cfg.shard,
            seq: 0,
            uri,
            row_count: enc.row_count,
            byte_size: len as i64,
            sha256: enc.sha256,
            idempotency_key: key,
            event_time_us: enc.event_time_us,
            available_at_us: enc.available_at_us,
            compacted: false,
            committed_snapshot_id: None,
            compacted_at_us: None,
        };
        let seg = self.catalog.register_wal_segment(&seg).await?;
        *p = Pending::default();
        tracing::info!(target: "qdp.ingest.wal", table = %seg.table_fqn, seq = seg.seq, rows = seg.row_count, "wal segment");
        Ok(Some(seg))
    }
}

#[async_trait]
impl IngestSink for ObjectStoreWalSink {
    async fn write_sealed_batch(&self, b: IngestBatch) -> Result<(), IngestError> {
        self.append(b.idempotency_key, b.records).await
    }
    async fn write_revision_batch(&self, b: RevisionBatch) -> Result<(), IngestError> {
        self.append(b.idempotency_key, b.record_batch).await
    }
}
