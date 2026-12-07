//! Non-blocking 3-second timeout, zero-retry bypass alert dispatcher.
//!
//! Slow or failing alert sinks are dropped after the timeout and never block the main execution
//! path.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use serde::{Deserialize, Serialize};

/// Default hard timeout for bypass alert delivery (3 seconds, zero retries).
pub const DEFAULT_BYPASS_ALERT_TIMEOUT: Duration = Duration::from_secs(3);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum AlertSeverity {
    Info,
    Warning,
    Critical,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AlertEvent {
    pub severity: AlertSeverity,
    pub category: String,
    pub message: String,
    pub timestamp_secs: i64,
}

#[async_trait]
pub trait BypassAlertSink: Send + Sync {
    async fn send(&self, event: AlertEvent) -> Result<(), String>;
}

/// Metrics snapshot of the bypass alert dispatcher.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AlertDispatchStats {
    pub delivered: u64,
    pub dropped_timeout: u64,
    pub dropped_error: u64,
}

/// Fire-and-forget non-blocking alert dispatcher with hard timeout and zero retries.
#[derive(Clone)]
pub struct BypassAlertDispatcher {
    sink: Arc<dyn BypassAlertSink>,
    timeout: Duration,
    delivered: Arc<AtomicU64>,
    dropped_timeout: Arc<AtomicU64>,
    dropped_error: Arc<AtomicU64>,
}

impl BypassAlertDispatcher {
    pub fn new(sink: Arc<dyn BypassAlertSink>) -> Self {
        Self::with_timeout(sink, DEFAULT_BYPASS_ALERT_TIMEOUT)
    }

    pub fn with_timeout(sink: Arc<dyn BypassAlertSink>, timeout: Duration) -> Self {
        Self {
            sink,
            timeout,
            delivered: Arc::new(AtomicU64::new(0)),
            dropped_timeout: Arc::new(AtomicU64::new(0)),
            dropped_error: Arc::new(AtomicU64::new(0)),
        }
    }

    /// Spawns a detached task to deliver `event` with a hard timeout and zero retries.
    /// Returns immediately without awaiting network I/O.
    pub fn dispatch(&self, event: AlertEvent) {
        let sink = Arc::clone(&self.sink);
        let timeout = self.timeout;
        let delivered = Arc::clone(&self.delivered);
        let dropped_timeout = Arc::clone(&self.dropped_timeout);
        let dropped_error = Arc::clone(&self.dropped_error);

        tokio::spawn(async move {
            match tokio::time::timeout(timeout, sink.send(event)).await {
                Ok(Ok(())) => {
                    delivered.fetch_add(1, Ordering::Relaxed);
                }
                Ok(Err(_)) => {
                    dropped_error.fetch_add(1, Ordering::Relaxed);
                }
                Err(_) => {
                    dropped_timeout.fetch_add(1, Ordering::Relaxed);
                }
            }
        });
    }

    pub fn stats(&self) -> AlertDispatchStats {
        AlertDispatchStats {
            delivered: self.delivered.load(Ordering::Relaxed),
            dropped_timeout: self.dropped_timeout.load(Ordering::Relaxed),
            dropped_error: self.dropped_error.load(Ordering::Relaxed),
        }
    }
}

/// No-op alert sink for default configurations.
#[derive(Debug, Default)]
pub struct NoopAlertSink;

#[async_trait]
impl BypassAlertSink for NoopAlertSink {
    async fn send(&self, _event: AlertEvent) -> Result<(), String> {
        Ok(())
    }
}
