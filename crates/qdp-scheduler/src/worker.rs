use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use qdp_core::TimestampUs;
use tracing::warn;

use crate::{PartitionLease, PartitionOutcome, PartitionStatus, SchedulerError, SchedulerStore};

#[derive(Debug, Clone)]
pub struct WorkerConfig {
    pub worker_id: String,
    pub lease_ttl: Duration,
    pub heartbeat_interval: Duration,
    pub claim_batch_size: usize,
    pub poll_interval: Duration,
    pub retry_base_delay: Duration,
    pub retry_max_delay: Duration,
}

impl WorkerConfig {
    pub fn new(worker_id: impl Into<String>) -> Self {
        Self {
            worker_id: worker_id.into(),
            lease_ttl: Duration::from_secs(30),
            heartbeat_interval: Duration::from_secs(10),
            claim_batch_size: 8,
            poll_interval: Duration::from_millis(25),
            retry_base_delay: Duration::from_secs(30),
            retry_max_delay: Duration::from_secs(600),
        }
    }

    pub fn validate(&self) -> Result<(), SchedulerError> {
        if self.worker_id.trim().is_empty()
            || self.claim_batch_size == 0
            || self.heartbeat_interval.is_zero()
            || self.lease_ttl <= self.heartbeat_interval
        {
            return Err(SchedulerError::InvalidLeaseConfig(
                "invalid worker_id, batch_size, or lease_ttl > heartbeat_interval > 0".to_owned(),
            ));
        }
        Ok(())
    }
}

#[derive(Clone)]
pub struct PartitionContext {
    pub dag_id: String,
    pub run_id: String,
    pub node_id: String,
    pub partition_key: String,
    pub lease_owner: String,
    pub lease_epoch: i64,
    pub attempt: u32,
    pub latest_checkpoint: serde_json::Value,
    store: SchedulerStore,
    lease: PartitionLease,
    fenced: Arc<AtomicBool>,
}

impl PartitionContext {
    pub async fn save_checkpoint(
        &self,
        checkpoint: &serde_json::Value,
    ) -> Result<(), SchedulerError> {
        if self.is_fenced() {
            return Err(self.lease.lost_err());
        }
        let res = self
            .store
            .save_checkpoint(&self.lease, checkpoint, now_timestamp_us())
            .await;
        if matches!(res, Err(SchedulerError::LeaseLost(_))) {
            self.fenced.store(true, Ordering::Release);
        }
        res
    }
    pub fn is_fenced(&self) -> bool {
        self.fenced.load(Ordering::Acquire)
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct WorkerRunStats {
    pub claimed: usize,
    pub succeeded: usize,
    pub retried: usize,
    pub dead_lettered: usize,
    pub fenced_aborts: usize,
}

#[derive(Debug, Default)]
pub struct SharedWorkerStats {
    pub claimed: AtomicUsize,
    pub succeeded: AtomicUsize,
    pub retried: AtomicUsize,
    pub dead_lettered: AtomicUsize,
    pub fenced_aborts: AtomicUsize,
}

impl SharedWorkerStats {
    pub fn snapshot(&self) -> WorkerRunStats {
        WorkerRunStats {
            claimed: self.claimed.load(Ordering::Relaxed),
            succeeded: self.succeeded.load(Ordering::Relaxed),
            retried: self.retried.load(Ordering::Relaxed),
            dead_lettered: self.dead_lettered.load(Ordering::Relaxed),
            fenced_aborts: self.fenced_aborts.load(Ordering::Relaxed),
        }
    }
}

#[derive(Clone)]
pub struct PartitionWorker {
    store: SchedulerStore,
    config: WorkerConfig,
    stats: Arc<SharedWorkerStats>,
}

impl PartitionWorker {
    pub fn try_new(store: SchedulerStore, config: WorkerConfig) -> Result<Self, SchedulerError> {
        config.validate()?;
        Ok(Self {
            store,
            config,
            stats: Arc::new(SharedWorkerStats::default()),
        })
    }

    pub fn stats(&self) -> &Arc<SharedWorkerStats> {
        &self.stats
    }

    pub async fn run_until_complete<F, Fut>(
        &self,
        dag_id: &str,
        run_id: &str,
        handler: F,
    ) -> Result<WorkerRunStats, SchedulerError>
    where
        F: Fn(PartitionContext) -> Fut + Send + Sync + Clone + 'static,
        Fut: Future<Output = Result<PartitionOutcome, SchedulerError>> + Send + 'static,
    {
        loop {
            let leases = self
                .store
                .claim_partitions(
                    dag_id,
                    run_id,
                    &self.config.worker_id,
                    self.config.lease_ttl,
                    self.config.claim_batch_size,
                    now_timestamp_us(),
                )
                .await?;
            if leases.is_empty() {
                self.store
                    .reap_exhausted_leases(dag_id, run_id, now_timestamp_us())
                    .await?;
                if self
                    .store
                    .run_status_counts(dag_id, run_id)
                    .await?
                    .is_terminal()
                {
                    break;
                }
                tokio::time::sleep(self.config.poll_interval).await;
                continue;
            }
            self.stats
                .claimed
                .fetch_add(leases.len(), Ordering::Relaxed);
            let mut set = tokio::task::JoinSet::new();
            for lease in leases {
                let (worker, h) = (self.clone(), handler.clone());
                set.spawn(async move { worker.execute_lease(lease, h).await });
            }
            while let Some(joined) = set.join_next().await {
                match joined.map_err(|e| {
                    SchedulerError::InvalidLeaseConfig(format!("worker join error: {e}"))
                })?? {
                    LeaseResult::Succeeded => self.stats.succeeded.fetch_add(1, Ordering::Relaxed),
                    LeaseResult::Retried => self.stats.retried.fetch_add(1, Ordering::Relaxed),
                    LeaseResult::DeadLettered => {
                        self.stats.dead_lettered.fetch_add(1, Ordering::Relaxed)
                    }
                    LeaseResult::Fenced => self.stats.fenced_aborts.fetch_add(1, Ordering::Relaxed),
                };
            }
        }
        Ok(self.stats.snapshot())
    }

    async fn execute_lease<F, Fut>(
        &self,
        lease: PartitionLease,
        handler: F,
    ) -> Result<LeaseResult, SchedulerError>
    where
        F: Fn(PartitionContext) -> Fut,
        Fut: Future<Output = Result<PartitionOutcome, SchedulerError>>,
    {
        let fenced = Arc::new(AtomicBool::new(false));
        let ctx = PartitionContext {
            dag_id: lease.dag_id.clone(),
            run_id: lease.run_id.clone(),
            node_id: lease.node_id.clone(),
            partition_key: lease.partition_key.clone(),
            lease_owner: lease.lease_owner.clone(),
            lease_epoch: lease.lease_epoch,
            attempt: lease.attempt,
            latest_checkpoint: lease.latest_checkpoint.clone(),
            store: self.store.clone(),
            lease: lease.clone(),
            fenced: Arc::clone(&fenced),
        };
        let result = tokio::select! {
            res = handler(ctx) => res,
            _ = heartbeat_loop(
                &self.store,
                &lease,
                self.config.heartbeat_interval,
                self.config.lease_ttl,
                &fenced,
            ) => Err(lease.lost_err()),
        };
        if fenced.load(Ordering::Acquire) {
            return Ok(LeaseResult::Fenced);
        }
        match result {
            Ok(outcome) => match self
                .store
                .mark_succeeded(&lease, &outcome, now_timestamp_us())
                .await
            {
                Ok(()) => Ok(LeaseResult::Succeeded),
                Err(SchedulerError::LeaseLost(_)) => Ok(LeaseResult::Fenced),
                Err(e) => Err(e),
            },
            Err(SchedulerError::LeaseLost(_)) => Ok(LeaseResult::Fenced),
            Err(err) => {
                let now = now_timestamp_us();
                let factor = 1_u32
                    .checked_shl(lease.attempt.saturating_sub(1).min(20))
                    .unwrap_or(u32::MAX);
                let delay = self
                    .config
                    .retry_base_delay
                    .saturating_mul(factor)
                    .min(self.config.retry_max_delay);
                let next_retry = TimestampUs(
                    now.0
                        .saturating_add(delay.as_micros().min(i64::MAX as u128) as i64),
                );
                match self
                    .store
                    .mark_failed(&lease, &err.to_string(), Some(next_retry), now)
                    .await
                {
                    Ok(PartitionStatus::DeadLetter) => Ok(LeaseResult::DeadLettered),
                    Ok(_) => Ok(LeaseResult::Retried),
                    Err(SchedulerError::LeaseLost(_)) => Ok(LeaseResult::Fenced),
                    Err(e) => Err(e),
                }
            }
        }
    }
}

async fn heartbeat_loop(
    store: &SchedulerStore,
    lease: &PartitionLease,
    interval: Duration,
    ttl: Duration,
    fenced: &AtomicBool,
) {
    loop {
        tokio::time::sleep(interval).await;
        match store.renew_lease(lease, ttl, now_timestamp_us()).await {
            Ok(()) => {}
            Err(SchedulerError::LeaseLost(_)) => {
                fenced.store(true, Ordering::Release);
                break;
            }
            Err(err) => {
                warn!(partition = %lease.partition_key, epoch = lease.lease_epoch, error = %err, "heartbeat error")
            }
        }
    }
}

enum LeaseResult {
    Succeeded,
    Retried,
    DeadLettered,
    Fenced,
}

pub(crate) fn now_timestamp_us() -> TimestampUs {
    TimestampUs(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| d.as_micros().min(i64::MAX as u128) as i64),
    )
}
