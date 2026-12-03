use std::collections::HashMap;
use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use qdp_core::TimestampUs;
use tokio::time::Instant;
use tracing::{error, warn};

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
        let reap_period = (self.config.lease_ttl / 2).max(Duration::from_millis(20));
        let mut last_reap = Instant::now();
        loop {
            if last_reap.elapsed() >= reap_period {
                if let Err(err) = self
                    .store
                    .reap_exhausted_leases(dag_id, run_id, now_timestamp_us())
                    .await
                {
                    warn!(dag_id, run_id, error = %err, "periodic reap failed");
                }
                last_reap = Instant::now();
            }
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
                last_reap = Instant::now();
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
            let mut in_flight: HashMap<tokio::task::Id, PartitionLease> =
                HashMap::with_capacity(leases.len());
            for lease in leases {
                let (worker, h) = (self.clone(), handler.clone());
                let lease_copy = lease.clone();
                let ah = set.spawn(async move { worker.execute_lease(lease_copy, h).await });
                in_flight.insert(ah.id(), lease);
            }
            while let Some(joined) = set.join_next_with_id().await {
                match joined {
                    Ok((id, Ok(()))) => {
                        in_flight.remove(&id);
                    }
                    Ok((id, Err(err))) => {
                        let part = in_flight.remove(&id);
                        error!(
                            partition = part.as_ref().map_or("", |l| l.partition_key.as_str()),
                            error = %err,
                            "partition commit error; isolating failure from worker loop"
                        );
                    }
                    Err(join_err) => {
                        if let Some(lease) = in_flight.remove(&join_err.id()) {
                            error!(
                                partition = %lease.partition_key,
                                epoch = lease.lease_epoch,
                                error = %join_err,
                                "partition task panicked; marking failed and isolating"
                            );
                            self.record_failure(&lease, &format!("task panic: {join_err}"))
                                .await;
                        }
                    }
                }
            }
        }
        Ok(self.stats.snapshot())
    }

    async fn execute_lease<F, Fut>(
        &self,
        lease: PartitionLease,
        handler: F,
    ) -> Result<(), SchedulerError>
    where
        F: Fn(PartitionContext) -> Fut,
        Fut: Future<Output = Result<PartitionOutcome, SchedulerError>>,
    {
        let fenced = Arc::new(AtomicBool::new(false));
        let deadline = Instant::now() + self.config.lease_ttl;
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
                deadline,
                &fenced,
            ) => Err(lease.lost_err()),
        };
        if fenced.load(Ordering::Acquire) {
            self.stats.fenced_aborts.fetch_add(1, Ordering::Relaxed);
            return Ok(());
        }
        match result {
            Ok(outcome) => match self
                .store
                .mark_succeeded(&lease, &outcome, now_timestamp_us())
                .await
            {
                Ok(()) => {
                    // Synchronous update right after DB commit leaves zero await-point race window.
                    self.stats.succeeded.fetch_add(1, Ordering::Relaxed);
                    Ok(())
                }
                Err(SchedulerError::LeaseLost(_)) => {
                    self.stats.fenced_aborts.fetch_add(1, Ordering::Relaxed);
                    Ok(())
                }
                Err(e) => Err(e),
            },
            Err(SchedulerError::LeaseLost(_)) => {
                self.stats.fenced_aborts.fetch_add(1, Ordering::Relaxed);
                Ok(())
            }
            Err(err) => {
                self.record_failure(&lease, &err.to_string()).await;
                Ok(())
            }
        }
    }

    async fn record_failure(&self, lease: &PartitionLease, msg: &str) {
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
            .mark_failed(lease, msg, Some(next_retry), now)
            .await
        {
            Ok(PartitionStatus::DeadLetter) => {
                self.stats.dead_lettered.fetch_add(1, Ordering::Relaxed);
            }
            Ok(_) => {
                self.stats.retried.fetch_add(1, Ordering::Relaxed);
            }
            Err(SchedulerError::LeaseLost(_)) => {
                self.stats.fenced_aborts.fetch_add(1, Ordering::Relaxed);
            }
            Err(err) => {
                error!(partition = %lease.partition_key, error = %err, "mark_failed failed");
            }
        }
    }
}

async fn heartbeat_loop(
    store: &SchedulerStore,
    lease: &PartitionLease,
    interval: Duration,
    ttl: Duration,
    mut deadline: Instant,
    fenced: &AtomicBool,
) {
    loop {
        let wake_at = (Instant::now() + interval).min(deadline);
        tokio::time::sleep_until(wake_at).await;
        if Instant::now() >= deadline {
            fenced.store(true, Ordering::Release);
            break;
        }
        let attempt_at = Instant::now();
        match tokio::time::timeout_at(deadline, store.renew_lease(lease, ttl, now_timestamp_us()))
            .await
        {
            Ok(Ok(())) => deadline = attempt_at + ttl,
            Ok(Err(SchedulerError::LeaseLost(_))) | Err(_) => {
                fenced.store(true, Ordering::Release);
                break;
            }
            Ok(Err(err)) => {
                warn!(partition = %lease.partition_key, epoch = lease.lease_epoch, error = %err, "heartbeat error");
                if Instant::now() >= deadline {
                    fenced.store(true, Ordering::Release);
                    break;
                }
            }
        }
    }
}

pub(crate) fn now_timestamp_us() -> TimestampUs {
    TimestampUs(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| d.as_micros().min(i64::MAX as u128) as i64),
    )
}
