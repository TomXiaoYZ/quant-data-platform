use std::sync::Arc;
use std::time::Duration;

use qdp_core::TimestampUs;
use qdp_lake::iceberg::spec::{MAIN_BRANCH, ManifestFile, ManifestStatus, Snapshot};
use qdp_lake::{
    ExpireSnapshotsOptions, ExpireSnapshotsReport, RemoveOrphanFilesOptions,
    RemoveOrphanFilesReport, RewriteDataFilesOptions, RewriteDataFilesReport,
    RewriteManifestsOptions, RewriteManifestsReport, SqlLakeCommitter, WriterRole,
    manifest_entries, manifest_files,
};

use tokio::time::Instant;
use tracing::warn;

use crate::error::LeaseLostInfo;
use crate::{SchedulerError, SchedulerStore};

#[derive(Debug, Clone)]
pub struct MaintenancePolicy {
    pub branch: String,
    pub max_snapshots: usize,
    pub max_small_files: usize,
    pub min_small_file_ratio: f64,
    pub max_manifests: usize,
    pub orphan_gc_interval: Option<Duration>,
    pub lease_ttl: Duration,
    pub expire_options: ExpireSnapshotsOptions,
    pub rewrite_data_options: RewriteDataFilesOptions,
    pub rewrite_manifests_options: RewriteManifestsOptions,
    pub orphan_options: RemoveOrphanFilesOptions,
}

impl Default for MaintenancePolicy {
    fn default() -> Self {
        Self {
            branch: MAIN_BRANCH.to_owned(),
            max_snapshots: 24,
            max_small_files: 8,
            min_small_file_ratio: 0.5,
            max_manifests: 8,
            orphan_gc_interval: Some(Duration::from_secs(24 * 3600)),
            lease_ttl: Duration::from_secs(300),
            expire_options: ExpireSnapshotsOptions::default(),
            rewrite_data_options: RewriteDataFilesOptions::default(),
            rewrite_manifests_options: RewriteManifestsOptions::default(),
            orphan_options: RemoveOrphanFilesOptions::default(),
        }
    }
}

impl MaintenancePolicy {
    pub fn validate(&self) -> Result<(), SchedulerError> {
        if self.branch.trim().is_empty() || self.lease_ttl.is_zero() {
            return Err(SchedulerError::InvalidLeaseConfig(
                "maintenance branch must be non-empty and lease_ttl > 0".to_owned(),
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct TableHealthSnapshot {
    pub table_fqn: String,
    pub snapshot_count: usize,
    pub manifest_count: usize,
    pub data_file_count: usize,
    pub small_file_count: usize,
    pub small_file_ratio: f64,
    pub total_data_bytes: u64,
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct MaintenanceActionReport {
    pub table_fqn: String,
    pub acquired_lease_epoch: Option<i64>,
    pub skipped_lease_held: bool,
    pub inspection: Option<TableHealthSnapshot>,
    pub rewrite_data_files: Option<RewriteDataFilesReport>,
    pub rewrite_manifests: Option<RewriteManifestsReport>,
    pub expire_snapshots: Option<ExpireSnapshotsReport>,
    pub remove_orphan_files: Option<RemoveOrphanFilesReport>,
}

/// Policy evaluator that acquires an exclusive per-table lease before invoking `qdp-lake::maintenance`.
#[derive(Clone)]
pub struct AutoMaintenanceTrigger {
    store: SchedulerStore,
    committer: SqlLakeCommitter,
    owner: String,
}

impl AutoMaintenanceTrigger {
    pub fn new(
        store: SchedulerStore,
        committer: SqlLakeCommitter,
        owner: impl Into<String>,
    ) -> Self {
        Self {
            store,
            committer,
            owner: owner.into(),
        }
    }

    pub async fn inspect_table(
        &self,
        table_fqn: &str,
        branch: &str,
        small_file_threshold_bytes: u64,
    ) -> Result<TableHealthSnapshot, SchedulerError> {
        let (_loc, meta) = self.committer.load_table(table_fqn).await?;
        let snapshot_count = meta.snapshots().count();
        let manifests = active_manifests(&self.committer, meta.snapshot_for_ref(branch)).await?;
        let (mut data_file_count, mut small_file_count, mut total_data_bytes) = (0, 0, 0_u64);
        for mf in &manifests {
            for entry in manifest_entries(self.committer.file_io(), mf).await? {
                if entry.status != ManifestStatus::Deleted {
                    let size = entry.data_file.file_size_in_bytes();
                    data_file_count += 1;
                    total_data_bytes = total_data_bytes.saturating_add(size);
                    if size < small_file_threshold_bytes {
                        small_file_count += 1;
                    }
                }
            }
        }
        let small_file_ratio = if data_file_count == 0 {
            0.0
        } else {
            small_file_count as f64 / data_file_count as f64
        };
        Ok(TableHealthSnapshot {
            table_fqn: table_fqn.to_owned(),
            snapshot_count,
            manifest_count: manifests.len(),
            data_file_count,
            small_file_count,
            small_file_ratio,
            total_data_bytes,
        })
    }

    pub async fn evaluate_and_run(
        &self,
        table_fqn: &str,
        policy: &MaintenancePolicy,
        last_orphan_gc_at: Option<TimestampUs>,
        now_us: TimestampUs,
    ) -> Result<MaintenanceActionReport, SchedulerError> {
        policy.validate()?;
        let started = Instant::now();
        let clock = || {
            let elapsed_us = started.elapsed().as_micros().min(i64::MAX as u128) as i64;
            TimestampUs(now_us.0.saturating_add(elapsed_us))
        };
        let Some(epoch) = self
            .store
            .try_acquire_maintenance_lease(table_fqn, &self.owner, policy.lease_ttl, now_us)
            .await?
        else {
            return Ok(MaintenanceActionReport {
                table_fqn: table_fqn.to_owned(),
                skipped_lease_held: true,
                ..Default::default()
            });
        };
        let hb_iv = (policy.lease_ttl / 3).max(Duration::from_millis(10));
        let mut deadline = started + policy.lease_ttl;
        let res = tokio::select! {
            r = self.execute_under_lease(table_fqn, policy, epoch, last_orphan_gc_at, now_us) => r,
            _ = async {
                loop {
                    let wake_at = (Instant::now() + hb_iv).min(deadline);
                    tokio::time::sleep_until(wake_at).await;
                    if Instant::now() >= deadline {
                        break;
                    }
                    let attempt_at = Instant::now();
                    match tokio::time::timeout_at(
                        deadline,
                        self.store.renew_maintenance_lease(table_fqn, &self.owner, epoch, policy.lease_ttl, clock()),
                    ).await {
                        Ok(Ok(true)) => deadline = attempt_at + policy.lease_ttl,
                        Ok(Ok(false)) | Err(_) => break,
                        Ok(Err(err)) => {
                            warn!(table = table_fqn, epoch, error = %err, "maintenance heartbeat error");
                            if Instant::now() >= deadline {
                                break;
                            }
                        }
                    }
                }
            } => Err(SchedulerError::LeaseLost(Box::new(LeaseLostInfo {
                dag_id: "__maintenance__".to_owned(),
                run_id: "__maintenance__".to_owned(),
                node_id: table_fqn.to_owned(),
                partition_key: policy.branch.clone(),
                owner: self.owner.clone(),
                epoch,
            })))
        };
        let _ = self
            .store
            .release_maintenance_lease(table_fqn, &self.owner, epoch, clock())
            .await;
        res
    }

    async fn execute_under_lease(
        &self,
        table_fqn: &str,
        policy: &MaintenancePolicy,
        epoch: i64,
        last_orphan_gc_at: Option<TimestampUs>,
        now_us: TimestampUs,
    ) -> Result<MaintenanceActionReport, SchedulerError> {
        let initial = self
            .inspect_table(
                table_fqn,
                &policy.branch,
                policy.rewrite_data_options.min_file_size_bytes,
            )
            .await?;
        let mut report = MaintenanceActionReport {
            table_fqn: table_fqn.to_owned(),
            acquired_lease_epoch: Some(epoch),
            inspection: Some(initial.clone()),
            ..Default::default()
        };
        let maint = self.committer.maintainer();
        let need_data = initial.small_file_count >= policy.max_small_files
            || (initial.data_file_count >= policy.rewrite_data_options.min_input_files.max(2)
                && initial.small_file_ratio >= policy.min_small_file_ratio);
        if need_data {
            let mut data_opts = policy.rewrite_data_options.clone();
            data_opts.branch = policy.branch.clone();
            let rep = maint
                .rewrite_data_files(WriterRole::Maintainer, table_fqn, &data_opts)
                .await?;
            if rep.snapshot_id.is_some() {
                report.rewrite_data_files = Some(rep);
            }
        }
        let manifest_cnt = if report.rewrite_data_files.is_some() {
            let (_, meta) = self.committer.load_table(table_fqn).await?;
            active_manifests(&self.committer, meta.snapshot_for_ref(&policy.branch))
                .await?
                .len()
        } else {
            initial.manifest_count
        };
        if manifest_cnt >= policy.max_manifests {
            let mut manifest_opts = policy.rewrite_manifests_options.clone();
            manifest_opts.branch = policy.branch.clone();
            let rep = maint
                .rewrite_manifests(WriterRole::Maintainer, table_fqn, &manifest_opts)
                .await?;
            if rep.snapshot_id.is_some() {
                report.rewrite_manifests = Some(rep);
            }
        }
        let snap_cnt = if report.rewrite_data_files.is_some() || report.rewrite_manifests.is_some()
        {
            self.committer
                .load_table(table_fqn)
                .await?
                .1
                .snapshots()
                .count()
        } else {
            initial.snapshot_count
        };
        if snap_cnt > policy.max_snapshots {
            let rep = maint
                .expire_snapshots(WriterRole::Maintainer, table_fqn, &policy.expire_options)
                .await?;
            if !rep.expired_snapshot_ids.is_empty() || rep.pruned_metadata_log_entries > 0 {
                report.expire_snapshots = Some(rep);
            }
        }
        if let Some(interval) = policy.orphan_gc_interval {
            let interval_us = interval.as_micros().min(i64::MAX as u128) as i64;
            if last_orphan_gc_at.is_none_or(|prev| now_us.0.saturating_sub(prev.0) >= interval_us) {
                let rep = maint
                    .remove_orphan_files(WriterRole::Maintainer, table_fqn, &policy.orphan_options)
                    .await?;
                report.remove_orphan_files = Some(rep);
            }
        }
        Ok(report)
    }
}

async fn active_manifests(
    committer: &SqlLakeCommitter,
    head: Option<&Arc<Snapshot>>,
) -> Result<Vec<ManifestFile>, SchedulerError> {
    let Some(snap) = head else {
        return Ok(Vec::new());
    };
    Ok(manifest_files(committer.file_io(), snap)
        .await?
        .into_iter()
        .filter(|mf| mf.has_added_files() || mf.has_existing_files())
        .collect())
}
