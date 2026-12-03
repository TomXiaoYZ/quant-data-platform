use std::time::Duration;

use qdp_catalog::{CatalogDbConfig, CatalogPool, with_backend};
use qdp_core::TimestampUs;
use sqlx::QueryBuilder;

use crate::error::LeaseLostInfo;
use crate::{AssetDag, PlannedRun, SchedulerError};

const CLAIM_PRED: &str = "p.dag_id = $1 AND p.run_id = $2 AND p.ready_at_us <= $3 AND p.attempt < p.max_attempts \
    AND (p.status = 'PENDING' OR (p.status = 'RETRY_WAIT' AND (p.next_retry_at_us IS NULL OR p.next_retry_at_us <= $3)) \
    OR (p.status = 'RUNNING' AND p.lease_until_us < $3)) \
    AND NOT EXISTS (SELECT 1 FROM qdp_scheduler_partition_deps d LEFT JOIN qdp_scheduler_partitions u \
    ON u.dag_id = d.dag_id AND u.run_id = d.run_id AND u.node_id = d.upstream_node AND u.partition_key = d.upstream_key \
    WHERE d.dag_id = p.dag_id AND d.run_id = p.run_id AND d.downstream_node = p.node_id AND d.downstream_key = p.partition_key \
    AND (u.status IS NULL OR u.status <> 'SUCCEEDED')) \
    ORDER BY p.ready_at_us ASC, p.node_id ASC, p.partition_key ASC LIMIT $4";

macro_rules! lease_exec {
    ($self:expr, $l:expr, $sql:expr $(, $arg:expr)*) => {
        with_backend!($self, |pool| {
            sqlx::query($sql)$(.bind($arg))*
                .bind(&$l.dag_id).bind(&$l.run_id).bind(&$l.node_id)
                .bind(&$l.partition_key).bind(&$l.lease_owner).bind($l.lease_epoch)
                .execute(pool).await?.rows_affected()
        })
    };
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PartitionStatus {
    Pending,
    Running,
    RetryWait,
    Succeeded,
    DeadLetter,
}

#[derive(Debug, Clone, PartialEq)]
pub struct PartitionLease {
    pub dag_id: String,
    pub run_id: String,
    pub node_id: String,
    pub partition_key: String,
    pub lease_owner: String,
    pub lease_epoch: i64,
    pub attempt: u32,
    pub max_attempts: u32,
    pub latest_checkpoint: serde_json::Value,
    pub ready_at: TimestampUs,
}

impl PartitionLease {
    pub(crate) fn lost_err(&self) -> SchedulerError {
        SchedulerError::LeaseLost(Box::new(LeaseLostInfo {
            dag_id: self.dag_id.clone(),
            run_id: self.run_id.clone(),
            node_id: self.node_id.clone(),
            partition_key: self.partition_key.clone(),
            owner: self.lease_owner.clone(),
            epoch: self.lease_epoch,
        }))
    }
}

#[derive(Debug, Clone, Default)]
pub struct PartitionOutcome {
    pub checkpoint: Option<serde_json::Value>,
    pub output_snapshot_id: Option<i64>,
    pub rows_written: Option<i64>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RunStatusCounts {
    pub total: i64,
    pub pending: i64,
    pub running: i64,
    pub retry_wait: i64,
    pub succeeded: i64,
    pub dead_letter: i64,
}

impl RunStatusCounts {
    pub fn is_terminal(&self) -> bool {
        (self.succeeded + self.dead_letter) == self.total
    }
}

/// Dual-backend (PostgreSQL 16 + SQLite) store for DAG runs and fenced leases.
#[derive(Debug, Clone)]
pub struct SchedulerStore {
    pool: CatalogPool,
}

impl SchedulerStore {
    pub async fn connect(url: &str) -> Result<Self, SchedulerError> {
        Ok(Self::from_pool(CatalogDbConfig::new(url).connect().await?))
    }
    pub fn from_pool(pool: CatalogPool) -> Self {
        Self { pool }
    }
    pub fn pool(&self) -> &CatalogPool {
        &self.pool
    }
    pub async fn close(&self) {
        with_backend!(self, |pool| {
            pool.close().await;
        });
    }

    /// Idempotently creates scheduler state tables without touching shared `migrations/**`.
    pub async fn init_schema(&self) -> Result<(), SchedulerError> {
        const DDL: &str = "
            CREATE TABLE IF NOT EXISTS qdp_scheduler_nodes (
                dag_id TEXT NOT NULL, node_id TEXT NOT NULL, calendar_id TEXT NOT NULL,
                table_fqn TEXT, config_json TEXT NOT NULL DEFAULT '{}', created_at_us BIGINT NOT NULL,
                PRIMARY KEY (dag_id, node_id));
            CREATE TABLE IF NOT EXISTS qdp_scheduler_partitions (
                dag_id TEXT NOT NULL, run_id TEXT NOT NULL, node_id TEXT NOT NULL, partition_key TEXT NOT NULL,
                ready_at_us BIGINT NOT NULL, status TEXT NOT NULL DEFAULT 'PENDING'
                CHECK (status IN ('PENDING','RUNNING','RETRY_WAIT','SUCCEEDED','DEAD_LETTER')),
                attempt INTEGER NOT NULL DEFAULT 0, max_attempts INTEGER NOT NULL DEFAULT 3,
                lease_owner TEXT, lease_epoch BIGINT NOT NULL DEFAULT 0, lease_until_us BIGINT,
                heartbeat_at_us BIGINT, next_retry_at_us BIGINT, checkpoint_json TEXT NOT NULL DEFAULT '{}',
                output_snapshot_id BIGINT, rows_written BIGINT, last_error TEXT,
                started_at_us BIGINT, finished_at_us BIGINT, updated_at_us BIGINT NOT NULL,
                PRIMARY KEY (dag_id, run_id, node_id, partition_key));
            CREATE INDEX IF NOT EXISTS idx_qdp_sched_part_claim
                ON qdp_scheduler_partitions (dag_id, run_id, status, ready_at_us, lease_until_us, next_retry_at_us);
            CREATE INDEX IF NOT EXISTS idx_qdp_sched_part_dep_lookup
                ON qdp_scheduler_partitions (dag_id, run_id, node_id, partition_key, status);
            CREATE TABLE IF NOT EXISTS qdp_scheduler_partition_deps (
                dag_id TEXT NOT NULL, run_id TEXT NOT NULL, downstream_node TEXT NOT NULL,
                downstream_key TEXT NOT NULL, upstream_node TEXT NOT NULL, upstream_key TEXT NOT NULL,
                PRIMARY KEY (dag_id, run_id, downstream_node, downstream_key, upstream_node, upstream_key));
            CREATE INDEX IF NOT EXISTS idx_qdp_sched_deps_up
                ON qdp_scheduler_partition_deps (dag_id, run_id, upstream_node, upstream_key);
            CREATE TABLE IF NOT EXISTS qdp_scheduler_maintenance_leases (
                table_fqn TEXT PRIMARY KEY, lease_owner TEXT NOT NULL, lease_epoch BIGINT NOT NULL DEFAULT 1,
                lease_until_us BIGINT NOT NULL, acquired_at_us BIGINT NOT NULL, heartbeat_at_us BIGINT NOT NULL);";
        with_backend!(self, |pool, c| {
            let mut tx = pool.begin_with(c::BEGIN_WRITE).await?;
            if let Some(lock) = c::advisory_xact_lock("qdp_scheduler_schema") {
                sqlx::raw_sql(&lock).execute(&mut *tx).await?;
            }
            sqlx::raw_sql(DDL).execute(&mut *tx).await?;
            tx.commit().await?;
        });
        Ok(())
    }

    pub async fn register_dag(
        &self,
        dag: &AssetDag,
        now_us: TimestampUs,
    ) -> Result<(), SchedulerError> {
        let sql = "INSERT INTO qdp_scheduler_nodes (dag_id, node_id, calendar_id, table_fqn, config_json, created_at_us) \
                   VALUES ($1, $2, $3, $4, $5, $6) ON CONFLICT (dag_id, node_id) DO UPDATE SET \
                   calendar_id = excluded.calendar_id, table_fqn = excluded.table_fqn, config_json = excluded.config_json";
        with_backend!(self, |pool, c| {
            let mut tx = pool.begin_with(c::BEGIN_WRITE).await?;
            for node_id in dag.topo_order() {
                let s = &dag.nodes()[node_id];
                let cfg = serde_json::json!({"max_attempts": s.max_attempts}).to_string();
                sqlx::query(sql)
                    .bind(dag.dag_id())
                    .bind(&s.node_id)
                    .bind(s.calendar.calendar_id())
                    .bind(s.table_fqn.as_deref())
                    .bind(cfg)
                    .bind(now_us.0)
                    .execute(&mut *tx)
                    .await?;
            }
            tx.commit().await?;
        });
        Ok(())
    }

    /// Bulk-registers a planned DAG run in chunked multi-row inserts.
    pub async fn register_run(
        &self,
        plan: &PlannedRun,
        now_us: TimestampUs,
    ) -> Result<usize, SchedulerError> {
        let mut inserted = 0usize;
        with_backend!(self, |pool, c| {
            let mut tx = pool.begin_with(c::BEGIN_WRITE).await?;
            for chunk in plan.partitions.chunks(200) {
                let mut qb = QueryBuilder::new(
                    "INSERT INTO qdp_scheduler_partitions (dag_id, run_id, node_id, partition_key, \
                     ready_at_us, status, attempt, max_attempts, lease_epoch, checkpoint_json, updated_at_us) ",
                );
                qb.push_values(chunk, |mut b, p| {
                    b.push_bind(&plan.dag_id)
                        .push_bind(&plan.run_id)
                        .push_bind(&p.node_id)
                        .push_bind(&p.partition_key)
                        .push_bind(p.ready_at.0)
                        .push_bind("PENDING")
                        .push_bind(0_i32)
                        .push_bind(p.max_attempts as i32)
                        .push_bind(0_i64)
                        .push_bind("{}")
                        .push_bind(now_us.0);
                });
                qb.push(" ON CONFLICT (dag_id, run_id, node_id, partition_key) DO NOTHING");
                inserted += qb.build().execute(&mut *tx).await?.rows_affected() as usize;
            }
            for chunk in plan.dependencies.chunks(400) {
                let mut qb = QueryBuilder::new(
                    "INSERT INTO qdp_scheduler_partition_deps (dag_id, run_id, downstream_node, downstream_key, upstream_node, upstream_key) ",
                );
                qb.push_values(chunk, |mut b, d| {
                    b.push_bind(&plan.dag_id)
                        .push_bind(&plan.run_id)
                        .push_bind(&d.downstream_node)
                        .push_bind(&d.downstream_key)
                        .push_bind(&d.upstream_node)
                        .push_bind(&d.upstream_key);
                });
                qb.push(" ON CONFLICT (dag_id, run_id, downstream_node, downstream_key, upstream_node, upstream_key) DO NOTHING");
                qb.build().execute(&mut *tx).await?;
            }
            tx.commit().await?;
        });
        Ok(inserted)
    }

    /// Atomically claims up to `limit` ready partitions whose upstream dependencies are all `SUCCEEDED`.
    pub async fn claim_partitions(
        &self,
        dag_id: &str,
        run_id: &str,
        owner: &str,
        ttl: Duration,
        limit: usize,
        now_us: TimestampUs,
    ) -> Result<Vec<PartitionLease>, SchedulerError> {
        if owner.trim().is_empty() || ttl.is_zero() {
            return Err(SchedulerError::InvalidLeaseConfig(
                "lease_owner must be non-empty and ttl > 0".to_owned(),
            ));
        }
        if limit == 0 {
            return Ok(Vec::new());
        }
        let until_us = add_ttl(now_us, ttl);
        let lim = limit.min(i64::MAX as usize) as i64;
        type Row = (String, String, i64, i32, i32, String, i64);
        macro_rules! claim_bind {
            ($sql:expr, $exec:expr) => {
                sqlx::query_as($sql)
                    .bind(dag_id)
                    .bind(run_id)
                    .bind(now_us.0)
                    .bind(lim)
                    .bind(owner)
                    .bind(until_us)
                    .fetch_all($exec)
                    .await?
            };
        }
        let rows: Vec<Row> = match &self.pool {
            CatalogPool::Postgres(pool) => {
                let sql = format!(
                    "WITH c AS (SELECT p.dag_id, p.run_id, p.node_id, p.partition_key FROM qdp_scheduler_partitions p \
                     WHERE {CLAIM_PRED} FOR UPDATE OF p SKIP LOCKED) UPDATE qdp_scheduler_partitions p SET status = 'RUNNING', \
                     attempt = p.attempt + 1, lease_owner = $5, lease_epoch = p.lease_epoch + 1, lease_until_us = $6, \
                     heartbeat_at_us = $3, next_retry_at_us = NULL, started_at_us = COALESCE(p.started_at_us, $3), updated_at_us = $3 \
                     FROM c WHERE p.dag_id = c.dag_id AND p.run_id = c.run_id AND p.node_id = c.node_id AND p.partition_key = c.partition_key \
                     RETURNING p.node_id, p.partition_key, p.lease_epoch, p.attempt, p.max_attempts, p.checkpoint_json, p.ready_at_us"
                );
                claim_bind!(&sql, pool)
            }
            CatalogPool::Sqlite(pool) => {
                let sql = format!(
                    "UPDATE qdp_scheduler_partitions SET status = 'RUNNING', attempt = attempt + 1, lease_owner = $5, \
                     lease_epoch = lease_epoch + 1, lease_until_us = $6, heartbeat_at_us = $3, next_retry_at_us = NULL, \
                     started_at_us = COALESCE(started_at_us, $3), updated_at_us = $3 WHERE rowid IN \
                     (SELECT p.rowid FROM qdp_scheduler_partitions p WHERE {CLAIM_PRED}) \
                     RETURNING node_id, partition_key, lease_epoch, attempt, max_attempts, checkpoint_json, ready_at_us"
                );
                let mut tx = pool
                    .begin_with(qdp_catalog::codec::sqlite::BEGIN_WRITE)
                    .await?;
                let out = claim_bind!(&sql, &mut *tx);
                tx.commit().await?;
                out
            }
        };
        rows.into_iter()
            .map(|(nid, key, epoch, att, max_att, cp, ready)| {
                Ok(PartitionLease {
                    dag_id: dag_id.to_owned(),
                    run_id: run_id.to_owned(),
                    node_id: nid,
                    partition_key: key,
                    lease_owner: owner.to_owned(),
                    lease_epoch: epoch,
                    attempt: att.max(0) as u32,
                    max_attempts: max_att.max(1) as u32,
                    latest_checkpoint: serde_json::from_str(&cp)?,
                    ready_at: TimestampUs(ready),
                })
            })
            .collect()
    }

    pub async fn renew_lease(
        &self,
        lease: &PartitionLease,
        ttl: Duration,
        now_us: TimestampUs,
    ) -> Result<(), SchedulerError> {
        let until_us = now_us
            .0
            .saturating_add(ttl.as_micros().min(i64::MAX as u128) as i64);
        let sql = "UPDATE qdp_scheduler_partitions SET lease_until_us = $1, heartbeat_at_us = $2, updated_at_us = $2 \
                   WHERE dag_id = $3 AND run_id = $4 AND node_id = $5 AND partition_key = $6 AND status = 'RUNNING' AND lease_owner = $7 AND lease_epoch = $8";
        let rows = lease_exec!(self, lease, sql, until_us, now_us.0);
        if rows == 1 {
            Ok(())
        } else {
            Err(lease.lost_err())
        }
    }

    pub async fn save_checkpoint(
        &self,
        lease: &PartitionLease,
        cp: &serde_json::Value,
        now_us: TimestampUs,
    ) -> Result<(), SchedulerError> {
        let cp_json = serde_json::to_string(cp)?;
        let sql = "UPDATE qdp_scheduler_partitions SET checkpoint_json = $1, updated_at_us = $2 \
                   WHERE dag_id = $3 AND run_id = $4 AND node_id = $5 AND partition_key = $6 AND status = 'RUNNING' AND lease_owner = $7 AND lease_epoch = $8";
        let rows = lease_exec!(self, lease, sql, &cp_json, now_us.0);
        if rows == 1 {
            Ok(())
        } else {
            Err(lease.lost_err())
        }
    }

    pub async fn mark_succeeded(
        &self,
        lease: &PartitionLease,
        out: &PartitionOutcome,
        now_us: TimestampUs,
    ) -> Result<(), SchedulerError> {
        let cp_json = out
            .checkpoint
            .as_ref()
            .map(serde_json::to_string)
            .transpose()?;
        let sql = "UPDATE qdp_scheduler_partitions SET status = 'SUCCEEDED', checkpoint_json = COALESCE($1, checkpoint_json), \
                   output_snapshot_id = $2, rows_written = $3, lease_until_us = NULL, finished_at_us = $4, updated_at_us = $4 \
                   WHERE dag_id = $5 AND run_id = $6 AND node_id = $7 AND partition_key = $8 AND status = 'RUNNING' AND lease_owner = $9 AND lease_epoch = $10";
        let rows = lease_exec!(
            self,
            lease,
            sql,
            cp_json,
            out.output_snapshot_id,
            out.rows_written,
            now_us.0
        );
        if rows == 1 {
            Ok(())
        } else {
            Err(lease.lost_err())
        }
    }

    pub async fn mark_failed(
        &self,
        lease: &PartitionLease,
        err: &str,
        next_retry_at: Option<TimestampUs>,
        now_us: TimestampUs,
    ) -> Result<PartitionStatus, SchedulerError> {
        let sql = "UPDATE qdp_scheduler_partitions SET status = CASE WHEN attempt >= max_attempts THEN 'DEAD_LETTER' ELSE 'RETRY_WAIT' END, \
                   next_retry_at_us = CASE WHEN attempt >= max_attempts THEN NULL ELSE $1 END, last_error = $2, lease_until_us = NULL, \
                   finished_at_us = CASE WHEN attempt >= max_attempts THEN $3 ELSE NULL END, updated_at_us = $3 \
                   WHERE dag_id = $4 AND run_id = $5 AND node_id = $6 AND partition_key = $7 AND status = 'RUNNING' AND lease_owner = $8 AND lease_epoch = $9";
        let rows = lease_exec!(self, lease, sql, next_retry_at.map(|t| t.0), err, now_us.0);
        if rows != 1 {
            return Err(lease.lost_err());
        }
        Ok(if lease.attempt >= lease.max_attempts {
            PartitionStatus::DeadLetter
        } else {
            PartitionStatus::RetryWait
        })
    }

    pub async fn reap_exhausted_leases(
        &self,
        dag_id: &str,
        run_id: &str,
        now_us: TimestampUs,
    ) -> Result<u64, SchedulerError> {
        let reap_sql = "UPDATE qdp_scheduler_partitions SET status = 'DEAD_LETTER', lease_until_us = NULL, \
                        last_error = COALESCE(last_error, 'lease expired after max_attempts'), finished_at_us = $3, updated_at_us = $3 \
                        WHERE dag_id = $1 AND run_id = $2 AND status = 'RUNNING' AND lease_until_us < $3 AND attempt >= max_attempts";
        let cascade_sql = "UPDATE qdp_scheduler_partitions SET status = 'DEAD_LETTER', \
                           last_error = COALESCE(last_error, 'upstream dependency dead-lettered or missing'), \
                           finished_at_us = $3, updated_at_us = $3 \
                           WHERE dag_id = $1 AND run_id = $2 AND status = 'PENDING' AND EXISTS ( \
                           SELECT 1 FROM qdp_scheduler_partition_deps d LEFT JOIN qdp_scheduler_partitions u \
                           ON u.dag_id = d.dag_id AND u.run_id = d.run_id AND u.node_id = d.upstream_node AND u.partition_key = d.upstream_key \
                           WHERE d.dag_id = qdp_scheduler_partitions.dag_id AND d.run_id = qdp_scheduler_partitions.run_id \
                           AND d.downstream_node = qdp_scheduler_partitions.node_id AND d.downstream_key = qdp_scheduler_partitions.partition_key \
                           AND (u.status IS NULL OR u.status = 'DEAD_LETTER'))";
        macro_rules! exec3 {
            ($sql:expr) => {
                with_backend!(self, |pool| {
                    sqlx::query($sql)
                        .bind(dag_id)
                        .bind(run_id)
                        .bind(now_us.0)
                        .execute(pool)
                        .await?
                        .rows_affected()
                })
            };
        }
        let mut total = exec3!(reap_sql);
        while let n = exec3!(cascade_sql)
            && n > 0
        {
            total += n;
        }
        Ok(total)
    }

    pub async fn run_status_counts(
        &self,
        dag_id: &str,
        run_id: &str,
    ) -> Result<RunStatusCounts, SchedulerError> {
        let sql = "SELECT status, COUNT(*) FROM qdp_scheduler_partitions WHERE dag_id = $1 AND run_id = $2 GROUP BY status";
        let rows: Vec<(String, i64)> = with_backend!(self, |pool| {
            sqlx::query_as(sql)
                .bind(dag_id)
                .bind(run_id)
                .fetch_all(pool)
                .await?
        });
        let mut counts = RunStatusCounts::default();
        for (status, n) in rows {
            counts.total += n;
            match status.as_str() {
                "PENDING" => counts.pending += n,
                "RUNNING" => counts.running += n,
                "RETRY_WAIT" => counts.retry_wait += n,
                "SUCCEEDED" => counts.succeeded += n,
                "DEAD_LETTER" => counts.dead_letter += n,
                _ => {}
            }
        }
        Ok(counts)
    }

    pub async fn try_acquire_maintenance_lease(
        &self,
        table_fqn: &str,
        owner: &str,
        ttl: Duration,
        now_us: TimestampUs,
    ) -> Result<Option<i64>, SchedulerError> {
        if owner.trim().is_empty() || ttl.is_zero() {
            return Err(SchedulerError::InvalidLeaseConfig(
                "maintenance owner must be non-empty and ttl > 0".to_owned(),
            ));
        }
        let until_us = now_us
            .0
            .saturating_add(ttl.as_micros().min(i64::MAX as u128) as i64);
        let sql = "INSERT INTO qdp_scheduler_maintenance_leases (table_fqn, lease_owner, lease_epoch, lease_until_us, acquired_at_us, heartbeat_at_us) \
                   VALUES ($1, $2, 1, $3, $4, $4) ON CONFLICT (table_fqn) DO UPDATE SET lease_owner = excluded.lease_owner, \
                   lease_epoch = qdp_scheduler_maintenance_leases.lease_epoch + 1, lease_until_us = excluded.lease_until_us, \
                   acquired_at_us = excluded.acquired_at_us, heartbeat_at_us = excluded.heartbeat_at_us \
                   WHERE qdp_scheduler_maintenance_leases.lease_until_us < $4 RETURNING lease_epoch";
        Ok(with_backend!(self, |pool| {
            sqlx::query_scalar(sql)
                .bind(table_fqn)
                .bind(owner)
                .bind(until_us)
                .bind(now_us.0)
                .fetch_optional(pool)
                .await?
        }))
    }

    pub async fn renew_maintenance_lease(
        &self,
        table_fqn: &str,
        owner: &str,
        epoch: i64,
        ttl: Duration,
        now_us: TimestampUs,
    ) -> Result<bool, SchedulerError> {
        let sql = "UPDATE qdp_scheduler_maintenance_leases SET lease_until_us = $1, heartbeat_at_us = $2 \
                   WHERE table_fqn = $3 AND lease_owner = $4 AND lease_epoch = $5";
        let rows = with_backend!(self, |pool| {
            sqlx::query(sql)
                .bind(add_ttl(now_us, ttl))
                .bind(now_us.0)
                .bind(table_fqn)
                .bind(owner)
                .bind(epoch)
                .execute(pool)
                .await?
                .rows_affected()
        });
        Ok(rows == 1)
    }

    pub async fn release_maintenance_lease(
        &self,
        table_fqn: &str,
        owner: &str,
        epoch: i64,
        _now_us: TimestampUs,
    ) -> Result<bool, SchedulerError> {
        let sql = "UPDATE qdp_scheduler_maintenance_leases \
                   SET lease_until_us = $1 \
                   WHERE table_fqn = $2 AND lease_owner = $3 AND lease_epoch = $4";
        let rows = with_backend!(self, |pool| {
            sqlx::query(sql)
                .bind(i64::MIN)
                .bind(table_fqn)
                .bind(owner)
                .bind(epoch)
                .execute(pool)
                .await?
                .rows_affected()
        });
        Ok(rows == 1)
    }
}

fn add_ttl(now_us: TimestampUs, ttl: Duration) -> i64 {
    now_us
        .0
        .saturating_add(ttl.as_micros().min(i64::MAX as u128) as i64)
}
