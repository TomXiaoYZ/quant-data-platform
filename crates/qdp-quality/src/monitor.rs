//! 表级健康监控：读 `table_commit_events` 判定新鲜度与行数突变，读 `main` 头/父快照新增文件的
//! Manifest 列统计判定分布漂移。每次 [`HealthMonitor::evaluate`] 即一个评估周期。

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::atomic::Ordering;
use std::time::Duration;

use iceberg::spec::{Datum, ManifestStatus, PrimitiveLiteral, SnapshotRef, TableMetadata};
use qdp_catalog::{CatalogStore, with_backend};
use qdp_lake::SqlLakeCommitter;
use serde::Serialize;

use crate::{QualityError, QualityMetrics};

#[derive(Debug, Clone, Serialize)]
pub struct HealthPolicy {
    pub table_fqn: String,
    pub freshness_sla_us: i64,
    /// 行数基线取最近多少次 append（不含最新一次）。
    pub volume_window: usize,
    /// 最新 append 行数低于 / 高于 `基线 × ratio` 即骤降 / 激增。
    pub volume_drop_ratio: f64,
    pub volume_spike_ratio: f64,
    pub drift_columns: Vec<String>,
    /// 空值率绝对变化上限（0..1）。
    pub null_rate_delta: f64,
    /// 上下界跨度相对父快照放大或缩小超过该倍数即漂移。
    pub drift_range_ratio: f64,
}

impl HealthPolicy {
    pub fn new(table_fqn: impl Into<String>, freshness_sla: Duration) -> Self {
        Self {
            table_fqn: table_fqn.into(),
            freshness_sla_us: i64::try_from(freshness_sla.as_micros()).unwrap_or(i64::MAX),
            volume_window: 8,
            volume_drop_ratio: 0.5,
            volume_spike_ratio: 4.0,
            drift_columns: Vec::new(),
            null_rate_delta: 0.2,
            drift_range_ratio: 3.0,
        }
    }
    /// 外部边界 ①：阈值合法性。
    pub fn validate(&self) -> Result<(), QualityError> {
        let ratio = |r: f64| r.is_finite() && r > 1.0;
        let ok = self.freshness_sla_us > 0
            && self.volume_window > 0
            && (0.0..1.0).contains(&self.volume_drop_ratio)
            && (0.0..=1.0).contains(&self.null_rate_delta)
            && ratio(self.volume_spike_ratio)
            && ratio(self.drift_range_ratio);
        ok.then_some(())
            .ok_or_else(|| QualityError::InvalidThreshold(format!("{self:?}")))
    }
}

#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(tag = "kind")]
pub enum HealthAlert {
    FreshnessBreach {
        table_fqn: String,
        last_commit_us: Option<i64>,
        lag_us: Option<i64>,
        sla_us: i64,
    },
    /// 最新 append 行数相对基线骤降（`direction = "drop"`）或激增（`"spike"`）。
    VolumeAnomaly {
        table_fqn: String,
        direction: &'static str,
        snapshot_id: i64,
        added_rows: i64,
        baseline_rows: f64,
    },
    DistributionDrift {
        table_fqn: String,
        snapshot_id: i64,
        column: String,
        metric: &'static str,
        baseline: f64,
        observed: f64,
    },
}

struct Event {
    snapshot_id: i64,
    operation: String,
    added_rows: i64,
    committed_us: i64,
}

#[derive(Clone)]
pub struct HealthMonitor {
    store: CatalogStore,
    lake: Option<SqlLakeCommitter>,
}

/// 单个快照新增文件按列汇总：(行数, 空值数, 最小值, 最大值)。
type ColumnStats = BTreeMap<i32, (u64, u64, f64, f64)>;

fn as_f64(l: &PrimitiveLiteral) -> Option<f64> {
    match l {
        PrimitiveLiteral::Int(v) => Some(f64::from(*v)),
        PrimitiveLiteral::Long(v) => Some(*v as f64),
        PrimitiveLiteral::Float(v) => Some(f64::from(v.0)),
        PrimitiveLiteral::Double(v) => Some(v.0),
        _ => None,
    }
}

impl HealthMonitor {
    pub fn new(store: CatalogStore) -> Self {
        Self { store, lake: None }
    }
    /// 接入湖后对 `main` 头与父快照新增文件启用分布漂移。
    pub fn with_lake(mut self, lake: SqlLakeCommitter) -> Self {
        self.lake = Some(lake);
        self
    }
    async fn events(&self, fqn: &str) -> Result<Vec<Event>, QualityError> {
        let sql = "SELECT snapshot_id, operation, added_rows, committed_at FROM table_commit_events \
                   WHERE table_fqn = $1 ORDER BY committed_at, event_id";
        with_backend!(self.store, |p, c| {
            let rows: Vec<(i64, String, i64, c::Ts)> =
                sqlx::query_as(sql).bind(fqn).fetch_all(p).await?;
            rows.into_iter()
                .map(|(snapshot_id, operation, added_rows, ts)| {
                    Ok(Event {
                        snapshot_id,
                        operation,
                        added_rows,
                        committed_us: c::from_ts(ts)?.0,
                    })
                })
                .collect()
        })
    }
    /// 传入表元数据时只统计 `main` 祖先链上的提交：丢弃的审计分支不刷新新鲜度与行数基线。
    pub async fn evaluate(
        &self,
        policy: &HealthPolicy,
        now_us: i64,
        meta: Option<&TableMetadata>,
    ) -> Result<Vec<HealthAlert>, QualityError> {
        policy.validate()?;
        let fqn = policy.table_fqn.clone();
        let mut events = self.events(&fqn).await?;
        if let Some(meta) = meta {
            let parent = |s: &&SnapshotRef| meta.snapshot_by_id(s.parent_snapshot_id()?);
            let main: HashSet<i64> = std::iter::successors(meta.snapshot_for_ref("main"), parent)
                .map(|s| s.snapshot_id())
                .collect();
            events.retain(|e| main.contains(&e.snapshot_id));
        }
        let mut alerts = Vec::new();
        let last = events.last().map(|e| e.committed_us);
        let lag = last.map(|t| now_us - t);
        if lag.is_none_or(|l| l > policy.freshness_sla_us) {
            alerts.push(HealthAlert::FreshnessBreach {
                table_fqn: fqn.clone(),
                last_commit_us: last,
                lag_us: lag,
                sla_us: policy.freshness_sla_us,
            });
        }
        let appends: Vec<&Event> = events.iter().filter(|e| e.operation == "append").collect();
        if let Some((latest, prior)) = appends.split_last()
            && !prior.is_empty()
        {
            let window = &prior[prior.len().saturating_sub(policy.volume_window)..];
            let baseline =
                window.iter().map(|e| e.added_rows as f64).sum::<f64>() / window.len() as f64;
            let r = latest.added_rows as f64 / baseline;
            let direction = (r < policy.volume_drop_ratio).then_some("drop");
            if baseline > 0.0
                && let Some(direction) =
                    direction.or((r > policy.volume_spike_ratio).then_some("spike"))
            {
                alerts.push(HealthAlert::VolumeAnomaly {
                    table_fqn: fqn.clone(),
                    direction,
                    snapshot_id: latest.snapshot_id,
                    added_rows: latest.added_rows,
                    baseline_rows: baseline,
                });
            }
        }
        if let (Some(lake), Some(meta)) = (&self.lake, meta)
            && !policy.drift_columns.is_empty()
        {
            alerts.extend(self.drift(lake, meta, policy).await?);
        }
        let m = QualityMetrics::global();
        for a in &alerts {
            let counter = match a {
                HealthAlert::FreshnessBreach { .. } => &m.freshness,
                HealthAlert::VolumeAnomaly { .. } => &m.volume,
                HealthAlert::DistributionDrift { .. } => &m.drift,
            };
            counter.fetch_add(1, Ordering::Relaxed);
            tracing::warn!(target: "qdp.quality", alert = ?a, "table health alert");
        }
        Ok(alerts)
    }
    async fn added_stats(
        lake: &SqlLakeCommitter,
        meta: &TableMetadata,
        snapshot_id: i64,
    ) -> Result<ColumnStats, QualityError> {
        let mut out = ColumnStats::new();
        let Some(snap) = meta.snapshot_by_id(snapshot_id) else {
            return Ok(out);
        };
        for mf in qdp_lake::manifest_files(lake.file_io(), snap).await? {
            if mf.added_snapshot_id != snapshot_id {
                continue;
            }
            for e in qdp_lake::manifest_entries(lake.file_io(), &mf).await? {
                if e.status() != ManifestStatus::Added {
                    continue;
                }
                let f = e.data_file();
                // 行数与空值数独立于上下界累计：整列全空的文件没有边界，但必须计入空值率。
                let ids: HashSet<&i32> = f
                    .null_value_counts()
                    .keys()
                    .chain(f.lower_bounds().keys())
                    .collect();
                for id in ids {
                    let num = |m: &HashMap<i32, Datum>| m.get(id).and_then(|d| as_f64(d.literal()));
                    let nulls = f.null_value_counts().get(id).copied().unwrap_or_default();
                    let s = out
                        .entry(*id)
                        .or_insert((0, 0, f64::INFINITY, f64::NEG_INFINITY));
                    let lo = num(f.lower_bounds()).unwrap_or(f64::INFINITY);
                    let hi = num(f.upper_bounds()).unwrap_or(f64::NEG_INFINITY);
                    *s = (
                        s.0 + f.record_count(),
                        s.1 + nulls,
                        s.2.min(lo),
                        s.3.max(hi),
                    );
                }
            }
        }
        Ok(out)
    }
    async fn drift(
        &self,
        lake: &SqlLakeCommitter,
        meta: &TableMetadata,
        policy: &HealthPolicy,
    ) -> Result<Vec<HealthAlert>, QualityError> {
        let head = meta.snapshot_for_ref("main");
        let Some((head, parent)) = head.and_then(|h| Some((h, h.parent_snapshot_id()?))) else {
            return Ok(Vec::new());
        };
        let cur = Self::added_stats(lake, meta, head.snapshot_id()).await?;
        let base = Self::added_stats(lake, meta, parent).await?;
        let schema = meta.current_schema();
        let mut out = Vec::new();
        for col in &policy.drift_columns {
            let id = schema.field_id_by_name(col);
            let Some((c, b)) = id.and_then(|id| Some((cur.get(&id)?, base.get(&id)?))) else {
                continue;
            };
            let rate = |s: &(u64, u64, f64, f64)| s.1 as f64 / s.0.max(1) as f64;
            let mut push = |metric, baseline, observed| {
                out.push(HealthAlert::DistributionDrift {
                    table_fqn: policy.table_fqn.clone(),
                    snapshot_id: head.snapshot_id(),
                    column: col.clone(),
                    metric,
                    baseline,
                    observed,
                })
            };
            if (rate(c) - rate(b)).abs() > policy.null_rate_delta {
                push("null_rate", rate(b), rate(c));
            }
            let (wc, wb) = (c.3 - c.2, b.3 - b.2);
            if wb > 0.0
                && wc.is_finite()
                && (wc / wb > policy.drift_range_ratio || wc / wb < 1.0 / policy.drift_range_ratio)
            {
                push("range_width", wb, wc);
            }
        }
        Ok(out)
    }
}
