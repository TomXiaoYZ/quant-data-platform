//! 表级健康监控：读 `table_commit_events` 判定新鲜度与行数突变，读 `main` 最近两个数据快照新增文件的
//! Manifest 列统计判定分布漂移。每次 [`HealthMonitor::evaluate`] 即一个评估周期（写 OTel 计数与告警日志）；
//! 只读查看用 [`HealthMonitor::inspect`]，不触碰进程级计数。

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::atomic::Ordering;
use std::time::Duration;

use iceberg::io::FileIO;
use iceberg::spec::{Datum, ManifestStatus, Operation, SnapshotRef, TableMetadata};
use iceberg::spec::{PrimitiveLiteral as L, PrimitiveType::Decimal};
use qdp_catalog::{CatalogStore, with_backend};
use serde::{Serialize, Serializer};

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
    /// 为空即监控当前 schema 的全部顶层列。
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
            && self.volume_drop_ratio > 0.0
            && self.volume_drop_ratio < 1.0
            && (0.0..=1.0).contains(&self.null_rate_delta)
            && ratio(self.volume_spike_ratio)
            && ratio(self.drift_range_ratio);
        ok.then_some(())
            .ok_or_else(|| QualityError::InvalidThreshold(format!("{self:?}")))
    }
}

/// 64 位 `snapshot_id` 以十进制字符串下发，浏览器 `JSON.parse` 不丢低位。
fn id_str<S: Serializer>(id: &i64, s: S) -> Result<S::Ok, S::Error> {
    s.collect_str(id)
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
        #[serde(serialize_with = "id_str")]
        snapshot_id: i64,
        added_rows: i64,
        baseline_rows: f64,
    },
    DistributionDrift {
        table_fqn: String,
        #[serde(serialize_with = "id_str")]
        snapshot_id: i64,
        column: String,
        metric: &'static str,
        baseline: f64,
        observed: f64,
    },
}

struct Event {
    snapshot_id: i64,
    parent: Option<i64>,
    operation: String,
    added_rows: i64,
    committed_us: i64,
}

#[derive(Clone)]
pub struct HealthMonitor {
    store: CatalogStore,
    io: Option<FileIO>,
}

/// 单个快照新增文件按列汇总：(行数, 空值数, 最小值, 最大值)。
type ColumnStats = BTreeMap<i32, (u64, u64, f64, f64)>;

fn main_lineage(meta: &TableMetadata) -> impl Iterator<Item = &SnapshotRef> {
    let parent = |s: &&SnapshotRef| meta.snapshot_by_id(s.parent_snapshot_id()?);
    std::iter::successors(meta.snapshot_for_ref("main"), parent)
}

/// `main` 祖先集合：保留快照之外沿持久化事件的父指针继续回溯，快照过期不抹掉发布史；
/// 被拒/丢弃分支的快照不在 `main` 父链上，仍被排除。
fn main_ancestors(meta: &TableMetadata, events: &[Event]) -> HashSet<i64> {
    let parents: HashMap<i64, Option<i64>> =
        events.iter().map(|e| (e.snapshot_id, e.parent)).collect();
    let mut set = HashSet::new();
    let mut next = None;
    for s in main_lineage(meta) {
        set.insert(s.snapshot_id());
        next = s.parent_snapshot_id();
    }
    while let Some(id) = next.filter(|id| set.insert(*id)) {
        next = parents.get(&id).copied().flatten();
    }
    set
}

fn as_f64(d: &Datum) -> Option<f64> {
    match (d.data_type(), d.literal()) {
        (Decimal { scale, .. }, L::Int128(v)) => Some(*v as f64 / 10f64.powi(*scale as i32)),
        (_, L::Int(v)) => Some(f64::from(*v)),
        (_, L::Long(v)) => Some(*v as f64),
        (_, L::Float(v)) => Some(f64::from(v.0)),
        (_, L::Double(v)) => Some(v.0),
        _ => None,
    }
}

impl HealthMonitor {
    /// 传入湖 I/O 即对 `main` 最近两个数据快照的新增文件启用分布漂移。
    pub fn new(store: CatalogStore, io: Option<FileIO>) -> Self {
        Self { store, io }
    }
    async fn events(&self, fqn: &str) -> Result<Vec<Event>, QualityError> {
        let sql = "SELECT snapshot_id, parent_snapshot_id, operation, added_rows, committed_at FROM table_commit_events \
                   WHERE table_fqn = $1 ORDER BY committed_at, event_id";
        with_backend!(self.store, |p, c| {
            let rows: Vec<(i64, Option<i64>, String, i64, c::Ts)> =
                sqlx::query_as(sql).bind(fqn).fetch_all(p).await?;
            rows.into_iter()
                .map(|(snapshot_id, parent, operation, added_rows, ts)| {
                    Ok(Event {
                        snapshot_id,
                        parent,
                        operation,
                        added_rows,
                        committed_us: c::from_ts(ts)?.0,
                    })
                })
                .collect()
        })
    }
    /// 一个评估周期：[`Self::inspect`] 的结果计入进程级 OTel 计数并逐条打告警日志。
    /// 只读查看（如 Web 接口）请用 `inspect`，否则每次查看都会重复累加同一告警。
    pub async fn evaluate(
        &self,
        policy: &HealthPolicy,
        now_us: i64,
        meta: Option<&TableMetadata>,
    ) -> Result<Vec<HealthAlert>, QualityError> {
        let alerts = self.inspect(policy, now_us, meta).await?;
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
    /// 纯只读评估，不写计数、不打日志。只统计改数据的提交（`replace` 维护不重置新鲜度）；
    /// 传入表元数据时再限定 `main` 祖先链（含已过期祖先），审计分支不计。
    pub async fn inspect(
        &self,
        policy: &HealthPolicy,
        now_us: i64,
        meta: Option<&TableMetadata>,
    ) -> Result<Vec<HealthAlert>, QualityError> {
        policy.validate()?;
        let fqn = policy.table_fqn.clone();
        let mut events = self.events(&fqn).await?;
        let main = meta.map(|m| main_ancestors(m, &events));
        let on_main = |id: &i64| main.as_ref().is_none_or(|m| m.contains(id));
        events.retain(|e| e.operation != "replace" && on_main(&e.snapshot_id));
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
        if let (Some(io), Some(meta)) = (&self.io, meta) {
            alerts.extend(Self::drift(io, meta, policy).await?);
        }
        Ok(alerts)
    }
    async fn added_stats(io: &FileIO, snap: &SnapshotRef) -> Result<ColumnStats, QualityError> {
        let mut out = ColumnStats::new();
        for mf in qdp_lake::manifest_files(io, snap).await? {
            if mf.added_snapshot_id != snap.snapshot_id() {
                continue;
            }
            for e in qdp_lake::manifest_entries(io, &mf).await? {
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
                    let num = |m: &HashMap<i32, Datum>| m.get(id).and_then(as_f64);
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
        io: &FileIO,
        meta: &TableMetadata,
        policy: &HealthPolicy,
    ) -> Result<Vec<HealthAlert>, QualityError> {
        // 比较最近两个改数据的快照：跳过 manifest 重写/compaction 等 Replace 快照。
        let mut data = main_lineage(meta).filter(|s| s.summary().operation != Operation::Replace);
        let (Some(head), Some(parent)) = (data.next(), data.next()) else {
            return Ok(Vec::new());
        };
        let (cur, base) = (
            Self::added_stats(io, head).await?,
            Self::added_stats(io, parent).await?,
        );
        let mut out = Vec::new();
        let (cols, all) = (&policy.drift_columns, policy.drift_columns.is_empty());
        let fields = meta.current_schema().as_struct().fields().iter();
        for f in fields.filter(|f| all || cols.contains(&f.name)) {
            let Some((c, b)) = cur.get(&f.id).zip(base.get(&f.id)) else {
                continue;
            };
            let rate = |s: &(u64, u64, f64, f64)| s.1 as f64 / s.0.max(1) as f64;
            let mut push = |metric, baseline, observed| {
                out.push(HealthAlert::DistributionDrift {
                    table_fqn: policy.table_fqn.clone(),
                    snapshot_id: head.snapshot_id(),
                    column: f.name.clone(),
                    metric,
                    baseline,
                    observed,
                })
            };
            if (rate(c) - rate(b)).abs() > policy.null_rate_delta {
                push("null_rate", rate(b), rate(c));
            }
            // 基线跨度为 0 时，扩到正跨度得 inf 判漂移；两批皆常量得 NaN、缺边界得 -inf，均不报。
            let (wc, wb) = (c.3 - c.2, b.3 - b.2);
            if wb >= 0.0
                && wc.is_finite()
                && (wc / wb > policy.drift_range_ratio || wc / wb < 1.0 / policy.drift_range_ratio)
            {
                push("range_width", wb, wc);
            }
        }
        Ok(out)
    }
}
#[test]
fn snapshot_id_serializes_as_exact_string() {
    let a = HealthAlert::VolumeAnomaly {
        table_fqn: "t".into(),
        direction: "drop",
        snapshot_id: (1 << 53) + 1,
        added_rows: 1,
        baseline_rows: 2.0,
    };
    let v = serde_json::to_value(&a).expect("json");
    assert_eq!(v["snapshot_id"], "9007199254740993");
    let mut p = HealthPolicy::new("t", Duration::from_secs(1));
    p.volume_drop_ratio = 0.0;
    assert!(p.validate().is_err(), "0 silently disables drop detection");
}
#[test]
fn decimal_bounds_are_scaled() {
    let d = Datum::decimal_from_str("-12.345").expect("decimal");
    assert_eq!(as_f64(&d), Some(-12.345));
}
