//! `/lineage/graph` 与 `/quality/health`：只返回调用方可见的表（Open/Metered，鉴权后含 Protected）。
//! 不可见表与无主表连同经过它们的所有边在服务端剔除，计数只按可见集合重算（fail-closed）。
//! 只读接口用 `HealthMonitor::inspect`，从不读写进程级 `QualityMetrics`（跨表共享，会成侧信道）。

use axum::Json;
use axum::extract::{Query, State};
use axum::http::HeaderMap;
use chrono::Utc;
use qdp_catalog::iceberg::spec::TableMetadata;
use qdp_catalog::with_backend;
use qdp_quality::{HealthAlert, HealthMonitor, HealthPolicy, QUALITY_GATE_RELATION};
use serde::Deserialize;
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::time::Duration;

use crate::ops::{OpsError, WebOpsState};

pub const DEFAULT_SLA_HOURS: u64 = 26;
pub const MAX_SLA_HOURS: u64 = 720;

#[derive(Deserialize, Default)]
pub(crate) struct HealthQuery {
    pub sla_hours: Option<u64>,
}

/// 外部边界 ③：新鲜度 SLA 小时数。
fn sla(q: &HealthQuery) -> Result<Duration, OpsError> {
    let h = q.sla_hours.unwrap_or(DEFAULT_SLA_HOURS);
    (1..=MAX_SLA_HOURS)
        .contains(&h)
        .then(|| Duration::from_secs(h * 3600))
        .ok_or_else(|| OpsError::BadRequest(format!("sla_hours 1..={MAX_SLA_HOURS}")))
}

/// 规范化 FQN -> (访问级别, Owner)。同一规范名下只要有一条登记不可见即整体隐藏。
async fn visible_tables(
    st: &WebOpsState,
    hdrs: &HeaderMap,
) -> Result<BTreeMap<String, (&'static str, String)>, OpsError> {
    let auth = st.auth_opt(hdrs)?.is_some();
    let (mut vis, mut hidden) = (BTreeMap::new(), BTreeSet::new());
    for o in st.owner_map().await?.into_values() {
        let key = st.norm_fqn(&o.table_fqn);
        if WebOpsState::is_visible(Some(&o), auth) {
            vis.insert(key, (o.access_class.as_str(), o.table_owner));
        } else {
            hidden.insert(key);
        }
    }
    vis.retain(|k, _| !hidden.contains(k));
    Ok(vis)
}

type Metrics = BTreeMap<&'static str, u64>;

/// 每张可见表一行健康状态，外加只按可见表汇总的质量计数（WAP 结论取持久化的质量报告）。
async fn table_health(
    st: &WebOpsState,
    vis: &BTreeMap<String, (&'static str, String)>,
    sla: Duration,
) -> Result<(Vec<Value>, Metrics), OpsError> {
    type S = String;
    type Rows = (Vec<(S,)>, Vec<(S, S)>, Vec<(S, S, S)>);
    let (raw_fqns, gates, locs): Rows = with_backend!(&st.store, |p| {
        let a = sqlx::query_as("SELECT DISTINCT table_fqn FROM table_commit_events")
            .fetch_all(p)
            .await
            .map_err(OpsError::internal)?;
        let b = sqlx::query_as(
            "SELECT dst_id, CAST(metadata_json AS TEXT) FROM lineage_edges \
             WHERE relation = $1 AND dst_kind = 'table' ORDER BY edge_id",
        )
        .bind(QUALITY_GATE_RELATION)
        .fetch_all(p)
        .await
        .map_err(OpsError::internal)?;
        let c = sqlx::query_as(
            "SELECT table_namespace, table_name, metadata_location FROM iceberg_tables \
             WHERE catalog_name = $1 AND metadata_location IS NOT NULL",
        )
        .bind(&st.catalog_name)
        .fetch_all(p)
        .await
        .map_err(OpsError::internal)?;
        (a, b, c)
    });
    let mut commit_fqn: HashMap<String, String> = HashMap::new();
    for (raw,) in raw_fqns {
        commit_fqn.entry(st.norm_fqn(&raw)).or_insert(raw);
    }
    let mut metrics: Metrics = [
        "qdp_quality_wap_published_total",
        "qdp_quality_wap_rejected_total",
        "qdp_quality_freshness_breach_total",
        "qdp_quality_volume_anomaly_total",
        "qdp_quality_drift_alert_total",
    ]
    .map(|k| (k, 0))
    .into();
    let mut last_ff = 0;
    let mut tally = |k: &'static str, n: u64| *metrics.entry(k).or_default() += n;
    let mut latest: HashMap<String, Value> = HashMap::new();
    for (dst, m) in gates {
        let report: Value = serde_json::from_str(&m).unwrap_or(Value::Null);
        let key = st.norm_fqn(&dst);
        if vis.contains_key(&key) {
            let ok = report["verdict"] == "published";
            tally("qdp_quality_wap_published_total", u64::from(ok));
            tally("qdp_quality_wap_rejected_total", u64::from(!ok));
            if ok {
                last_ff = report["fast_forward_us"].as_u64().unwrap_or(last_ff);
            }
        }
        latest.insert(key, report);
    }
    let locs: HashMap<String, String> = locs
        .into_iter()
        .map(|(ns, name, loc)| (st.norm_fqn(&format!("{ns}.{name}")), loc))
        .collect();
    let rd = &st.resolver;
    let monitor = HealthMonitor::new(st.store.clone(), Some(rd.file_io()));
    let now_us = Utc::now().timestamp_micros();
    let mut out = Vec::with_capacity(vis.len());
    for (id, (access_class, owner)) in vis {
        let raw = commit_fqn.get(id).cloned().unwrap_or_else(|| id.clone());
        // 只统计 `main` 祖先链（审计分支不刷新新鲜度与行数基线），并对全部顶层列做分布漂移。
        // 单表元数据不可读只降级该表（不评估、标 `inspection_error`），不拖垮整页。
        let meta: Result<Option<TableMetadata>, ()> = match locs.get(id) {
            Some(loc) => match rd.read_bytes(loc).await {
                Ok(bytes) => serde_json::from_slice(&bytes).map(Some).map_err(drop),
                Err(_) => Err(()),
            },
            None => Ok(None),
        };
        let alerts: Vec<HealthAlert> = match &meta {
            Ok(meta) => monitor
                .inspect(&HealthPolicy::new(raw, sla), now_us, meta.as_ref())
                .await
                .map_err(OpsError::internal)?,
            Err(()) => Vec::new(),
        };
        for a in &alerts {
            tally(
                match a {
                    HealthAlert::FreshnessBreach { .. } => "qdp_quality_freshness_breach_total",
                    HealthAlert::VolumeAnomaly { .. } => "qdp_quality_volume_anomaly_total",
                    HealthAlert::DistributionDrift { .. } => "qdp_quality_drift_alert_total",
                },
                1,
            );
        }
        let inspection_error = meta.is_err().then_some("metadata_unavailable");
        let gate = latest.get(id).map(|r| {
            let failed: Vec<&str> = r["results"]
                .as_array()
                .into_iter()
                .flatten()
                // 与 `RuleResult::blocks` 同口径：断言失败与断言出错都阻断。
                .filter(|x| matches!(x["status"].as_str(), Some("failed" | "error")))
                .filter_map(|x| x["rule_name"].as_str())
                .collect();
            json!({
                "verdict": r["verdict"].as_str().unwrap_or("unknown"),
                "run_id": r["run_id"].as_str(),
                "fast_forward_us": r["fast_forward_us"].as_u64(),
                "failed_rules": failed,
            })
        });
        let blocked = gate.as_ref().is_some_and(|g| g["verdict"] != "published");
        let status = match (blocked, alerts.is_empty() && inspection_error.is_none()) {
            (true, _) => "blocked",
            (_, true) => "healthy",
            _ => "degraded",
        };
        out.push(json!({
            "id": id, "access_class": access_class, "owner": owner, "status": status,
            "quality_gate": gate, "alerts": alerts, "inspection_error": inspection_error,
        }));
    }
    metrics.insert("qdp_quality_last_fast_forward_us", last_ff);
    Ok((out, metrics))
}

pub(crate) async fn quality_health(
    State(st): State<WebOpsState>,
    hdrs: HeaderMap,
    Query(q): Query<HealthQuery>,
) -> Result<Json<Value>, OpsError> {
    let sla = sla(&q)?;
    let vis = visible_tables(&st, &hdrs).await?;
    let (tables, metrics) = table_health(&st, &vis, sla).await?;
    Ok(Json(json!({
        "sla_hours": sla.as_secs() / 3600,
        "table_count": tables.len(),
        "tables": tables,
        "metrics": metrics,
    })))
}

pub(crate) async fn lineage_graph(
    State(st): State<WebOpsState>,
    hdrs: HeaderMap,
    Query(q): Query<HealthQuery>,
) -> Result<Json<Value>, OpsError> {
    let sla = sla(&q)?;
    let vis = visible_tables(&st, &hdrs).await?;
    let rows: Vec<(String, String, String)> = with_backend!(&st.store, |p| {
        sqlx::query_as(
            "SELECT src_id, dst_id, relation FROM lineage_edges \
             WHERE src_kind = 'table' AND dst_kind = 'table'",
        )
        .fetch_all(p)
        .await
        .map_err(OpsError::internal)?
    });
    let edges: BTreeSet<(String, String, String)> = rows
        .into_iter()
        .map(|(s, d, r)| (st.norm_fqn(&s), st.norm_fqn(&d), r))
        .filter(|(s, d, _)| s != d && vis.contains_key(s) && vis.contains_key(d))
        .collect();
    let (nodes, _) = table_health(&st, &vis, sla).await?;
    let edges: Vec<Value> = edges
        .into_iter()
        .map(|(s, d, r)| json!({ "src": s, "dst": d, "relation": r }))
        .collect();
    Ok(Json(json!({
        "node_count": nodes.len(),
        "edge_count": edges.len(),
        "nodes": nodes,
        "edges": edges,
    })))
}
