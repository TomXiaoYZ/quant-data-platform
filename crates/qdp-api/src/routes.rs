//! Control-plane REST routes: catalog, lineage, streams/WAL lag, table maintenance, and probes.

use axum::Json;
use axum::extract::{Path, Query as Q, State};
use axum::http::{HeaderMap as H, StatusCode};
use axum::response::{IntoResponse, Response};
use chrono::Utc;
use qdp_catalog::iceberg::spec::TableMetadata;
use qdp_catalog::{
    AccessClass, LineageDirection, LineageNode, MAX_LINEAGE_NODES, StreamTableSpec, TableOwner,
    wal_high_watermark, with_backend,
};
use qdp_core::TimestampUs;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::str::FromStr;
use uuid::Uuid;

use crate::{
    ApiError as E, DEFAULT_PAGE_LIMIT, MAX_PAGE_LIMIT, PlatformState, sql_all, validate_limit,
    validate_text,
};

type R<T> = Result<T, E>;
type S = State<PlatformState>;
type Jr = R<Json<Value>>;
type WalRow = (String, String, i64, i64, i64, i64, Option<i64>);
type WmRow<T> = (
    String,
    String,
    String,
    Option<T>,
    String,
    i32,
    i32,
    i32,
    Option<String>,
    T,
);
type EvRow<T> = (
    i64,
    String,
    i64,
    Option<i64>,
    String,
    String,
    i64,
    i64,
    i64,
    i32,
    T,
);

#[derive(Deserialize, Default)]
pub(crate) struct Qp {
    pub namespace: Option<String>,
    pub q: Option<String>,
    pub access_class: Option<String>,
    pub venue: Option<String>,
    pub symbol: Option<String>,
    pub state: Option<String>,
    pub table_fqn: Option<String>,
    pub operation: Option<String>,
    pub workspace_id: Option<String>,
    pub node_kind: Option<String>,
    pub node_id: Option<String>,
    pub direction: Option<String>,
    pub max_depth: Option<i32>,
    pub max_nodes: Option<usize>,
    pub limit: Option<usize>,
}

#[derive(Default, Serialize)]
pub(crate) struct WalBacklog {
    pub table_fqn: String,
    pub active_segments: i64,
    pub active_rows: i64,
    pub active_bytes: i64,
    pub max_seq: i64,
    pub compacted_segments: i64,
    pub latest_committed_snapshot_id: Option<i64>,
}

macro_rules! qp_route {
    ($fn_name:ident, $target:ident) => {
        pub(crate) async fn $fn_name(State(st): S, h: H, Q(q): Q<Qp>) -> Jr {
            Ok(Json($target(&st, st.auth_opt(&h)?.is_some(), &q).await?))
        }
    };
}
qp_route!(list_tables, query_visible_tables);
qp_route!(trace_lineage, query_lineage);
qp_route!(list_streams, query_streams);
qp_route!(list_commit_events, query_commits);

fn ot<'a>(k: &str, v: &'a Option<String>) -> R<Option<&'a str>> {
    v.as_deref().map(|s| validate_text(k, s)).transpose()
}
fn lim(v: Option<usize>) -> R<usize> {
    validate_limit(v, DEFAULT_PAGE_LIMIT, MAX_PAGE_LIMIT)
}

pub(crate) async fn healthz(State(st): S) -> Json<Value> {
    let mut roles = Vec::new();
    for (k, h) in st.health.snapshot() {
        if h.active {
            roles.push(k);
        }
    }
    Json(json!({ "status": "ok", "roles": roles }))
}

pub(crate) async fn readyz(State(st): S) -> Response {
    let db = with_backend!(&st.store, |p| {
        sqlx::query_scalar::<_, i32>("SELECT 1")
            .fetch_one(p)
            .await
            .is_ok()
    });
    let roles = st.health.snapshot();
    let (mut ok, mut exts) = (
        db && roles.values().all(|r| !r.active || r.healthy),
        BTreeMap::new(),
    );
    for e in st.extensions.iter() {
        let h = e.health_check().await;
        ok &= h.healthy;
        exts.insert(e.name().to_owned(), h);
    }
    let (code, status) = if ok {
        (StatusCode::OK, "ready")
    } else {
        (StatusCode::SERVICE_UNAVAILABLE, "not_ready")
    };
    let db_j = json!({ "backend": st.store.backend_name(), "ok": db });
    let body = json!({ "status": status, "database": db_j, "roles": roles, "extensions": exts });
    (code, Json(body)).into_response()
}

pub(crate) async fn list_namespaces(State(st): S, h: H, Q(q): Q<Qp>) -> Jr {
    let (auth, n) = (st.auth_opt(&h)?.is_some(), lim(q.limit)?);
    let sql = "SELECT DISTINCT ns FROM (SELECT table_namespace AS ns FROM iceberg_tables WHERE catalog_name=$1 UNION SELECT namespace AS ns FROM iceberg_namespace_properties WHERE catalog_name=$1) AS t ORDER BY 1";
    let all_ns: Vec<(String,)> = sql_all!(&st.store, sql, &st.config.catalog_name);
    let (owners, tbls) = (st.owner_map().await?, load_table_rows(&st).await?);
    let (mut has_tbl, mut has_vis) = (BTreeSet::new(), BTreeSet::new());
    for (ns, name, _) in tbls {
        has_tbl.insert(ns.clone());
        if PlatformState::is_visible(st.owner_of(&owners, &ns, &name), auth) {
            has_vis.insert(ns);
        }
    }
    let mut ns: Vec<_> = all_ns
        .into_iter()
        .map(|(x,)| x)
        .filter(|ns| !has_tbl.contains(ns) || has_vis.contains(ns))
        .collect();
    let total = ns.len();
    ns.truncate(n);
    Ok(Json(
        json!({ "catalog_name": st.config.catalog_name, "namespaces": ns, "total": total }),
    ))
}

pub(crate) async fn search_tables(State(st): S, h: H, Q(q): Q<Qp>) -> Jr {
    let needle = validate_text("q", q.q.as_deref().unwrap_or(""))?.to_owned();
    let mut v = query_visible_tables(&st, st.auth_opt(&h)?.is_some(), &q).await?;
    if let Some(o) = v.as_object_mut() {
        o.insert("query".into(), json!(needle));
    }
    Ok(Json(v))
}

pub(crate) async fn get_table(State(st): S, h: H, Path(fqn): Path<String>) -> Jr {
    let (d, _) = query_table_detail(&st, st.auth_opt(&h)?.is_some(), &fqn).await?;
    Ok(Json(d))
}

pub(crate) async fn get_table_snapshots(State(st): S, h: H, Path(fqn): Path<String>) -> Jr {
    let (d, s) = query_table_detail(&st, st.auth_opt(&h)?.is_some(), &fqn).await?;
    let v = json!({ "table_fqn": d["table_fqn"], "current_snapshot_id": d["current_snapshot_id"], "snapshots": s });
    Ok(Json(v))
}

pub(crate) async fn load_table_rows(st: &PlatformState) -> R<Vec<(String, String, String)>> {
    let sql = "SELECT table_namespace, table_name, metadata_location FROM iceberg_tables WHERE catalog_name=$1 AND metadata_location IS NOT NULL AND TRIM(metadata_location)<>'' AND (iceberg_type IS NULL OR UPPER(iceberg_type)='TABLE') ORDER BY 1, 2";
    Ok(sql_all!(&st.store, sql, &st.config.catalog_name))
}

pub(crate) async fn read_meta(st: &PlatformState, loc: &str) -> R<TableMetadata> {
    let bytes = st.resolver.read_bytes(loc).await.map_err(E::internal)?;
    serde_json::from_slice(&bytes).map_err(E::internal)
}

pub(crate) async fn query_visible_tables(st: &PlatformState, auth: bool, q: &Qp) -> R<Value> {
    let (n, ns_f) = (lim(q.limit)?, ot("namespace", &q.namespace)?);
    let q_f = ot("q", &q.q)?.map(str::to_ascii_lowercase);
    let cls_f = match ot("access_class", &q.access_class)? {
        Some(v) => {
            Some(AccessClass::from_str(v).map_err(|_| E::BadRequest("bad access_class".into()))?)
        }
        None => None,
    };
    let (owners, mut out) = (st.owner_map().await?, Vec::new());
    for (ns, name, _) in load_table_rows(st).await? {
        if ns_f.is_some_and(|t| ns != t) {
            continue;
        }
        let own = st.owner_of(&owners, &ns, &name);
        let Some(o) = own.filter(|o| PlatformState::is_visible(Some(o), auth)) else {
            continue;
        };
        if cls_f.is_some_and(|c| o.access_class != c) {
            continue;
        }
        let fqn = format!("{}.{ns}.{name}", st.config.catalog_name);
        if let Some(ref s) = q_f {
            let hay = format!("{fqn} {} {}", o.table_owner, o.license_class.as_str());
            if !hay.to_ascii_lowercase().contains(s) {
                continue;
            }
        }
        out.push(json!({ "table_fqn": fqn, "catalog_name": st.config.catalog_name, "namespace": ns, "table_name": name, "table_owner": o.table_owner, "access_class": o.access_class.as_str(), "pit_time_col": o.pit_time_col, "license_class": o.license_class.as_str() }));
    }
    let total = out.len();
    out.truncate(n);
    Ok(json!({ "tables": out, "total": total }))
}

pub(crate) async fn query_table_detail(
    st: &PlatformState,
    auth: bool,
    raw: &str,
) -> R<(Value, Vec<Value>)> {
    let (ns, name) = st.parse_fqn(raw)?;
    let cat = &st.config.catalog_name;
    let nf = || E::NotFound(format!("Table not found: {raw}"));
    let owners = st.owner_map().await?;
    let own = st.owner_of(&owners, &ns, &name);
    let Some(o) = own.filter(|o| PlatformState::is_visible(Some(o), auth)) else {
        return Err(nf());
    };
    let sql = "SELECT metadata_location FROM iceberg_tables WHERE catalog_name=$1 AND table_namespace=$2 AND table_name=$3 AND (iceberg_type IS NULL OR UPPER(iceberg_type)='TABLE')";
    let loc: Vec<(Option<String>,)> = sql_all!(&st.store, sql, cat, &ns, &name);
    let meta_loc = loc.into_iter().next().and_then(|(m,)| m);
    let Some(meta_loc) = meta_loc.filter(|s| !s.trim().is_empty()) else {
        return Err(nf());
    };
    let meta = read_meta(st, &meta_loc).await?;
    let schema: Vec<_> = meta.current_schema().as_struct().fields().iter().map(|f| json!({ "id": f.id, "name": f.name, "field_type": f.field_type.to_string(), "required": f.required })).collect();
    let mut snaps: Vec<_> = meta.snapshots().map(|s| {
        let op = format!("{:?}", s.summary().operation).to_ascii_lowercase();
        let v = json!({ "snapshot_id": s.snapshot_id(), "parent_snapshot_id": s.parent_snapshot_id(), "sequence_number": s.sequence_number(), "timestamp_ms": s.timestamp_ms(), "operation": op, "wal_high_watermark": wal_high_watermark(Some(s)), "summary": s.summary().additional_properties });
        (s.timestamp_ms(), s.snapshot_id(), v)
    }).collect();
    snaps.sort_by(|a, b| b.0.cmp(&a.0).then(b.1.cmp(&a.1)));
    let snapshots: Vec<_> = snaps.into_iter().map(|(_, _, v)| v).collect();
    let is_stream = StreamTableSpec::from_properties(meta.properties()).is_some();
    let detail = json!({ "table_fqn": format!("{cat}.{ns}.{name}"), "catalog_name": cat, "namespace": ns, "table_name": name, "table_owner": o.table_owner, "access_class": o.access_class.as_str(), "pit_time_col": o.pit_time_col, "license_class": o.license_class.as_str(), "current_snapshot_id": meta.current_snapshot_id(), "snapshot_count": snapshots.len(), "is_stream_table": is_stream, "schema": schema, "properties": meta.properties() });
    Ok((detail, snapshots))
}

pub(crate) async fn query_lineage(st: &PlatformState, auth: bool, q: &Qp) -> R<Value> {
    let ws = match ot("workspace_id", &q.workspace_id)? {
        Some(r) => Uuid::parse_str(r).map_err(|_| E::BadRequest("invalid workspace_id".into()))?,
        None => st.config.default_workspace_id,
    };
    let kind = validate_text("node_kind", q.node_kind.as_deref().unwrap_or(""))?;
    let id = validate_text("node_id", q.node_id.as_deref().unwrap_or(""))?;
    let (dir, depth) = (
        q.direction.as_deref().unwrap_or("both").trim(),
        q.max_depth.unwrap_or(5),
    );
    if !matches!(dir, "upstream" | "downstream" | "both") || !(1..=32).contains(&depth) {
        return Err(E::BadRequest("invalid lineage params".into()));
    }
    let (max_n, owners) = (
        validate_limit(q.max_nodes, 1_000, MAX_LINEAGE_NODES)?,
        st.owner_map().await?,
    );
    if kind == "table" && !PlatformState::is_visible(st.owner_fqn(&owners, id), auth) {
        return Err(E::NotFound(format!("Table not found: {id}")));
    }
    let start = LineageNode::new(kind, id);
    let mut out =
        json!({ "workspace_id": ws, "root": { "kind": kind, "id": id }, "direction": dir });
    if let Some(obj) = out.as_object_mut() {
        for (k, d) in [
            ("upstream", LineageDirection::Upstream),
            ("downstream", LineageDirection::Downstream),
        ] {
            if dir != k && dir != "both" {
                continue;
            }
            let tr = st
                .store
                .trace_lineage(ws, &start, d, depth, max_n)
                .await
                .map_err(E::internal)?;
            let hops: Vec<_> = tr
                .hops
                .into_iter()
                .filter(|h| {
                    h.node.kind != "table"
                        || PlatformState::is_visible(st.owner_fqn(&owners, &h.node.id), auth)
                })
                .map(|h| json!({ "kind": h.node.kind, "id": h.node.id, "depth": h.depth }))
                .collect();
            obj.insert(
                k.into(),
                json!({ "hops": hops, "truncated": tr.truncated, "round_trips": tr.round_trips }),
            );
        }
    }
    Ok(out)
}

pub(crate) async fn query_streams(st: &PlatformState, auth: bool, q: &Qp) -> R<Value> {
    let n = lim(q.limit)?;
    let (vn, sy) = (ot("venue", &q.venue)?, ot("symbol", &q.symbol)?);
    let (hs, tf) = (ot("state", &q.state)?, ot("table_fqn", &q.table_fqn)?);
    let now = TimestampUs::from_datetime_utc(Utc::now()).0;
    let (mut sc, mut gaps) = (BTreeMap::<String, usize>::new(), 0i64);
    let sql = "SELECT venue, symbol, interval_code, sealed_upto, health_state, open_gap_count, ws_mismatch_count_24h, reconnect_count_24h, last_error_redacted, updated_at FROM stream_watermarks ORDER BY 1, 2, 3";
    let wms: Vec<Value> = with_backend!(&st.store, |p, c| {
        let rows: Vec<WmRow<c::Ts>> = sqlx::query_as(sql)
            .fetch_all(p)
            .await
            .map_err(E::internal)?;
        let mut list = Vec::new();
        for r in rows {
            if vn.is_some_and(|v| r.0 != v)
                || sy.is_some_and(|s| r.1 != s)
                || hs.is_some_and(|x| r.4 != x)
            {
                continue;
            }
            let sealed = c::from_opt_ts(r.3).map_err(E::internal)?;
            let upd = c::from_ts(r.9).map_err(E::internal)?;
            *sc.entry(r.4.clone()).or_default() += 1;
            gaps += i64::from(r.5);
            list.push(json!({ "venue": r.0, "symbol": r.1, "interval_code": r.2, "sealed_upto_us": sealed.map(|t| t.0), "health_state": r.4, "open_gap_count": r.5, "ws_mismatch_count_24h": r.6, "reconnect_count_24h": r.7, "last_error_redacted": r.8, "updated_at_us": upd.0, "seal_lag_ms": sealed.map(|s| now.saturating_sub(s.0) / 1_000) }));
        }
        list
    });
    let mut wal = query_wal_backlog(st, &st.owner_map().await?, auth, tf).await?;
    let segs: i64 = wal.iter().map(|w| w.active_segments).sum();
    let bytes: i64 = wal.iter().map(|w| w.active_bytes).sum();
    let total = wms.len();
    wal.truncate(n);
    let page: Vec<_> = wms.into_iter().take(n).collect();
    Ok(
        json!({ "watermarks": page, "wal_backlog": wal, "summary": { "total_streams": total, "state_counts": sc, "open_gap_count": gaps, "total_active_wal_segments": segs, "total_active_wal_bytes": bytes } }),
    )
}

pub(crate) async fn query_wal_backlog(
    st: &PlatformState,
    owners: &HashMap<String, TableOwner>,
    auth: bool,
    tf: Option<&str>,
) -> R<Vec<WalBacklog>> {
    let sql = "SELECT table_fqn, status, COUNT(*), CAST(COALESCE(SUM(row_count),0) AS BIGINT), CAST(COALESCE(SUM(byte_size),0) AS BIGINT), COALESCE(MAX(seq),0), MAX(committed_snapshot_id) FROM stream_wal_segments GROUP BY 1, 2 ORDER BY 1";
    let rows: Vec<WalRow> = sql_all!(&st.store, sql);
    let mut by_tbl: BTreeMap<String, WalBacklog> = BTreeMap::new();
    for (fqn, status, segs, rs, bs, max_seq, snap) in rows {
        let vis = PlatformState::is_visible(st.owner_fqn(owners, &fqn), auth);
        if !vis || tf.is_some_and(|f| !fqn_eq(&st.config.catalog_name, f, &fqn)) {
            continue;
        }
        let e = by_tbl.entry(fqn.clone()).or_insert_with(|| WalBacklog {
            table_fqn: fqn,
            ..Default::default()
        });
        e.max_seq = e.max_seq.max(max_seq);
        if status == "ACTIVE" {
            e.active_segments += segs;
            e.active_rows += rs;
            e.active_bytes += bs;
        } else {
            e.compacted_segments += segs;
            if let Some(s) = snap {
                e.latest_committed_snapshot_id =
                    Some(e.latest_committed_snapshot_id.unwrap_or(s).max(s));
            }
        }
    }
    Ok(by_tbl.into_values().collect())
}

pub(crate) async fn query_commits(st: &PlatformState, auth: bool, q: &Qp) -> R<Value> {
    let (n, tf, op_f) = (
        lim(q.limit)?,
        ot("table_fqn", &q.table_fqn)?,
        ot("operation", &q.operation)?,
    );
    let owners = st.owner_map().await?;
    let (mut cnt, mut att, mut conf, mut rs, mut fs, mut bs) =
        (0usize, 0i64, 0i64, 0i64, 0i64, 0i64);
    let sql = "SELECT event_id, table_fqn, snapshot_id, parent_snapshot_id, operation, writer_id, added_rows, added_files, added_bytes, cas_attempts, committed_at FROM table_commit_events ORDER BY committed_at DESC, event_id DESC";
    let events: Vec<Value> = with_backend!(&st.store, |p, c| {
        let rows: Vec<EvRow<c::Ts>> = sqlx::query_as(sql)
            .fetch_all(p)
            .await
            .map_err(E::internal)?;
        let mut out = Vec::new();
        for r in rows {
            let vis = PlatformState::is_visible(st.owner_fqn(&owners, &r.1), auth);
            if !vis
                || tf.is_some_and(|f| !fqn_eq(&st.config.catalog_name, f, &r.1))
                || op_f.is_some_and(|o| r.4 != o)
            {
                continue;
            }
            cnt += 1;
            att += i64::from(r.9);
            conf += i64::from(r.9.saturating_sub(1));
            rs += r.6;
            fs += r.7;
            bs += r.8;
            if out.len() < n {
                let ts = c::from_ts(r.10).map_err(E::internal)?;
                out.push(json!({ "event_id": r.0, "table_fqn": r.1, "snapshot_id": r.2, "parent_snapshot_id": r.3, "operation": r.4, "writer_id": r.5, "added_rows": r.6, "added_files": r.7, "added_bytes": r.8, "cas_attempts": r.9, "committed_at_us": ts.0 }));
            }
        }
        out
    });
    Ok(
        json!({ "events": events, "summary": { "total_commits": cnt, "total_cas_attempts": att, "cas_conflicts": conf, "total_added_rows": rs, "total_added_files": fs, "total_added_bytes": bs } }),
    )
}

fn fqn_eq(cat: &str, a: &str, b: &str) -> bool {
    a == b || b == format!("{cat}.{a}") || a == format!("{cat}.{b}")
}
