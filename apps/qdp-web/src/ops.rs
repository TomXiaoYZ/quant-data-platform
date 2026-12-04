//! `/ext/web-ops` handlers backed by live catalog, Iceberg metadata, query cache, and `qdp-scheduler`.

use axum::Json;
use axum::extract::{Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use chrono::Utc;
use qdp_access::AccessGateway;
use qdp_catalog::iceberg::spec::{
    FormatVersion, Manifest, ManifestList, ManifestStatus, TableMetadata,
};
use qdp_catalog::{
    AccessClass, CatalogPool, CatalogStore, ObjectStoreResolver, StreamTableSpec, TableOwner,
    with_backend,
};
use qdp_core::{LicenseClass, TimestampUs};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::str::FromStr;

pub const DEFAULT_SMALL_FILE_THRESHOLD_BYTES: u64 = 16 * 1024 * 1024;
pub const DEFAULT_PARTITION_LIMIT: usize = 100;
pub const MAX_PARTITION_LIMIT: usize = 500;
const STATUSES: [&str; 5] = [
    "PENDING",
    "RUNNING",
    "RETRY_WAIT",
    "SUCCEEDED",
    "DEAD_LETTER",
];

macro_rules! sql_all {
    ($store:expr, $q:expr $(, $b:expr)*) => {
        with_backend!($store, |p| {
            sqlx::query_as($q) $(.bind($b))* .fetch_all(p).await.map_err(OpsError::internal)?
        })
    };
}

#[derive(Debug, thiserror::Error)]
pub enum OpsError {
    #[error("bad request: {0}")]
    BadRequest(String),
    #[error("unauthorized: {0}")]
    Unauthorized(String),
    #[error("not found: {0}")]
    NotFound(String),
    #[error("internal web ops error")]
    Internal,
}
impl OpsError {
    pub(crate) fn internal(e: impl std::fmt::Display) -> Self {
        tracing::error!(error = %e, "qdp-web ops internal error");
        Self::Internal
    }
}
impl IntoResponse for OpsError {
    fn into_response(self) -> Response {
        let (st, ty, msg) = match self {
            Self::BadRequest(m) => (StatusCode::BAD_REQUEST, "BadRequest", m),
            Self::Unauthorized(m) => (StatusCode::UNAUTHORIZED, "Unauthorized", m),
            Self::NotFound(m) => (StatusCode::NOT_FOUND, "NotFound", m),
            Self::Internal => (
                StatusCode::INTERNAL_SERVER_ERROR,
                "InternalServerError",
                "Internal web ops error.".into(),
            ),
        };
        (
            st,
            Json(json!({ "error": { "code": st.as_u16(), "type": ty, "message": msg } })),
        )
            .into_response()
    }
}

#[derive(Clone)]
pub(crate) struct WebOpsState {
    pub(crate) store: CatalogStore,
    pub(crate) resolver: ObjectStoreResolver,
    pub(crate) gateway: AccessGateway,
    pub(crate) catalog_name: String,
    pub(crate) small_file_threshold_bytes: u64,
}

impl WebOpsState {
    pub(crate) fn auth_opt(&self, hdrs: &HeaderMap) -> Result<Option<String>, OpsError> {
        let Some(raw) = hdrs.get(axum::http::header::AUTHORIZATION) else {
            return Ok(None);
        };
        let ua = || OpsError::Unauthorized("Authentication required".into());
        let val = raw.to_str().map_err(|_| ua())?;
        let tok = val
            .strip_prefix("Bearer ")
            .or_else(|| val.strip_prefix("bearer "))
            .map(str::trim)
            .filter(|t| !t.is_empty())
            .ok_or_else(ua)?;
        self.gateway
            .authenticate_bearer(tok)
            .map(Some)
            .map_err(|_| ua())
    }
    pub(crate) async fn owner_map(&self) -> Result<HashMap<String, TableOwner>, OpsError> {
        let rows: Vec<(String, String, String, String, String)> = sql_all!(
            &self.store,
            "SELECT table_fqn, table_owner, access_class, pit_time_col, license_class FROM catalog_table_owners"
        );
        rows.into_iter()
            .map(|(table_fqn, table_owner, acc, pit_time_col, lic)| {
                Ok((
                    table_fqn.clone(),
                    TableOwner {
                        table_fqn,
                        table_owner,
                        pit_time_col,
                        access_class: AccessClass::from_str(&acc).map_err(OpsError::internal)?,
                        license_class: LicenseClass::from_str(&lic).map_err(OpsError::internal)?,
                    },
                ))
            })
            .collect()
    }
    fn owner_of<'a>(
        &self,
        m: &'a HashMap<String, TableOwner>,
        ns: &str,
        t: &str,
    ) -> Option<&'a TableOwner> {
        if self.catalog_name.contains('.') || t.contains('.') {
            return None;
        }
        m.get(&format!("{}.{ns}.{t}", self.catalog_name))
            .or_else(|| {
                (!ns.contains('.'))
                    .then(|| m.get(&format!("{ns}.{t}")))
                    .flatten()
            })
    }
    fn parse_fqn(&self, raw: &str) -> Result<(String, String), OpsError> {
        let p: Vec<&str> = vtext("table_fqn", raw)?.split('.').collect();
        if p.len() < 2 || p.iter().any(|s| s.trim().is_empty()) {
            return Err(OpsError::BadRequest("invalid table_fqn".into()));
        }
        let n = p.len() - 1;
        let ns = match p.len() {
            2 => p[0].to_owned(),
            _ if p[0] == self.catalog_name => p[1..n].join("."),
            _ => p[..n].join("."),
        };
        Ok((ns, p[n].to_owned()))
    }
    fn owner_fqn<'a>(
        &self,
        m: &'a HashMap<String, TableOwner>,
        raw: &str,
    ) -> Option<&'a TableOwner> {
        m.get(raw).or_else(|| {
            self.parse_fqn(raw)
                .ok()
                .and_then(|(ns, t)| self.owner_of(m, &ns, &t))
        })
    }
    pub(crate) fn is_visible(owner: Option<&TableOwner>, auth: bool) -> bool {
        let c = owner.map(|o| o.access_class);
        matches!(c, Some(AccessClass::Open | AccessClass::Metered))
            || (auth && c == Some(AccessClass::Protected))
    }
    fn is_node_hidden(
        &self,
        owners: &HashMap<String, TableOwner>,
        table_fqn: Option<&str>,
        auth: bool,
    ) -> bool {
        table_fqn.is_some_and(|f| !Self::is_visible(self.owner_fqn(owners, f), auth))
    }
    pub(crate) fn norm_fqn(&self, raw: &str) -> String {
        let pfx = format!("{}.", self.catalog_name);
        if raw.starts_with(&pfx) {
            raw.to_owned()
        } else {
            format!("{pfx}{raw}")
        }
    }
    async fn scheduler_ready(&self) -> Result<bool, OpsError> {
        Ok(match self.store.pool() {
            CatalogPool::Postgres(p) => sqlx::query_scalar::<_, bool>("SELECT EXISTS (SELECT 1 FROM information_schema.tables WHERE table_schema=CURRENT_SCHEMA() AND table_name='qdp_scheduler_nodes')").fetch_one(p).await.map_err(OpsError::internal)?,
            CatalogPool::Sqlite(p) => sqlx::query_scalar::<_, i64>("SELECT EXISTS (SELECT 1 FROM sqlite_master WHERE type='table' AND name='qdp_scheduler_nodes')").fetch_one(p).await.map_err(OpsError::internal)? != 0,
        })
    }
    pub(crate) async fn db_healthy(&self) -> bool {
        with_backend!(&self.store, |p| {
            sqlx::query_scalar::<_, i32>("SELECT 1")
                .fetch_one(p)
                .await
                .is_ok()
        })
    }
}

/// External boundary ①: trims and rejects empty or control-character query values.
fn vtext<'a>(f: &str, raw: &'a str) -> Result<&'a str, OpsError> {
    let t = raw.trim();
    (!t.is_empty() && !t.chars().any(char::is_control))
        .then_some(t)
        .ok_or_else(|| OpsError::BadRequest(format!("invalid `{f}`")))
}
fn otext<'a>(f: &str, raw: &'a Option<String>) -> Result<Option<&'a str>, OpsError> {
    raw.as_deref().map(|s| vtext(f, s)).transpose()
}
fn vlim(raw: Option<usize>) -> Result<usize, OpsError> {
    let n = raw.unwrap_or(DEFAULT_PARTITION_LIMIT);
    (1..=MAX_PARTITION_LIMIT)
        .contains(&n)
        .then_some(n)
        .ok_or_else(|| OpsError::BadRequest(format!("limit 1..={MAX_PARTITION_LIMIT}")))
}

#[derive(Deserialize, Default)]
pub(crate) struct TablesQuery {
    pub namespace: Option<String>,
    pub access_class: Option<String>,
    pub q: Option<String>,
}

#[derive(Default)]
struct FileHealth {
    snaps: usize,
    cur_snap: Option<i64>,
    mfs: usize,
    files: usize,
    smalls: usize,
    bytes: u64,
    stream: bool,
    last_ms: Option<i64>,
}

async fn inspect_files(
    res: &ObjectStoreResolver,
    loc: &str,
    small_thr: u64,
) -> Result<FileHealth, OpsError> {
    let raw = res.read_bytes(loc).await.map_err(OpsError::internal)?;
    let (mut fh, ml_path) = {
        let meta: TableMetadata = serde_json::from_slice(&raw).map_err(OpsError::internal)?;
        let cur = meta.current_snapshot();
        (
            FileHealth {
                snaps: meta.snapshots().len(),
                cur_snap: meta.current_snapshot_id(),
                stream: StreamTableSpec::from_properties(meta.properties()).is_some(),
                last_ms: cur.map(|s| s.timestamp_ms()),
                ..Default::default()
            },
            cur.map(|s| s.manifest_list().to_owned()),
        )
    };
    let Some(ml_path) = ml_path else {
        return Ok(fh);
    };
    let ml_bytes = res.read_bytes(&ml_path).await.map_err(OpsError::internal)?;
    let paths: Vec<String> = ManifestList::parse_with_version(&ml_bytes, FormatVersion::V2)
        .map_err(OpsError::internal)?
        .consume_entries()
        .into_iter()
        .filter(|m| m.has_added_files() || m.has_existing_files())
        .map(|m| m.manifest_path)
        .collect();
    for path in paths {
        fh.mfs += 1;
        let mb = res.read_bytes(&path).await.map_err(OpsError::internal)?;
        for e in Manifest::parse_avro(&mb)
            .map_err(OpsError::internal)?
            .entries()
            .iter()
            .filter(|e| e.status != ManifestStatus::Deleted)
        {
            let sz = e.data_file.file_size_in_bytes();
            fh.files += 1;
            fh.bytes = fh.bytes.saturating_add(sz);
            fh.smalls += usize::from(sz < small_thr);
        }
    }
    Ok(fh)
}

pub(crate) async fn lakehouse_tables(
    State(st): State<WebOpsState>,
    hdrs: HeaderMap,
    Query(q): Query<TablesQuery>,
) -> Result<Json<Value>, OpsError> {
    let auth = st.auth_opt(&hdrs)?.is_some();
    let (ns_f, q_f) = (
        otext("namespace", &q.namespace)?,
        otext("q", &q.q)?.map(str::to_ascii_lowercase),
    );
    let cls_f = otext("access_class", &q.access_class)?
        .map(|v| {
            AccessClass::from_str(v).map_err(|_| OpsError::BadRequest("bad access_class".into()))
        })
        .transpose()?;
    let owners = st.owner_map().await?;
    let tbl_rows: Vec<(String, String, String)> = sql_all!(
        &st.store,
        "SELECT table_namespace, table_name, metadata_location FROM iceberg_tables WHERE catalog_name=$1 AND metadata_location IS NOT NULL AND TRIM(metadata_location)<>'' AND (iceberg_type IS NULL OR UPPER(iceberg_type)='TABLE') ORDER BY 1, 2",
        &st.catalog_name
    );
    let wal_rows: Vec<(String, i64, i64, i64)> = sql_all!(
        &st.store,
        "SELECT table_fqn, COUNT(*), CAST(COALESCE(SUM(row_count),0) AS BIGINT), CAST(COALESCE(SUM(byte_size),0) AS BIGINT) FROM stream_wal_segments WHERE status='ACTIVE' GROUP BY table_fqn"
    );
    let mut wal_map: HashMap<String, (i64, i64, i64)> = HashMap::new();
    for (fqn, s, r, b) in wal_rows {
        let e = wal_map.entry(st.norm_fqn(&fqn)).or_default();
        (e.0, e.1, e.2) = (e.0 + s, e.1 + r, e.2 + b);
    }
    let mut cm_map: HashMap<String, (i64, i64, i64, Option<i64>)> = HashMap::new();
    with_backend!(&st.store, |p, c| {
        let rows: Vec<(String, i32, c::Ts)> =
            sqlx::query_as("SELECT table_fqn, cas_attempts, committed_at FROM table_commit_events")
                .fetch_all(p)
                .await
                .map_err(OpsError::internal)?;
        for (fqn, att, raw_ts) in rows {
            let ts = c::from_ts(raw_ts).map_err(OpsError::internal)?.0;
            let e = cm_map.entry(st.norm_fqn(&fqn)).or_default();
            (e.0, e.1, e.2, e.3) = (
                e.0 + 1,
                e.1 + i64::from(att),
                e.2 + i64::from(att.saturating_sub(1)),
                Some(e.3.map_or(ts, |prev| prev.max(ts))),
            );
        }
    });
    let (mut tables, mut nss, mut snaps, mut smalls, mut files, mut compact, mut insp_errs) =
        (Vec::new(), BTreeSet::new(), 0, 0, 0, 0, 0usize);
    for (ns, name, loc) in tbl_rows {
        let Some(o) = st
            .owner_of(&owners, &ns, &name)
            .filter(|o| WebOpsState::is_visible(Some(o), auth))
        else {
            continue;
        };
        nss.insert(ns.clone());
        if ns_f.is_some_and(|f| ns != f) || cls_f.is_some_and(|c| o.access_class != c) {
            continue;
        }
        let fqn = format!("{}.{ns}.{name}", st.catalog_name);
        if let Some(ref s) = q_f
            && !format!("{fqn} {} {}", o.table_owner, o.license_class.as_str())
                .to_ascii_lowercase()
                .contains(s)
        {
            continue;
        }
        let (ws, wr, wb) = wal_map.get(&fqn).copied().unwrap_or_default();
        let (cm, att, conf, last_cm) = cm_map.get(&fqn).copied().unwrap_or_default();
        let conf_rate = if att == 0 {
            0.0
        } else {
            conf as f64 / att as f64
        };
        match inspect_files(&st.resolver, &loc, st.small_file_threshold_bytes).await {
            Ok(fh) => {
                let small_ratio = if fh.files == 0 {
                    0.0
                } else {
                    fh.smalls as f64 / fh.files as f64
                };
                let need_cmp = fh.smalls >= 4 || (fh.files >= 2 && small_ratio >= 0.5);
                (snaps, smalls, files, compact) = (
                    snaps + fh.snaps,
                    smalls + fh.smalls,
                    files + fh.files,
                    compact + usize::from(need_cmp),
                );
                tables.push(json!({ "table_fqn": fqn, "catalog_name": st.catalog_name, "namespace": ns, "table_name": name, "table_owner": o.table_owner, "access_class": o.access_class.as_str(), "license_class": o.license_class.as_str(), "pit_time_col": o.pit_time_col, "is_stream_table": fh.stream, "current_snapshot_id": fh.cur_snap.map(|id| id.to_string()), "snapshot_count": fh.snaps, "manifest_count": fh.mfs, "data_file_count": fh.files, "small_file_count": fh.smalls, "small_file_ratio": small_ratio, "compaction_lag_files": fh.smalls, "needs_compaction": need_cmp, "total_data_bytes": fh.bytes, "last_snapshot_ms": fh.last_ms, "wal_active_segments": ws, "wal_active_rows": wr, "wal_active_bytes": wb, "commit_count": cm, "cas_attempts": att, "cas_conflicts": conf, "cas_conflict_rate": conf_rate, "last_committed_at_us": last_cm, "inspection_error": Value::Null }));
            }
            Err(_) => {
                insp_errs += 1;
                tables.push(json!({ "table_fqn": fqn, "catalog_name": st.catalog_name, "namespace": ns, "table_name": name, "table_owner": o.table_owner, "access_class": o.access_class.as_str(), "license_class": o.license_class.as_str(), "pit_time_col": o.pit_time_col, "is_stream_table": Value::Null, "current_snapshot_id": Value::Null, "snapshot_count": Value::Null, "manifest_count": Value::Null, "data_file_count": Value::Null, "small_file_count": Value::Null, "small_file_ratio": Value::Null, "compaction_lag_files": Value::Null, "needs_compaction": false, "total_data_bytes": Value::Null, "last_snapshot_ms": Value::Null, "wal_active_segments": ws, "wal_active_rows": wr, "wal_active_bytes": wb, "commit_count": cm, "cas_attempts": att, "cas_conflicts": conf, "cas_conflict_rate": conf_rate, "last_committed_at_us": last_cm, "inspection_error": "metadata_unavailable" }));
            }
        }
    }
    let qm = st.gateway.query_engine().metrics_snapshot();
    let l1_tot = qm.l1_hits.saturating_add(qm.l1_misses);
    Ok(Json(
        json!({ "catalog_name": st.catalog_name, "authenticated": auth, "small_file_threshold_bytes": st.small_file_threshold_bytes, "namespaces": nss.into_iter().collect::<Vec<_>>(), "tables": tables, "summary": { "visible_tables": tables.len(), "total_snapshots": snaps, "total_data_files": files, "total_small_files": smalls, "tables_needing_compaction": compact, "inspection_errors": insp_errs }, "query_cache": { "l1_hits": qm.l1_hits, "l1_misses": qm.l1_misses, "l1_hit_ratio": (l1_tot > 0).then(|| qm.l1_hits as f64 / l1_tot as f64), "manifests_pruned": qm.manifests_pruned, "data_files_pruned": qm.data_files_pruned, "object_store_reads": qm.object_store_reads, "object_store_bytes_read": qm.object_store_bytes_read } }),
    ))
}

#[derive(Deserialize, Default)]
pub(crate) struct TableDetailQuery {
    pub table_fqn: String,
}

pub(crate) async fn lakehouse_table_detail(
    State(st): State<WebOpsState>,
    hdrs: HeaderMap,
    Query(q): Query<TableDetailQuery>,
) -> Result<Json<Value>, OpsError> {
    let auth = st.auth_opt(&hdrs)?.is_some();
    let (ns, name) = st.parse_fqn(&q.table_fqn)?;
    let nf = || OpsError::NotFound(format!("Table not found: {}", q.table_fqn));
    let owners = st.owner_map().await?;
    let Some(o) = st
        .owner_of(&owners, &ns, &name)
        .filter(|o| WebOpsState::is_visible(Some(o), auth))
    else {
        return Err(nf());
    };
    let loc: Vec<(Option<String>,)> = sql_all!(
        &st.store,
        "SELECT metadata_location FROM iceberg_tables WHERE catalog_name=$1 AND table_namespace=$2 AND table_name=$3 AND (iceberg_type IS NULL OR UPPER(iceberg_type)='TABLE')",
        &st.catalog_name,
        &ns,
        &name
    );
    let Some(meta_loc) = loc
        .into_iter()
        .next()
        .and_then(|(m,)| m)
        .filter(|s| !s.trim().is_empty())
    else {
        return Err(nf());
    };
    let raw = st
        .resolver
        .read_bytes(&meta_loc)
        .await
        .map_err(OpsError::internal)?;
    let meta: TableMetadata = serde_json::from_slice(&raw).map_err(OpsError::internal)?;
    let schema: Vec<Value> = meta
        .current_schema()
        .as_struct()
        .fields()
        .iter()
        .map(|f| json!({ "id": f.id, "name": f.name, "field_type": f.field_type.to_string(), "required": f.required }))
        .collect();
    let mut snaps: Vec<(i64, i64, Value)> = meta
        .snapshots()
        .map(|s| {
            let op = format!("{:?}", s.summary().operation).to_ascii_lowercase();
            let v = json!({
                "snapshot_id": s.snapshot_id().to_string(),
                "parent_snapshot_id": s.parent_snapshot_id().map(|id| id.to_string()),
                "sequence_number": s.sequence_number(),
                "timestamp_ms": s.timestamp_ms(),
                "operation": op,
            });
            (s.timestamp_ms(), s.snapshot_id(), v)
        })
        .collect();
    snaps.sort_by(|a, b| b.0.cmp(&a.0).then(b.1.cmp(&a.1)));
    let snapshots: Vec<Value> = snaps.into_iter().map(|(_, _, v)| v).collect();
    let is_stream = StreamTableSpec::from_properties(meta.properties()).is_some();
    Ok(Json(json!({
        "table_fqn": format!("{}.{ns}.{name}", st.catalog_name),
        "catalog_name": st.catalog_name,
        "namespace": ns,
        "table_name": name,
        "table_owner": o.table_owner,
        "access_class": o.access_class.as_str(),
        "pit_time_col": o.pit_time_col,
        "license_class": o.license_class.as_str(),
        "current_snapshot_id": meta.current_snapshot_id().map(|id| id.to_string()),
        "snapshot_count": snapshots.len(),
        "is_stream_table": is_stream,
        "schema": schema,
        "snapshots": snapshots,
    })))
}

#[derive(Deserialize, Default)]
pub(crate) struct OverviewQuery {
    pub dag_id: Option<String>,
    pub run_id: Option<String>,
}

#[derive(Default, Serialize)]
struct Tallies {
    total: i64,
    pending: i64,
    running: i64,
    retry_wait: i64,
    succeeded: i64,
    dead_letter: i64,
}
impl Tallies {
    fn add(&mut self, s: &str, n: i64) {
        self.total += n;
        match s {
            "PENDING" => self.pending += n,
            "RUNNING" => self.running += n,
            "RETRY_WAIT" => self.retry_wait += n,
            "SUCCEEDED" => self.succeeded += n,
            "DEAD_LETTER" => self.dead_letter += n,
            _ => {}
        }
    }
}

pub(crate) async fn pipelines_overview(
    State(st): State<WebOpsState>,
    hdrs: HeaderMap,
    Query(q): Query<OverviewQuery>,
) -> Result<Json<Value>, OpsError> {
    let auth = st.auth_opt(&hdrs)?.is_some();
    let (req_dag, req_run) = (otext("dag_id", &q.dag_id)?, otext("run_id", &q.run_id)?);
    let now_us = TimestampUs::from_datetime_utc(Utc::now()).0;
    if !st.scheduler_ready().await? {
        return Ok(Json(
            json!({ "now_us": now_us, "scheduler_ready": false, "dags": [], "selected": null, "nodes": [], "edges": [], "status_counts": Tallies::default(), "maintenance_leases": [] }),
        ));
    }
    let owners = st.owner_map().await?;
    let all_nodes: Vec<(String, String, String, Option<String>)> = sql_all!(
        &st.store,
        "SELECT dag_id, node_id, calendar_id, table_fqn FROM qdp_scheduler_nodes ORDER BY 1 ASC, 2 ASC"
    );
    let hidden_all: BTreeSet<(String, String)> = all_nodes
        .iter()
        .filter(|(_, _, _, tf)| st.is_node_hidden(&owners, tf.as_deref(), auth))
        .map(|(d, nid, _, _)| (d.clone(), nid.clone()))
        .collect();
    let run_rows: Vec<(String, String, String, String, i64, i64)> = sql_all!(
        &st.store,
        "SELECT dag_id, run_id, node_id, status, COUNT(*), MAX(updated_at_us) FROM qdp_scheduler_partitions GROUP BY dag_id, run_id, node_id, status ORDER BY 1 ASC, 2 DESC"
    );
    let mut dag_runs: BTreeMap<String, BTreeMap<String, (Tallies, i64)>> = BTreeMap::new();
    for (d, r, nid, s, c, u) in run_rows {
        if hidden_all.contains(&(d.clone(), nid)) {
            continue;
        }
        let e = dag_runs.entry(d).or_default().entry(r).or_default();
        e.0.add(&s, c);
        e.1 = e.1.max(u);
    }
    for (d, nid, ..) in &all_nodes {
        if !hidden_all.contains(&(d.clone(), nid.clone())) {
            dag_runs.entry(d.clone()).or_default();
        }
    }
    let dags: Vec<Value> = dag_runs.iter().map(|(d, runs)| {
        let mut rl: Vec<_> = runs.iter().collect();
        rl.sort_by(|a, b| b.1.1.cmp(&a.1.1).then_with(|| b.0.cmp(a.0)));
        json!({ "dag_id": d, "runs": rl.into_iter().map(|(r, (c, u))| json!({ "run_id": r, "updated_at_us": u, "counts": c })).collect::<Vec<_>>() })
    }).collect();
    let sel_dag = req_dag
        .map(str::to_owned)
        .or_else(|| dag_runs.keys().next().cloned());
    let sel_run = match (&sel_dag, req_run) {
        (_, Some(r)) => Some(r.to_owned()),
        (Some(d), None) => dag_runs.get(d).and_then(|rs| {
            rs.iter()
                .max_by(|a, b| a.1.1.cmp(&b.1.1).then_with(|| a.0.cmp(b.0)))
                .map(|(r, _)| r.clone())
        }),
        (None, None) => None,
    };
    let (mut nodes, mut edges, mut total_counts) = (Vec::new(), Vec::new(), Tallies::default());
    if let (Some(dag_id), Some(run_id)) = (&sel_dag, &sel_run) {
        let hidden_nodes: BTreeSet<&str> = hidden_all
            .iter()
            .filter(|(d, _)| d == dag_id)
            .map(|(_, nid)| nid.as_str())
            .collect();
        let pn: Vec<(String, String, i64)> = sql_all!(
            &st.store,
            "SELECT node_id, status, COUNT(*) FROM qdp_scheduler_partitions WHERE dag_id=$1 AND run_id=$2 GROUP BY node_id, status",
            dag_id,
            run_id
        );
        let mut ncnt: HashMap<String, Tallies> = HashMap::new();
        for (nid, s, c) in pn {
            if hidden_nodes.contains(nid.as_str()) {
                continue;
            }
            ncnt.entry(nid).or_default().add(&s, c);
            total_counts.add(&s, c);
        }
        let er: Vec<(String, String, i64)> = sql_all!(
            &st.store,
            "SELECT upstream_node, downstream_node, COUNT(*) FROM qdp_scheduler_partition_deps WHERE dag_id=$1 AND run_id=$2 GROUP BY 1, 2 ORDER BY 1, 2",
            dag_id,
            run_id
        );
        let mut ups: HashMap<String, Vec<String>> = HashMap::new();
        for (u, d, c) in er {
            if hidden_nodes.contains(u.as_str()) || hidden_nodes.contains(d.as_str()) {
                continue;
            }
            ups.entry(d.clone()).or_default().push(u.clone());
            edges.push(json!({ "upstream_node": u, "downstream_node": d, "partition_edges": c }));
        }
        let br: Vec<(String, i64)> = sql_all!(
            &st.store,
            "SELECT p.node_id, COUNT(*) FROM qdp_scheduler_partitions p WHERE p.dag_id=$1 AND p.run_id=$2 AND p.status='PENDING' AND EXISTS (SELECT 1 FROM qdp_scheduler_partition_deps d LEFT JOIN qdp_scheduler_partitions u ON u.dag_id=d.dag_id AND u.run_id=d.run_id AND u.node_id=d.upstream_node AND u.partition_key=d.upstream_key WHERE d.dag_id=p.dag_id AND d.run_id=p.run_id AND d.downstream_node=p.node_id AND d.downstream_key=p.partition_key AND (u.status IS NULL OR u.status<>'SUCCEEDED')) GROUP BY p.node_id",
            dag_id,
            run_id
        );
        let rr: Vec<(String, i64)> = sql_all!(
            &st.store,
            "SELECT p.node_id, COUNT(*) FROM qdp_scheduler_partitions p WHERE p.dag_id=$1 AND p.run_id=$2 AND p.status='PENDING' AND p.ready_at_us<=$3 AND NOT EXISTS (SELECT 1 FROM qdp_scheduler_partition_deps d LEFT JOIN qdp_scheduler_partitions u ON u.dag_id=d.dag_id AND u.run_id=d.run_id AND u.node_id=d.upstream_node AND u.partition_key=d.upstream_key WHERE d.dag_id=p.dag_id AND d.run_id=p.run_id AND d.downstream_node=p.node_id AND d.downstream_key=p.partition_key AND (u.status IS NULL OR u.status<>'SUCCEEDED')) GROUP BY p.node_id",
            dag_id,
            run_id,
            now_us
        );
        let bmap: HashMap<String, i64> = br
            .into_iter()
            .filter(|(nid, _)| !hidden_nodes.contains(nid.as_str()))
            .collect();
        let rmap: HashMap<String, i64> = rr
            .into_iter()
            .filter(|(nid, _)| !hidden_nodes.contains(nid.as_str()))
            .collect();
        let mut seen = BTreeSet::new();
        for (_, nid, cal, tf) in all_nodes
            .iter()
            .filter(|(d, nid, ..)| d == dag_id && !hidden_nodes.contains(nid.as_str()))
        {
            seen.insert(nid.clone());
            let vis_fqn = tf.as_deref().and_then(|f| {
                WebOpsState::is_visible(st.owner_fqn(&owners, f), auth).then(|| f.to_owned())
            });
            let (c, blk, rdy) = (
                ncnt.remove(nid).unwrap_or_default(),
                bmap.get(nid).copied().unwrap_or(0),
                rmap.get(nid).copied().unwrap_or(0),
            );
            nodes.push(json!({ "node_id": nid, "calendar_id": cal, "table_fqn": vis_fqn, "upstreams": ups.get(nid).cloned().unwrap_or_default(), "blocked_partitions": blk, "ready_partitions": rdy, "counts": c }));
        }
        for (nid, c) in ncnt
            .into_iter()
            .filter(|(k, _)| !seen.contains(k) && !hidden_nodes.contains(k.as_str()))
        {
            let (blk, rdy) = (
                bmap.get(&nid).copied().unwrap_or(0),
                rmap.get(&nid).copied().unwrap_or(0),
            );
            nodes.push(json!({ "node_id": nid, "calendar_id": "unknown", "table_fqn": Value::Null, "upstreams": ups.get(&nid).cloned().unwrap_or_default(), "blocked_partitions": blk, "ready_partitions": rdy, "counts": c }));
        }
    }
    let mrows: Vec<(String, String, i64, i64, i64, i64)> = sql_all!(
        &st.store,
        "SELECT table_fqn, lease_owner, lease_epoch, lease_until_us, acquired_at_us, heartbeat_at_us FROM qdp_scheduler_maintenance_leases ORDER BY heartbeat_at_us DESC, table_fqn ASC"
    );
    let mleases: Vec<Value> = mrows
        .into_iter()
        .filter(|(fqn, ..)| WebOpsState::is_visible(st.owner_fqn(&owners, fqn), auth))
        .map(|(fqn, owner, epoch, until, acq, hb)| json!({ "table_fqn": fqn, "lease_owner": owner, "lease_epoch": epoch, "lease_until_us": until, "acquired_at_us": acq, "heartbeat_at_us": hb, "active": until > now_us, "remaining_ms": (until.saturating_sub(now_us) / 1_000).max(0) }))
        .collect();
    Ok(Json(
        json!({ "now_us": now_us, "scheduler_ready": true, "dags": dags, "selected": sel_dag.zip(sel_run).map(|(d, r)| json!({ "dag_id": d, "run_id": r })), "nodes": nodes, "edges": edges, "status_counts": total_counts, "maintenance_leases": mleases }),
    ))
}

#[derive(Deserialize, Default)]
pub(crate) struct PartitionsQuery {
    pub dag_id: String,
    pub run_id: String,
    pub node_id: Option<String>,
    pub status: Option<String>,
    pub q: Option<String>,
    pub limit: Option<usize>,
    pub offset: Option<usize>,
}

#[derive(sqlx::FromRow)]
struct PartRow {
    node_id: String,
    partition_key: String,
    status: String,
    attempt: i32,
    max_attempts: i32,
    lease_owner: Option<String>,
    lease_epoch: i64,
    lease_until_us: Option<i64>,
    heartbeat_at_us: Option<i64>,
    next_retry_at_us: Option<i64>,
    checkpoint_json: String,
    output_snapshot_id: Option<i64>,
    rows_written: Option<i64>,
    last_error: Option<String>,
    updated_at_us: i64,
}

pub(crate) async fn pipelines_partitions(
    State(st): State<WebOpsState>,
    hdrs: HeaderMap,
    Query(q): Query<PartitionsQuery>,
) -> Result<Json<Value>, OpsError> {
    let auth = st.auth_opt(&hdrs)?.is_some();
    let (dag_id, run_id) = (vtext("dag_id", &q.dag_id)?, vtext("run_id", &q.run_id)?);
    let (node_f, status_f) = (otext("node_id", &q.node_id)?, otext("status", &q.status)?);
    if let Some(s) = status_f
        && !STATUSES.contains(&s)
    {
        return Err(OpsError::BadRequest(format!("invalid `status`: {s}")));
    }
    let needle = otext("q", &q.q)?.map(str::to_ascii_lowercase);
    let (limit, offset) = (vlim(q.limit)?, q.offset.unwrap_or(0));
    let now_us = TimestampUs::from_datetime_utc(Utc::now()).0;
    if !st.scheduler_ready().await? {
        return Ok(Json(
            json!({ "dag_id": dag_id, "run_id": run_id, "now_us": now_us, "total": 0, "limit": limit, "offset": offset, "partitions": [] }),
        ));
    }
    let owners = st.owner_map().await?;
    let node_tbls: Vec<(String, Option<String>)> = sql_all!(
        &st.store,
        "SELECT node_id, table_fqn FROM qdp_scheduler_nodes WHERE dag_id=$1",
        dag_id
    );
    let hidden_nodes: BTreeSet<String> = node_tbls
        .into_iter()
        .filter_map(|(nid, tf)| {
            st.is_node_hidden(&owners, tf.as_deref(), auth)
                .then_some(nid)
        })
        .collect();
    let rows: Vec<PartRow> = sql_all!(
        &st.store,
        "SELECT node_id, partition_key, status, attempt, max_attempts, lease_owner, lease_epoch, lease_until_us, heartbeat_at_us, next_retry_at_us, checkpoint_json, output_snapshot_id, rows_written, last_error, updated_at_us FROM qdp_scheduler_partitions WHERE dag_id=$1 AND run_id=$2 ORDER BY CASE status WHEN 'DEAD_LETTER' THEN 0 WHEN 'RETRY_WAIT' THEN 1 WHEN 'RUNNING' THEN 2 WHEN 'PENDING' THEN 3 ELSE 4 END, updated_at_us DESC, node_id ASC, partition_key DESC",
        dag_id,
        run_id
    );
    let mut filtered: Vec<PartRow> = rows
        .into_iter()
        .filter(|r| {
            !hidden_nodes.contains(&r.node_id)
                && node_f.is_none_or(|n| r.node_id == n)
                && status_f.is_none_or(|s| r.status == s)
                && needle.as_ref().is_none_or(|s| {
                    format!(
                        "{} {} {} {}",
                        r.node_id,
                        r.partition_key,
                        r.lease_owner.as_deref().unwrap_or(""),
                        r.last_error.as_deref().unwrap_or("")
                    )
                    .to_ascii_lowercase()
                    .contains(s)
                })
        })
        .collect();
    let total = filtered.len();
    let page = if offset >= total {
        Vec::new()
    } else {
        filtered.drain(offset..total.min(offset + limit)).collect()
    };
    let partitions: Vec<Value> = page
        .into_iter()
        .map(|r| {
            let lease_expired =
                r.status == "RUNNING" && r.lease_until_us.is_some_and(|u| u <= now_us);
            let lease_remaining_ms = r
                .lease_until_us
                .map(|u| (u.saturating_sub(now_us) / 1_000).max(0));
            let (checkpoint, checkpoint_error) = match serde_json::from_str::<Value>(&r.checkpoint_json) {
                Ok(v) => (v, Value::Null),
                Err(_) => (Value::Null, json!("unparseable")),
            };
            json!({
                "node_id": r.node_id, "partition_key": r.partition_key, "status": r.status, "attempt": r.attempt,
                "max_attempts": r.max_attempts, "lease_owner": r.lease_owner, "lease_epoch": r.lease_epoch,
                "lease_until_us": r.lease_until_us, "lease_remaining_ms": lease_remaining_ms, "lease_expired": lease_expired,
                "heartbeat_at_us": r.heartbeat_at_us, "next_retry_at_us": r.next_retry_at_us,
                "checkpoint": checkpoint, "checkpoint_error": checkpoint_error,
                "output_snapshot_id": r.output_snapshot_id.map(|id| id.to_string()), "rows_written": r.rows_written,
                "last_error": r.last_error, "updated_at_us": r.updated_at_us
            })
        })
        .collect();
    Ok(Json(
        json!({ "dag_id": dag_id, "run_id": run_id, "now_us": now_us, "total": total, "limit": limit, "offset": offset, "partitions": partitions }),
    ))
}
