//! Prometheus text-format (`/metrics`) exporter grounded in live DB & engine telemetry.

use axum::extract::State;
use axum::http::{HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use qdp_catalog::{AccessClass, with_backend};
use std::{collections::BTreeMap, fmt::Write as _, sync::atomic::Ordering};

use crate::routes::{load_table_rows, query_wal_backlog, read_meta};
use crate::{ApiError as E, PlatformState, sql_all};

const PROM_CT: &str = "text/plain; version=0.0.4; charset=utf-8";
const STATES: [&str; 6] = [
    "INIT",
    "HEALTHY",
    "BACKFILLING",
    "DATA_DEGRADED",
    "PAUSED",
    "ERROR",
];

fn esc(s: &str) -> String {
    s.replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace('\n', "\\n")
}

fn emit<'a>(
    o: &mut String,
    n: &str,
    ty: &str,
    lk: &str,
    it: impl IntoIterator<Item = (&'a str, i64)>,
) {
    let mut hdr = false;
    for (k, v) in it {
        if !hdr {
            let _ = writeln!(o, "# TYPE {n} {ty}");
            hdr = true;
        }
        let _ = writeln!(o, "{n}{{{lk}=\"{}\"}} {v}", esc(k));
    }
}

pub(crate) async fn metrics_handler(State(st): State<PlatformState>) -> Result<Response, E> {
    let owners = st.owner_map().await?;
    let wm_q = "SELECT health_state, COUNT(*), CAST(COALESCE(SUM(open_gap_count),0) AS BIGINT) FROM stream_watermarks GROUP BY 1";
    let wm: Vec<(String, i64, i64)> = sql_all!(&st.store, wm_q);
    let mut sm: BTreeMap<&str, i64> = STATES.into_iter().map(|s| (s, 0)).collect();
    let mut gaps = 0i64;
    for (s, c, g) in wm {
        if let Some(x) = sm.get_mut(s.as_str()) {
            *x = c;
        }
        gaps += g;
    }
    let wal_q = "SELECT COUNT(*), CAST(COALESCE(SUM(byte_size),0) AS BIGINT) FROM stream_wal_segments WHERE status='ACTIVE'";
    let wal: Vec<(i64, i64)> = sql_all!(&st.store, wal_q);
    let (wal_segs, wal_bytes) = wal.first().copied().unwrap_or((0, 0));
    let vis_wal = query_wal_backlog(&st, &owners, false, None).await?;

    let (mut open_c, mut met_c, mut snaps) = (0i64, 0i64, Vec::new());
    for (ns, name, loc) in load_table_rows(&st).await? {
        let Some(o) = st.owner_of(&owners, &ns, &name) else {
            continue;
        };
        match o.access_class {
            AccessClass::Open => open_c += 1,
            AccessClass::Metered => met_c += 1,
            AccessClass::Protected => continue,
        }
        if let Ok(m) = read_meta(&st, &loc).await {
            let fqn = format!("{}.{ns}.{name}", st.config.catalog_name);
            snaps.push((fqn, m.snapshots().len() as i64));
        }
    }
    let cm_q = "SELECT table_fqn, COUNT(*), CAST(COALESCE(SUM(cas_attempts),0) AS BIGINT), CAST(COALESCE(SUM(CASE WHEN cas_attempts>1 THEN cas_attempts-1 ELSE 0 END),0) AS BIGINT) FROM table_commit_events GROUP BY 1 ORDER BY 1";
    let cm: Vec<(String, i64, i64, i64)> = sql_all!(&st.store, cm_q);
    let (mut commits, mut att, mut conf, mut t_cm) = (0i64, 0i64, 0i64, Vec::new());
    for (fqn, c, a, x) in cm {
        commits += c;
        att += a;
        conf += x;
        if PlatformState::is_visible(st.owner_fqn(&owners, &fqn), false) {
            t_cm.push((fqn, c));
        }
    }

    let qm = st.gateway.query_engine().metrics_snapshot();
    let roles = st.health.snapshot();
    let (mut o, g, c) = (String::with_capacity(2_048), "gauge", "counter");
    let ra = roles.iter().map(|(r, h)| (r.as_str(), i64::from(h.active)));
    let rh = roles
        .iter()
        .map(|(r, h)| (r.as_str(), i64::from(h.healthy)));
    let ws = vis_wal
        .iter()
        .map(|w| (w.table_fqn.as_str(), w.active_segments));
    let wb = vis_wal
        .iter()
        .map(|w| (w.table_fqn.as_str(), w.active_bytes));
    let sn = snaps.iter().map(|(t, n)| (t.as_str(), *n));
    let tc = t_cm.iter().map(|(t, n)| (t.as_str(), *n));
    emit(&mut o, "qdp_role_active", g, "role", ra);
    emit(&mut o, "qdp_role_healthy", g, "role", rh);
    emit(&mut o, "qdp_stream_health_total", g, "state", sm);
    emit(&mut o, "qdp_table_wal_uncompacted_segments", g, "table", ws);
    emit(&mut o, "qdp_table_wal_uncompacted_bytes", g, "table", wb);
    let cls = [("open", open_c), ("metered", met_c)];
    emit(&mut o, "qdp_catalog_tables_total", g, "access_class", cls);
    emit(&mut o, "qdp_table_snapshots", g, "table", sn);
    emit(&mut o, "qdp_table_commit_events_total", c, "table", tc);
    let (obr, mcp) = (
        qm.object_store_bytes_read,
        st.mcp_calls.load(Ordering::Relaxed),
    );
    for (ty, n, v) in [
        (g, "qdp_stream_open_gaps_total", gaps as u64),
        (g, "qdp_stream_wal_uncompacted_segments", wal_segs as u64),
        (g, "qdp_stream_wal_uncompacted_bytes", wal_bytes as u64),
        (c, "qdp_lake_commit_events_total", commits as u64),
        (c, "qdp_lake_commit_cas_attempts_total", att as u64),
        (c, "qdp_lake_commit_cas_conflicts_total", conf as u64),
        (c, "qdp_query_l1_cache_hits_total", qm.l1_hits),
        (c, "qdp_query_l1_cache_misses_total", qm.l1_misses),
        (c, "qdp_query_manifests_pruned_total", qm.manifests_pruned),
        (c, "qdp_query_data_files_pruned_total", qm.data_files_pruned),
        (c, "qdp_query_object_store_bytes_read_total", obr),
        (
            c,
            "qdp_query_object_store_reads_total",
            qm.object_store_reads,
        ),
        (c, "qdp_api_mcp_tool_calls_total", mcp),
    ] {
        let _ = writeln!(o, "# TYPE {n} {ty}\n{n} {v}");
    }
    let mut resp = (StatusCode::OK, o).into_response();
    resp.headers_mut()
        .insert(header::CONTENT_TYPE, HeaderValue::from_static(PROM_CT));
    Ok(resp)
}
