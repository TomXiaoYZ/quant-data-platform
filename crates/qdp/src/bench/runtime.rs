//! Runtime-plane scenarios through the multi-role [`crate::QdpRuntime`]: S10 Tier-1 all-roles
//! cold start on SQLite WAL + `file://`, and S12 Iceberg REST `loadTable` / `credentials` gating.

use super::fixture::{Db, PART, append, bar_schema, bars, own, write_opts};
use super::{BenchResult, Check, MIB, Outcome, Params, rss_bytes};
use crate::{NodeConfig, QdpRuntime, Role};
use arrow::array::RecordBatch;
use arrow_flight::sql::client::FlightSqlServiceClient;
use futures::TryStreamExt;
use qdp_catalog::{AccessClass, CatalogStore};
use qdp_lake::iceberg::spec::SortOrder;
use qdp_lake::{LakeCommitter, SqlLakeCommitter, WriterRole, write_data_file};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::time::{Duration, Instant};
use tokio_util::sync::CancellationToken;
use tonic::transport::Channel;

/// Synthetic, process-local bench credential (never a real secret).
fn cred() -> (String, String, String, String) {
    let s = |v: &str| v.to_owned();
    (s("analyst"), s("bench-secret"), s("alice"), s("tok-alice"))
}

fn node(roles: &str, url: &str, wh: &str, db: &Db, tag: &str) -> BenchResult<NodeConfig> {
    let spill = db.root().join(format!("spill-{tag}"));
    let mut cfg = NodeConfig::for_roles(Role::parse_list(roles)?, url, wh, spill);
    cfg.http_bind = ([127, 0, 0, 1], 0).into();
    cfg.flight_bind = ([127, 0, 0, 1], 0).into();
    (cfg.signing_key_bytes, cfg.ticket_mac_key) = (Some([0x11; 32]), Some([0x42; 32]));
    cfg.basic_credentials.push(cred());
    Ok(cfg)
}

/// One-day synthetic table owned by `qdp-worker` with the given access class.
async fn seed(store: &CatalogStore, wh: &str, fqn: &str, acc: AccessClass) -> BenchResult<()> {
    own(store, fqn, WriterRole::Worker, acc).await?;
    let c = SqlLakeCommitter::from_pool(store.pool().clone(), "qdp", wh);
    let (w, sc, ord) = (
        WriterRole::Worker,
        bar_schema()?,
        SortOrder::unsorted_order(),
    );
    c.create_table_with_sort_order(w, fqn, sc, &PART, ord, BTreeMap::new())
        .await?;
    let (_, meta) = c.load_table(fqn).await?;
    let f = write_data_file(&meta, &bars(16_804, "SYN", 0, 390, 3)?, &write_opts()).await?;
    c.commit(WriterRole::Worker, fqn, append(vec![f])).await?;
    Ok(())
}

async fn flight_rows(uri: &str, sql: &str) -> BenchResult<usize> {
    let ch = Channel::from_shared(uri.to_owned())?.connect().await?;
    let mut cli = FlightSqlServiceClient::new(ch);
    let (user, pass, _, _) = cred();
    cli.handshake(&user, &pass).await?;
    let info = cli.execute(sql.to_owned(), None).await?;
    let mut n = 0;
    for ep in info.endpoint {
        let t = ep.ticket.ok_or("endpoint without ticket")?;
        let bs: Vec<RecordBatch> = cli.do_get(t).await?.try_collect().await?;
        n += bs.iter().map(RecordBatch::num_rows).sum::<usize>();
    }
    Ok(n)
}

async fn wait_ready(http: &reqwest::Client, base: &str) -> BenchResult<()> {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let r = http.get(format!("{base}/readyz")).send().await;
        if r.is_ok_and(|r| r.status().is_success()) {
            return Ok(());
        }
        if Instant::now() > deadline {
            return Err("runtime never became ready".into());
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

/// S10: all five roles in one process on a fresh SQLite WAL catalog and `file://` warehouse.
/// Cold start = `QdpRuntime::start` (incl. migrations) → `/readyz` 200 → first Flight SQL rows.
pub(crate) async fn s10_tier1_cold_start(_p: &Params, db: &Db) -> BenchResult<Outcome> {
    let url = format!("sqlite://{}/s10-tier1.db?mode=rwc", db.root().display());
    let wh = db.warehouse("s10");
    // The table is seeded through a separate pre-start connection so the timed path is a pure
    // process cold start against an existing Tier-1 lake (SQLite migrations still run on start).
    let pre = CatalogStore::connect(&url).await?;
    pre.run_migrations().await?;
    seed(&pre, &wh, "silver.tier1_open", AccessClass::Open).await?;
    pre.close().await;
    let rss0 = rss_bytes();
    let http = reqwest::Client::new();
    let t0 = Instant::now();
    let cfg = node("all", &url, &wh, db, "s10")?;
    let rt = QdpRuntime::start(cfg, Vec::new(), CancellationToken::new()).await?;
    let started_ms = t0.elapsed().as_secs_f64() * 1e3;
    let base = rt.http_base_url().ok_or("no http role")?;
    wait_ready(&http, &base).await?;
    let ready_ms = t0.elapsed().as_secs_f64() * 1e3;
    let uri = rt.flight_grpc_uri().ok_or("no flight role")?;
    let rows = flight_rows(&uri, "SELECT id FROM qdp.silver.tier1_open").await?;
    let q_ms = t0.elapsed().as_secs_f64() * 1e3;
    let rz = http.get(format!("{base}/readyz")).send().await?;
    let rz: Value = rz.json().await?;
    let rss_mib = rss_bytes() as f64 / MIB;
    rt.shutdown().await;
    Ok(Outcome {
        checks: vec![
            Check::new("cold_start_to_first_query_ms", q_ms, "<", 3e3, "ms"),
            Check::new("resident_rss_mib", rss_mib, "<", 1_536.0, "MiB"),
            Check::new("first_query_rows", rows as f64, "==", 390.0, "rows"),
        ],
        details: json!({
            "roles": Role::ALL.iter().map(|r| format!("{r:?}").to_lowercase()).collect::<Vec<_>>(),
            "runtime_start_ms": started_ms, "ready_ms": ready_ms,
            "rss_before_start_mib": rss0 as f64 / MIB, "readyz_status": rz["status"],
            "catalog_backend": "sqlite-wal", "object_store": "file://",
        }),
    })
}

/// Counts vended material in a REST body: non-empty `config` or `storage-credentials`.
fn vended(body: &Value) -> usize {
    let full = |k: &str| match body.get(k) {
        Some(Value::Object(m)) => !m.is_empty(),
        Some(Value::Array(a)) => !a.is_empty(),
        _ => false,
    };
    usize::from(full("config") || full("storage-credentials"))
}

/// S12: `s12_requests` on metered and protected tables, rotating `loadTable` with and without
/// `X-Iceberg-Access-Delegation: vended-credentials` and `loadCredentials`. Every `loadTable`
/// must be 403, no `loadCredentials` may be 2xx, and no response may carry vended secrets.
pub(crate) async fn s12_rest_load_table(p: &Params, db: &Db) -> BenchResult<Outcome> {
    let (store, url) = db.catalog("s12").await?;
    let wh = db.warehouse("s12");
    let (m, pr, o) = (
        AccessClass::Metered,
        AccessClass::Protected,
        AccessClass::Open,
    );
    seed(&store, &wh, "silver.gated_metered", m).await?;
    seed(&store, &wh, "silver.gated_protected", pr).await?;
    seed(&store, &wh, "silver.open_bars", o).await?;
    store.close().await;
    let cfg = node("serve,query", &url, &wh, db, "s12")?;
    let rt = QdpRuntime::start(cfg, Vec::new(), CancellationToken::new()).await?;
    let base = rt.http_base_url().ok_or("no http role")?;
    let http = reqwest::Client::new();
    let (mut loads, mut forbidden, mut granted, mut vend) = (0usize, 0usize, 0usize, 0usize);
    let mut statuses = BTreeMap::<String, usize>::new();
    let api = format!("{base}/iceberg/v1/qdp/namespaces/silver/tables");
    for i in 0..p.s12_requests {
        let t = ["gated_metered", "gated_protected"][i % 2];
        let (kind, path) = match i % 3 {
            0 => ("load+delegation", format!("{api}/{t}")),
            1 => ("load", format!("{api}/{t}")),
            _ => ("credentials", format!("{api}/{t}/credentials")),
        };
        let mut req = http.get(&path);
        if kind != "load" {
            req = req.header("X-Iceberg-Access-Delegation", "vended-credentials");
        }
        let r = req.send().await?;
        let code = r.status().as_u16();
        *statuses.entry(format!("{kind}:{code}")).or_default() += 1;
        if kind == "credentials" {
            granted += usize::from(r.status().is_success());
        } else {
            loads += 1;
            forbidden += usize::from(code == 403);
        }
        vend += vended(&r.json().await.unwrap_or(Value::Null));
    }
    let open = http.get(format!("{api}/open_bars")).send().await?;
    let open_status = open.status().as_u16();
    let open_body: Value = open.json().await.unwrap_or(Value::Null);
    vend += vended(&open_body);
    rt.shutdown().await;
    let ratio = forbidden as f64 / loads.max(1) as f64;
    let (vend, granted, open) = (vend as f64, granted as f64, f64::from(open_status));
    Ok(Outcome {
        checks: vec![
            Check::new("forbidden_ratio", ratio, ">=", 1.0, "ratio"),
            Check::new("vended_credentials", vend, "==", 0.0, "responses"),
            Check::new("credentials_granted", granted, "==", 0.0, "responses"),
            Check::new("open_table_load_status", open, "==", 200.0, "http"),
        ],
        details: json!({
            "requests": p.s12_requests, "load_table_requests": loads, "status_counts": statuses,
            "open_table_has_metadata": open_body.get("metadata").is_some(),
        }),
    })
}
