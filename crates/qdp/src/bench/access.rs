//! Access-plane scenarios through the real `qdp-access` gateway: S7 Flight SQL gRPC throughput,
//! S9 `ReadReceiptV2` ledger coverage and S11 tampered / forged / replayed ticket rejection.
//! All keys and credentials below are synthetic, process-local bench fixtures.

use super::fixture::{Db, Lake, append, bars, own};
use super::{BenchResult, Check, Outcome, Params};
use arrow::array::{ArrayRef, Float64Array, Int64Array, RecordBatch, TimestampMicrosecondArray};
use arrow_flight::sql::client::FlightSqlServiceClient;
use arrow_flight::{Ticket, flight_service_client::FlightServiceClient};
use base64::{Engine as _, engine::general_purpose::STANDARD as B64};
use datafusion::datasource::MemTable;
use ed25519_dalek::SigningKey;
use futures::TryStreamExt;
use qdp_access::{
    AccessGateway, AccessRequestContext, GatewayConfig, HEADER_FAMILY_ID, HEADER_WORKSPACE_ID,
    LedgerEntry, ReadReceiptV2, SignedTicket, canonical_json_string, sha256_hex,
    spawn_flight_server,
};
use qdp_catalog::{AccessClass, CatalogStore};
use qdp_lake::WriterRole;
use qdp_query::{QueryEngine, QueryEngineConfig};
use serde_json::json;
use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Instant;
use tonic::transport::Channel;
use uuid::Uuid;

const WS: Uuid = Uuid::from_u128(0x0195_a5b6_c7d8_7e9f_8a0b_1c2d_3e4f_5061);
const ROWS_PER_BATCH: usize = 131_072;
const LAKE_FQN: &str = "silver.bench_access";
const LOCAL: ([u8; 4], u16) = ([127, 0, 0, 1], 0);

fn gateway(db: &Db, store: &CatalogStore, seed: u8) -> BenchResult<AccessGateway> {
    let dir = db.root().join(format!("spill-gw-{seed}"));
    std::fs::create_dir_all(&dir)?;
    let mut q = QueryEngineConfig::with_spill_dir(dir);
    q.batch_size = ROWS_PER_BATCH;
    let eng = QueryEngine::try_new(q, qdp_catalog::ObjectStoreResolver::new())?;
    let key = SigningKey::from_bytes(&[seed; 32]);
    let cfg = GatewayConfig::new("qdp", key, [seed ^ 0x53; 32])
        .with_basic_credential("analyst", "bench-secret", "alice", "tok-alice")
        .with_basic_credential("bob", "bench-secret-2", "bob", "tok-bob");
    Ok(AccessGateway::new(store.clone(), eng, cfg))
}

async fn chan(uri: &str) -> BenchResult<Channel> {
    let win = Some(16 << 20);
    let ep = Channel::from_shared(uri.to_owned())?.http2_adaptive_window(true);
    let ep = ep.initial_connection_window_size(win);
    Ok(ep.initial_stream_window_size(win).connect().await?)
}

async fn sql_client(uri: &str, fam: &str) -> BenchResult<FlightSqlServiceClient<Channel>> {
    let mut c = FlightSqlServiceClient::new(chan(uri).await?);
    c.handshake("analyst", "bench-secret").await?;
    c.set_header(HEADER_WORKSPACE_ID, WS.to_string());
    c.set_header(HEADER_FAMILY_ID, fam);
    Ok(c)
}

/// A metered, PIT-owned Iceberg table with `days` × 390 synthetic minute bars.
async fn metered_lake(db: &Db, tag: &str, days: i32) -> BenchResult<Lake> {
    let lake = Lake::new(db, tag, LAKE_FQN).await?;
    let (_, meta) = lake.meta().await?;
    let mut files = Vec::new();
    for d in 0..days {
        let b = bars(16_804 + d, "SYN", i64::from(d) * 390, 390, 7)?;
        files.push(lake.write(&meta, &b).await?);
    }
    lake.commit(append(files)).await?;
    Ok(lake)
}

/// S7: `s7_batches` × 131 072-row batches served by the gateway over local gRPC Flight SQL.
pub(crate) async fn s7_flight_throughput(p: &Params, db: &Db) -> BenchResult<Outcome> {
    let (store, _) = db.catalog("s7").await?;
    let fqn = "qdp.silver.stream_big";
    own(&store, fqn, WriterRole::Worker, AccessClass::Metered).await?;
    let gw = gateway(db, &store, 0x11)?;
    let n = ROWS_PER_BATCH as i64;
    let ts = TimestampMicrosecondArray::from(vec![1_451_865_600_000_000; ROWS_PER_BATCH]);
    let id: ArrayRef = Arc::new(Int64Array::from_iter_values(1..=n));
    let close: ArrayRef = Arc::new(Float64Array::from(vec![42.5; ROWS_PER_BATCH]));
    let at: ArrayRef = Arc::new(ts.with_timezone("+00:00"));
    let one = RecordBatch::try_from_iter([("id", id), ("available_at", at), ("close", close)])?;
    let mem = MemTable::try_new(one.schema(), vec![vec![one; p.s7_batches]])?;
    gw.register_extra_table(fqn, Arc::new(mem));
    let srv = spawn_flight_server(gw.clone(), SocketAddr::from(LOCAL)).await?;
    let mut cli = sql_client(&srv.grpc_uri(), "fam-s7").await?;
    let sql = "SELECT id, close FROM silver.stream_big";
    let info = cli.execute(sql.into(), None).await?;
    ReadReceiptV2::from_json_bytes(&info.app_metadata)?.verify_offline(&gw.verifying_key())?;
    let tkt = info.endpoint.first().and_then(|e| e.ticket.clone());
    let t0 = Instant::now();
    let mut st = cli.do_get(tkt.ok_or("no ticket")?).await?;
    let (mut rows, mut id_sum) = (0u64, 0i128);
    while let Some(b) = st.try_next().await? {
        let ids = b.column(0).as_any().downcast_ref::<Int64Array>();
        let ids = ids.ok_or("id col")?.values().iter();
        id_sum += ids.map(|&v| i128::from(v)).sum::<i128>();
        rows += b.num_rows() as u64;
    }
    let secs = t0.elapsed().as_secs_f64();
    srv.shutdown().await;
    let want = (ROWS_PER_BATCH * p.s7_batches) as f64;
    let bad_sum = id_sum != i128::from(n) * i128::from(n + 1) / 2 * p.s7_batches as i128;
    let release = !cfg!(debug_assertions);
    let (rps, floor) = (rows as f64 / secs, if release { 1e7 } else { 1e6 });
    let bad = f64::from(u8::from(bad_sum));
    Ok(Outcome {
        checks: vec![
            Check::new("rows_per_second", rps, ">=", floor, "rows/s"),
            Check::new("rows_received", rows as f64, "==", want, "rows"),
            Check::new("id_checksum_mismatch", bad, "==", 0.0, "flag"),
        ],
        details: json!({
            "batches": p.s7_batches, "rows_per_batch": ROWS_PER_BATCH, "seconds": secs,
            "floor_note": "10M rows/s is the release threshold; debug builds use a 1M rows/s floor",
        }),
    })
}

/// Coverage: signature verifies, the ledger entry at `seq` has the receipt's SHA and its digest
/// list contains the canonical claim digest, and the per-family chain verifies end to end.
type Chains = BTreeMap<String, Vec<LedgerEntry>>;
fn covered(r: &ReadReceiptV2, gw: &AccessGateway, chains: &Chains) -> BenchResult<bool> {
    let canon = canonical_json_string(&serde_json::to_value(&r.claim)?)?;
    let (dg, idx) = (sha256_hex(canon.as_bytes()), usize::try_from(r.seq - 1)?);
    let entry = chains.get(&r.claim.family_id).and_then(|c| c.get(idx));
    Ok(r.verify_offline(&gw.verifying_key()).is_ok()
        && entry.is_some_and(|e| {
            e.seq == r.seq
                && Some(&e.entry_sha256) == r.ledger_entry_sha256.as_ref()
                && e.receipt_digests.contains(&dg)
        }))
}

/// S9: `s9_reads` metered reads mixed across in-process plans, Flight SQL and ScanTask plans.
pub(crate) async fn s9_ledger_coverage(p: &Params, db: &Db) -> BenchResult<Outcome> {
    let lake = metered_lake(db, "s9", 4).await?;
    let gw = gateway(db, &lake.store, 0x11)?;
    let srv = spawn_flight_server(gw.clone(), SocketAddr::from(LOCAL)).await?;
    let fams = ["fam-a", "fam-b", "fam-c", "fam-d"];
    let mut clients = Vec::new();
    for f in fams {
        clients.push(sql_client(&srv.grpc_uri(), f).await?);
    }
    let (mut receipts, mut paths) = (Vec::new(), [0usize; 3]);
    let sql = format!("SELECT id, close FROM {LAKE_FQN} WHERE id % 7 = 0");
    for i in 0..p.s9_reads {
        let (k, path) = (i % fams.len(), i % 3);
        let req = AccessRequestContext::new("alice", WS, fams[k]);
        receipts.push(match path {
            0 => gw.plan_query(&req, &sql).await?.receipt,
            1 => {
                let info = clients[k].execute(sql.clone(), None).await?;
                ReadReceiptV2::from_json_bytes(&info.app_metadata)?
            }
            _ => gw.plan_scan_tasks(&req, LAKE_FQN, None).await?.receipt,
        });
        paths[path] += 1;
    }
    srv.shutdown().await;
    let mut chains = BTreeMap::new();
    for f in fams {
        chains.insert(f.to_owned(), gw.ledger().verify_ledger_chain(WS, f).await?);
    }
    let mut ok = 0usize;
    for r in &receipts {
        ok += usize::from(covered(r, &gw, &chains)?);
    }
    let n = receipts.len();
    let orphans = chains.values().map(Vec::len).sum::<usize>() as f64 - n as f64;
    let ratio = ok as f64 / n.max(1) as f64;
    Ok(Outcome {
        checks: vec![
            Check::new("ledger_coverage_ratio", ratio, ">=", 1.0, "ratio"),
            Check::new("orphan_ledger_entries", orphans, "==", 0.0, "entries"),
        ],
        details: json!({
            "reads": n, "covered": ok, "families": fams.len(),
            "via_plan_query": paths[0], "via_flight_sql": paths[1], "via_scan_tasks": paths[2],
        }),
    })
}

/// Flips one bit inside the base64-decoded payload, keeping a well-formed envelope.
fn flip_payload(t: &[u8], pos: usize) -> BenchResult<Vec<u8>> {
    let mut env: SignedTicket = serde_json::from_slice(t)?;
    let mut raw = B64.decode(&env.payload_b64)?;
    let i = pos % raw.len().max(1);
    if let Some(b) = raw.get_mut(i) {
        *b ^= 1 << (pos % 8);
    }
    env.payload_b64 = B64.encode(&raw);
    Ok(serde_json::to_vec(&env)?)
}

async fn rejected(gw: &AccessGateway, who: &str, t: &[u8], now: Option<i64>) -> bool {
    match gw.execute_signed_ticket(who, t, now).await {
        Err(_) => true,
        Ok(st) => st.try_collect::<Vec<RecordBatch>>().await.is_err(),
    }
}

/// S11: tampered (payload bit flips, MAC edits, raw byte flips), forged (foreign MAC key),
/// replayed (other principal) and expired ScanTask / query tickets must all be rejected.
pub(crate) async fn s11_ticket_tamper(p: &Params, db: &Db) -> BenchResult<Outcome> {
    let lake = metered_lake(db, "s11", 2).await?;
    let gw = gateway(db, &lake.store, 0x11)?;
    let rogue = gateway(db, &lake.store, 0x77)?;
    let srv = spawn_flight_server(gw.clone(), SocketAddr::from(LOCAL)).await?;
    let mut wire = FlightServiceClient::new(chan(&srv.grpc_uri()).await?);
    let req = AccessRequestContext::new("alice", WS, "fam-s11");
    let sql = format!("SELECT id FROM {LAKE_FQN}");
    let (mut tickets, mut forged) = (Vec::new(), Vec::new());
    for (g, out) in [(&gw, &mut tickets), (&rogue, &mut forged)] {
        for i in 0..p.s11_tickets {
            if i % 2 == 0 {
                out.push(g.plan_query(&req, &sql).await?.signed_ticket);
            } else {
                let plan = g.plan_scan_tasks(&req, LAKE_FQN, None).await?;
                out.extend(plan.signed_tickets);
            }
        }
    }
    let (mut attacks, mut blocked, mut kinds) = (0usize, 0usize, BTreeMap::<&str, usize>::new());
    let mut tally = |k: &'static str, rej: bool| {
        attacks += 1;
        blocked += usize::from(rej);
        *kinds.entry(k).or_default() += 1;
    };
    let (mut controls_ok, ttl_us) = (0usize, 300_000_000i64);
    for (i, t) in tickets.iter().enumerate() {
        controls_ok += usize::from(!rejected(&gw, "alice", t, None).await);
        for f in 0..p.s11_flips {
            let pos = i * 131 + f * 977;
            let flipped = flip_payload(t, pos)?;
            let rej = rejected(&gw, "alice", &flipped, None).await;
            tally("payload_bit_flip", rej);
            let mut raw = t.clone();
            raw[pos % t.len()] ^= 1 << (f % 8);
            let rej = rejected(&gw, "alice", &raw, None).await;
            tally("envelope_byte_flip", rej);
        }
        let mut env: SignedTicket = serde_json::from_slice(t)?;
        env.mac_hex = sha256_hex(env.mac_hex.as_bytes());
        let bad_mac = serde_json::to_vec(&env)?;
        tally("mac_replaced", rejected(&gw, "alice", &bad_mac, None).await);
        tally("principal_replay", rejected(&gw, "bob", t, None).await);
        let late = Some(chrono::Utc::now().timestamp_micros() + 2 * ttl_us);
        tally("expired", rejected(&gw, "alice", t, late).await);
        // Over the wire: a tampered ticket through raw Flight DoGet with a valid bearer token.
        let mut r = tonic::Request::new(Ticket::new(flip_payload(t, i)?));
        let bearer = "Bearer tok-alice".parse()?;
        r.metadata_mut().insert("authorization", bearer);
        let ok = match wire.do_get(r).await {
            Err(_) => false,
            Ok(s) => s.into_inner().try_collect::<Vec<_>>().await.is_ok(),
        };
        tally("wire_tampered", !ok);
    }
    for t in &forged {
        tally("foreign_key_forgery", rejected(&gw, "alice", t, None).await);
    }
    srv.shutdown().await;
    let ratio = blocked as f64 / attacks.max(1) as f64;
    let accepted = (attacks - blocked) as f64;
    let (ctl, base) = (controls_ok as f64, tickets.len() as f64);
    Ok(Outcome {
        checks: vec![
            Check::new("rejection_ratio", ratio, ">=", 1.0, "ratio"),
            Check::new("accepted_forgeries", accepted, "==", 0.0, "tickets"),
            Check::new("valid_controls_accepted", ctl, "==", base, "tickets"),
        ],
        details: json!({"attacks": attacks, "rejected": blocked, "by_kind": kinds}),
    })
}
