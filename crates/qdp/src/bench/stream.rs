//! Stream-plane scenarios: S6 1-minute WAL host loss (RPO) and S13 15-minute `StreamAppend`
//! lifecycle with maintenance, through `qdp-ingest` WAL, `qdp-lake` folds and `StreamTailProvider`.

use super::fixture::{Db, own};
use super::{BenchResult, Check, Outcome, Params};
use arrow::array::{AsArray, RecordBatch};
use arrow::datatypes::{Float64Type, Int64Type};
use object_store::local::LocalFileSystem;
use object_store::{ObjectStore, ObjectStoreExt};
use qdp_catalog::{AccessClass, CatalogStore, StreamTableSpec};
use qdp_core::{PriceDomain, TimestampUs as Ts};
use qdp_ingest::{
    AtomicClock, IngestBatch, IngestClock, IngestSink, IntervalCode, ObjectStoreWalSink,
    RawBarPayload, StreamKey, WalSinkConfig, compute_batch_idempotency_key,
    sealed_bar_arrow_schema, sealed_bars_to_record_batch,
};
use qdp_lake::{
    ObjectStoreRegistry, SqlLakeCommitter, StreamTableMaintainer, StreamWalCompactor, WriterRole,
    create_stream_table,
};
use qdp_query::provider::StreamTailProvider;
use serde_json::json;
use std::sync::Arc;

const T0: i64 = 1_704_067_200_000_000;
const MIN: i64 = 60_000_000;
const TABLE: &str = "silver.stream_bars";
const SQL: &str = "SELECT CAST(event_time_us AS BIGINT), revision_seq, close, \
    CAST(available_at_us AS BIGINT) FROM t ORDER BY 1";

struct Stream {
    url: String,
    wh: String,
    store: CatalogStore,
    lake: SqlLakeCommitter,
    clock: Arc<AtomicClock>,
    sink: ObjectStoreWalSink,
}

async fn setup(db: &Db, tag: &str) -> BenchResult<Stream> {
    let (store, url) = db.catalog(tag).await?;
    own(&store, TABLE, WriterRole::Ingest, AccessClass::Metered).await?;
    let wh = db.warehouse(tag);
    let lake = SqlLakeCommitter::from_pool(store.pool().clone(), "qdp", &wh);
    let (schema, spec) = (sealed_bar_arrow_schema(), StreamTableSpec::sealed_bars());
    create_stream_table(&lake, WriterRole::Ingest, TABLE, &schema, &spec).await?;
    let clock = Arc::new(AtomicClock::new(Ts(T0)));
    let os: Arc<dyn ObjectStore> = Arc::new(LocalFileSystem::new());
    let cfg = WalSinkConfig::new(TABLE, format!("{wh}/_wal"));
    let sink = ObjectStoreWalSink::new(cfg, os, store.clone(), clock.clone());
    Ok(Stream {
        url,
        wh,
        store,
        lake,
        clock,
        sink,
    })
}

fn key() -> StreamKey {
    StreamKey::new("qdp-bench", "SIMX", "AAA", IntervalCode::M1)
}

/// One sealed synthetic 1-minute bar for `minute`, available at `avail`.
fn sealed(minute: i64, avail: i64) -> BenchResult<IngestBatch> {
    let (open_time_us, px) = (T0 + minute * MIN, 100.0 + minute as f64);
    let raw = RawBarPayload {
        symbol: "AAA".into(),
        open_time_us,
        close_time_us: open_time_us + MIN,
        open: px,
        high: px,
        low: px,
        close: px,
        volume: 1.0,
        turnover: None,
        mark_close: None,
        funding_rate: None,
        seq: None,
        is_closed: true,
    };
    let r = raw.validate_into_sealed(&key(), PriceDomain::PositiveOnly, Ts(avail))?;
    let e = [(r.bar.open_time.0, 0, r.content_sha256.as_str())];
    Ok(IngestBatch {
        idempotency_key: compute_batch_idempotency_key("qdp.batch.sealed.v1", &key(), e),
        key: key(),
        records: sealed_bars_to_record_batch(std::slice::from_ref(&r))?,
        sealed_upto: Some(r.bar.close_time),
    })
}

/// Writes bar `m` with the clock at one second past its close (the live cadence).
async fn tick(s: &Stream, m: i64) -> BenchResult<i64> {
    let now = T0 + (m + 1) * MIN + 1_000_000;
    s.clock.set(Ts(now));
    s.sink.write_sealed_batch(sealed(m, now)?).await?;
    Ok(now)
}

type Row = (i64, i64, f64, i64);

/// A fresh disk-less query node: new pool, pointer, `StreamTailProvider` (lake ∪ WAL tail).
async fn read_back(s: Stream, db: &Db, tag: &str) -> BenchResult<Vec<Row>> {
    drop(s.sink);
    s.store.close().await;
    let store = CatalogStore::connect(&s.url).await?;
    let lake = SqlLakeCommitter::from_pool(store.pool().clone(), "qdp", &s.wh);
    let (loc, _) = lake.load_table(TABLE).await?;
    let eng = super::fixture::engine(db, tag)?;
    let prov = StreamTailProvider::open(&eng, &store, TABLE, &loc, None).await?;
    let ctx = eng.new_session();
    ctx.register_table("t", Arc::new(prov))?;
    let bs: Vec<RecordBatch> = ctx.sql(SQL).await?.collect().await?;
    store.close().await;
    let mut out = Vec::new();
    for b in bs {
        let i = |k: usize| b.column(k).as_primitive::<Int64Type>().clone();
        let (e, r, a, c) = (i(0), i(1), i(3), b.column(2).as_primitive::<Float64Type>());
        out.extend((0..b.num_rows()).map(|k| (e.value(k), r.value(k), c.value(k), a.value(k))));
    }
    Ok(out)
}

/// S6: `s6_minutes` of 1m bars, folded every 15 minutes; the host dies after the last write
/// without flush or final fold. Every bar whose 1-minute WAL window closed must read back.
pub(crate) async fn s6_wal_host_loss(p: &Params, db: &Db) -> BenchResult<Outcome> {
    let s = setup(db, "s6").await?;
    let comp = StreamWalCompactor::new(s.lake.clone(), WriterRole::Ingest);
    let mut folds = 0usize;
    for m in 0..p.s6_minutes {
        let now = tick(&s, m).await?;
        // Fold on the 15-minute cadence, but never after the final quarter: crash precedes it.
        if m % 15 == 14 && m + 15 < p.s6_minutes {
            folds += usize::from(comp.compact_once(TABLE, now).await?.is_some());
        }
    }
    let segments = s.store.wal_segments_after(TABLE, 0, None).await?.len();
    let crash_us = s.clock.now_us().0;
    // Host loss: `read_back` drops the sink (and its in-memory open window) unflushed, unfolded.
    let rows = read_back(s, db, "s6").await?;
    // Sealed = every minute whose WAL window closed before the crash (all but the open one).
    let sealed_n = p.s6_minutes - 1;
    let got: Vec<i64> = rows.iter().map(|r| r.0).collect();
    let missing = |m: &i64| got.binary_search(&(T0 + m * MIN)).is_err();
    let lost = (0..sealed_n).filter(missing).count();
    let dup = got.windows(2).filter(|w| w[0] == w[1]).count();
    let durable = rows.iter().map(|r| r.3).max().unwrap_or(T0);
    let rpo_s = (crash_us - durable) as f64 / 1e6;
    Ok(Outcome {
        checks: vec![
            Check::new("sealed_rows_lost", lost as f64, "==", 0.0, "rows"),
            Check::new("rpo_seconds", rpo_s, "<=", 60.0, "s"),
            Check::new("duplicate_rows", dup as f64, "==", 0.0, "rows"),
        ],
        details: json!({
            "minutes_written": p.s6_minutes, "sealed_rows": sealed_n, "rows_read": rows.len(),
            "lake_folds_before_crash": folds, "wal_segments": segments,
            "unfolded_tail_minutes": p.s6_minutes - 15 * folds as i64,
        }),
    })
}

/// S13: `s13_cycles` × 15-minute `StreamAppend` folds with stream maintenance (expire on the
/// 24h boundary); `metadata.json` must stay < 256 KiB with zero row loss.
pub(crate) async fn s13_stream_lifecycle(p: &Params, db: &Db) -> BenchResult<Outcome> {
    let s = setup(db, "s13").await?;
    let comp = StreamWalCompactor::new(s.lake.clone(), WriterRole::Ingest);
    let maint = StreamTableMaintainer::new(s.lake.clone(), WriterRole::Ingest, Default::default());
    let (mut gc, mut max_meta, mut folds) = (0usize, 0u64, 0usize);
    let reg = ObjectStoreRegistry::shared();
    for cycle in 0..p.s13_cycles {
        let mut now = T0;
        for i in 0..15 {
            now = tick(&s, cycle * 15 + i).await?;
        }
        s.sink.flush().await?;
        folds += usize::from(comp.compact_once(TABLE, now).await?.is_some());
        if cycle % 4 == 3 {
            gc += maint
                .run(TABLE, now, cycle % 96 == 95)
                .await?
                .deleted_wal_segments;
        }
        let (loc, _) = s.lake.load_table(TABLE).await?;
        let (os, path) = reg.resolve(&loc)?;
        max_meta = max_meta.max(os.head(&path).await?.size);
    }
    let (_, meta) = s.lake.load_table(TABLE).await?;
    let left = s.store.wal_segments_after(TABLE, 0, None).await?.len();
    let rows = read_back(s, db, "s13").await?;
    let want = p.s13_cycles * 15;
    let have: std::collections::HashSet<(i64, u64)> =
        rows.iter().map(|r| (r.0, r.2.to_bits())).collect();
    let lost = (0..want)
        .filter(|&m| !have.contains(&(T0 + m * MIN, (100.0 + m as f64).to_bits())))
        .count();
    let mx = max_meta as f64;
    Ok(Outcome {
        checks: vec![
            Check::new("metadata_json_max_bytes", mx, "<", 262_144.0, "bytes"),
            Check::new("rows_lost", lost as f64, "==", 0.0, "rows"),
            Check::new("rows_read", rows.len() as f64, "==", want as f64, "rows"),
            Check::new("folds", folds as f64, "==", p.s13_cycles as f64, "count"),
        ],
        details: json!({
            "cycles": p.s13_cycles, "snapshots": meta.snapshots().count(),
            "metadata_log_entries": meta.metadata_log().len(),
            "wal_segments_gc": gc, "wal_segments_left": left,
        }),
    })
}
