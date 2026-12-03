//! Contract and fault-injection test suite for `qdp-ingest` across SQLite and PostgreSQL 16
//! against a real local loopback WebSocket + HTTP REST mock exchange (`127.0.0.1:0`).

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError, RwLock};
use std::time::Duration;

use arrow::array::{AsArray, BooleanArray, Float64Array, UInt64Array};
use arrow::datatypes::TimestampMicrosecondType;
use arrow::record_batch::RecordBatch;
use async_trait::async_trait;
use axum::extract::{Query, State};
use axum::http::StatusCode;
use axum::{Json, Router, routing::get};
use futures::SinkExt;
use qdp_catalog::{CatalogDbConfig, CatalogStore};
use qdp_core::{PriceDomain, TimestampUs as Ts};
use qdp_ingest::{
    AtomicClock, HttpWsVenueConnector, IngestBatch, IngestClock, IngestError, IngestSink,
    IntervalCode, RawBarPayload, RestBarsPage, RevisionBatch, ShardAssignment,
    StreamHealthState as HS, StreamKey, StreamWorker, StreamWorkerConfig, VenueCapabilities,
    WatermarkStore, WsWireFrame, shard_for,
};
use serde::Deserialize;
use tokio::net::TcpListener;
use tokio::sync::Notify;
use tokio_tungstenite::tungstenite::Message;
use tokio_util::sync::CancellationToken;

const T0: i64 = 1_704_067_200_000_000;
const MIN_US: i64 = 60_000_000;
const DAY_US: i64 = 86_400_000_000;

async fn on_every_backend(test: &str, check: impl AsyncFn(&CatalogStore)) {
    let dir = tempfile::tempdir().expect("tempdir");
    let url = format!("sqlite://{}", dir.path().join("ingest.db").display());
    let sq = CatalogStore::connect(&url).await.expect("sqlite");
    sq.run_migrations().await.expect("sqlite migrations");
    check(&sq).await;
    sq.close().await;

    let Ok(pg_url) = std::env::var("QDP_TEST_PG_URL") else {
        return;
    };
    let db = format!("qdp_ingest_it_{test}");
    let (base, _) = pg_url.rsplit_once('/').expect("pg db url");
    let admin = CatalogStore::connect(&pg_url).await.expect("pg admin");
    let drop_db = format!("DROP DATABASE IF EXISTS {db} WITH (FORCE)");
    admin.execute_sql(&drop_db).await.expect("drop stale");
    admin
        .execute_sql(&format!("CREATE DATABASE {db}"))
        .await
        .expect("create db");
    let pg = CatalogStore::from_pool(
        CatalogDbConfig::new(format!("{base}/{db}"))
            .max_connections(4)
            .connect()
            .await
            .expect("pg"),
    );
    assert_eq!(pg.backend_name(), "postgres");
    pg.run_migrations().await.expect("pg migrations");
    check(&pg).await;
    pg.close().await;
    admin.execute_sql(&drop_db).await.expect("drop db");
    admin.close().await;
}

#[derive(Default)]
struct RecordingSink {
    sealed: Mutex<Vec<IngestBatch>>,
    sealed_dedup: Mutex<Vec<Row>>,
    seen_batches: Mutex<BTreeSet<String>>,
    seen_rows: Mutex<BTreeSet<(StreamKey, i64, u64)>>,
    revisions: Mutex<Vec<RevisionBatch>>,
}

#[derive(Debug, Clone)]
struct Row {
    sym: String,
    ev: i64,
    cl: i64,
    av: i64,
    close: f64,
    vol: f64,
    rseq: u64,
    is_rev: bool,
}

impl RecordingSink {
    fn rows_of(b: &RecordBatch) -> Vec<Row> {
        let col = |n| b.column_by_name(n).expect(n);
        let sym = col("symbol").as_string::<i32>();
        let ev = col("event_time_us").as_primitive::<TimestampMicrosecondType>();
        let cl = col("close_time_us").as_primitive::<TimestampMicrosecondType>();
        let av = col("available_at_us").as_primitive::<TimestampMicrosecondType>();
        let close = col("close")
            .as_any()
            .downcast_ref::<Float64Array>()
            .expect("f64");
        let vol = col("volume")
            .as_any()
            .downcast_ref::<Float64Array>()
            .expect("f64");
        let rseq = col("revision_seq")
            .as_any()
            .downcast_ref::<UInt64Array>()
            .expect("u64");
        let rev = col("is_revision")
            .as_any()
            .downcast_ref::<BooleanArray>()
            .expect("bool");
        (0..b.num_rows())
            .map(|i| Row {
                sym: sym.value(i).into(),
                ev: ev.value(i),
                cl: cl.value(i),
                av: av.value(i),
                close: close.value(i),
                vol: vol.value(i),
                rseq: rseq.value(i),
                is_rev: rev.value(i),
            })
            .collect()
    }
    fn sealed_rows(&self) -> Vec<Row> {
        self.sealed_dedup
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }
    fn uptos(&self) -> Vec<i64> {
        let g = self.sealed.lock().unwrap_or_else(PoisonError::into_inner);
        g.iter()
            .filter_map(|b| b.sealed_upto.map(|t| t.0))
            .collect()
    }
    fn rev_count(&self) -> usize {
        self.revisions
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .len()
    }
}

#[async_trait]
impl IngestSink for RecordingSink {
    async fn write_sealed_batch(&self, b: IngestBatch) -> Result<(), IngestError> {
        assert!(!b.idempotency_key.is_empty());
        if !self
            .seen_batches
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(b.idempotency_key.clone())
        {
            return Ok(());
        }
        let mut seen = self
            .seen_rows
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let mut out = self
            .sealed_dedup
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        for row in Self::rows_of(&b.records) {
            if seen.insert((b.key.clone(), row.ev, row.rseq)) {
                out.push(row);
            }
        }
        self.sealed
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(b);
        Ok(())
    }
    async fn write_revision_batch(&self, b: RevisionBatch) -> Result<(), IngestError> {
        assert!(!b.idempotency_key.is_empty());
        if !self
            .seen_batches
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(b.idempotency_key.clone())
        {
            return Ok(());
        }
        self.revisions
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(b);
        Ok(())
    }
}

enum WsStep {
    Bar(RawBarPayload),
    Raw(String),
    Wait(Arc<Notify>),
    Close,
}
type StoreKey = (String, String, String);
struct MockState {
    bars: RwLock<BTreeMap<StoreKey, BTreeMap<i64, RawBarPayload>>>,
    rest_ok: AtomicBool,
    rest_overshoot: AtomicBool,
    ws_ok: AtomicBool,
    rest_reqs: AtomicUsize,
    scripts: Mutex<VecDeque<Vec<WsStep>>>,
}
struct MockExchange {
    st: Arc<MockState>,
    ws_url: String,
    rest_url: String,
    cancel: CancellationToken,
}

#[derive(Deserialize)]
struct BarsQ {
    venue: String,
    symbol: String,
    interval: String,
    start_us: i64,
    end_us: i64,
    limit: usize,
}

async fn rest_bars(
    State(st): State<Arc<MockState>>,
    Query(q): Query<BarsQ>,
) -> Result<Json<RestBarsPage>, StatusCode> {
    st.rest_reqs.fetch_add(1, Ordering::SeqCst);
    if !st.rest_ok.load(Ordering::SeqCst) {
        return Err(StatusCode::SERVICE_UNAVAILABLE);
    }
    let g = st.bars.read().unwrap_or_else(PoisonError::into_inner);
    let key = (q.venue, q.symbol, q.interval);
    let all: Vec<_> = g
        .get(&key)
        .map(|m| {
            let mut v: Vec<_> = m
                .range(q.start_us..=q.end_us)
                .map(|(_, b)| b.clone())
                .collect();
            if st.rest_overshoot.load(Ordering::SeqCst)
                && let Some((_, extra)) = m.range((q.end_us + 1)..).next()
            {
                v.push(extra.clone());
            }
            v
        })
        .unwrap_or_default();
    let lim = q.limit.max(1);
    let has_more = all.len() > lim;
    let next_start_us = has_more.then(|| all[lim].open_time_us);
    Ok(Json(RestBarsPage {
        bars: all.into_iter().take(lim).collect(),
        has_more,
        next_start_us,
    }))
}

impl MockExchange {
    async fn start() -> Self {
        let st = Arc::new(MockState {
            bars: RwLock::new(BTreeMap::new()),
            rest_ok: AtomicBool::new(true),
            rest_overshoot: AtomicBool::new(false),
            ws_ok: AtomicBool::new(true),
            rest_reqs: AtomicUsize::new(0),
            scripts: Mutex::new(VecDeque::new()),
        });
        let cancel = CancellationToken::new();
        let rl = TcpListener::bind("127.0.0.1:0").await.expect("rest");
        let raddr = rl.local_addr().expect("raddr");
        let app = Router::new()
            .route("/bars", get(rest_bars))
            .with_state(Arc::clone(&st));
        let rc = cancel.clone();
        tokio::spawn(async move {
            let _ = axum::serve(rl, app)
                .with_graceful_shutdown(async move { rc.cancelled().await })
                .await;
        });

        let wl = TcpListener::bind("127.0.0.1:0").await.expect("ws");
        let waddr = wl.local_addr().expect("waddr");
        let (wst, wc) = (Arc::clone(&st), cancel.clone());
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    () = wc.cancelled() => break,
                    acc = wl.accept() => {
                        let Ok((stream, _)) = acc else { break; };
                        if !wst.ws_ok.load(Ordering::SeqCst) { continue; }
                        let script = wst.scripts.lock().unwrap_or_else(PoisonError::into_inner).pop_front().unwrap_or_default();
                        let cc = wc.clone();
                        tokio::spawn(async move {
                            let Ok(mut ws) = tokio_tungstenite::accept_async(stream).await else { return; };
                            for step in script {
                                match step {
                                    WsStep::Bar(b) => {
                                        let txt = serde_json::to_string(&WsWireFrame::Bar(b)).expect("json");
                                        if ws.send(Message::Text(txt.into())).await.is_err() { return; }
                                    }
                                    WsStep::Raw(s) => { if ws.send(Message::Text(s.into())).await.is_err() { return; } }
                                    WsStep::Wait(n) => { tokio::select! { () = cc.cancelled() => return, () = n.notified() => {} } }
                                    WsStep::Close => { let _ = ws.close(None).await; return; }
                                }
                            }
                            cc.cancelled().await;
                        });
                    }
                }
            }
        });
        Self {
            st,
            ws_url: format!("ws://{waddr}/ws"),
            rest_url: format!("http://{raddr}/"),
            cancel,
        }
    }
    fn seed(&self, k: &StreamKey, b: RawBarPayload) {
        let mut g = self.st.bars.write().unwrap_or_else(PoisonError::into_inner);
        g.entry((
            k.venue.clone(),
            k.symbol.clone(),
            k.interval.as_str().into(),
        ))
        .or_default()
        .insert(b.open_time_us, b);
    }
    fn push_ws(&self, steps: Vec<WsStep>) {
        self.st
            .scripts
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push_back(steps);
    }
    fn conn(&self, caps: VenueCapabilities) -> Arc<HttpWsVenueConnector> {
        Arc::new(
            HttpWsVenueConnector::new("mock", &self.ws_url, &self.rest_url, caps).expect("conn"),
        )
    }
}

impl Drop for MockExchange {
    fn drop(&mut self) {
        self.cancel.cancel();
    }
}

fn bar(
    sym: &str,
    open: i64,
    iv: i64,
    close: f64,
    vol: f64,
    seq: Option<u64>,
    closed: bool,
) -> RawBarPayload {
    let o = close - 0.5;
    RawBarPayload {
        symbol: sym.into(),
        open_time_us: open,
        close_time_us: open + iv,
        open: o,
        high: close.max(o) + 1.0,
        low: close.min(o) - 1.0,
        close,
        volume: vol,
        turnover: Some(close.abs() * vol),
        mark_close: Some(close),
        funding_rate: Some(0.0001),
        seq,
        is_closed: closed,
    }
}

async fn wait_for(mut pred: impl FnMut() -> bool, desc: &str) {
    let dl = tokio::time::Instant::now() + Duration::from_secs(5);
    while tokio::time::Instant::now() < dl {
        if pred() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(15)).await;
    }
    panic!("timeout waiting for: {desc}");
}

#[tokio::test]
async fn seventeen_min_outage_and_crash_restart_recover_zero_loss_zero_out_of_order() {
    on_every_backend("outage_crash_recover", async |catalog| {
        let ex = MockExchange::start().await;
        let key = StreamKey::new("mock", "BYBIT", "BTCUSDT", IntervalCode::M1);
        let b = |i: i64, px: f64, seq, closed| {
            bar("BTCUSDT", T0 + i * MIN_US, MIN_US, px, 10.0, seq, closed)
        };
        for i in 0..5 {
            ex.seed(&key, b(i, 40_000.0 + i as f64, None, true));
        }
        let caps = VenueCapabilities {
            max_bars_per_rest_page: 5,
            finality_lag: Duration::from_secs(1),
            heartbeat_timeout: Duration::from_secs(5),
            ..VenueCapabilities::default()
        };
        let clock = Arc::new(AtomicClock::new(Ts(T0 + 5 * MIN_US + 5_000_000)));
        let (sink, wm) = (
            Arc::new(RecordingSink::default()),
            WatermarkStore::new(catalog.clone()),
        );

        let outage_go = Arc::new(Notify::new());
        let mut s1: Vec<_> = (0..5)
            .map(|i| WsStep::Bar(b(i, 40_000.0 + i as f64, Some(i as u64 + 1), true)))
            .collect();
        s1.extend([
            WsStep::Wait(Arc::clone(&outage_go)),
            WsStep::Bar(b(5, 40_005.0, Some(6), false)),
            WsStep::Bar(b(20, 40_020.0, Some(12), true)),
            WsStep::Raw("{bad_json".into()),
            WsStep::Close,
        ]);
        ex.push_ws(s1);

        let cfg = StreamWorkerConfig {
            reorder_buffer_capacity: 64,
            rest_reconcile_interval: Duration::from_secs(3600),
            reconnect_base_delay: Duration::from_millis(25),
            reconnect_max_delay: Duration::from_millis(100),
            ..StreamWorkerConfig::default()
        };
        let w1 = StreamWorker::new(cfg.clone(), ex.conn(caps.clone()), wm.clone(), sink.clone())
            .with_clock(clock.clone());
        let h1 = tokio::spawn({
            let (w, k) = (w1.clone(), key.clone());
            async move { w.run_stream(k, CancellationToken::new()).await }
        });
        wait_for(
            || sink.sealed_rows().len() == 5,
            "w1 seals 5 REST-verified bars",
        )
        .await;
        ex.st.rest_ok.store(false, Ordering::SeqCst);
        outage_go.notify_one();
        wait_for(
            || {
                w1.transition_history()
                    .iter()
                    .any(|t| t.from == HS::Healthy && t.to == HS::DataDegraded)
            },
            "w1 enters DataDegraded",
        )
        .await;

        let deg = wm.load_watermark(&key).await.expect("wm").expect("row");
        assert_eq!(
            (deg.health_state, deg.sealed_upto),
            (HS::DataDegraded, Some(Ts(T0 + 5 * MIN_US)))
        );
        assert!(deg.open_gap_count >= 1);

        // Simulate abrupt SIGKILL during the 17-minute outage.
        ex.st.ws_ok.store(false, Ordering::SeqCst);
        h1.abort();
        let _ = h1.await;

        for i in 5..25 {
            ex.seed(&key, b(i, 40_000.0 + i as f64, None, true));
        }
        let rec_start = T0 + 25 * MIN_US + 5_000_000;
        clock.set(Ts(rec_start));

        let live_go = Arc::new(Notify::new());
        ex.push_ws(vec![
            WsStep::Bar(b(3, 40_003.0, Some(1), true)),
            WsStep::Bar(b(10, 99_999.0, Some(2), true)),
            WsStep::Bar(b(24, 40_024.0, Some(3), true)),
            WsStep::Bar(b(22, 40_022.0, Some(4), true)),
            WsStep::Bar(b(23, 40_023.0, Some(5), true)),
            WsStep::Wait(Arc::clone(&live_go)),
            WsStep::Bar(b(25, 99_925.0, Some(6), true)),
        ]);
        ex.st.ws_ok.store(true, Ordering::SeqCst);

        let w2 = StreamWorker::new(cfg, ex.conn(caps), wm.clone(), sink.clone())
            .with_clock(clock.clone());
        let c2 = CancellationToken::new();
        let h2 = tokio::spawn({
            let (w, k, c) = (w2.clone(), key.clone(), c2.clone());
            async move { w.run_stream(k, c).await }
        });
        wait_for(
            || {
                w2.metrics_snapshot(&key)
                    .is_some_and(|m| m.ws_messages_received >= 5)
            },
            "w2 buffers ws",
        )
        .await;
        assert_eq!(
            sink.sealed_rows().len(),
            5,
            "sealed_upto must remain frozen across out-of-order ws"
        );

        ex.st.rest_ok.store(true, Ordering::SeqCst);
        wait_for(
            || {
                w2.metrics_snapshot(&key).is_some_and(|m| {
                    m.state == HS::Healthy && m.sealed_upto == Some(Ts(T0 + 25 * MIN_US))
                })
            },
            "w2 recovers to Healthy",
        )
        .await;
        ex.seed(&key, b(25, 40_025.0, None, true));
        clock.set(Ts(T0 + 26 * MIN_US + 5_000_000));
        live_go.notify_one();
        wait_for(
            || {
                sink.sealed_rows().len() == 26
                    && w2
                        .metrics_snapshot(&key)
                        .is_some_and(|m| m.sealed_upto == Some(Ts(T0 + 26 * MIN_US)))
            },
            "live bar 25 sealed and committed",
        )
        .await;
        c2.cancel();
        h2.await.expect("join w2").expect("clean exit");

        let mut trace: Vec<_> = w1
            .transition_history()
            .into_iter()
            .chain(w2.transition_history())
            .map(|t| (t.from, t.to))
            .collect();
        trace.dedup();
        assert!(
            trace.contains(&(HS::Healthy, HS::DataDegraded)),
            "{trace:?}"
        );
        assert!(
            trace.contains(&(HS::DataDegraded, HS::CatchingUp)),
            "{trace:?}"
        );
        assert!(trace.contains(&(HS::CatchingUp, HS::Healthy)), "{trace:?}");

        let rows = sink.sealed_rows();
        assert_eq!(rows.len(), 26);
        for (i, r) in rows.iter().enumerate() {
            let exp = T0 + (i as i64) * MIN_US;
            assert_eq!((r.ev, r.cl), (exp, exp + MIN_US));
            assert_eq!(
                r.close,
                40_000.0 + i as f64,
                "authoritative close on bar {i}"
            );
            assert!(r.av >= r.cl);
            if (5..25).contains(&i) {
                assert!(r.av >= rec_start, "backfilled bar {i} forged available_at");
            }
        }
        assert!(sink.uptos().windows(2).all(|w| w[1] > w[0]));
        assert!(ex.st.rest_reqs.load(Ordering::SeqCst) >= 4);

        let fin = wm.load_watermark(&key).await.expect("final").expect("row");
        assert_eq!(
            (fin.health_state, fin.open_gap_count, fin.sealed_upto),
            (HS::Healthy, 0, Some(Ts(T0 + 26 * MIN_US)))
        );
        assert!(fin.ws_mismatch_count_24h >= 2);

        // Regression A [M1+L1]: finality_lag (90s) >= interval (1m) keeps Healthy with unclosed seq.
        let fast_cfg = StreamWorkerConfig {
            rest_reconcile_interval: Duration::from_secs(3600),
            reconnect_base_delay: Duration::from_millis(25),
            reconnect_max_delay: Duration::from_millis(100),
            ..StreamWorkerConfig::default()
        };
        let k_lag = StreamKey::new("mock", "BYBIT", "LAG90USDT", IntervalCode::M1);
        let bl = |i: i64, seq, cl| {
            bar(
                "LAG90USDT",
                T0 + i * MIN_US,
                MIN_US,
                500.0 + i as f64,
                20.0,
                seq,
                cl,
            )
        };
        for i in 0..8 {
            ex.seed(&k_lag, bl(i, None, true));
        }
        let lag_caps = VenueCapabilities {
            finality_lag: Duration::from_secs(90),
            heartbeat_timeout: Duration::from_secs(5),
            ..VenueCapabilities::default()
        };
        let (lag_clk, lag_sink) = (
            Arc::new(AtomicClock::new(Ts(T0 + 7 * MIN_US))),
            Arc::new(RecordingSink::default()),
        );
        let w_lag = StreamWorker::new(
            fast_cfg.clone(),
            ex.conn(lag_caps),
            wm.clone(),
            lag_sink.clone(),
        )
        .with_clock(lag_clk.clone());
        assert_eq!(
            w_lag
                .backfill_range(&k_lag, Ts(T0), Ts(T0 + 4 * MIN_US))
                .await
                .expect("bf lag")
                .bars_sealed,
            5
        );
        let (n6, n7) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
        ex.push_ws(vec![
            WsStep::Bar(bl(5, Some(1), true)),
            WsStep::Wait(Arc::clone(&n6)),
            WsStep::Bar(bl(6, Some(2), false)),
            WsStep::Bar(bl(6, Some(3), true)),
            WsStep::Wait(Arc::clone(&n7)),
            WsStep::Bar(bl(7, Some(4), true)),
        ]);
        lag_clk.set(Ts(T0 + 6 * MIN_US + 1_000_000));
        let c_lag = CancellationToken::new();
        let h_lag = tokio::spawn({
            let (w, k, c) = (w_lag.clone(), k_lag.clone(), c_lag.clone());
            async move { w.run_stream(k, c).await }
        });
        wait_for(
            || {
                w_lag
                    .metrics_snapshot(&k_lag)
                    .is_some_and(|m| m.ws_messages_received >= 1)
            },
            "lag bar 5",
        )
        .await;
        lag_clk.set(Ts(T0 + 7 * MIN_US + 1_000_000));
        n6.notify_one();
        wait_for(
            || {
                w_lag
                    .metrics_snapshot(&k_lag)
                    .is_some_and(|m| m.ws_messages_received >= 3)
            },
            "lag bar 6",
        )
        .await;
        assert!(
            w_lag.transition_history().is_empty(),
            "must stay Healthy when finality_lag >= interval"
        );
        lag_clk.set(Ts(T0 + 8 * MIN_US + 1_000_000));
        n7.notify_one();
        wait_for(
            || {
                w_lag
                    .metrics_snapshot(&k_lag)
                    .is_some_and(|m| m.sealed_upto == Some(Ts(T0 + 6 * MIN_US)))
            },
            "lag 5 sealed",
        )
        .await;
        lag_clk.set(Ts(T0 + 9 * MIN_US + 35_000_000));
        wait_for(
            || {
                w_lag
                    .metrics_snapshot(&k_lag)
                    .is_some_and(|m| m.sealed_upto == Some(Ts(T0 + 8 * MIN_US)))
            },
            "lag 6..7 sealed",
        )
        .await;
        c_lag.cancel();
        h_lag.await.expect("join lag").expect("clean lag");
        assert!(w_lag.transition_history().is_empty() && lag_sink.sealed_rows().len() == 8);

        // Regression B [M1]: cold-start upto == None gap bar(10) -> bar(20) degrades and recovers.
        let k_cold = StreamKey::new("mock", "BYBIT", "COLDGAPUSDT", IntervalCode::M1);
        let bc = |i: i64, seq| {
            bar(
                "COLDGAPUSDT",
                T0 + i * MIN_US,
                MIN_US,
                700.0 + i as f64,
                30.0,
                seq,
                true,
            )
        };
        for i in 10..=20 {
            ex.seed(&k_cold, bc(i, None));
        }
        ex.push_ws(vec![
            WsStep::Bar(bc(10, Some(1))),
            WsStep::Bar(bc(20, Some(2))),
        ]);
        let (cold_clk, cold_sink) = (
            Arc::new(AtomicClock::new(Ts(T0 + 21 * MIN_US + 10_000_000))),
            Arc::new(RecordingSink::default()),
        );
        let w_cold = StreamWorker::new(
            fast_cfg,
            ex.conn(VenueCapabilities {
                finality_lag: Duration::from_secs(15 * 60),
                heartbeat_timeout: Duration::from_secs(5),
                ..VenueCapabilities::default()
            }),
            wm.clone(),
            cold_sink.clone(),
        )
        .with_clock(cold_clk.clone());
        let c_cold = CancellationToken::new();
        let h_cold = tokio::spawn({
            let (w, k, c) = (w_cold.clone(), k_cold.clone(), c_cold.clone());
            async move { w.run_stream(k, c).await }
        });
        wait_for(
            || {
                w_cold
                    .transition_history()
                    .iter()
                    .any(|t| t.to == HS::DataDegraded && t.reason == "ws time gap")
            },
            "cold gap degrades",
        )
        .await;
        tokio::time::sleep(Duration::from_millis(75)).await;
        assert_eq!(
            w_cold.metrics_snapshot(&k_cold).expect("snap").state,
            HS::DataDegraded
        );
        cold_clk.set(Ts(T0 + 36 * MIN_US + 30_000_000));
        wait_for(
            || {
                w_cold.metrics_snapshot(&k_cold).is_some_and(|m| {
                    m.state == HS::Healthy && m.sealed_upto == Some(Ts(T0 + 21 * MIN_US))
                })
            },
            "cold gap filled",
        )
        .await;
        c_cold.cancel();
        h_cold.await.expect("join cold").expect("clean cold");
        let cold_rows = cold_sink.sealed_rows();
        assert_eq!(cold_rows.len(), 11);
        assert!(
            cold_rows
                .iter()
                .enumerate()
                .all(|(i, r)| r.ev == T0 + (10 + i as i64) * MIN_US)
        );

        // Regression C [M2]: atomic DB UPSERT WHERE guard rejects regression on cold/concurrent keys.
        let now_wm = Ts(T0 + 70 * MIN_US);
        let mk_rec = |k: &StreamKey, idx: i64| {
            bar(&k.symbol, T0 + idx * MIN_US, MIN_US, 100.0, 1.0, None, true)
                .validate_into_sealed(k, PriceDomain::PositiveOnly, now_wm)
                .expect("rec")
        };
        let k_wm = StreamKey::new("mock", "BYBIT", "MONOWM", IntervalCode::M1);
        let (hi, lo) = ([mk_rec(&k_wm, 59)], [mk_rec(&k_wm, 9)]);
        wm.commit_sealed_bars(
            &k_wm,
            &hi,
            Ts(T0 + 60 * MIN_US),
            HS::Healthy,
            now_wm,
            None,
            0,
            0,
        )
        .await
        .expect("hi");
        let reg = wm
            .commit_sealed_bars(
                &k_wm,
                &lo,
                Ts(T0 + 10 * MIN_US),
                HS::Healthy,
                now_wm,
                None,
                0,
                0,
            )
            .await;
        assert!(matches!(
            reg,
            Err(IngestError::WatermarkRegression { current_us, proposed_us })
                if current_us == T0 + 60 * MIN_US && proposed_us == T0 + 10 * MIN_US
        ));
        assert_eq!(
            wm.load_watermark(&k_wm)
                .await
                .expect("ld")
                .expect("r")
                .sealed_upto,
            Some(Ts(T0 + 60 * MIN_US))
        );
        for idx in 0..3 {
            let kr = StreamKey::new("mock", "BYBIT", format!("RACEWM{idx}"), IntervalCode::M1);
            let (r_hi, r_lo) = ([mk_rec(&kr, 59)], [mk_rec(&kr, 9)]);
            let (a, b) = tokio::join!(
                wm.commit_sealed_bars(
                    &kr,
                    &r_hi,
                    Ts(T0 + 60 * MIN_US),
                    HS::Healthy,
                    now_wm,
                    None,
                    0,
                    0
                ),
                wm.commit_sealed_bars(
                    &kr,
                    &r_lo,
                    Ts(T0 + 10 * MIN_US),
                    HS::Healthy,
                    now_wm,
                    None,
                    0,
                    0
                ),
            );
            assert!(a.is_ok(), "high watermark commit failed: {a:?}");
            assert!(
                b.is_ok() || matches!(b, Err(IngestError::WatermarkRegression { .. })),
                "low result: {b:?}"
            );
            assert_eq!(
                wm.load_watermark(&kr)
                    .await
                    .expect("rl")
                    .expect("r")
                    .sealed_upto,
                Some(Ts(T0 + 60 * MIN_US))
            );
        }
    })
    .await;
}

#[tokio::test]
async fn dynamic_capability_backfill_exceeds_legacy_thirty_day_ceiling() {
    on_every_backend("dynamic_backfill", async |cat| {
        let ex = MockExchange::start().await;
        let k_unb = StreamKey::new("mock", "BYBIT", "ETHUSDT", IntervalCode::D1);
        let k_95d = StreamKey::new("mock", "CME", "WTI_SPREAD", IntervalCode::D1);
        for d in 0..121 {
            let open = T0 + d * DAY_US;
            ex.seed(
                &k_unb,
                bar(
                    "ETHUSDT",
                    open,
                    DAY_US,
                    2_500.0 + d as f64,
                    500.0,
                    None,
                    true,
                ),
            );
            ex.seed(
                &k_95d,
                bar(
                    "WTI_SPREAD",
                    open,
                    DAY_US,
                    -5.0 + (d as f64) * 0.1,
                    100.0,
                    None,
                    true,
                ),
            );
        }
        ex.st.rest_overshoot.store(true, Ordering::SeqCst);
        let ingest_start = T0 + 130 * DAY_US;
        let clock = Arc::new(AtomicClock::new(Ts(ingest_start)));
        let (sink, wm) = (
            Arc::new(RecordingSink::default()),
            WatermarkStore::new(cat.clone()),
        );

        let c1 = VenueCapabilities {
            max_bars_per_rest_page: 25,
            max_backfill_span: None,
            finality_lag: Duration::ZERO,
            ..VenueCapabilities::default()
        };
        let w1 = StreamWorker::new(
            StreamWorkerConfig::default(),
            ex.conn(c1),
            wm.clone(),
            sink.clone(),
        )
        .with_clock(clock.clone());
        let rep = w1
            .backfill_range(&k_unb, Ts(T0), Ts(T0 + 119 * DAY_US))
            .await
            .expect("120d");
        assert_eq!(
            (rep.bars_sealed, rep.pages_fetched, rep.sealed_upto),
            (120, 5, Some(Ts(T0 + 120 * DAY_US)))
        );
        for (i, r) in sink.sealed_rows().iter().enumerate() {
            assert_eq!(r.ev, T0 + (i as i64) * DAY_US);
            assert!(r.av >= ingest_start && r.av > r.cl);
        }

        let sink2 = Arc::new(RecordingSink::default());
        let c2 = VenueCapabilities {
            max_bars_per_rest_page: 30,
            max_backfill_span: Some(Duration::from_secs(95 * 86_400)),
            finality_lag: Duration::ZERO,
            price_domain: PriceDomain::Signed,
            ..VenueCapabilities::default()
        };
        let w2 = StreamWorker::new(
            StreamWorkerConfig::default(),
            ex.conn(c2),
            wm,
            sink2.clone(),
        )
        .with_clock(clock);
        let rep2 = w2
            .backfill_range(&k_95d, Ts(T0), Ts(T0 + 119 * DAY_US))
            .await
            .expect("95d signed");
        assert_eq!(
            (rep2.bars_sealed, rep2.effective_start_us),
            (96, Ts(T0 + 24 * DAY_US))
        );
        assert!(sink2.sealed_rows().iter().any(|r| r.close < 0.0));
        let k_gap = StreamKey::new("mock", "BYBIT", "GAPUSDT", IntervalCode::D1);
        ex.seed(
            &k_gap,
            bar("GAPUSDT", T0 + DAY_US, DAY_US, 10.0, 5.0, None, true),
        );
        assert!(matches!(
            w1.backfill_range(&k_gap, Ts(T0), Ts(T0 + DAY_US)).await,
            Err(IngestError::WatermarkGap { .. })
        ));
        let k_lag = StreamKey::new("mock", "BYBIT", "LAGUSDT", IntervalCode::M1);
        ex.seed(&k_lag, bar("LAGUSDT", T0, MIN_US, 50.0, 10.0, None, true));
        let w_lag = StreamWorker::new(
            StreamWorkerConfig::default(),
            ex.conn(VenueCapabilities::default()),
            WatermarkStore::new(cat.clone()),
            Arc::new(RecordingSink::default()),
        )
        .with_clock(Arc::new(AtomicClock::new(Ts(T0 + MIN_US + 1_000_000))));
        assert_eq!(
            w_lag
                .backfill_range(&k_lag, Ts(T0), Ts(T0))
                .await
                .expect("lag")
                .bars_sealed,
            0
        );
    })
    .await;
}

#[tokio::test]
async fn historical_revision_detection_emits_bitemporal_replay_without_mutating_past() {
    on_every_backend("historical_revision", async |catalog| {
        let ex = MockExchange::start().await;
        let key = StreamKey::new("mock", "OKX", "SOLUSDT", IntervalCode::M1);
        for i in 0..10 {
            ex.seed(
                &key,
                bar(
                    "SOLUSDT",
                    T0 + i * MIN_US,
                    MIN_US,
                    100.0 + i as f64,
                    50.0,
                    None,
                    true,
                ),
            );
        }
        let t_init = T0 + 20 * MIN_US;
        let clock = Arc::new(AtomicClock::new(Ts(t_init)));
        let (sink, wm) = (
            Arc::new(RecordingSink::default()),
            WatermarkStore::new(catalog.clone()),
        );
        let caps = VenueCapabilities {
            max_bars_per_rest_page: 4,
            finality_lag: Duration::ZERO,
            ..VenueCapabilities::default()
        };
        let w = StreamWorker::new(
            StreamWorkerConfig::default(),
            ex.conn(caps),
            wm,
            sink.clone(),
        )
        .with_clock(clock.clone());
        assert_eq!(
            w.backfill_range(&key, Ts(T0), Ts(T0 + 9 * MIN_US))
                .await
                .expect("seal")
                .bars_sealed,
            10
        );

        let t_rev1 = T0 + 60 * MIN_US;
        clock.set(Ts(t_rev1));
        ex.seed(
            &key,
            bar("SOLUSDT", T0 + 4 * MIN_US, MIN_US, 104.75, 77.5, None, true),
        );

        let rev1 = w
            .reconcile_revisions(&key)
            .await
            .expect("rev1")
            .expect("some");
        assert_eq!(
            (
                rev1.revisions.len(),
                rev1.revisions[0].revision_seq,
                rev1.detected_at
            ),
            (1, 1, Ts(t_rev1))
        );
        let rr = RecordingSink::rows_of(&rev1.record_batch);
        assert_eq!(
            (
                rr.len(),
                rr[0].ev,
                rr[0].av,
                rr[0].close,
                rr[0].vol,
                rr[0].rseq,
                rr[0].is_rev
            ),
            (1, T0 + 4 * MIN_US, t_rev1, 104.75, 77.5, 1, true)
        );

        let orig = sink
            .sealed_rows()
            .into_iter()
            .find(|r| r.ev == T0 + 4 * MIN_US)
            .expect("orig");
        assert_eq!((orig.close, orig.av, orig.is_rev), (104.0, t_init, false));

        assert!(
            w.reconcile_revisions(&key)
                .await
                .expect("idempotent")
                .is_none()
        );
        assert_eq!(sink.rev_count(), 1);

        let t_rev2 = T0 + 90 * MIN_US;
        clock.set(Ts(t_rev2));
        ex.seed(
            &key,
            bar("SOLUSDT", T0 + 4 * MIN_US, MIN_US, 105.25, 81.0, None, true),
        );
        let rev2 = w
            .reconcile_revisions(&key)
            .await
            .expect("rev2")
            .expect("some");
        assert_eq!(
            (rev2.revisions[0].revision_seq, rev2.detected_at),
            (2, Ts(t_rev2))
        );
        assert_eq!(
            catalog
                .query_i64("SELECT COUNT(*) FROM bar_revisions WHERE replay_status = 'REPLAYED'")
                .await
                .expect("cnt"),
            2
        );
    })
    .await;
}

#[tokio::test]
async fn deterministic_horizontal_sharding_partitions_symbols_disjointly() {
    assert!(matches!(
        ShardAssignment::try_new(0, 0),
        Err(IngestError::InvalidShardConfig { .. })
    ));
    assert!(matches!(
        ShardAssignment::try_new(4, 4),
        Err(IngestError::InvalidShardConfig { .. })
    ));
    assert!(matches!(
        shard_for("BYBIT", "BTCUSDT", 0),
        Err(IngestError::InvalidShardConfig { .. })
    ));
    let pinned = shard_for("BYBIT", "BTCUSDT", 16).expect("shard");
    for _ in 0..8 {
        assert_eq!(shard_for("BYBIT", "BTCUSDT", 16).expect("stable"), pinned);
    }

    let venues = ["BYBIT", "OKX", "BINANCE"];
    let syms = [
        "BTCUSDT", "ETHUSDT", "SOLUSDT", "AVAXUSDT", "LINKUSDT", "DOGEUSDT", "ADAUSDT", "XRPUSDT",
    ];
    let universe: Vec<_> = venues
        .iter()
        .flat_map(|v| {
            syms.iter()
                .map(move |s| StreamKey::new("mock", *v, *s, IntervalCode::M1))
        })
        .collect();
    let ex = MockExchange::start().await;
    let dir = tempfile::tempdir().expect("tempdir");
    let cat = CatalogStore::connect(&format!("sqlite://{}", dir.path().join("sh.db").display()))
        .await
        .expect("sq");
    cat.run_migrations().await.expect("mig");
    let wm = WatermarkStore::new(cat.clone());
    let clock = Arc::new(AtomicClock::new(Ts(T0 + 2 * MIN_US)));
    for k in &universe {
        ex.seed(k, bar(&k.symbol, T0, MIN_US, 100.0, 5.0, None, true));
    }

    let (total, mut union, mut tasks) = (4u32, BTreeSet::new(), Vec::new());
    for sid in 0..total {
        let shard = ShardAssignment::try_new(sid, total).expect("shard");
        let assigned = shard.filter_keys(&universe);
        for k in &assigned {
            assert!(union.insert((k.venue.clone(), k.symbol.clone())));
            assert_eq!(shard_for(&k.venue, &k.symbol, total).expect("s"), sid);
        }
        let sink = Arc::new(RecordingSink::default());
        let cfg = StreamWorkerConfig {
            shard,
            ..StreamWorkerConfig::default()
        };
        let w = StreamWorker::new(
            cfg,
            ex.conn(VenueCapabilities::default()),
            wm.clone(),
            sink.clone(),
        )
        .with_clock(clock.clone());
        let owned = w.assigned_streams(&universe);
        assert_eq!(owned, assigned);
        tasks.push(tokio::spawn(async move {
            for k in &owned {
                assert_eq!(
                    w.backfill_range(k, Ts(T0), Ts(T0))
                        .await
                        .expect("bf")
                        .bars_sealed,
                    1
                );
            }
            (owned, sink.sealed_rows())
        }));
    }
    assert_eq!(union.len(), universe.len());

    let mut ingested = BTreeSet::new();
    for t in tasks {
        let (owned, rows) = t.await.expect("join");
        assert_eq!(rows.len(), owned.len());
        for (k, r) in owned.iter().zip(rows.iter()) {
            assert_eq!(k.symbol, r.sym);
            assert!(ingested.insert((k.venue.clone(), k.symbol.clone())));
        }
    }
    assert_eq!(ingested.len(), universe.len());
    assert!(clock.now_us().0 >= T0 + MIN_US);
    cat.close().await;
}
