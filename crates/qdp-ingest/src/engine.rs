//! 7x24 streaming seal state machine, dynamic REST backfill paginator, and revision reconciler.

use std::collections::{BTreeMap, VecDeque};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use qdp_core::{TimestampUs as Ts, telemetry};
use tokio::sync::mpsc;
use tokio::time::{Instant, MissedTickBehavior, interval, sleep_until};
use tokio_util::sync::{CancellationToken, DropGuard};

use crate::{
    HealthTransition, IngestBatch, IngestClock, IngestError, IngestSink, RawBarPayload,
    RevisionBatch, RevisionRecord, SealedBarRecord, ShardAssignment, StreamHealthState as HS,
    StreamKey, StreamMetricsSnapshot, StreamVenueConnector, SystemClock, VenueCapabilities,
    WatermarkStore, WsStreamEvent, compute_bar_content_sha256, compute_batch_idempotency_key,
    revisions_to_record_batch, sealed_bars_to_record_batch,
};

type Res<T> = Result<T, IngestError>;
const MAX_TRANSITIONS: usize = 1024;

#[derive(Debug, Clone)]
pub struct StreamWorkerConfig {
    pub shard: ShardAssignment,
    pub reorder_buffer_capacity: usize,
    pub revision_window_bars: usize,
    pub rest_reconcile_interval: Duration,
    pub reconnect_base_delay: Duration,
    pub reconnect_max_delay: Duration,
}

impl Default for StreamWorkerConfig {
    fn default() -> Self {
        Self {
            shard: ShardAssignment::single_node(),
            reorder_buffer_capacity: 4096,
            revision_window_bars: 64,
            rest_reconcile_interval: Duration::from_secs(60),
            reconnect_base_delay: Duration::from_secs(2),
            reconnect_max_delay: Duration::from_secs(60),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BackfillReport {
    pub pages_fetched: u64,
    pub bars_sealed: u64,
    pub effective_start_us: Ts,
    pub sealed_upto: Option<Ts>,
}

#[derive(Clone)]
pub struct StreamWorker {
    cfg: StreamWorkerConfig,
    conn: Arc<dyn StreamVenueConnector>,
    wm: WatermarkStore,
    sink: Arc<dyn IngestSink>,
    clock: Arc<dyn IngestClock>,
    transitions: Arc<Mutex<VecDeque<HealthTransition>>>,
    metrics: Arc<Mutex<BTreeMap<StreamKey, StreamMetricsSnapshot>>>,
}

impl StreamWorker {
    pub fn new(
        cfg: StreamWorkerConfig,
        conn: Arc<dyn StreamVenueConnector>,
        wm: WatermarkStore,
        sink: Arc<dyn IngestSink>,
    ) -> Self {
        Self {
            cfg,
            conn,
            wm,
            sink,
            clock: Arc::new(SystemClock),
            transitions: Arc::new(Mutex::new(VecDeque::new())),
            metrics: Arc::new(Mutex::new(BTreeMap::new())),
        }
    }
    pub fn with_clock(mut self, clock: Arc<dyn IngestClock>) -> Self {
        self.clock = clock;
        self
    }
    pub fn assigned_streams(&self, u: &[StreamKey]) -> Vec<StreamKey> {
        self.cfg.shard.filter_keys(u)
    }
    pub fn transition_history(&self) -> Vec<HealthTransition> {
        lock(&self.transitions).iter().cloned().collect()
    }
    pub fn metrics_snapshot(&self, k: &StreamKey) -> Option<StreamMetricsSnapshot> {
        lock(&self.metrics).get(k).cloned()
    }

    /// Dynamically paginates REST history per `VenueCapabilities` (zero hardcoded 30-day cap).
    pub async fn backfill_range(&self, k: &StreamKey, start: Ts, end: Ts) -> Res<BackfillReport> {
        self.wm.ensure_tables().await?;
        let caps = self.conn.capabilities();
        let eff = eff_start(start, end, k.interval.duration_us(), &caps);
        let upto = self.wm.load_watermark(k).await?.and_then(|w| w.sealed_upto);
        if upto.is_none()
            && let Some(&t0) = self
                .wm
                .load_sealed_window(k, Ts(i64::MIN), Ts(i64::MAX))
                .await?
                .keys()
                .next()
            && t0 < eff
        {
            return Err(IngestError::WatermarkGap {
                expected_open_us: t0.0,
                actual_open_us: eff.0,
            });
        }
        let (pages, raw) = self.fetch_pages(k, eff, end, &caps).await?;
        let (now, fin_us) = (self.clock.now_us(), dur_us(caps.finality_lag));
        let mut dedup = BTreeMap::new();
        for r in raw.into_iter().filter(|b| {
            b.is_closed
                && b.open_time_us >= eff.0
                && b.open_time_us <= end.0
                && b.close_time_us.saturating_add(fin_us) <= now.0
        }) {
            let rec = r.validate_into_sealed(k, caps.price_domain, now)?;
            dedup.insert(rec.bar.open_time, rec);
        }
        let iv = k.interval.duration_us();
        let gap = if upto.is_none()
            && let Some(&first) = dedup.keys().next()
            && first.0 >= eff.0.saturating_add(iv)
        {
            Some((eff.0, first.0))
        } else {
            None
        };
        let (bars, gap2) = collect_contiguous(dedup, upto);
        if let Some((expected_open_us, actual_open_us)) = gap.or(gap2) {
            return Err(IngestError::WatermarkGap {
                expected_open_us,
                actual_open_us,
            });
        }
        let sealed_upto = self
            .commit(k, &bars, HS::Healthy, now, 0, 0)
            .await?
            .or(upto);
        let bars_sealed = bars.len() as u64;
        Ok(BackfillReport {
            pages_fetched: pages,
            bars_sealed,
            effective_start_us: eff,
            sealed_upto,
        })
    }

    /// Compares rolling window digests against REST and emits bitemporal revision replays.
    pub async fn reconcile_revisions(&self, k: &StreamKey) -> Res<Option<RevisionBatch>> {
        self.wm.ensure_tables().await?;
        let mut staged = self.wm.load_pending_revisions(k).await?;
        if staged.is_empty() {
            let Some(upto) = self.wm.load_watermark(k).await?.and_then(|w| w.sealed_upto) else {
                return Ok(None);
            };
            let win_start = self.window_cutoff(k, upto).unwrap_or(Ts(0));
            let stored = self
                .wm
                .load_sealed_window(k, win_start, Ts(upto.0.saturating_sub(1)))
                .await?;
            let (Some(&first), Some(&last)) = (stored.keys().next(), stored.keys().next_back())
            else {
                return Ok(None);
            };
            let caps = self.conn.capabilities();
            let (_, raw) = self.fetch_pages(k, first, last, &caps).await?;
            let now = self.clock.now_us();
            let mut revs = BTreeMap::new();
            for r in raw.into_iter().filter(|b| b.is_closed) {
                if let Some(prev) = stored.get(&Ts(r.open_time_us)) {
                    let cand = r.validate_into_sealed(k, caps.price_domain, now)?;
                    if cand.content_sha256 != prev.content_sha256 {
                        revs.insert(
                            cand.bar.open_time,
                            RevisionRecord {
                                key: k.clone(),
                                revision_seq: prev.revision_seq + 1,
                                old_content_sha256: prev.content_sha256.clone(),
                                new_content_sha256: cand.content_sha256,
                                old_bar: prev.bar,
                                new_bar: cand.bar,
                                detected_at: now,
                            },
                        );
                    } else {
                        revs.remove(&cand.bar.open_time);
                    }
                }
            }
            if revs.is_empty() {
                return Ok(None);
            }
            let list: Vec<_> = revs.into_values().collect();
            staged = self.wm.stage_revisions(k, &list).await?;
        }
        let revs: Vec<_> = staged.iter().map(|(_, r)| r.clone()).collect();
        let detected_at = revs[0].detected_at;
        let idempotency_key = compute_batch_idempotency_key(
            "qdp.batch.rev.v1",
            k,
            revs.iter().map(|r| {
                (
                    r.new_bar.open_time.0,
                    r.revision_seq,
                    r.new_content_sha256.as_str(),
                )
            }),
        );
        let batch = RevisionBatch {
            idempotency_key,
            key: k.clone(),
            detected_at,
            record_batch: revisions_to_record_batch(&revs)?,
            revisions: revs.clone(),
        };
        self.sink.write_revision_batch(batch.clone()).await?;
        self.wm
            .mark_revisions_replayed(k, &staged, self.clock.now_us())
            .await?;
        self.bump(k, |m| m.revisions_emitted += revs.len() as u64);
        Ok(Some(batch))
    }

    pub async fn run_stream(&self, k: StreamKey, cancel: CancellationToken) -> Res<()> {
        if !self.cfg.shard.owns(&k.venue, &k.symbol) {
            return Ok(());
        }
        self.wm.ensure_tables().await?;
        StreamRunner::init(self, k).await?.run(cancel).await
    }

    async fn commit(
        &self,
        k: &StreamKey,
        bars: &[SealedBarRecord],
        st: HS,
        now: Ts,
        gaps: i32,
        mis: i32,
    ) -> Res<Option<Ts>> {
        let Some(last) = bars.last() else {
            return Ok(None);
        };
        let upto = last.bar.close_time;
        let staged = self.wm.stage_sealed_bars(k, bars, upto).await?;
        let records = sealed_bars_to_record_batch(&staged)?;
        let idempotency_key = compute_batch_idempotency_key(
            "qdp.batch.sealed.v1",
            k,
            staged
                .iter()
                .map(|b| (b.bar.open_time.0, b.revision_seq, b.content_sha256.as_str())),
        );
        self.sink
            .write_sealed_batch(IngestBatch {
                idempotency_key,
                key: k.clone(),
                records,
                sealed_upto: Some(upto),
            })
            .await?;
        let wm = &self.wm;
        wm.commit_sealed_bars(
            k,
            &staged,
            upto,
            st,
            now,
            self.window_cutoff(k, upto),
            gaps,
            mis,
        )
        .await?;
        self.bump(k, |m| {
            m.bars_sealed += bars.len() as u64;
            (m.sealed_upto, m.state) = (Some(upto), st);
        });
        tracing::info!(target: telemetry::span::INGEST_BATCH, venue = %k.venue, symbol = %k.symbol, rows = bars.len(), sealed_upto_us = upto.0, "sealed");
        Ok(Some(upto))
    }

    async fn fetch_pages(
        &self,
        k: &StreamKey,
        start: Ts,
        end: Ts,
        caps: &VenueCapabilities,
    ) -> Res<(u64, Vec<RawBarPayload>)> {
        let (lim, iv) = (caps.max_bars_per_rest_page.max(1), k.interval.duration_us());
        let (mut cur, mut pages, mut out) = (start, 0u64, Vec::new());
        while cur <= end {
            let page = self.conn.fetch_rest_bars_page(k, cur, end, lim).await?;
            pages += 1;
            let last = page.bars.iter().map(|b| b.open_time_us).max();
            out.extend(page.bars);
            if !page.has_more {
                break;
            }
            let Some(next) = page
                .next_start_us
                .map(Ts)
                .or_else(|| last.map(|l| Ts(l.saturating_add(iv))))
            else {
                break;
            };
            if next <= cur {
                return Err(IngestError::Connector(format!("stuck cursor at {}", cur.0)));
            }
            cur = next;
        }
        Ok((pages, out))
    }

    fn window_cutoff(&self, k: &StreamKey, upto: Ts) -> Option<Ts> {
        let keep = i64::try_from(self.cfg.revision_window_bars).ok()?;
        Some(Ts(upto.0.saturating_sub(
            keep.saturating_mul(k.interval.duration_us()),
        )))
    }
    fn bump(&self, k: &StreamKey, f: impl FnOnce(&mut StreamMetricsSnapshot)) {
        f(lock(&self.metrics).entry(k.clone()).or_default());
    }
}

struct StreamRunner<'a> {
    w: &'a StreamWorker,
    k: StreamKey,
    caps: VenueCapabilities,
    state: HS,
    upto: Option<Ts>,
    last_seq: Option<u64>,
    gaps: u32,
    needs_catchup: bool,
    buf: BTreeMap<Ts, RawBarPayload>,
}

impl<'a> StreamRunner<'a> {
    async fn init(w: &'a StreamWorker, k: StreamKey) -> Res<Self> {
        let (caps, p, now) = (
            w.conn.capabilities(),
            w.wm.load_watermark(&k).await?,
            w.clock.now_us(),
        );
        let mut upto = p.as_ref().and_then(|x| x.sealed_upto);
        let pending =
            w.wm.load_sealed_window(&k, upto.unwrap_or(Ts(i64::MIN)), Ts(i64::MAX))
                .await?;
        let mut buf = BTreeMap::new();
        let mut had_pending = false;
        if !pending.is_empty() {
            let staged_map: BTreeMap<Ts, SealedBarRecord> = pending
                .iter()
                .map(|(&ts, e)| {
                    (
                        ts,
                        SealedBarRecord {
                            key: k.clone(),
                            bar: e.bar,
                            revision_seq: e.revision_seq,
                            content_sha256: e.content_sha256.clone(),
                        },
                    )
                })
                .collect();
            let (bars, gap) = collect_contiguous(staged_map, upto);
            if !bars.is_empty()
                && let Ok(Some(u)) = w.commit(&k, &bars, HS::CatchingUp, now, 0, 0).await
            {
                upto = Some(u);
                if gap.is_some() {
                    had_pending = true;
                }
            } else {
                had_pending = true;
            }
            for (ts, e) in pending {
                if upto.is_none_or(|u| e.bar.close_time > u) {
                    had_pending = true;
                    buf.insert(
                        ts,
                        RawBarPayload {
                            symbol: k.symbol.clone(),
                            open_time_us: e.bar.open_time.0,
                            close_time_us: e.bar.close_time.0,
                            open: e.bar.open,
                            high: e.bar.high,
                            low: e.bar.low,
                            close: e.bar.close,
                            volume: e.bar.volume,
                            turnover: e.bar.turnover,
                            mark_close: e.bar.mark_close,
                            funding_rate: e.bar.funding_rate,
                            seq: None,
                            is_closed: true,
                        },
                    );
                }
            }
        }
        let mut s = Self {
            w,
            k,
            caps,
            state: HS::Healthy,
            upto,
            last_seq: None,
            gaps: 0,
            needs_catchup: false,
            buf,
        };
        let stale = s.is_stale(now);
        (s.state, s.needs_catchup, s.gaps) = if had_pending || stale {
            (HS::DataDegraded, true, 1)
        } else {
            match p.as_ref().map(|x| (x.health_state, x.open_gap_count)) {
                Some((HS::DataDegraded, g)) => (HS::DataDegraded, true, g.max(1) as u32),
                Some((HS::CatchingUp, g)) => (HS::CatchingUp, true, g.max(1) as u32),
                _ => (HS::Healthy, false, 0),
            }
        };
        w.bump(&s.k, |m| {
            (m.state, m.sealed_upto, m.open_gap_count) = (s.state, s.upto, s.gaps)
        });
        if p.is_none() || s.needs_catchup {
            w.wm.update_health_state(&s.k, s.state, now, s.gaps as i32, 0, None)
                .await?;
        }
        Ok(s)
    }

    async fn run(&mut self, cancel: CancellationToken) -> Res<()> {
        let mut ws: Option<(mpsc::Receiver<WsStreamEvent>, DropGuard)> = None;
        let (base_w, max_w) = (
            self.w.cfg.reconnect_base_delay,
            self.w.cfg.reconnect_max_delay,
        );
        let (mut wait, mut next_ws, mut conn_at) = (base_w, Instant::now(), Instant::now());
        let (mut cu_wait, mut next_cu) = (base_w, Instant::now());
        let (mut rec_tick, mut cu_tick) = (
            interval(self.w.cfg.rest_reconcile_interval),
            interval(base_w),
        );
        rec_tick.set_missed_tick_behavior(MissedTickBehavior::Delay);
        cu_tick.set_missed_tick_behavior(MissedTickBehavior::Delay);
        let _ = rec_tick.tick().await;
        let mut hb = Instant::now() + self.caps.heartbeat_timeout;

        loop {
            tokio::select! {
                biased;
                () = cancel.cancelled() => return Ok(()),
                () = sleep_until(next_ws), if ws.is_none() => {
                    let child = cancel.child_token();
                    match self.w.conn.subscribe_ws(&self.k, child.clone()).await {
                        Ok(rx) => {
                            (ws, self.last_seq, conn_at) = (Some((rx, child.drop_guard())), None, Instant::now());
                            hb = conn_at + self.caps.heartbeat_timeout;
                        }
                        Err(e) => {
                            if !cancel.is_cancelled() { self.degrade(format!("ws: {e}"), 1).await?; }
                            (next_ws, wait) = (Instant::now() + wait, (wait * 2).min(max_w));
                        }
                    }
                }
                ev = recv_opt(&mut ws) => match ev {
                    Some(e) => {
                        hb = Instant::now() + self.caps.heartbeat_timeout;
                        if conn_at.elapsed() >= base_w { wait = base_w; }
                        if self.on_ws(e).await? { (ws, next_ws, wait) = (None, Instant::now() + wait, (wait * 2).min(max_w)); }
                    }
                    None if cancel.is_cancelled() => return Ok(()),
                    None => {
                        if conn_at.elapsed() >= base_w { wait = base_w; }
                        (ws, next_ws, wait) = (None, Instant::now() + wait, (wait * 2).min(max_w));
                        self.degrade("ws closed", 1).await?;
                    }
                },
                () = sleep_until(hb), if ws.is_some() => {
                    (ws, next_ws, wait) = (None, Instant::now() + wait, (wait * 2).min(max_w));
                    self.degrade("ws heartbeat timeout", 1).await?;
                }
                _ = cu_tick.tick() => {
                    if self.needs_catchup {
                        if Instant::now() >= next_cu {
                            if self.catch_up(ws.is_some()).await? {
                                (cu_wait, next_cu) = (base_w, Instant::now());
                            } else {
                                (next_cu, cu_wait) = (Instant::now() + cu_wait, (cu_wait * 2).min(max_w));
                            }
                        }
                    } else if self.state == HS::Healthy {
                        self.flush_buf(HS::Healthy).await?;
                        if self.state == HS::Healthy && self.is_stale(self.w.clock.now_us()) {
                            self.degrade("watermark stale", 0).await?;
                        }
                    }
                }
                _ = rec_tick.tick() => {
                    if self.state == HS::Healthy && let Err(e) = self.w.reconcile_revisions(&self.k).await {
                        self.degrade(format!("reconcile: {e}"), 0).await?;
                    }
                }
            }
        }
    }

    async fn on_ws(&mut self, ev: WsStreamEvent) -> Res<bool> {
        match ev {
            WsStreamEvent::Heartbeat { .. } => Ok(false),
            WsStreamEvent::Disconnected { reason } => {
                self.degrade(reason, 1).await?;
                Ok(true)
            }
            WsStreamEvent::Malformed { detail } => {
                self.w.bump(&self.k, |m| m.ws_bad_packets += 1);
                self.degrade(detail, 0).await?;
                Ok(false)
            }
            WsStreamEvent::Bar(p) => {
                self.w.bump(&self.k, |m| m.ws_messages_received += 1);
                if !p.is_closed {
                    if p.symbol.trim() != self.k.symbol
                        || p.close_time_us.checked_sub(p.open_time_us)
                            != Some(self.k.interval.duration_us())
                    {
                        self.w.bump(&self.k, |m| m.ws_bad_packets += 1);
                        self.degrade("invalid ws bar", 0).await?;
                    } else if self.advance_seq(p.seq) {
                        self.degrade("ws seq gap", 0).await?;
                    }
                    return Ok(false);
                }
                if p.validate_into_sealed(&self.k, self.caps.price_domain, self.w.clock.now_us())
                    .is_err()
                {
                    self.w.bump(&self.k, |m| m.ws_bad_packets += 1);
                    self.degrade("invalid ws bar", 0).await?;
                    return Ok(false);
                }
                let seq_gap = self.advance_seq(p.seq);
                if self.upto.is_some_and(|u| p.close_time_us <= u.0) {
                    if seq_gap {
                        self.degrade("ws seq gap", 0).await?;
                    }
                    return Ok(false);
                }
                self.buf.insert(Ts(p.open_time_us), p);
                let time_gap = self.has_gap();
                while self.buf.len() > self.w.cfg.reorder_buffer_capacity.max(1) {
                    self.buf.pop_last();
                }
                if seq_gap || (self.state == HS::Healthy && time_gap) {
                    self.degrade(if seq_gap { "ws seq gap" } else { "ws time gap" }, 0)
                        .await?;
                } else if self.state == HS::Healthy && !self.needs_catchup {
                    self.flush_buf(HS::Healthy).await?;
                }
                Ok(false)
            }
        }
    }

    async fn catch_up(&mut self, ws_up: bool) -> Res<bool> {
        let (fin_us, now, iv) = (
            dur_us(self.caps.finality_lag),
            self.w.clock.now_us(),
            self.k.interval.duration_us(),
        );
        let end = Ts(now.0.saturating_sub(fin_us).saturating_sub(iv));
        let aligned = Ts(end.0 - end.0.rem_euclid(iv));
        let start = self
            .upto
            .or_else(|| self.buf.keys().next().copied())
            .unwrap_or(aligned);
        if start > end {
            let c = &self.w.conn;
            if c.fetch_rest_bars_page(&self.k, start, start, 1)
                .await
                .is_err()
            {
                return Ok(false);
            }
            if ws_up && !self.has_gap() {
                if self.state == HS::DataDegraded {
                    self.set_state(HS::CatchingUp, "rest probe ok", 0, 0)
                        .await?;
                }
                self.needs_catchup = false;
                self.set_state(HS::Healthy, "catchup complete", 0, 0)
                    .await?;
            }
            return Ok(true);
        }
        let eff = eff_start(start, end, iv, &self.caps);
        let Ok((_, raw)) = self.w.fetch_pages(&self.k, eff, end, &self.caps).await else {
            let (wm, g) = (&self.w.wm, self.gaps.max(1) as i32);
            wm.update_health_state(&self.k, self.state, now, g, 0, Some("rest unavailable"))
                .await?;
            return Ok(false);
        };
        if self.state == HS::DataDegraded {
            self.set_state(HS::CatchingUp, "rest catchup started", self.gaps.max(1), 0)
                .await?;
        }
        let anchor = Some(self.upto.unwrap_or(eff));
        let Some(mut unresolved) = self.verify_and_commit(raw, anchor, HS::CatchingUp).await?
        else {
            return Ok(false);
        };
        if !unresolved && self.flush_buf(HS::CatchingUp).await? {
            unresolved = true;
        }
        if !unresolved && ws_up && !self.has_gap() && self.upto.is_some_and(|c| c.0 > end.0) {
            self.needs_catchup = false;
            self.set_state(HS::Healthy, "rest catchup complete", 0, 0)
                .await?;
        } else if unresolved && self.state != HS::DataDegraded {
            self.degrade("unresolved gap", 0).await?;
        }
        Ok(true)
    }

    async fn flush_buf(&mut self, st: HS) -> Res<bool> {
        let (fin_us, now) = (dur_us(self.caps.finality_lag), self.w.clock.now_us());
        while self
            .buf
            .first_key_value()
            .is_some_and(|(_, p)| self.upto.is_some_and(|u| p.close_time_us <= u.0))
        {
            self.buf.pop_first();
        }
        let (mut cur, mut range) = (self.upto, None::<(Ts, Ts)>);
        for (&open_ts, p) in &self.buf {
            if cur.is_some_and(|u| open_ts != u) || now.0 < p.close_time_us.saturating_add(fin_us) {
                break;
            }
            range = Some((range.map_or(open_ts, |(f, _)| f), open_ts));
            cur = Some(Ts(p.close_time_us));
        }
        let Some((first, last)) = range else {
            return Ok(false);
        };
        let Ok((_, raw)) = self.w.fetch_pages(&self.k, first, last, &self.caps).await else {
            self.degrade("rest verify failed", 0).await?;
            return Ok(true);
        };
        let Some(gap) = self
            .verify_and_commit(raw, Some(self.upto.unwrap_or(first)), st)
            .await?
        else {
            return Ok(true);
        };
        if gap || self.upto.is_none_or(|u| u.0 <= last.0) {
            self.degrade("rest verify gap", 0).await?;
            return Ok(true);
        }
        Ok(false)
    }

    async fn verify_and_commit(
        &mut self,
        raw: Vec<RawBarPayload>,
        anchor: Option<Ts>,
        st: HS,
    ) -> Res<Option<bool>> {
        let (now, fin_us) = (self.w.clock.now_us(), dur_us(self.caps.finality_lag));
        let Ok(merged) = parse_rest_bars(&self.k, raw, &self.caps, now, fin_us) else {
            self.w.bump(&self.k, |m| m.ws_bad_packets += 1);
            self.degrade("invalid rest bar", 0).await?;
            return Ok(None);
        };
        let (bars, gap) = collect_contiguous(merged, anchor);
        let mis = bars
            .iter()
            .filter(|rec| {
                self.buf.get(&rec.bar.open_time).is_some_and(|ws| {
                    ws.validate_into_sealed(&self.k, self.caps.price_domain, now)
                        .map_or(true, |wr| {
                            compute_bar_content_sha256(&wr.bar) != rec.content_sha256
                        })
                })
            })
            .count() as i32;
        match self
            .w
            .commit(&self.k, &bars, st, now, self.gaps as i32, mis)
            .await
        {
            Ok(Some(u)) => {
                self.upto = Some(u);
                self.buf.retain(|_, p| p.close_time_us > u.0);
                if mis > 0 {
                    self.w.bump(&self.k, |m| m.ws_mismatches += mis as u64);
                }
            }
            Ok(None) => {}
            Err(IngestError::WatermarkRegression { current_us, .. }) => {
                self.upto = Some(self.upto.map_or(Ts(current_us), |u| u.max(Ts(current_us))));
                if let Some(u) = self.upto {
                    self.buf.retain(|_, p| p.close_time_us > u.0);
                }
                let _ = self.degrade("watermark moved ahead", 0).await;
                return Ok(None);
            }
            Err(e) => {
                let _ = self.degrade(format!("commit: {e}"), 0).await;
                return Ok(None);
            }
        }
        Ok(Some(gap.is_some()))
    }

    async fn degrade(&mut self, msg: impl Into<String>, rec: i32) -> Res<()> {
        self.set_state(HS::DataDegraded, msg, 1, rec).await
    }

    async fn set_state(
        &mut self,
        to: HS,
        reason: impl Into<String>,
        gaps: u32,
        rec: i32,
    ) -> Res<()> {
        let (from, now, reason) = (self.state, self.w.clock.now_us(), reason.into());
        self.gaps = if to == HS::DataDegraded {
            self.needs_catchup = true;
            self.gaps.max(gaps.max(1))
        } else {
            gaps
        };
        self.state = to;
        self.w.bump(&self.k, |m| {
            (m.state, m.open_gap_count, m.sealed_upto) = (to, self.gaps, self.upto)
        });
        let err = (to == HS::DataDegraded).then_some(reason.as_str());
        let wm = &self.w.wm;
        wm.update_health_state(&self.k, to, now, self.gaps as i32, rec, err)
            .await?;
        if from != to {
            let mut hist = lock(&self.w.transitions);
            if hist.len() >= MAX_TRANSITIONS {
                hist.pop_front();
            }
            hist.push_back(HealthTransition {
                key: self.k.clone(),
                from,
                to,
                reason,
                at: now,
                sealed_upto: self.upto,
                open_gap_count: self.gaps,
            });
        }
        Ok(())
    }

    fn advance_seq(&mut self, seq: Option<u64>) -> bool {
        seq.is_some_and(|s| {
            let prev = self.last_seq.replace(self.last_seq.map_or(s, |x| x.max(s)));
            prev.is_some_and(|x| s > x + 1)
        })
    }

    /// Walks buffered closed bars from `self.upto` (or earliest buffered bar on cold start)
    /// and reports whether any contiguous gap exists.
    fn has_gap(&self) -> bool {
        let mut cur = self.upto;
        for (&open_ts, p) in &self.buf {
            if let Some(u) = cur {
                if p.close_time_us <= u.0 {
                    continue;
                }
                if open_ts != u {
                    return true;
                }
            }
            cur = Some(Ts(p.close_time_us));
        }
        false
    }
    fn is_stale(&self, now: Ts) -> bool {
        let lag = self.k.interval.duration_us() * 2 + dur_us(self.caps.finality_lag);
        self.upto.is_some_and(|s| now.0 >= s.0.saturating_add(lag))
    }
}

fn parse_rest_bars(
    k: &StreamKey,
    raw_rest: Vec<RawBarPayload>,
    caps: &VenueCapabilities,
    now: Ts,
    fin_us: i64,
) -> Res<BTreeMap<Ts, SealedBarRecord>> {
    let mut merged = BTreeMap::new();
    for raw in raw_rest {
        if raw.is_closed && raw.close_time_us.saturating_add(fin_us) <= now.0 {
            let rec = raw.validate_into_sealed(k, caps.price_domain, now)?;
            merged.insert(rec.bar.open_time, rec);
        }
    }
    Ok(merged)
}

fn collect_contiguous(
    merged: BTreeMap<Ts, SealedBarRecord>,
    upto: Option<Ts>,
) -> (Vec<SealedBarRecord>, Option<(i64, i64)>) {
    let (mut out, mut cur) = (Vec::new(), upto);
    for rec in merged.into_values() {
        if let Some(u) = cur {
            if rec.bar.close_time <= u {
                continue;
            }
            if rec.bar.open_time != u {
                return (out, Some((u.0, rec.bar.open_time.0)));
            }
        }
        cur = Some(rec.bar.close_time);
        out.push(rec);
    }
    (out, None)
}

fn eff_start(start: Ts, end: Ts, iv: i64, caps: &VenueCapabilities) -> Ts {
    let raw = caps
        .max_backfill_span
        .map_or(start, |s| start.max(Ts(end.0.saturating_sub(dur_us(s)))));
    if raw <= start {
        return raw;
    }
    let rem = (raw.0 - start.0).rem_euclid(iv);
    if rem == 0 {
        raw
    } else {
        Ts((raw.0 + iv - rem).min(end.0))
    }
}
fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}
fn dur_us(d: Duration) -> i64 {
    i64::try_from(d.as_micros()).unwrap_or(i64::MAX)
}
async fn recv_opt(
    ws: &mut Option<(mpsc::Receiver<WsStreamEvent>, DropGuard)>,
) -> Option<WsStreamEvent> {
    match ws {
        Some((ch, _)) => ch.recv().await,
        None => std::future::pending().await,
    }
}
