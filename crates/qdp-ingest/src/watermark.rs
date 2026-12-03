//! Dual-backend (PostgreSQL 16 + SQLite) monotonic watermark, rolling hash window, and revision store.

use std::collections::BTreeMap;

use qdp_catalog::{CatalogStore, with_backend};
use qdp_core::{ClosedBar, TimestampUs as Ts};
use sqlx::types::Json;

use crate::{IngestError, RevisionRecord, SealedBarRecord, StreamHealthState as HS, StreamKey};

const CREATE_WIN_SQL: &str = "CREATE TABLE IF NOT EXISTS stream_sealed_window (venue TEXT NOT NULL, symbol TEXT NOT NULL, interval_code TEXT NOT NULL, event_time_us BIGINT NOT NULL, content_sha256 CHAR(64) NOT NULL, ohlcv_json TEXT NOT NULL, revision_seq BIGINT NOT NULL DEFAULT 0, PRIMARY KEY (venue, symbol, interval_code, event_time_us))";
const UPSERT_HEALTH_SQL: &str = "INSERT INTO stream_watermarks (venue, symbol, interval_code, health_state, open_gap_count, reconnect_count_24h, last_error_redacted, updated_at) VALUES ($1,$2,$3,$4,$5,$6,$7,$8) ON CONFLICT (venue, symbol, interval_code) DO UPDATE SET health_state = excluded.health_state, open_gap_count = excluded.open_gap_count, reconnect_count_24h = stream_watermarks.reconnect_count_24h + excluded.reconnect_count_24h, last_error_redacted = excluded.last_error_redacted, updated_at = excluded.updated_at";
const UPSERT_SEAL_SQL: &str = "INSERT INTO stream_watermarks (venue, symbol, interval_code, sealed_upto, last_ws_msg_at, last_rest_check_at, health_state, open_gap_count, ws_mismatch_count_24h, last_error_redacted, updated_at) VALUES ($1,$2,$3,$4,$5,$5,$6,$7,$8,NULL,$5) ON CONFLICT (venue, symbol, interval_code) DO UPDATE SET sealed_upto = excluded.sealed_upto, last_ws_msg_at = excluded.last_ws_msg_at, last_rest_check_at = excluded.last_rest_check_at, health_state = excluded.health_state, open_gap_count = excluded.open_gap_count, ws_mismatch_count_24h = stream_watermarks.ws_mismatch_count_24h + excluded.ws_mismatch_count_24h, last_error_redacted = NULL, updated_at = excluded.updated_at WHERE stream_watermarks.sealed_upto IS NULL OR excluded.sealed_upto >= stream_watermarks.sealed_upto";
const INS_WIN_SQL: &str = "INSERT INTO stream_sealed_window (venue, symbol, interval_code, event_time_us, content_sha256, ohlcv_json, revision_seq) VALUES ($1,$2,$3,$4,$5,$6,$7) ON CONFLICT (venue, symbol, interval_code, event_time_us) DO NOTHING";
const INS_REV_SQL: &str = "INSERT INTO bar_revisions (venue, symbol, interval_code, open_time, old_content_sha256, new_content_sha256, old_ohlcv_json, new_ohlcv_json, detected_at, replay_status, replayed_at) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,'PENDING',NULL) RETURNING revision_id";
const MARK_REV_SQL: &str =
    "UPDATE bar_revisions SET replay_status='REPLAYED', replayed_at=$1 WHERE revision_id=$2";
const UPD_WIN_SQL: &str = "UPDATE stream_sealed_window SET content_sha256=$1, ohlcv_json=$2, revision_seq=$3 WHERE venue=$4 AND symbol=$5 AND interval_code=$6 AND event_time_us=$7";

type WmRow<T> = (Option<T>, String, i32, i32);
type RevRow<T> = (
    i64,
    String,
    String,
    Json<ClosedBar>,
    Json<ClosedBar>,
    T,
    i64,
);
type Res<T> = Result<T, IngestError>;
macro_rules! bind_key {
    ($q:expr, $k:expr) => {
        $q.bind(&$k.venue)
            .bind(&$k.symbol)
            .bind($k.interval.as_str())
    };
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WatermarkRecord {
    pub sealed_upto: Option<Ts>,
    pub health_state: HS,
    pub open_gap_count: i32,
    pub ws_mismatch_count_24h: i32,
}
#[derive(Debug, Clone, PartialEq)]
pub struct SealedWindowEntry {
    pub content_sha256: String,
    pub bar: ClosedBar,
    pub revision_seq: u64,
}
#[derive(Debug, Clone)]
pub struct WatermarkStore(CatalogStore);
impl WatermarkStore {
    pub fn new(store: CatalogStore) -> Self {
        Self(store)
    }
    pub async fn ensure_tables(&self) -> Res<()> {
        with_backend!(&self.0, |pool| {
            sqlx::raw_sql(CREATE_WIN_SQL).execute(pool).await?;
        });
        Ok(())
    }

    pub async fn load_watermark(&self, k: &StreamKey) -> Res<Option<WatermarkRecord>> {
        let sql = "SELECT sealed_upto, health_state, open_gap_count, ws_mismatch_count_24h FROM stream_watermarks WHERE venue=$1 AND symbol=$2 AND interval_code=$3";
        with_backend!(&self.0, |pool, c| {
            let row: Option<WmRow<c::Ts>> = bind_key!(sqlx::query_as(sql), k)
                .fetch_optional(pool)
                .await?;
            row.map(|(su, hs, open_gap_count, ws_mismatch_count_24h)| {
                Ok(WatermarkRecord {
                    sealed_upto: c::from_opt_ts(su)?,
                    health_state: HS::from_db_str(&hs)?,
                    open_gap_count,
                    ws_mismatch_count_24h,
                })
            })
            .transpose()
        })
    }

    pub async fn update_health_state(
        &self,
        k: &StreamKey,
        st: HS,
        now: Ts,
        gaps: i32,
        rec: i32,
        err: Option<&str>,
    ) -> Res<()> {
        with_backend!(&self.0, |pool, c| {
            let mut tx = pool.begin_with(c::BEGIN_WRITE).await?;
            bind_key!(sqlx::query(UPSERT_HEALTH_SQL), k)
                .bind(st.as_db_str())
                .bind(gaps)
                .bind(rec)
                .bind(err)
                .bind(c::ts(now)?)
                .execute(&mut *tx)
                .await?;
            tx.commit().await?;
        });
        Ok(())
    }

    /// Durably stages bars in `stream_sealed_window` before sink publication (`ON CONFLICT DO NOTHING`)
    /// and returns the canonical staged records so replays publish identical content and hashes.
    pub async fn stage_sealed_bars(
        &self,
        k: &StreamKey,
        bars: &[SealedBarRecord],
        upto: Ts,
    ) -> Res<Vec<SealedBarRecord>> {
        let (Some(first), Some(last)) = (bars.first(), bars.last()) else {
            return Ok(Vec::new());
        };
        with_backend!(&self.0, |pool, c| {
            let mut tx = pool.begin_with(c::BEGIN_WRITE).await?;
            let sel = "SELECT sealed_upto FROM stream_watermarks WHERE venue=$1 AND symbol=$2 AND interval_code=$3";
            let cur: Option<(Option<c::Ts>,)> = bind_key!(sqlx::query_as(sel), k)
                .fetch_optional(&mut *tx)
                .await?;
            if let Some((Some(raw),)) = cur {
                let p = c::from_ts(raw)?;
                if upto < p {
                    return Err(IngestError::WatermarkRegression {
                        current_us: p.0,
                        proposed_us: upto.0,
                    });
                }
            }
            for r in bars {
                bind_key!(sqlx::query(INS_WIN_SQL), k)
                    .bind(r.bar.open_time.0)
                    .bind(&r.content_sha256)
                    .bind(serde_json::to_string(&r.bar)?)
                    .bind(r.revision_seq as i64)
                    .execute(&mut *tx)
                    .await?;
            }
            tx.commit().await?;
        });
        let staged = self
            .load_sealed_window(k, first.bar.open_time, last.bar.open_time)
            .await?;
        Ok(bars
            .iter()
            .map(|r| match staged.get(&r.bar.open_time) {
                Some(e) => SealedBarRecord {
                    key: r.key.clone(),
                    bar: e.bar,
                    revision_seq: e.revision_seq,
                    content_sha256: e.content_sha256.clone(),
                },
                None => r.clone(),
            })
            .collect())
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn commit_sealed_bars(
        &self,
        k: &StreamKey,
        bars: &[SealedBarRecord],
        upto: Ts,
        st: HS,
        now: Ts,
        retain: Option<Ts>,
        gaps: i32,
        mis: i32,
    ) -> Res<()> {
        with_backend!(&self.0, |pool, c| {
            let mut tx = pool.begin_with(c::BEGIN_WRITE).await?;
            let res = bind_key!(sqlx::query(UPSERT_SEAL_SQL), k)
                .bind(c::ts(upto)?)
                .bind(c::ts(now)?)
                .bind(st.as_db_str())
                .bind(gaps)
                .bind(mis)
                .execute(&mut *tx)
                .await?;
            if res.rows_affected() == 0 {
                let sel = "SELECT sealed_upto FROM stream_watermarks WHERE venue=$1 AND symbol=$2 AND interval_code=$3";
                let cur: Option<(Option<c::Ts>,)> = bind_key!(sqlx::query_as(sel), k)
                    .fetch_optional(&mut *tx)
                    .await?;
                let current_us = match cur {
                    Some((Some(raw),)) => c::from_ts(raw)?.0,
                    _ => upto.0,
                };
                return Err(IngestError::WatermarkRegression {
                    current_us,
                    proposed_us: upto.0,
                });
            }
            for r in bars {
                bind_key!(sqlx::query(INS_WIN_SQL), k)
                    .bind(r.bar.open_time.0)
                    .bind(&r.content_sha256)
                    .bind(serde_json::to_string(&r.bar)?)
                    .bind(r.revision_seq as i64)
                    .execute(&mut *tx)
                    .await?;
            }
            if let Some(cut) = retain {
                let del = "DELETE FROM stream_sealed_window WHERE venue=$1 AND symbol=$2 AND interval_code=$3 AND event_time_us < $4";
                bind_key!(sqlx::query(del), k)
                    .bind(cut.0)
                    .execute(&mut *tx)
                    .await?;
            }
            tx.commit().await?;
        });
        Ok(())
    }

    pub async fn load_sealed_window(
        &self,
        k: &StreamKey,
        start: Ts,
        end: Ts,
    ) -> Res<BTreeMap<Ts, SealedWindowEntry>> {
        let sql = "SELECT event_time_us, content_sha256, ohlcv_json, revision_seq FROM stream_sealed_window WHERE venue=$1 AND symbol=$2 AND interval_code=$3 AND event_time_us >= $4 AND event_time_us <= $5 ORDER BY event_time_us ASC";
        let rows: Vec<(i64, String, String, i64)> = with_backend!(&self.0, |pool| {
            bind_key!(sqlx::query_as(sql), k)
                .bind(start.0)
                .bind(end.0)
                .fetch_all(pool)
                .await?
        });
        let mut out = BTreeMap::new();
        for (ev, sha, json, rseq) in rows {
            out.insert(
                Ts(ev),
                SealedWindowEntry {
                    content_sha256: sha.trim().to_owned(),
                    bar: serde_json::from_str(&json)?,
                    revision_seq: u64::try_from(rseq).unwrap_or(0),
                },
            );
        }
        Ok(out)
    }

    pub async fn load_pending_revisions(&self, k: &StreamKey) -> Res<Vec<(i64, RevisionRecord)>> {
        let sql = "SELECT r.revision_id, r.old_content_sha256, r.new_content_sha256, r.old_ohlcv_json, r.new_ohlcv_json, r.detected_at, (SELECT COUNT(*) FROM bar_revisions p WHERE p.venue = r.venue AND p.symbol = r.symbol AND p.interval_code = r.interval_code AND p.open_time = r.open_time AND p.revision_id <= r.revision_id) FROM bar_revisions r WHERE r.venue=$1 AND r.symbol=$2 AND r.interval_code=$3 AND r.replay_status='PENDING' ORDER BY r.revision_id ASC";
        with_backend!(&self.0, |pool, c| {
            let rows: Vec<RevRow<c::Ts>> =
                bind_key!(sqlx::query_as(sql), k).fetch_all(pool).await?;
            let mut out = Vec::with_capacity(rows.len());
            for (id, old_sha, new_sha, Json(old_bar), Json(new_bar), det, rseq) in rows {
                out.push((
                    id,
                    RevisionRecord {
                        key: k.clone(),
                        revision_seq: u64::try_from(rseq).unwrap_or(1),
                        old_content_sha256: old_sha.trim().to_owned(),
                        new_content_sha256: new_sha.trim().to_owned(),
                        old_bar,
                        new_bar,
                        detected_at: c::from_ts(det)?,
                    },
                ));
            }
            Ok(out)
        })
    }

    pub async fn stage_revisions(
        &self,
        k: &StreamKey,
        revs: &[RevisionRecord],
    ) -> Res<Vec<(i64, RevisionRecord)>> {
        with_backend!(&self.0, |pool, c| {
            let mut tx = pool.begin_with(c::BEGIN_WRITE).await?;
            let mut out = Vec::with_capacity(revs.len());
            for r in revs {
                let (ov, nv) = (
                    serde_json::to_value(r.old_bar)?,
                    serde_json::to_value(r.new_bar)?,
                );
                let (id,): (i64,) = bind_key!(sqlx::query_as(INS_REV_SQL), k)
                    .bind(c::ts(r.new_bar.open_time)?)
                    .bind(&r.old_content_sha256)
                    .bind(&r.new_content_sha256)
                    .bind(Json(&ov))
                    .bind(Json(&nv))
                    .bind(c::ts(r.detected_at)?)
                    .fetch_one(&mut *tx)
                    .await?;
                out.push((id, r.clone()));
            }
            tx.commit().await?;
            Ok(out)
        })
    }

    pub async fn mark_revisions_replayed(
        &self,
        k: &StreamKey,
        staged: &[(i64, RevisionRecord)],
        replayed_at: Ts,
    ) -> Res<()> {
        with_backend!(&self.0, |pool, c| {
            let mut tx = pool.begin_with(c::BEGIN_WRITE).await?;
            for (id, r) in staged {
                sqlx::query(MARK_REV_SQL)
                    .bind(c::ts(replayed_at)?)
                    .bind(*id)
                    .execute(&mut *tx)
                    .await?;
                bind_key!(
                    sqlx::query(UPD_WIN_SQL)
                        .bind(&r.new_content_sha256)
                        .bind(serde_json::to_string(&r.new_bar)?)
                        .bind(r.revision_seq as i64),
                    k
                )
                .bind(r.new_bar.open_time.0)
                .execute(&mut *tx)
                .await?;
            }
            tx.commit().await?;
        });
        Ok(())
    }
}
