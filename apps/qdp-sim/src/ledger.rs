//! Dual-backend (SQLite + PG16) append-only hash-chain `ShadowForwardLedger` and
//! `paper_venue_audit_runs` persistence with concurrency-safe locking and chain verification.

use chrono::Utc;
use qdp_access::{canonical_json_string, format_ts_us, is_sha256_hex, sha256_hex};
use qdp_catalog::{CatalogPool, CatalogStore, with_backend};
use qdp_core::TimestampUs;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sqlx::{Row, types::Json};
use uuid::Uuid;

use crate::{AuditRunMeta, Gate1Verdict, SimError, norm_finite};

const TAIL_SQL: &str = "SELECT seq, entry_sha256 FROM shadow_forward_ledger \
    WHERE workspace_id = $1 AND arena_id = $2 AND candidate_id = $3 ORDER BY seq DESC LIMIT 1";
const LIST_SQL: &str = "SELECT entry_sha256, prev_hash, strategy_spec_hash, seq, trading_day, \
    decision_time, target_sha256, unit_nav, total_equity, l1_drift, l2_drift, l3_drift, l4_drift, \
    payload_json, recorded_at FROM shadow_forward_ledger \
    WHERE workspace_id = $1 AND arena_id = $2 AND candidate_id = $3 ORDER BY seq ASC";
const AUDIT_LIST_SQL: &str = "SELECT run_id, workspace_id, candidate_id, strategy_spec_hash, \
    venue_name, sandbox_endpoint, started_at, ended_at, audit_report_json, recorded_at \
    FROM paper_venue_audit_runs \
    WHERE workspace_id = $1 AND candidate_id = $2 ORDER BY recorded_at DESC, run_id DESC";

type LedgerRow<T> = (
    String,
    Option<String>,
    String,
    i64,
    String,
    T,
    String,
    f64,
    f64,
    f64,
    f64,
    f64,
    f64,
    Json<Value>,
    T,
);

fn norm_nz(v: &mut Value) {
    match v {
        Value::Number(n) if !n.is_i64() && !n.is_u64() && n.as_f64() == Some(0.0) => {
            if let Some(p) = serde_json::Number::from_f64(0.0) {
                *n = p;
            }
        }
        Value::Array(xs) => xs.iter_mut().for_each(norm_nz),
        Value::Object(m) => m.values_mut().for_each(norm_nz),
        _ => {}
    }
}

/// Preserve floating-point numeric types through PostgreSQL JSONB for exponents 16..20
/// (where JSONB otherwise expands `1e+16` into an integer literal).
fn storage_json_string(v: &Value, is_pg: bool) -> Result<String, SimError> {
    if !is_pg {
        return Ok(canonical_json_string(v)?);
    }
    Ok(match v {
        Value::Number(n) => {
            if !n.is_i64()
                && !n.is_u64()
                && let Some(f) = n.as_f64()
            {
                let abs = f.abs();
                if abs == 0.0 {
                    "0.0".into()
                } else {
                    let sci = format!("{abs:e}");
                    if let Some((_, Some(exp))) =
                        sci.split_once('e').map(|(m, e)| (m, e.parse::<i32>().ok()))
                        && (16..20).contains(&exp)
                    {
                        format!("{f:.1}")
                    } else {
                        canonical_json_string(v)?
                    }
                }
            } else {
                canonical_json_string(v)?
            }
        }
        Value::Array(xs) => {
            let ps: Vec<_> = xs
                .iter()
                .map(|x| storage_json_string(x, true))
                .collect::<Result<_, _>>()?;
            format!("[{}]", ps.join(","))
        }
        Value::Object(m) => {
            let mut ks: Vec<_> = m.iter().collect();
            ks.sort_by_key(|(k, _)| *k);
            let mut ps = Vec::with_capacity(ks.len());
            for (k, x) in ks {
                let k_s = canonical_json_string(&Value::String(k.clone()))?;
                ps.push(format!("{k_s}:{}", storage_json_string(x, true)?));
            }
            format!("{{{}}}", ps.join(","))
        }
        _ => canonical_json_string(v)?,
    })
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ShadowLedgerWrite {
    pub workspace_id: Uuid,
    pub arena_id: String,
    pub candidate_id: String,
    pub strategy_spec_hash: String,
    pub trading_day: String,
    pub decision_time: TimestampUs,
    pub target_sha256: String,
    pub unit_nav: f64,
    pub total_equity: f64,
    pub l1_drift: f64,
    pub l2_drift: f64,
    pub l3_drift: f64,
    pub l4_drift: f64,
    pub payload: Value,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ShadowLedgerEntry {
    pub entry_sha256: String,
    pub prev_hash: Option<String>,
    pub seq: i64,
    pub recorded_at: String,
    #[serde(flatten)]
    pub data: ShadowLedgerWrite,
}

impl ShadowLedgerEntry {
    pub fn compute_entry_sha256(&self) -> Result<String, SimError> {
        let d = &self.data;
        let mut p = d.payload.clone();
        norm_nz(&mut p);
        let p_sha = sha256_hex(canonical_json_string(&p)?.as_bytes());
        let pre = json!({
            "domain": "qdp.shadow_forward_ledger.v1", "prev_hash": self.prev_hash,
            "workspace_id": d.workspace_id, "arena_id": d.arena_id, "candidate_id": d.candidate_id,
            "strategy_spec_hash": d.strategy_spec_hash, "seq": self.seq, "trading_day": d.trading_day,
            "decision_time": format_ts_us(d.decision_time)?, "target_sha256": d.target_sha256,
            "unit_nav": norm_finite(d.unit_nav, "unit_nav")?, "total_equity": norm_finite(d.total_equity, "total_equity")?,
            "l1_drift": norm_finite(d.l1_drift, "l1_drift")?, "l2_drift": norm_finite(d.l2_drift, "l2_drift")?,
            "l3_drift": norm_finite(d.l3_drift, "l3_drift")?, "l4_drift": norm_finite(d.l4_drift, "l4_drift")?,
            "payload_sha256": p_sha, "recorded_at": self.recorded_at,
        });
        Ok(sha256_hex(canonical_json_string(&pre)?.as_bytes()))
    }
}

pub fn verify_shadow_chain(entries: &[ShadowLedgerEntry]) -> Result<(), SimError> {
    let mut prev: Option<String> = None;
    for (idx, e) in entries.iter().enumerate() {
        let exp = i64::try_from(idx + 1).map_err(|_| SimError::LedgerIntegrity("seq".into()))?;
        if e.seq != exp || e.prev_hash != prev || e.entry_sha256 != e.compute_entry_sha256()? {
            return Err(SimError::LedgerIntegrity(format!(
                "broken chain at seq {}",
                e.seq
            )));
        }
        prev = Some(e.entry_sha256.clone());
    }
    Ok(())
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PaperVenueAuditRecord {
    #[serde(flatten)]
    pub meta: AuditRunMeta,
    #[serde(flatten)]
    pub verdict: Gate1Verdict,
    pub recorded_at: TimestampUs,
}

#[derive(Debug, Clone)]
pub struct ShadowForwardLedger(CatalogStore);

impl ShadowForwardLedger {
    pub fn new(store: CatalogStore) -> Self {
        Self(store)
    }

    pub async fn append(
        &self,
        mut w: ShadowLedgerWrite,
        at: Option<TimestampUs>,
    ) -> Result<ShadowLedgerEntry, SimError> {
        if w.arena_id.trim().is_empty()
            || w.candidate_id.trim().is_empty()
            || w.trading_day.trim().is_empty()
            || !is_sha256_hex(&w.strategy_spec_hash)
            || !is_sha256_hex(&w.target_sha256)
        {
            return Err(SimError::InvalidInput("invalid shadow ledger write".into()));
        }
        (w.unit_nav, w.total_equity) = (
            norm_finite(w.unit_nav, "unit_nav")?,
            norm_finite(w.total_equity, "total_equity")?,
        );
        (w.l1_drift, w.l2_drift) = (
            norm_finite(w.l1_drift, "l1_drift")?,
            norm_finite(w.l2_drift, "l2_drift")?,
        );
        (w.l3_drift, w.l4_drift) = (
            norm_finite(w.l3_drift, "l3_drift")?,
            norm_finite(w.l4_drift, "l4_drift")?,
        );
        norm_nz(&mut w.payload);
        let rec_ts = at.unwrap_or_else(|| TimestampUs::from_datetime_utc(Utc::now()));
        let (rec_s, is_pg) = (
            format_ts_us(rec_ts)?,
            matches!(self.0.pool(), CatalogPool::Postgres(_)),
        );
        let lk = format!(
            "qdp.shadow_ledger:{}:{}:{}",
            w.workspace_id, w.arena_id, w.candidate_id
        );
        let cast = if is_pg { "::jsonb" } else { "" };
        let ins = format!(
            "INSERT INTO shadow_forward_ledger (entry_sha256, prev_hash, workspace_id, arena_id, \
             candidate_id, strategy_spec_hash, seq, trading_day, decision_time, target_sha256, \
             unit_nav, total_equity, l1_drift, l2_drift, l3_drift, l4_drift, payload_json, \
             recorded_at) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17{cast},$18)"
        );
        let p_s = storage_json_string(&w.payload, is_pg)?;
        let entry = with_backend!(&self.0, |pool, c| {
            let mut tx = pool.begin_with(c::BEGIN_WRITE).await?;
            if is_pg {
                sqlx::query("SELECT pg_advisory_xact_lock(hashtext($1))")
                    .bind(&lk)
                    .execute(&mut *tx)
                    .await?;
            }
            let tail: Option<(i64, String)> = sqlx::query_as(TAIL_SQL)
                .bind(c::uid(w.workspace_id))
                .bind(&w.arena_id)
                .bind(&w.candidate_id)
                .fetch_optional(&mut *tx)
                .await?;
            let (seq, prev_hash) = tail.map_or((1, None), |(s, h)| (s + 1, Some(h.trim().into())));
            let mut e = ShadowLedgerEntry {
                entry_sha256: String::new(),
                prev_hash,
                seq,
                recorded_at: rec_s,
                data: w,
            };
            e.entry_sha256 = e.compute_entry_sha256()?;
            let d = &e.data;
            sqlx::query(&ins)
                .bind(&e.entry_sha256)
                .bind(&e.prev_hash)
                .bind(c::uid(d.workspace_id))
                .bind(&d.arena_id)
                .bind(&d.candidate_id)
                .bind(&d.strategy_spec_hash)
                .bind(e.seq)
                .bind(&d.trading_day)
                .bind(c::ts(d.decision_time)?)
                .bind(&d.target_sha256)
                .bind(d.unit_nav)
                .bind(d.total_equity)
                .bind(d.l1_drift)
                .bind(d.l2_drift)
                .bind(d.l3_drift)
                .bind(d.l4_drift)
                .bind(&p_s)
                .bind(c::ts(rec_ts)?)
                .execute(&mut *tx)
                .await?;
            tx.commit().await?;
            e
        });
        Ok(entry)
    }

    pub async fn list_entries(
        &self,
        ws: Uuid,
        arena: &str,
        cid: &str,
    ) -> Result<Vec<ShadowLedgerEntry>, SimError> {
        with_backend!(&self.0, |pool, c| {
            let rs: Vec<LedgerRow<c::Ts>> = sqlx::query_as(LIST_SQL)
                .bind(c::uid(ws))
                .bind(arena)
                .bind(cid)
                .fetch_all(pool)
                .await?;
            rs.into_iter()
                .map(|r| {
                    Ok(ShadowLedgerEntry {
                        entry_sha256: r.0.trim().into(),
                        prev_hash: r.1.map(|s| s.trim().into()),
                        seq: r.3,
                        recorded_at: format_ts_us(c::from_ts(r.14)?)?,
                        data: ShadowLedgerWrite {
                            workspace_id: ws,
                            arena_id: arena.into(),
                            candidate_id: cid.into(),
                            strategy_spec_hash: r.2.trim().into(),
                            trading_day: r.4,
                            decision_time: c::from_ts(r.5)?,
                            target_sha256: r.6.trim().into(),
                            unit_nav: r.7,
                            total_equity: r.8,
                            l1_drift: r.9,
                            l2_drift: r.10,
                            l3_drift: r.11,
                            l4_drift: r.12,
                            payload: r.13.0,
                        },
                    })
                })
                .collect()
        })
    }

    pub async fn verify_chain(
        &self,
        ws: Uuid,
        arena: &str,
        cid: &str,
    ) -> Result<Vec<ShadowLedgerEntry>, SimError> {
        let xs = self.list_entries(ws, arena, cid).await?;
        verify_shadow_chain(&xs)?;
        Ok(xs)
    }

    pub async fn record_audit_run(&self, r: &PaperVenueAuditRecord) -> Result<(), SimError> {
        let (m, v) = (&r.meta, &r.verdict);
        if m.run_id.trim().is_empty() || !is_sha256_hex(&m.strategy_spec_hash) {
            return Err(SimError::InvalidInput("invalid audit run".into()));
        }
        let ic = |x: usize| i32::try_from(x).map_err(|_| SimError::InvalidInput("overflow".into()));
        let cast = if matches!(self.0.pool(), CatalogPool::Postgres(_)) {
            "::jsonb"
        } else {
            ""
        };
        let sql = format!(
            "INSERT INTO paper_venue_audit_runs (run_id, workspace_id, candidate_id, \
             strategy_spec_hash, venue_name, sandbox_endpoint, started_at, ended_at, \
             elapsed_days, rebalance_count, max_abs_l1_drift, stop_orders_expected, \
             stop_orders_confirmed, stop_readback_rate, reconciliation_discrepancies, \
             gate1_passed, failure_reasons_json, audit_report_json, recorded_at) \
             VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17{cast},$18{cast},$19)"
        );
        let rs = canonical_json_string(&serde_json::to_value(&v.failure_reasons)?)?;
        let rp = canonical_json_string(&serde_json::to_value(v)?)?;
        with_backend!(&self.0, |pool, c| {
            sqlx::query(&sql)
                .bind(&m.run_id)
                .bind(c::uid(m.workspace_id))
                .bind(&m.candidate_id)
                .bind(&m.strategy_spec_hash)
                .bind(&m.venue_name)
                .bind(&m.sandbox_endpoint)
                .bind(c::ts(m.started_at)?)
                .bind(c::ts(m.ended_at)?)
                .bind(norm_finite(v.input.elapsed_days, "days")?)
                .bind(ic(v.input.rebalance_count)?)
                .bind(norm_finite(v.input.max_abs_l1_drift, "l1")?)
                .bind(ic(v.input.stop_orders_expected)?)
                .bind(ic(v.input.stop_orders_confirmed)?)
                .bind(norm_finite(v.stop_readback_rate, "rate")?)
                .bind(ic(v.input.reconciliation_discrepancies)?)
                .bind(v.passed)
                .bind(&rs)
                .bind(&rp)
                .bind(c::ts(r.recorded_at)?)
                .execute(pool)
                .await?;
        });
        Ok(())
    }

    pub async fn list_audit_runs(
        &self,
        ws: Uuid,
        cid: &str,
    ) -> Result<Vec<PaperVenueAuditRecord>, SimError> {
        with_backend!(&self.0, |pool, c| {
            let rows = sqlx::query(AUDIT_LIST_SQL)
                .bind(c::uid(ws))
                .bind(cid)
                .fetch_all(pool)
                .await?;
            rows.into_iter()
                .map(|r| {
                    let (spec, uid): (String, c::Uid) = (r.try_get(3)?, r.try_get(1)?);
                    let (st, en, rec): (c::Ts, c::Ts, c::Ts) =
                        (r.try_get(6)?, r.try_get(7)?, r.try_get(9)?);
                    let rp: Json<Value> = r.try_get(8)?;
                    Ok(PaperVenueAuditRecord {
                        meta: AuditRunMeta {
                            run_id: r.try_get(0)?,
                            workspace_id: c::from_uid(uid)?,
                            candidate_id: r.try_get(2)?,
                            strategy_spec_hash: spec.trim().into(),
                            venue_name: r.try_get(4)?,
                            sandbox_endpoint: r.try_get(5)?,
                            started_at: c::from_ts(st)?,
                            ended_at: c::from_ts(en)?,
                        },
                        verdict: serde_json::from_value(rp.0)?,
                        recorded_at: c::from_ts(rec)?,
                    })
                })
                .collect()
        })
    }
}
