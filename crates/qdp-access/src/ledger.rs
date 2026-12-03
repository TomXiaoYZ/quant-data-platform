//! Authoritative append-only SQL hash-chain ledger over `access_trial_ledger` (PG16 + SQLite).

use crate::AccessError as AE;
use crate::crypto::{canon, canonical_json_string, format_ts_us, normalize_neg_zero, sha256_hex};
use chrono::Utc;
use qdp_catalog::{CatalogPool, CatalogStore, with_backend};
use qdp_core::TimestampUs;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sqlx::types::Json;
use uuid::Uuid;
type Res<T> = Result<T, AE>;
type OStr = Option<String>;
type Row<T> = (
    String,
    OStr,
    i64,
    String,
    OStr,
    OStr,
    Json<Value>,
    Json<Vec<String>>,
    T,
);
const TAIL_SQL: &str = "SELECT seq, entry_sha256 FROM access_trial_ledger \
    WHERE workspace_id = $1 AND family_id = $2 ORDER BY seq DESC LIMIT 1";
const INS_SQL: &str = "INSERT INTO access_trial_ledger (entry_sha256, prev_sha256, workspace_id, \
    family_id, seq, kind, candidate_id, verdict, payload_json, receipt_digests_json, recorded_at) ";
const LIST_SQL: &str = "SELECT entry_sha256, prev_sha256, seq, kind, candidate_id, verdict, \
    payload_json, receipt_digests_json, recorded_at FROM access_trial_ledger \
    WHERE workspace_id = $1 AND family_id = $2 ORDER BY seq ASC";
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LedgerEntry {
    pub entry_sha256: String,
    pub prev_sha256: Option<String>,
    pub workspace_id: Uuid,
    pub family_id: String,
    pub seq: i64,
    pub kind: String,
    pub candidate_id: Option<String>,
    pub verdict: Option<String>,
    pub payload: Value,
    pub receipt_digests: Vec<String>,
    pub recorded_at: String,
}
impl LedgerEntry {
    pub fn compute_entry_sha256(&self) -> Res<String> {
        let mut v = serde_json::to_value(self)?;
        if let Some(o) = v.as_object_mut() {
            o.remove("entry_sha256");
        }
        Ok(sha256_hex(canonical_json_string(&v)?.as_bytes()))
    }
}
#[derive(Debug, Clone)]
pub struct TrialLedger(CatalogStore);
impl TrialLedger {
    pub fn new(store: CatalogStore) -> Self {
        Self(store)
    }
    /// Concurrency-safe append: PG16 `pg_advisory_xact_lock`, SQLite `BEGIN IMMEDIATE`.
    pub async fn append(
        &self,
        scope: (Uuid, &str, &str),
        mut payload: Value,
        digests: Vec<String>,
        at: Option<TimestampUs>,
    ) -> Res<LedgerEntry> {
        let (ws, fam, kind) = scope;
        normalize_neg_zero(&mut payload);
        let ts = at.unwrap_or_else(|| TimestampUs::from_datetime_utc(Utc::now()));
        let rec_str = format_ts_us(ts)?;
        let is_pg = matches!(self.0.pool(), CatalogPool::Postgres(_));
        let lk = format!("qdp.ledger:{ws}:{fam}");
        let entry = with_backend!(&self.0, |pool, c| {
            let mut tx = pool.begin_with(c::BEGIN_WRITE).await?;
            if is_pg {
                let q = sqlx::query("SELECT pg_advisory_xact_lock(hashtext($1))").bind(&lk);
                q.execute(&mut *tx).await?;
            }
            let q = sqlx::query_as::<_, (i64, String)>(TAIL_SQL)
                .bind(c::uid(ws))
                .bind(fam);
            let tail = q.fetch_optional(&mut *tx).await?;
            let (seq, prev) = tail.map_or((1, None), |(s, h)| (s + 1, Some(h.trim().into())));
            let mut e = LedgerEntry {
                entry_sha256: String::new(),
                prev_sha256: prev,
                workspace_id: ws,
                family_id: fam.into(),
                seq,
                kind: kind.into(),
                candidate_id: None,
                verdict: None,
                payload,
                receipt_digests: digests,
                recorded_at: rec_str,
            };
            e.entry_sha256 = e.compute_entry_sha256()?;
            let cast = if is_pg { "::jsonb" } else { "" };
            let ins = format!("{INS_SQL}VALUES ($1,$2,$3,$4,$5,$6,NULL,NULL,$7{cast},$8{cast},$9)");
            let q = sqlx::query(&ins)
                .bind(&e.entry_sha256)
                .bind(&e.prev_sha256)
                .bind(c::uid(ws))
                .bind(&e.family_id)
                .bind(e.seq)
                .bind(&e.kind)
                .bind(canon(&e.payload, is_pg)?)
                .bind(serde_json::to_string(&e.receipt_digests)?)
                .bind(c::ts(ts)?);
            q.execute(&mut *tx).await?;
            tx.commit().await?;
            e
        });
        Ok(entry)
    }
    pub async fn list_entries(&self, ws: Uuid, fam: &str) -> Res<Vec<LedgerEntry>> {
        with_backend!(&self.0, |pool, c| {
            let rows: Vec<Row<c::Ts>> = sqlx::query_as(LIST_SQL)
                .bind(c::uid(ws))
                .bind(fam)
                .fetch_all(pool)
                .await?;
            rows.into_iter()
                .map(|r| {
                    Ok(LedgerEntry {
                        entry_sha256: r.0.trim().into(),
                        prev_sha256: r.1.map(|s| s.trim().into()),
                        workspace_id: ws,
                        family_id: fam.into(),
                        seq: r.2,
                        kind: r.3,
                        candidate_id: r.4,
                        verdict: r.5,
                        payload: r.6.0,
                        receipt_digests: r.7.0,
                        recorded_at: format_ts_us(c::from_ts(r.8)?)?,
                    })
                })
                .collect()
        })
    }
    pub async fn verify_ledger_chain(&self, ws: Uuid, fam: &str) -> Res<Vec<LedgerEntry>> {
        let entries = self.list_entries(ws, fam).await?;
        let mut prev: Option<String> = None;
        for (i, e) in entries.iter().enumerate() {
            let exp = i64::try_from(i + 1).map_err(|_| AE::LedgerIntegrity("seq".into()))?;
            if e.seq != exp || e.prev_sha256 != prev || e.compute_entry_sha256()? != e.entry_sha256
            {
                return Err(AE::LedgerIntegrity(format!("broken at seq {}", e.seq)));
            }
            prev = Some(e.entry_sha256.clone());
        }
        Ok(entries)
    }
    pub async fn export_jsonl(&self, ws: Uuid, fam: &str) -> Res<String> {
        let mut out = String::new();
        for e in &self.verify_ledger_chain(ws, fam).await? {
            out.push_str(&canonical_json_string(&serde_json::to_value(e)?)?);
            out.push('\n');
        }
        Ok(out)
    }
}
