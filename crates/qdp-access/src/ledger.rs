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
pub const RESERVED_LORD_CONTROLLER_FAMILY_ID: &str = "__qdp_lord_controller__";
const TAIL_SQL: &str = "SELECT seq, entry_sha256 FROM access_trial_ledger \
    WHERE workspace_id = $1 AND family_id = $2 ORDER BY seq DESC LIMIT 1";
const INS_SQL: &str = "INSERT INTO access_trial_ledger (entry_sha256, prev_sha256, workspace_id, \
    family_id, seq, kind, candidate_id, verdict, payload_json, receipt_digests_json, recorded_at) ";
const LIST_SQL: &str = "SELECT entry_sha256, prev_sha256, seq, kind, candidate_id, verdict, \
    payload_json, receipt_digests_json, recorded_at FROM access_trial_ledger \
    WHERE workspace_id = $1 AND family_id = $2 ORDER BY seq ASC";
/// `true` iff `s` is exactly 64 lowercase hex characters (a canonical SHA-256 digest).
pub fn is_sha256_hex(s: &str) -> bool {
    s.len() == 64 && s.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}
fn check_digests(d: &[String]) -> Res<()> {
    d.iter()
        .all(|x| is_sha256_hex(x))
        .then_some(())
        .ok_or_else(|| AE::InvalidArgument("receipt_digests must be 64 lowercase hex".into()))
}
/// Entry hash scheme: v2 commits `payload_sha256` (offline-recomputable); v1 legacy rows hashed the
/// raw payload, so offline verifiers rely on chain linkage + the judge's outer Ed25519 signature.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum LedgerHashScheme {
    V2PayloadCommit,
    V1LegacyAttested,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PublicLedgerProofEntry {
    pub hash_scheme: LedgerHashScheme,
    pub entry_sha256: String,
    pub prev_sha256: Option<String>,
    pub workspace_id: Uuid,
    pub family_id: String,
    pub seq: i64,
    pub kind: String,
    pub candidate_id: Option<String>,
    pub verdict: Option<String>,
    pub payload_sha256: String,
    pub receipt_digests: Vec<String>,
    pub recorded_at: String,
}
impl PublicLedgerProofEntry {
    pub fn compute_entry_sha256(&self) -> Res<String> {
        let mut v = serde_json::to_value(self)?;
        if let Some(o) = v.as_object_mut() {
            o.remove("entry_sha256");
            o.remove("hash_scheme");
        }
        Ok(sha256_hex(canonical_json_string(&v)?.as_bytes()))
    }
}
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
    pub fn payload_sha256(&self) -> Res<String> {
        Ok(sha256_hex(canonical_json_string(&self.payload)?.as_bytes()))
    }
    pub fn hash_scheme(&self) -> Res<LedgerHashScheme> {
        if self.entry_sha256 == self.compute_entry_sha256()? {
            Ok(LedgerHashScheme::V2PayloadCommit)
        } else if is_legacy_v1_eligible(self)
            && self.entry_sha256 == self.compute_legacy_entry_sha256()?
        {
            Ok(LedgerHashScheme::V1LegacyAttested)
        } else {
            Err(AE::LedgerIntegrity(format!("broken at seq {}", self.seq)))
        }
    }
    /// Public projection; never carries payload plaintext. Rejects non-canonical receipt digests.
    pub fn to_public_proof(&self) -> Res<PublicLedgerProofEntry> {
        check_digests(&self.receipt_digests)?;
        let mut p = self.public_v2()?;
        p.hash_scheme = self.hash_scheme()?;
        Ok(p)
    }
    fn public_v2(&self) -> Res<PublicLedgerProofEntry> {
        Ok(PublicLedgerProofEntry {
            hash_scheme: LedgerHashScheme::V2PayloadCommit,
            entry_sha256: self.entry_sha256.clone(),
            prev_sha256: self.prev_sha256.clone(),
            workspace_id: self.workspace_id,
            family_id: self.family_id.clone(),
            seq: self.seq,
            kind: self.kind.clone(),
            candidate_id: self.candidate_id.clone(),
            verdict: self.verdict.clone(),
            payload_sha256: self.payload_sha256()?,
            receipt_digests: self.receipt_digests.clone(),
            recorded_at: self.recorded_at.clone(),
        })
    }
    pub fn compute_legacy_entry_sha256(&self) -> Res<String> {
        let mut v = serde_json::to_value(self)?;
        if let Some(o) = v.as_object_mut() {
            o.remove("entry_sha256");
        }
        Ok(sha256_hex(canonical_json_string(&v)?.as_bytes()))
    }
    pub fn compute_entry_sha256(&self) -> Res<String> {
        self.public_v2()?.compute_entry_sha256()
    }
    pub fn verify_entry_sha256(&self) -> Res<bool> {
        Ok(self.entry_sha256 == self.compute_entry_sha256()?
            || self.entry_sha256 == self.compute_legacy_entry_sha256()?)
    }
}
#[derive(Debug, Clone)]
pub struct PendingLedgerWrite {
    pub kind: String,
    pub candidate_id: Option<String>,
    pub verdict: Option<String>,
    pub payload: Value,
    pub receipt_digests: Vec<String>,
}
fn is_legacy_v1_eligible(e: &LedgerEntry) -> bool {
    matches!(e.kind.as_str(), "read_receipt" | "evaluation")
        && e.candidate_id.is_none()
        && e.verdict.is_none()
}
fn verify_entries(entries: &[LedgerEntry]) -> Res<()> {
    let mut prev: Option<String> = None;
    let mut seen_v2 = false;
    for (i, e) in entries.iter().enumerate() {
        let exp = i64::try_from(i + 1).map_err(|_| AE::LedgerIntegrity("seq".into()))?;
        let hash_ok = if e.entry_sha256 == e.compute_entry_sha256()? {
            seen_v2 = true;
            true
        } else {
            !seen_v2
                && is_legacy_v1_eligible(e)
                && e.entry_sha256 == e.compute_legacy_entry_sha256()?
        };
        if e.seq != exp || e.prev_sha256 != prev || !hash_ok {
            return Err(AE::LedgerIntegrity(format!("broken at seq {}", e.seq)));
        }
        prev = Some(e.entry_sha256.clone());
    }
    Ok(())
}
fn mk_entry(
    ws: Uuid,
    fam: &str,
    ch: &[LedgerEntry],
    mut w: PendingLedgerWrite,
    rec: String,
) -> Res<LedgerEntry> {
    normalize_neg_zero(&mut w.payload);
    check_digests(&w.receipt_digests)?;
    let (seq, prev) = ch
        .last()
        .map_or((1, None), |t| (t.seq + 1, Some(t.entry_sha256.clone())));
    let mut e = LedgerEntry {
        entry_sha256: String::new(),
        prev_sha256: prev,
        workspace_id: ws,
        family_id: fam.into(),
        seq,
        kind: w.kind,
        candidate_id: w.candidate_id,
        verdict: w.verdict,
        payload: w.payload,
        receipt_digests: w.receipt_digests,
        recorded_at: rec,
    };
    e.entry_sha256 = e.compute_entry_sha256()?;
    Ok(e)
}
macro_rules! load_tx {
    ($tx:expr, $ws:expr, $fam:expr, $c:ident) => {{
        let rs: Vec<Row<$c::Ts>> = sqlx::query_as(LIST_SQL)
            .bind($c::uid($ws))
            .bind($fam)
            .fetch_all(&mut *$tx)
            .await
            .map_err(AE::from)?;
        let mut ch = Vec::with_capacity(rs.len());
        for r in rs {
            ch.push(LedgerEntry {
                entry_sha256: r.0.trim().into(),
                prev_sha256: r.1.map(|s| s.trim().into()),
                workspace_id: $ws,
                family_id: $fam.into(),
                seq: r.2,
                kind: r.3,
                candidate_id: r.4,
                verdict: r.5,
                payload: r.6.0,
                receipt_digests: r.7.0,
                recorded_at: format_ts_us($c::from_ts(r.8).map_err(AE::from)?)?,
            });
        }
        verify_entries(&ch)?;
        ch
    }};
}
macro_rules! put_tx {
    ($tx:expr, $ins:expr, $e:expr, $ws:expr, $ts:expr, $pg:expr, $c:ident) => {
        sqlx::query($ins)
            .bind(&$e.entry_sha256)
            .bind(&$e.prev_sha256)
            .bind($c::uid($ws))
            .bind(&$e.family_id)
            .bind($e.seq)
            .bind(&$e.kind)
            .bind(&$e.candidate_id)
            .bind(&$e.verdict)
            .bind(canon(&$e.payload, $pg)?)
            .bind(serde_json::to_string(&$e.receipt_digests).map_err(AE::from)?)
            .bind($c::ts($ts).map_err(AE::from)?)
            .execute(&mut *$tx)
            .await
            .map_err(AE::from)?
    };
}
fn tx_meta(
    pool: &CatalogPool,
    at: Option<TimestampUs>,
) -> Res<(TimestampUs, String, bool, String)> {
    let ts = at.unwrap_or_else(|| TimestampUs::from_datetime_utc(Utc::now()));
    let pg = matches!(pool, CatalogPool::Postgres(_));
    let cast = if pg { "::jsonb" } else { "" };
    Ok((
        ts,
        format_ts_us(ts)?,
        pg,
        format!("{INS_SQL}VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9{cast},$10{cast},$11)"),
    ))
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
        if fam == RESERVED_LORD_CONTROLLER_FAMILY_ID {
            return Err(AE::InvalidArgument("reserved family_id".into()));
        }
        normalize_neg_zero(&mut payload);
        check_digests(&digests)?;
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
    /// Atomically verify `(ws, fam)` inside a write transaction and conditionally append one entry.
    pub async fn append_checked<F, T, E>(
        &self,
        ws: Uuid,
        fam: &str,
        at: Option<TimestampUs>,
        decide: F,
    ) -> Result<(Option<LedgerEntry>, T), E>
    where
        F: FnOnce(&[LedgerEntry]) -> Result<(Option<PendingLedgerWrite>, T), E>,
        E: From<AE>,
    {
        if fam == RESERVED_LORD_CONTROLLER_FAMILY_ID {
            return Err(AE::InvalidArgument("reserved family_id".into()).into());
        }
        let (ts, rec, pg, ins) = tx_meta(self.0.pool(), at)?;
        let lk = format!("qdp.ledger:{ws}:{fam}");
        with_backend!(&self.0, |pool, c| {
            let mut tx = pool.begin_with(c::BEGIN_WRITE).await.map_err(AE::from)?;
            if pg {
                sqlx::query("SELECT pg_advisory_xact_lock(hashtext($1))")
                    .bind(&lk)
                    .execute(&mut *tx)
                    .await
                    .map_err(AE::from)?;
            }
            let ch = load_tx!(tx, ws, fam, c);
            let (pending, out) = decide(&ch)?;
            let ins_e = match pending {
                Some(w) => {
                    let e = mk_entry(ws, fam, &ch, w, rec)?;
                    put_tx!(tx, &ins, e, ws, ts, pg, c);
                    Some(e)
                }
                None => None,
            };
            tx.commit().await.map_err(AE::from)?;
            Ok((ins_e, out))
        })
    }
    /// Atomically verify `fam` + workspace `ctrl_fam`, run `before_commit`, and commit both entries.
    pub async fn commit_with_controller<F, G, T, U, E>(
        &self,
        ws: Uuid,
        fam: &str,
        ctrl_fam: &str,
        at: Option<TimestampUs>,
        decide: F,
        before_commit: G,
    ) -> Result<(LedgerEntry, LedgerEntry, U), E>
    where
        F: FnOnce(
            &[LedgerEntry],
            &[LedgerEntry],
        ) -> Result<(PendingLedgerWrite, PendingLedgerWrite, T), E>,
        G: FnOnce(&[LedgerEntry], &LedgerEntry, T) -> Result<U, E>,
        E: From<AE>,
    {
        if fam == ctrl_fam {
            return Err(AE::InvalidArgument("family_id reserved for controller".into()).into());
        }
        if fam == RESERVED_LORD_CONTROLLER_FAMILY_ID {
            return Err(AE::InvalidArgument("reserved family_id".into()).into());
        }
        let (ts, rec, pg, ins) = tx_meta(self.0.pool(), at)?;
        let lks = [
            format!("qdp.lord:{ws}"),
            format!("qdp.ledger:{ws}:{fam}"),
            format!("qdp.ledger:{ws}:{ctrl_fam}"),
        ];
        with_backend!(&self.0, |pool, c| {
            let mut tx = pool.begin_with(c::BEGIN_WRITE).await.map_err(AE::from)?;
            if pg {
                for lk in &lks {
                    sqlx::query("SELECT pg_advisory_xact_lock(hashtext($1))")
                        .bind(lk)
                        .execute(&mut *tx)
                        .await
                        .map_err(AE::from)?;
                }
            }
            let mut fch = load_tx!(tx, ws, fam, c);
            let cch = load_tx!(tx, ws, ctrl_fam, c);
            let (fw, mut cw, out) = decide(&fch, &cch)?;
            let fe = mk_entry(ws, fam, &fch, fw, rec.clone())?;
            if !cw.receipt_digests.contains(&fe.entry_sha256) {
                cw.receipt_digests.push(fe.entry_sha256.clone());
            }
            let ce = mk_entry(ws, ctrl_fam, &cch, cw, rec)?;
            fch.push(fe.clone());
            let finalized = before_commit(&fch, &fe, out)?;
            put_tx!(tx, &ins, fe, ws, ts, pg, c);
            put_tx!(tx, &ins, ce, ws, ts, pg, c);
            tx.commit().await.map_err(AE::from)?;
            Ok((fe, ce, finalized))
        })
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
        verify_entries(&entries)?;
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
