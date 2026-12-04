//! Pure-Rust crypto: canonical JSON, Ed25519 receipts/unlock tokens, constant-time HMAC tickets.

use crate::AccessError as AE;
use base64::{Engine as _, engine::general_purpose::STANDARD as B64};
use datafusion::sql::sqlparser::{
    dialect::GenericDialect,
    tokenizer::{Token, Tokenizer},
};
use ed25519_dalek::{Signature, Signer, SigningKey, VerifyingKey};
use hmac::{Hmac, Mac};
use qdp_core::{LicenseClass, TimestampUs};
use qdp_query::ScanTask;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::{collections::BTreeMap, fmt::Write};
use subtle::ConstantTimeEq;
use uuid::Uuid;
type Res<T> = Result<T, AE>;
type OStr = Option<String>;
const R_DOM: &[u8] = b"qdp.read_receipt.v2:";
const U_DOM: &[u8] = b"qdp.holdout_unlock.v1:";
pub fn format_ts_us(ts: TimestampUs) -> Res<String> {
    let dt = ts
        .to_datetime_utc()
        .ok_or_else(|| AE::InvalidArgument("ts".into()))?;
    Ok(dt.format("%Y-%m-%dT%H:%M:%S%.6fZ").to_string())
}
pub fn sha256_hex(data: &[u8]) -> String {
    hex::encode(Sha256::digest(data))
}
pub fn normalize_predicate_sha256(sql: &str) -> String {
    let Ok(ts) = Tokenizer::new(&GenericDialect {}, sql).tokenize() else {
        return sha256_hex(sql.trim().as_bytes());
    };
    let s: Vec<_> = ts
        .into_iter()
        .filter(|t| !matches!(t, Token::Whitespace(_)))
        .map(|t| t.to_string())
        .collect();
    sha256_hex(s.join(" ").as_bytes())
}
fn py_json_str(s: &str) -> String {
    let mut o = String::with_capacity(s.len() + 2);
    o.push('"');
    for ch in s.chars() {
        match ch {
            '"' | '\\' => o.extend(['\\', ch]),
            '\x08' => o.push_str("\\b"),
            '\x0c' => o.push_str("\\f"),
            '\n' => o.push_str("\\n"),
            '\r' => o.push_str("\\r"),
            '\t' => o.push_str("\\t"),
            c if (' '..='\x7e').contains(&c) => o.push(c),
            c => c.encode_utf16(&mut [0u16; 2]).iter().for_each(|u| {
                let _ = write!(o, "\\u{u:04x}");
            }),
        }
    }
    o.push('"');
    o
}
fn py_json_num(n: &serde_json::Number, pg_dec: bool) -> String {
    let (false, false, Some(f)) = (n.is_i64(), n.is_u64(), n.as_f64()) else {
        return n.to_string();
    };
    let (sign, abs) = (if f.is_sign_negative() { "-" } else { "" }, f.abs());
    if abs == 0.0 {
        return "0.0".into();
    }
    let sci = format!("{abs:e}");
    let Some((m, Some(exp))) = sci.split_once('e').map(|(m, e)| (m, e.parse::<i32>().ok())) else {
        return n.to_string();
    };
    if pg_dec && (16..20).contains(&exp) {
        return format!("{f:.1}");
    }
    if !(-4..16).contains(&exp) {
        return format!("{sign}{m}e{exp:+03}");
    }
    let (d, pt) = (m.replace('.', ""), exp + 1);
    let z = |k: usize| "0".repeat(k);
    match pt {
        ..=0 => format!("{sign}0.{}{d}", z((-pt) as usize)),
        p if (p as usize) >= d.len() => format!("{sign}{d}{}.0", z(p as usize - d.len())),
        p => format!("{sign}{}.{}", &d[..p as usize], &d[p as usize..]),
    }
}
pub(crate) fn normalize_neg_zero(v: &mut Value) {
    match v {
        Value::Number(n) if !n.is_i64() && !n.is_u64() && n.as_f64() == Some(0.0) => {
            if let Some(pos) = serde_json::Number::from_f64(0.0) {
                *n = pos;
            }
        }
        Value::Array(xs) => xs.iter_mut().for_each(normalize_neg_zero),
        Value::Object(m) => m.values_mut().for_each(normalize_neg_zero),
        _ => {}
    }
}
pub fn canonical_json_string(v: &Value) -> Res<String> {
    canon(v, false)
}
pub(crate) fn canon(v: &Value, pg_dec: bool) -> Res<String> {
    Ok(match v {
        Value::Null => "null".into(),
        Value::Bool(b) => (if *b { "true" } else { "false" }).into(),
        Value::Number(n) => py_json_num(n, pg_dec),
        Value::String(s) => py_json_str(s),
        Value::Array(xs) => {
            let ps: Vec<_> = xs.iter().map(|x| canon(x, pg_dec)).collect::<Res<_>>()?;
            format!("[{}]", ps.join(","))
        }
        Value::Object(m) => {
            let mut ks: Vec<_> = m.iter().collect();
            ks.sort_by_key(|(k, _)| *k);
            let mut ps = Vec::new();
            for (k, x) in ks {
                ps.push(format!("{}:{}", py_json_str(k), canon(x, pg_dec)?));
            }
            format!("{{{}}}", ps.join(","))
        }
    })
}
fn to_canon<T: Serialize>(v: &T) -> Res<String> {
    canonical_json_string(&serde_json::to_value(v)?)
}
fn dom_bytes<T: Serialize>(dom: &[u8], val: &T) -> Res<Vec<u8>> {
    let mut j = serde_json::to_value(val)?;
    if let Some(o) = j.as_object_mut() {
        o.remove("signature_hex");
    }
    Ok([dom, canonical_json_string(&j)?.as_bytes()].concat())
}
fn verify_ed25519<T: Serialize>(dom: &[u8], val: &T, sig: &str, vk: &VerifyingKey) -> Res<()> {
    let err = |m: &str| AE::InvalidReceipt(m.into());
    let raw = hex::decode(sig).map_err(|_| err("hex"))?;
    let b: [u8; 64] = raw.try_into().map_err(|_| err("len"))?;
    let sig = Signature::from_bytes(&b);
    vk.verify_strict(&dom_bytes(dom, val)?, &sig)
        .map_err(|_| err("sig"))
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HoldoutUnlockToken {
    pub principal: String,
    pub workspace_id: Uuid,
    pub allowed_tables: Vec<String>,
    pub issued_at_us: i64,
    pub expires_at_us: i64,
    pub reason: String,
    pub signature_hex: String,
}
impl HoldoutUnlockToken {
    pub fn issue(
        key: &SigningKey,
        who: &str,
        ws: Uuid,
        mut tbls: Vec<String>,
        win: (i64, i64),
        reason: &str,
    ) -> Res<Self> {
        tbls.sort();
        tbls.dedup();
        let mut t = Self {
            principal: who.into(),
            workspace_id: ws,
            allowed_tables: tbls,
            issued_at_us: win.0,
            expires_at_us: win.1,
            reason: reason.into(),
            signature_hex: String::new(),
        };
        t.signature_hex = hex::encode(key.sign(&dom_bytes(U_DOM, &t)?).to_bytes());
        Ok(t)
    }
    pub fn verify_for_table(&self, vk: &VerifyingKey, a: (&str, Uuid, &str, i64)) -> Res<()> {
        let bad = |m: &str| AE::InvalidUnlockToken(m.into());
        verify_ed25519(U_DOM, self, &self.signature_hex, vk).map_err(|_| bad("sig"))?;
        let in_t = self.allowed_tables.iter().any(|t| t == a.2);
        let ok = self.issued_at_us <= self.expires_at_us
            && a.3 >= self.issued_at_us
            && a.3 <= self.expires_at_us
            && self.principal == a.0
            && self.workspace_id == a.1
            && in_t;
        ok.then_some(()).ok_or_else(|| bad("expired or scope"))
    }
    pub fn to_b64(&self) -> Res<String> {
        Ok(B64.encode(to_canon(self)?))
    }
    pub fn from_b64(enc: &str) -> Res<Self> {
        let raw = B64
            .decode(enc.trim())
            .map_err(|_| AE::InvalidUnlockToken("b64".into()))?;
        serde_json::from_slice(&raw).map_err(|_| AE::InvalidUnlockToken("json".into()))
    }
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReadReceiptClaim {
    pub principal: String,
    pub workspace_id: Uuid,
    pub family_id: String,
    pub table_fqns: Vec<String>,
    pub snapshot_ids: BTreeMap<String, Option<i64>>,
    pub files_digest: String,
    pub projected_columns: BTreeMap<String, Vec<String>>,
    pub normalized_predicate_sha256: String,
    pub effective_cutoff_us: Option<i64>,
    pub holdout_unlocked: bool,
    pub policy_version: String,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReadReceiptV2 {
    #[serde(flatten)]
    pub claim: ReadReceiptClaim,
    pub seq: i64,
    pub ledger_entry_sha256: OStr,
    pub signature_hex: String,
}
impl ReadReceiptV2 {
    pub fn sign(claim: ReadReceiptClaim, seq: i64, sha: OStr, key: &SigningKey) -> Res<Self> {
        let mut r = Self {
            claim,
            seq,
            ledger_entry_sha256: sha,
            signature_hex: String::new(),
        };
        r.signature_hex = hex::encode(key.sign(&dom_bytes(R_DOM, &r)?).to_bytes());
        Ok(r)
    }
    pub fn verify_offline(&self, vk: &VerifyingKey) -> Res<()> {
        verify_ed25519(R_DOM, self, &self.signature_hex, vk)
    }
    pub fn to_canonical_json(&self) -> Res<String> {
        to_canon(self)
    }
    pub fn from_json_bytes(b: &[u8]) -> Res<Self> {
        serde_json::from_slice(b).map_err(|_| AE::InvalidReceipt("json".into()))
    }
}
pub type QPinMap = BTreeMap<String, (OStr, Option<i64>)>;
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum MetaKind {
    Catalogs,
    DbSchemas(OStr, OStr),
    Tables((OStr, OStr, OStr), Vec<String>, bool),
}
/// One signed shard of a table scan: the exact files a replica may read, the PIT column and holdout
/// cutoff it must clip on, the output projection and the safe predicates applied after the clip.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShardScan {
    pub table_fqn: String,
    pub snapshot_id: Option<i64>,
    pub tasks: Vec<ScanTask>,
    pub pit_col: OStr,
    pub holdout_cutoff_us: Option<i64>,
    pub out_proj: Vec<usize>,
    pub safe_predicates: Vec<String>,
    pub metered: bool,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum TicketKind {
    Query(String, QPinMap, Option<i64>, OStr, bool),
    ScanTask(ShardScan),
    Metadata(MetaKind),
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TicketPayload {
    pub version: u8,
    pub principal: String,
    pub workspace_id: Uuid,
    pub family_id: String,
    pub expires_at_us: i64,
    pub effective_cutoff_us: Option<i64>,
    pub holdout_unlocked: bool,
    pub allowed_licenses: Option<Vec<LicenseClass>>,
    pub policy_version: String,
    pub receipt_sha256: String,
    pub kind: TicketKind,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SignedTicket {
    pub payload_b64: String,
    pub mac_hex: String,
}
#[derive(Clone)]
pub struct TicketSigner([u8; 32]);
impl std::fmt::Debug for TicketSigner {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("TicketSigner([REDACTED])")
    }
}
impl TicketSigner {
    pub fn new(key: [u8; 32]) -> Self {
        Self(key)
    }
    pub fn sign(&self, payload: &TicketPayload) -> Res<Vec<u8>> {
        let c = to_canon(payload)?;
        let mac_hex = hex::encode(self.mac(c.as_bytes())?);
        Ok(to_canon(&SignedTicket {
            payload_b64: B64.encode(&c),
            mac_hex,
        })?
        .into_bytes())
    }
    pub fn verify(&self, raw: &[u8], who: &str, now: i64) -> Res<TicketPayload> {
        let bad = |m: &str| AE::InvalidTicket(m.into());
        let env: SignedTicket = serde_json::from_slice(raw).map_err(|_| bad("env"))?;
        let bytes = B64.decode(&env.payload_b64).map_err(|_| bad("b64"))?;
        let got = hex::decode(&env.mac_hex).map_err(|_| bad("hex"))?;
        if got.len() != 32 || !bool::from(self.mac(&bytes)?.ct_eq(got.as_slice())) {
            return Err(bad("mac"));
        }
        let p: TicketPayload = serde_json::from_slice(&bytes).map_err(|_| bad("body"))?;
        if p.version != 1 || now > p.expires_at_us || p.principal != who {
            return Err(bad("expired or principal"));
        }
        Ok(p)
    }
    fn mac(&self, payload: &[u8]) -> Res<[u8; 32]> {
        let mut m =
            Hmac::<Sha256>::new_from_slice(&self.0).map_err(|_| AE::Internal("hmac".into()))?;
        m.update(b"qdp.ticket.v1:");
        m.update(payload);
        Ok(m.finalize().into_bytes().into())
    }
}
