//! `/ext/quant-lab` (`quant-suite` feature): guarded SQL & K-line workbench with physical holdout
//! masking, `Causal-IR v2` `draft / register / promote` studio, `qdp-bt` + `qdp-trial-judge`
//! Cleanroom backtest & `LORD++ / DSR / BigRational` adjudication, and frozen `PromotionPackage`
//! persistence (`migrations/quant_apps`).

use arrow::array::{
    Array, Float64Array, Int64Array, RecordBatch, StringArray, TimestampMicrosecondArray,
};
use arrow::datatypes::{DataType as DT, TimeUnit};
use async_trait::async_trait;
use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::{
    Json, Router,
    routing::{get, post},
};
use ed25519_dalek::{Signature, Signer, SigningKey, VerifyingKey};
use futures::TryStreamExt;
use qdp_access::{
    AccessError, AccessGateway, AccessRequestContext, AttestedBar, AttestedOhlcvBar,
    HoldoutUnlockToken, LedgerEntry, ReadReceiptV2, canonical_json_string, is_sha256_hex,
    sha256_hex, timeline_sha256,
};
use qdp_api::{ExtensionHealth, RouteExtension, collect_preview_rows, merge_holdout_cutoff};
use qdp_bt::{
    AssetMode, BacktestConfig, BacktestEngine, BacktestError, BacktestRequest, InstrumentSpec,
    MarginTier, MarketTick, ReceiptEnvelope, SleeveTarget,
};
use qdp_catalog::{
    AccessClass, CatalogError, CatalogPool, CatalogStore, LineageEdge, LineageNode, MigrationSet,
    ObjectStoreResolver, TableOwner, iceberg::spec::TableMetadata, with_backend,
};
use qdp_causal_ir::{
    AuditMode, CausalCatalog, CompileError, CompiledIrIndicator, DiagnosticCode, ThreeAxisAuditor,
    compile as compile_ir, compiler::IrOp, synth_bars_on,
};
use qdp_core::{ClosedBar, ClosedBarInput, InstrumentId, LicenseClass, TimestampUs};
use qdp_indicators::{
    CtxProvider, FieldKind, FieldValue, Indicator, MIN_EQUIVALENCE_BARS, NoAsOf,
    check_checkpoint_equivalence, erase, random_split_pairs,
};
use qdp_trial_judge::{
    CandidateEvaluationInput, JudgeConfig, JudgeError, JudgeOutcome, LORD_CONTROLLER_FAMILY_ID,
    LordPlusPlus, OrthogonalGateResult, ProofBundle, ReceiptAttestation, TrialJudge, TrialVerdict,
    evaluate_orthogonal_gate, verify_proof_bundle,
};
use serde::Deserialize;
use serde_json::{Map, Value, json};
use sqlx::{Row as SqlRow, types::Json as SqlJson};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::str::FromStr;
use std::sync::Arc;
use std::time::Instant;
use uuid::Uuid;

pub const QUANT_LAB_EXTENSION_NAME: &str = "qdp-quant-lab";
pub const QUANT_LAB_PREFIX: &str = "/ext/quant-lab";
pub const MAX_DSL_BYTES: usize = 16_384;
pub const MAX_SQL_BYTES: usize = 16_384;
const HOLDOUT_PAD_SLOTS: usize = 16;
const TRIAL_PROVENANCE_DOMAIN: &[u8] = b"qdp.trial_provenance.v1:";

pub static QUANT_APPS_MIGRATIONS: MigrationSet = MigrationSet {
    ledger: "_qdp_quant_apps_migrations",
    postgres: sqlx::migrate!("../../migrations/quant_apps/postgres"),
    sqlite: sqlx::migrate!("../../migrations/quant_apps/sqlite"),
};

type St = State<QuantLabState>;
type Res<T> = Result<T, LabError>;
type JRes = Res<Json<Value>>;

fn ok_json(v: Value) -> JRes {
    Ok(Json(v))
}
trait MapInt<T> {
    fn int(self) -> Res<T>;
}
impl<T, E: std::fmt::Display> MapInt<T> for Result<T, E> {
    fn int(self) -> Res<T> {
        self.map_err(LabError::internal)
    }
}
trait MapAcc<T> {
    fn acc(self) -> Res<T>;
}
impl<T> MapAcc<T> for Result<T, AccessError> {
    fn acc(self) -> Res<T> {
        self.map_err(LabError::from_access)
    }
}

macro_rules! sql_all {
    ($s:expr, $q:expr $(, $b:expr)*) => {
        with_backend!($s, |p| { sqlx::query_as($q) $(.bind($b))* .fetch_all(p).await.int()? })
    };
}
macro_rules! sql_opt {
    ($s:expr, $q:expr $(, $b:expr)*) => {
        with_backend!($s, |p| { sqlx::query_as($q) $(.bind($b))* .fetch_optional(p).await.int()? })
    };
}
macro_rules! ws_all {
    ($s:expr, $q:expr, $ws:expr $(, $b:expr)*) => {
        with_backend!($s, |p, c| { sqlx::query_as($q).bind(c::uid($ws)) $(.bind($b))* .fetch_all(p).await.int()? })
    };
}
macro_rules! ws_opt {
    ($s:expr, $q:expr, $ws:expr $(, $b:expr)*) => {
        with_backend!($s, |p, c| { sqlx::query_as($q).bind(c::uid($ws)) $(.bind($b))* .fetch_optional(p).await.int()? })
    };
}
macro_rules! tx_opt {
    ($tx:expr, $q:expr $(, $b:expr)*) => {
        sqlx::query_as($q) $(.bind($b))* .fetch_optional(&mut *$tx).await?
    };
}
macro_rules! tx_exec {
    ($tx:expr, $q:expr $(, $b:expr)*) => {
        sqlx::query($q) $(.bind($b))* .execute(&mut *$tx).await?
    };
}
macro_rules! retry_write_tx {
    ($store:expr, $lk:expr, $conflict:expr, |$tx:ident, $c:ident| $body:block) => {{
        let is_pg = matches!($store.pool(), CatalogPool::Postgres(_));
        let mut out = None;
        for attempt in 0..8_u8 {
            let res: Result<Res<_>, sqlx::Error> = with_backend!($store, |p, $c| {
                async {
                    let mut $tx = p.begin_with($c::BEGIN_WRITE).await?;
                    if is_pg {
                        let q = "SELECT pg_advisory_xact_lock(hashtext($1))";
                        sqlx::query(q).bind($lk).execute(&mut *$tx).await?;
                    }
                    $body
                }
                .await
            });
            match res {
                Ok(Ok(v)) => {
                    out = Some(v);
                    break;
                }
                Ok(Err(e)) => return Err(e),
                Err(e) if attempt < 7 && is_transient_db_err(&e) => tokio::task::yield_now().await,
                Err(e) => return Err(LabError::internal(e)),
            }
        }
        out.ok_or_else(|| conf($conflict))?
    }};
}

#[derive(Debug, thiserror::Error)]
pub enum LabError {
    #[error("bad request: {0}")]
    BadRequest(String),
    #[error("unauthorized: {0}")]
    Unauthorized(String),
    #[error("forbidden: {0}")]
    Forbidden(String),
    #[error("not found: {0}")]
    NotFound(String),
    #[error("conflict: {0}")]
    Conflict(String),
    #[error("insufficient coverage: {message}")]
    InsufficientCoverage {
        missing_fields: Vec<String>,
        message: String,
    },
    #[error("causal compile error: {0}")]
    CausalCompile(#[from] CompileError),
    #[error("causal audit failed: {0}")]
    CausalAudit(String),
    #[error("internal quant lab error")]
    Internal,
}

fn bad(m: impl Into<String>) -> LabError {
    LabError::BadRequest(m.into())
}
fn fob(m: impl Into<String>) -> LabError {
    LabError::Forbidden(m.into())
}
fn nf(m: impl Into<String>) -> LabError {
    LabError::NotFound(m.into())
}
fn conf(m: impl Into<String>) -> LabError {
    LabError::Conflict(m.into())
}
fn chk_bad(ok: bool, m: &str) -> Res<()> {
    if ok { Ok(()) } else { Err(bad(m)) }
}
fn chk_fob(ok: bool, m: &str) -> Res<()> {
    if ok { Ok(()) } else { Err(fob(m)) }
}
fn chk_conf(ok: bool, m: &str) -> Res<()> {
    if ok { Ok(()) } else { Err(conf(m)) }
}
fn cov_err(missing_fields: Vec<String>, ctx: &str) -> LabError {
    let message = format!("missing {ctx} fields: {}", missing_fields.join(", "));
    LabError::InsufficientCoverage {
        missing_fields,
        message,
    }
}

impl LabError {
    pub(crate) fn internal(e: impl std::fmt::Display) -> Self {
        tracing::error!(error = %e, "quant lab error");
        Self::Internal
    }
    pub(crate) fn from_access(e: AccessError) -> Self {
        use AccessError as A;
        let m = || e.to_grpc_status().message().to_owned();
        match e {
            A::Unauthenticated(_) => Self::Unauthorized("Authentication required".into()),
            A::PermissionDenied(_)
            | A::UnownedTable(_)
            | A::LicenseDenied { .. }
            | A::InvalidUnlockToken(_)
            | A::InvalidReceipt(_) => fob(m()),
            A::TableNotFound(_) => nf(m()),
            A::InvalidArgument(_) | A::MissingPitColumn { .. } | A::Query(_) => bad(m()),
            o => Self::internal(o),
        }
    }
}

fn compile_hint(c: DiagnosticCode) -> &'static str {
    use DiagnosticCode as D;
    match c {
        D::Lag => "使用非负常量滞后 lag(x, k)（k >= 0），禁止负偏移或 lead()。",
        D::NoGlobal => "将全局统计替换为显式窗口 rolling_*(x, w) 或前向 expanding_*(x)。",
        D::CrossSection => "截面算子必须绑定已登记双时点有效期的 PitUniverse ID。",
        D::Resample => "仅可使用 resample_closed(expr, freq, cal) 对齐已封口高周期。",
        D::AsOf => "跨表 asof(source.field) 必须绑定披露时间列（available_at），禁止 period_end。",
        D::BarBoundary => "仅允许引用已收盘 ClosedBar 字段。",
        D::NoArbitraryCode => "仅允许纯文本 Causal-IR v2 无环表达式。",
        _ => "检查语法、绑定顺序与输出字段类型后重新编译。",
    }
}

impl IntoResponse for LabError {
    fn into_response(self) -> Response {
        let mk = |st: StatusCode, ty: &str, msg: String| {
            let b = json!({ "error": { "code": st.as_u16(), "type": ty, "message": msg } });
            (st, Json(b)).into_response()
        };
        match self {
            Self::CausalCompile(e) => {
                let b = json!({ "error": { "code": 400, "type": "CausalCompileError", "diagnostic_code": e.code_str(), "span": e.span, "message": e.message, "remediation": compile_hint(e.code) } });
                (StatusCode::BAD_REQUEST, Json(b)).into_response()
            }
            Self::InsufficientCoverage {
                missing_fields,
                message,
            } => {
                let b = json!({ "error": { "code": 422, "type": "InsufficientCoverage", "missing_fields": missing_fields, "message": message } });
                (StatusCode::UNPROCESSABLE_ENTITY, Json(b)).into_response()
            }
            Self::CausalAudit(m) => mk(StatusCode::BAD_REQUEST, "CausalAuditError", m),
            Self::Conflict(m) => mk(StatusCode::CONFLICT, "Conflict", m),
            Self::BadRequest(m) => mk(StatusCode::BAD_REQUEST, "BadRequest", m),
            Self::Unauthorized(m) => mk(StatusCode::UNAUTHORIZED, "Unauthorized", m),
            Self::Forbidden(m) => mk(StatusCode::FORBIDDEN, "Forbidden", m),
            Self::NotFound(m) => mk(StatusCode::NOT_FOUND, "NotFound", m),
            Self::Internal => mk(
                StatusCode::INTERNAL_SERVER_ERROR,
                "InternalServerError",
                "Internal quant lab error.".into(),
            ),
        }
    }
}

#[derive(Clone)]
pub struct QuantLabConfig {
    pub catalog_name: String,
    pub workspace_id: Uuid,
    pub judge_signing_key: SigningKey,
    pub judge_config: JudgeConfig,
    pub lord_w0: f64,
    pub lord_alpha: f64,
    pub holdout_cutoff_us: Option<i64>,
}

impl QuantLabConfig {
    pub fn new(cat: impl Into<String>, workspace_id: Uuid, judge_signing_key: SigningKey) -> Self {
        Self {
            catalog_name: cat.into(),
            workspace_id,
            judge_signing_key,
            judge_config: JudgeConfig::default(),
            lord_w0: 0.025,
            lord_alpha: 0.05,
            holdout_cutoff_us: None,
        }
    }
    pub fn with_holdout_cutoff_us(mut self, c: i64) -> Self {
        self.holdout_cutoff_us = Some(c);
        self
    }
    pub fn with_judge_config(mut self, c: JudgeConfig) -> Self {
        self.judge_config = c;
        self
    }
}

type FamilyLockMap = Arc<tokio::sync::Mutex<HashMap<(Uuid, String), Arc<tokio::sync::Mutex<()>>>>>;

#[derive(Clone)]
pub struct QuantLabState {
    pub(crate) store: CatalogStore,
    pub(crate) resolver: ObjectStoreResolver,
    pub(crate) gateway: AccessGateway,
    pub(crate) config: QuantLabConfig,
    pub(crate) audit_sem: Arc<tokio::sync::Semaphore>,
    pub(crate) family_locks: FamilyLockMap,
}

impl QuantLabState {
    pub fn new(
        store: CatalogStore,
        resolver: ObjectStoreResolver,
        gateway: AccessGateway,
        config: QuantLabConfig,
    ) -> Self {
        let audit_sem = Arc::new(tokio::sync::Semaphore::new(4));
        let family_locks = Arc::new(tokio::sync::Mutex::new(HashMap::new()));
        Self {
            store,
            resolver,
            gateway,
            config,
            audit_sem,
            family_locks,
        }
    }
    async fn family_lock(&self, ws: Uuid, fam: &str) -> Arc<tokio::sync::Mutex<()>> {
        let mut g = self.family_locks.lock().await;
        let k = (ws, fam.to_owned());
        Arc::clone(
            g.entry(k)
                .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(()))),
        )
    }
    pub async fn ensure_quant_apps_schema(&self) -> Result<(), CatalogError> {
        self.store.apply_migrations(&QUANT_APPS_MIGRATIONS).await
    }
    pub fn judge_verifying_key(&self) -> VerifyingKey {
        self.config.judge_signing_key.verifying_key()
    }
    pub fn gate_verifying_key(&self) -> VerifyingKey {
        self.gateway.verifying_key()
    }
    fn anchors(&self) -> Value {
        let g = hex::encode(self.gate_verifying_key().to_bytes());
        let j = hex::encode(self.judge_verifying_key().to_bytes());
        json!({ "gate_verifying_key_hex": g, "judge_verifying_key_hex": j })
    }
    fn auth_opt(&self, h: &HeaderMap) -> Res<Option<String>> {
        let Some(raw) = h.get(axum::http::header::AUTHORIZATION) else {
            return Ok(None);
        };
        let ua = || LabError::Unauthorized("Authentication required".into());
        let v = raw.to_str().map_err(|_| ua())?;
        let tok = v
            .strip_prefix("Bearer ")
            .or_else(|| v.strip_prefix("bearer "));
        let tok = tok
            .map(str::trim)
            .filter(|t| !t.is_empty())
            .ok_or_else(ua)?;
        self.gateway
            .authenticate_bearer(tok)
            .map(Some)
            .map_err(|_| ua())
    }
    fn require_auth(&self, h: &HeaderMap) -> Res<String> {
        self.auth_opt(h)?
            .ok_or_else(|| LabError::Unauthorized("Authentication required".into()))
    }
    fn cutoff(&self, r: Option<i64>) -> Option<i64> {
        merge_holdout_cutoff(self.config.holdout_cutoff_us, r)
    }
    fn parse_fqn(&self, raw: &str) -> Res<(String, String)> {
        let ps: Vec<&str> = vtext("table_fqn", raw, 256)?.split('.').collect();
        let ok = ps.len() >= 2
            && ps.iter().all(|p| {
                !p.is_empty()
                    && p.bytes()
                        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'))
            });
        chk_bad(ok, "invalid table_fqn")?;
        let n = ps.len() - 1;
        let ns = match ps.len() {
            2 => ps[0].to_owned(),
            _ if ps[0] == self.config.catalog_name => ps[1..n].join("."),
            _ => ps[..n].join("."),
        };
        Ok((ns, ps[n].to_owned()))
    }
    async fn owners(&self) -> Res<BTreeMap<String, TableOwner>> {
        let q = "SELECT table_fqn, table_owner, access_class, pit_time_col, license_class FROM catalog_table_owners";
        let rows: Vec<(String, String, String, String, String)> = sql_all!(&self.store, q);
        let mut out = BTreeMap::new();
        for (f, o, a, pit, l) in rows {
            let (ac, lc) = (
                AccessClass::from_str(&a).int()?,
                LicenseClass::from_str(&l).int()?,
            );
            out.insert(
                f.clone(),
                TableOwner {
                    table_fqn: f,
                    table_owner: o,
                    pit_time_col: pit,
                    access_class: ac,
                    license_class: lc,
                },
            );
        }
        Ok(out)
    }
    fn owner_of<'a>(
        &self,
        m: &'a BTreeMap<String, TableOwner>,
        ns: &str,
        t: &str,
    ) -> Option<&'a TableOwner> {
        m.get(&format!("{}.{ns}.{t}", self.config.catalog_name))
            .or_else(|| m.get(&format!("{ns}.{t}")))
    }
    fn visible(o: Option<&TableOwner>, auth: bool) -> bool {
        let cls = o.map(|x| x.access_class);
        matches!(cls, Some(AccessClass::Open | AccessClass::Metered))
            || (auth && cls == Some(AccessClass::Protected))
    }
    async fn resolve_table(&self, raw: &str, auth: bool) -> Res<(String, String)> {
        let ((ns, name), map) = (self.parse_fqn(raw)?, self.owners().await?);
        let o = self
            .owner_of(&map, &ns, &name)
            .filter(|o| Self::visible(Some(o), auth));
        let o = o.ok_or_else(|| nf(format!("Table not found: {raw}")))?;
        Ok((
            format!("{}.{ns}.{name}", self.config.catalog_name),
            o.pit_time_col.clone(),
        ))
    }
}

pub struct QuantLabExtension(QuantLabState);
impl QuantLabExtension {
    pub fn new(state: QuantLabState) -> Self {
        Self(state)
    }
    pub fn state(&self) -> &QuantLabState {
        &self.0
    }
    pub async fn ensure_quant_apps_schema(&self) -> Result<(), CatalogError> {
        self.0.ensure_quant_apps_schema().await
    }
}

#[async_trait]
impl RouteExtension for QuantLabExtension {
    fn name(&self) -> &str {
        QUANT_LAB_EXTENSION_NAME
    }
    fn prefix(&self) -> &str {
        QUANT_LAB_PREFIX
    }
    fn router(&self) -> Router {
        Router::new()
            .route("/catalog", get(ide_catalog))
            .route("/sql/execute", post(sql_execute))
            .route("/market/candles", get(market_candles))
            .route("/indicators", get(list_indicators))
            .route("/indicators/nl-draft", post(indicator_nl_draft))
            .route("/indicators/register", post(indicator_register))
            .route("/indicators/{spec_hash}/promote", post(indicator_promote))
            .route("/backtests/run", post(backtest_run))
            .route("/ledger/families", get(list_families))
            .route("/ledger/families/{family_id}", get(get_family_ledger))
            .route("/promotions", get(list_promotions))
            .route("/promotions/freeze", post(freeze_promotion))
            .route("/cleanroom/verify-proof", post(verify_proof_http))
            .with_state(self.0.clone())
    }
    async fn health_check(&self) -> ExtensionHealth {
        let ok = with_backend!(&self.0.store, |p| {
            sqlx::query_scalar::<_, i32>("SELECT 1")
                .fetch_one(p)
                .await
                .is_ok()
        });
        let msg = if ok {
            "quant-ide-lab ready"
        } else {
            "quant-ide-lab db probe failed"
        };
        ExtensionHealth {
            healthy: ok,
            detail: Some(msg.into()),
        }
    }
}

fn trim_opt(s: &Option<String>) -> Option<&str> {
    s.as_deref().map(str::trim).filter(|x| !x.is_empty())
}
fn vstr<'a>(f: &str, raw: &'a str, max: usize, ok_c: impl Fn(char) -> bool) -> Res<&'a str> {
    let t = raw.trim();
    let ok = !t.is_empty() && t.len() <= max && t.chars().all(ok_c);
    ok.then_some(t).ok_or_else(|| bad(format!("invalid `{f}`")))
}
fn vtext<'a>(f: &str, raw: &'a str, max: usize) -> Res<&'a str> {
    vstr(f, raw, max, |c| !c.is_control())
}
fn vcode<'a>(f: &str, raw: &'a str, max: usize) -> Res<&'a str> {
    vstr(f, raw, max, |c| {
        !c.is_control() || matches!(c, '\n' | '\r' | '\t')
    })
}
fn vsymbol(raw: &str) -> Res<&str> {
    vstr("symbol", raw, 64, |c| {
        c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | ':' | '/')
    })
}
fn vlimit(raw: Option<usize>, def: usize) -> Res<usize> {
    let n = raw.unwrap_or(def);
    (1..=1_000)
        .contains(&n)
        .then_some(n)
        .ok_or_else(|| bad("limit 1..=1000"))
}
fn parse_ws(raw: Option<&str>, fb: Uuid) -> Res<Uuid> {
    match raw.map(str::trim).filter(|s| !s.is_empty()) {
        None => Ok(fb),
        Some(s) => Uuid::parse_str(s).map_err(|_| bad("invalid `workspace_id`")),
    }
}
pub(crate) fn resolve_session_family(
    nl_sid: Option<&str>,
    fam_in: Option<&str>,
) -> Res<(Option<Uuid>, String)> {
    let nl = nl_sid.map(str::trim).filter(|s| !s.is_empty());
    let sess = nl
        .map(|s| Uuid::parse_str(s).map_err(|_| bad("invalid `nl_session_id`")))
        .transpose()?;
    let fi = fam_in.map(str::trim).filter(|s| !s.is_empty());
    if let Some(sid) = sess {
        let bound = format!("nl-session-{sid}");
        chk_bad(
            fi.is_none_or(|e| e == bound),
            &format!("`nl_session_id` bound to `{bound}`"),
        )?;
        return Ok((Some(sid), bound));
    }
    if let Some(raw_fam) = fi {
        let fam = vtext("family_id", raw_fam, 128)?;
        chk_bad(fam != LORD_CONTROLLER_FAMILY_ID, "reserved family_id")?;
        return Ok((None, fam.to_owned()));
    }
    let sid = Uuid::new_v4();
    Ok((Some(sid), format!("nl-session-{sid}")))
}
fn rcpt_json(r: &ReadReceiptV2, vk: &VerifyingKey) -> Value {
    json!({ "seq": r.seq, "ledger_entry_sha256": r.ledger_entry_sha256, "family_id": r.claim.family_id, "principal": r.claim.principal, "effective_cutoff_us": r.claim.effective_cutoff_us, "holdout_unlocked": r.claim.holdout_unlocked, "holdout_rows_exposed": r.claim.holdout_rows_exposed, "files_digest": r.claim.files_digest, "table_fqns": r.claim.table_fqns, "issued_at_us": r.claim.issued_at_us, "expires_at_us": r.claim.expires_at_us, "signature_hex": r.signature_hex, "verified": r.verify_offline(vk).is_ok() })
}
async fn chain_of(st: &QuantLabState, ws: Uuid, fam: &str) -> Res<Vec<LedgerEntry>> {
    st.gateway.ledger().verify_ledger_chain(ws, fam).await.acc()
}
fn jstr<'a>(v: &'a Value, k: &str) -> Option<&'a str> {
    v.get(k).and_then(Value::as_str)
}
fn jstr_vec(v: &Value, k: &str) -> Vec<String> {
    let it = v.get(k).and_then(Value::as_array).into_iter().flatten();
    it.filter_map(|x| x.as_str().map(str::to_owned)).collect()
}
fn is_bt_result(e: &LedgerEntry) -> bool {
    e.kind == "evaluation" && jstr(&e.payload, "phase") == Some("bt_result")
}
fn find_bt_result<'a>(ch: &'a [LedgerEntry], tid: &str) -> Option<&'a LedgerEntry> {
    ch.iter()
        .find(|e| is_bt_result(e) && jstr(&e.payload, "trial_id") == Some(tid))
}
fn bt_returns(e: &LedgerEntry) -> Option<Vec<f64>> {
    let arr = is_bt_result(e)
        .then(|| e.payload.get("report")?.get("returns")?.as_array())
        .flatten()?;
    arr.iter().map(Value::as_f64).collect()
}
async fn find_spec(
    st: &QuantLabState,
    ws: Uuid,
    sh: &str,
) -> Res<Option<(Option<String>, String, Option<Uuid>)>> {
    let mut found = None;
    with_backend!(&st.store, |p, c| {
        type Row<U> = (Option<String>, String, Option<U>);
        let q = "SELECT dsl_source, indicator_id, nl_session_id FROM indicator_specs WHERE workspace_id = $1 AND spec_hash = $2";
        let r: Option<Row<c::Uid>> = sqlx::query_as(q)
            .bind(c::uid(ws))
            .bind(sh)
            .fetch_optional(p)
            .await
            .int()?;
        if let Some((src, name, sid)) = r {
            found = Some((src, name, sid.map(c::from_uid).transpose().int()?));
        }
    });
    Ok(found)
}

async fn ide_catalog(State(st): St, h: HeaderMap) -> JRes {
    let (auth, owners) = (st.auth_opt(&h)?.is_some(), st.owners().await?);
    let q = "SELECT table_namespace, table_name, metadata_location FROM iceberg_tables WHERE catalog_name=$1 AND metadata_location IS NOT NULL AND TRIM(metadata_location)<>'' AND (iceberg_type IS NULL OR UPPER(iceberg_type)='TABLE') ORDER BY 1, 2";
    let rows: Vec<(String, String, String)> = sql_all!(&st.store, q, &st.config.catalog_name);
    let mut tables = Vec::new();
    for (ns, name, loc) in rows {
        let Some(o) = st
            .owner_of(&owners, &ns, &name)
            .filter(|o| QuantLabState::visible(Some(o), auth))
        else {
            continue;
        };
        let meta = st
            .resolver
            .read_bytes(&loc)
            .await
            .ok()
            .and_then(|b| serde_json::from_slice::<TableMetadata>(&b).ok());
        let (schema, snap) = meta.map_or((Vec::new(), None), |m| {
            let fs = m.current_schema().as_struct().fields().iter().map(|f| json!({ "name": f.name, "field_type": f.field_type.to_string(), "required": f.required, "is_pit": f.name == o.pit_time_col })).collect();
            (fs, m.current_snapshot_id().map(|s| s.to_string()))
        });
        tables.push(json!({ "table_fqn": format!("{}.{ns}.{name}", st.config.catalog_name), "namespace": ns, "table_name": name, "access_class": o.access_class.as_str(), "license_class": o.license_class.as_str(), "pit_time_col": o.pit_time_col, "current_snapshot_id": snap, "schema": schema }));
    }
    if !auth {
        let j = json!({ "catalog_name": st.config.catalog_name, "authenticated": false, "tables": tables });
        return ok_json(j);
    }
    let inds = query_indicator_rows(&st, st.config.workspace_id).await?;
    ok_json(
        json!({ "catalog_name": st.config.catalog_name, "workspace_id": st.config.workspace_id, "authenticated": true, "holdout_cutoff_us": st.config.holdout_cutoff_us, "tables": tables, "indicators": inds }),
    )
}

#[derive(Deserialize)]
struct SqlExecReq {
    sql: String,
    workspace_id: Option<String>,
    family_id: Option<String>,
    nl_session_id: Option<String>,
    as_of_cutoff_us: Option<i64>,
    unlock_token: Option<String>,
    limit: Option<usize>,
}

async fn sql_execute(State(st): St, h: HeaderMap, Json(b): Json<SqlExecReq>) -> JRes {
    let t0 = Instant::now();
    let who = st.require_auth(&h)?;
    let sql = vcode("sql", &b.sql, MAX_SQL_BYTES)?;
    let lim = vlimit(b.limit, 100)?;
    let ws = parse_ws(b.workspace_id.as_deref(), st.config.workspace_id)?;
    let (nl_sid, fam) = resolve_session_family(b.nl_session_id.as_deref(), b.family_id.as_deref())?;
    let mut ctx = AccessRequestContext::new(who, ws, &fam);
    ctx.as_of_cutoff_us = st.cutoff(b.as_of_cutoff_us);
    if let Some(tok) = trim_opt(&b.unlock_token) {
        ctx.unlock_token = Some(HoldoutUnlockToken::from_b64(tok).acc()?);
    }
    let (rcpt, stream) = st.gateway.query_preview_stream(&ctx, sql).await.acc()?;
    let cols: Vec<String> = stream
        .schema()
        .fields()
        .iter()
        .map(|f| f.name().clone())
        .collect();
    let (rows, trunc) = collect_preview_rows(&cols, stream, lim)
        .await
        .map_err(|e| match e {
            Ok(df) => LabError::from_access(AccessError::from_df(df)),
            Err(ar) => LabError::internal(ar),
        })?;
    let cut = rcpt
        .claim
        .effective_cutoff_us
        .or(st.config.holdout_cutoff_us);
    ok_json(
        json!({ "workspace_id": ws, "family_id": fam, "nl_session_id": nl_sid, "columns": cols, "row_count": rows.len(), "rows": rows, "truncated": trunc, "elapsed_ms": t0.elapsed().as_secs_f64() * 1_000.0, "holdout_cutoff_us": cut, "receipt": rcpt_json(&rcpt, &st.gate_verifying_key()) }),
    )
}

#[derive(Deserialize)]
struct CandlesQuery {
    table_fqn: String,
    symbol: String,
    limit: Option<usize>,
    family_id: Option<String>,
    nl_session_id: Option<String>,
    as_of_cutoff_us: Option<i64>,
}

const FIELD_NAMES: [&str; 8] = [
    "open",
    "high",
    "low",
    "close",
    "volume",
    "mark_close",
    "funding_rate",
    "open_time",
];

#[derive(Clone, Copy, Default)]
struct BarFieldSet([bool; 8]);

impl BarFieldSet {
    fn from_indicator(ind: &CompiledIrIndicator) -> (Self, Vec<String>) {
        let (mut fs, mut ext) = (Self::default(), Vec::new());
        for node in &ind.plan().nodes {
            match &node.op {
                IrOp::BarField(i @ 0..=6) => fs.0[*i as usize] = true,
                IrOp::ResampleClosed(..) => fs.0[7] = true,
                IrOp::AsOf(s, f, _) => {
                    let t = format!("asof({s}.{f})");
                    if !ext.contains(&t) {
                        ext.push(t);
                    }
                }
                IrOp::CsStat(_, _, u) | IrOp::CsNeutralize(_, _, _, u) => {
                    let t = format!("cross_section({u})");
                    if !ext.contains(&t) {
                        ext.push(t);
                    }
                }
                _ => {}
            }
        }
        (fs, ext)
    }
    fn from_preset(p: &str) -> Self {
        let f = p == "funding_carry";
        Self([false, false, false, true, false, f, f, false])
    }
    fn from_rows(rows: &[RawBarRow]) -> Self {
        if rows.is_empty() {
            return Self::default();
        }
        Self(std::array::from_fn(|i| {
            if i == 7 {
                rows.iter().all(|r| r.open_ts.is_some_and(|o| o < r.ts))
            } else {
                rows.iter().all(|r| r.f[i].is_some())
            }
        }))
    }
    fn missing_from(&self, avail: &Self) -> Vec<String> {
        (0..8)
            .filter(|&i| self.0[i] && !avail.0[i])
            .map(|i| FIELD_NAMES[i].to_owned())
            .collect()
    }
    fn to_json(self) -> Value {
        json!({ "open": self.0[0], "high": self.0[1], "low": self.0[2], "close": self.0[3], "volume": self.0[4], "mark_close": self.0[5], "funding_rate": self.0[6], "open_time": self.0[7] })
    }
}

struct RawBarRow {
    ts: i64,
    av: i64,
    open_ts: Option<i64>,
    f: [Option<f64>; 7],
}
impl RawBarRow {
    fn close(&self) -> f64 {
        self.f[3].unwrap_or(0.0)
    }
    fn to_closed_bar(&self, id: InstrumentId, open_ts: i64) -> Option<ClosedBar> {
        let cl = self.close();
        let op = self.f[0].unwrap_or(cl);
        let hi = self.f[1].unwrap_or(op.max(cl)).max(op.max(cl));
        let lo = self.f[2].unwrap_or(op.min(cl)).min(op.min(cl));
        let vol = self.f[4].unwrap_or(0.0).max(0.0);
        let inp = ClosedBarInput {
            instrument_id: id,
            open_time: TimestampUs(open_ts),
            close_time: TimestampUs(self.ts),
            available_at: TimestampUs(self.av),
            open: op,
            high: hi,
            low: lo,
            close: cl,
            volume: vol,
            turnover: Some(cl * vol),
            mark_close: self.f[5],
            funding_rate: self.f[6],
        };
        ClosedBar::try_new(inp).ok()
    }
}

struct LoadedWindow {
    table_fqn: String,
    pit_time_col: String,
    rows: Vec<RawBarRow>,
    step_us: i64,
    coverage: BarFieldSet,
    masked_ts: Vec<i64>,
    cutoff_us: Option<i64>,
    receipt: ReadReceiptV2,
}

fn col_f64(b: &RecordBatch, ns: &[&str], r: usize) -> Option<f64> {
    ns.iter().find_map(|n| {
        let a = b.column(b.schema().index_of(n).ok()?);
        let v = (!a.is_null(r))
            .then(|| a.as_any().downcast_ref::<Float64Array>())??
            .value(r);
        v.is_finite().then_some(v)
    })
}
fn col_ts(b: &RecordBatch, ns: &[&str], r: usize) -> Option<i64> {
    ns.iter().find_map(|n| {
        let a = b.column(b.schema().index_of(n).ok()?);
        if a.is_null(r) {
            return None;
        }
        if let Some(v) = a.as_any().downcast_ref::<Int64Array>() {
            return Some(v.value(r));
        }
        let c = arrow::compute::cast(a, &DT::Timestamp(TimeUnit::Microsecond, None)).ok()?;
        c.as_any()
            .downcast_ref::<TimestampMicrosecondArray>()
            .map(|v| v.value(r))
    })
}
fn row_from_batch(b: &RecordBatch, pit: &str, r: usize) -> Option<RawBarRow> {
    let ts = col_ts(b, &["timestamp_us", "close_time_us", pit], r)?;
    let close = col_f64(b, &["close", "trade_price"], r)?;
    let f = [
        col_f64(b, &["open"], r),
        col_f64(b, &["high", "trade_high"], r),
        col_f64(b, &["low", "trade_low"], r),
        Some(close),
        col_f64(b, &["volume"], r).filter(|v| *v >= 0.0),
        col_f64(b, &["mark_close", "mark_price"], r),
        col_f64(b, &["funding_rate"], r),
    ];
    Some(RawBarRow {
        ts,
        av: col_ts(b, &[pit, "available_at_us", "available_at"], r).unwrap_or(ts),
        open_ts: col_ts(b, &["open_time_us", "open_time", "event_time_us"], r),
        f,
    })
}

async fn load_window(
    st: &QuantLabState,
    who: &str,
    fam: &str,
    p: (&str, &str, usize, Option<i64>),
) -> Res<LoadedWindow> {
    let (fqn_in, sym_in, lim, cut_in) = p;
    let (sym, (fqn, pit), cutoff) = (
        vsymbol(sym_in)?,
        st.resolve_table(fqn_in, true).await?,
        st.cutoff(cut_in),
    );
    let mut ctx = AccessRequestContext::new(who, st.config.workspace_id, fam);
    ctx.as_of_cutoff_us = cutoff;
    let q = format!("SELECT * FROM {fqn} WHERE symbol = '{sym}' ORDER BY {pit} DESC LIMIT {lim}");
    let (rcpt, mut stream) = st.gateway.query_stream(&ctx, &q).await.acc()?;
    let eff = rcpt.claim.effective_cutoff_us.or(cutoff);
    let mut raw = Vec::new();
    while let Some(res) = stream.try_next().await.transpose() {
        let b = res.map_err(|e| LabError::from_access(AccessError::from_df(e)))?;
        let sc = b.schema().index_of("symbol").ok();
        let sym_col = sc.and_then(|i| b.column(i).as_any().downcast_ref::<StringArray>());
        for r in 0..b.num_rows() {
            if sym_col.is_none_or(|a| a.value(r) == sym)
                && let Some(row) = row_from_batch(&b, &pit, r)
            {
                raw.push(row);
            }
        }
    }
    raw.sort_by_key(|r| r.ts);
    let (mut vis, mut masked) = (Vec::new(), Vec::new());
    for row in raw {
        if eff.is_some_and(|c| row.ts > c || row.av > c) {
            masked.push(row.ts);
        } else {
            vis.push(row);
        }
    }
    if vis.len() > lim {
        vis.drain(0..(vis.len() - lim));
    }
    let step_us = vis
        .windows(2)
        .last()
        .map_or(3_600_000_000, |w| (w[1].ts - w[0].ts).max(60_000_000));
    let coverage = BarFieldSet::from_rows(&vis);
    if let Some(cut) = eff
        && masked.is_empty()
        && !vis.is_empty()
    {
        let s = vis.last().map_or(cut, |b| b.ts.max(cut));
        masked.extend(
            (1..=HOLDOUT_PAD_SLOTS).map(|i| s.saturating_add(step_us.saturating_mul(i as i64))),
        );
    }
    Ok(LoadedWindow {
        table_fqn: fqn,
        pit_time_col: pit,
        rows: vis,
        step_us,
        coverage,
        masked_ts: masked,
        cutoff_us: eff,
        receipt: rcpt,
    })
}

async fn market_candles(State(st): St, h: HeaderMap, Query(q): Query<CandlesQuery>) -> JRes {
    let who = st.require_auth(&h)?;
    let (nl_sid, fam) = resolve_session_family(q.nl_session_id.as_deref(), q.family_id.as_deref())?;
    let p = (
        q.table_fqn.as_str(),
        q.symbol.as_str(),
        vlimit(q.limit, 240)?,
        q.as_of_cutoff_us,
    );
    let w = load_window(&st, &who, &fam, p).await?;
    let mut candles: Vec<Value> = w.rows.iter().map(|b| json!({ "timestamp_us": b.ts, "open": b.f[0], "high": b.f[1], "low": b.f[2], "close": b.close(), "volume": b.f[4], "mark_close": b.f[5], "funding_rate": b.f[6], "holdout_masked": false })).collect();
    let masked_count = w.masked_ts.len();
    candles.extend(w.masked_ts.into_iter().map(|ts| json!({ "timestamp_us": ts, "open": Value::Null, "high": Value::Null, "low": Value::Null, "close": Value::Null, "volume": Value::Null, "mark_close": Value::Null, "funding_rate": Value::Null, "holdout_masked": true })));
    ok_json(
        json!({ "table_fqn": w.table_fqn, "symbol": q.symbol.trim(), "pit_time_col": w.pit_time_col, "nl_session_id": nl_sid, "family_id": fam, "holdout_cutoff_us": w.cutoff_us, "visible_count": w.rows.len(), "holdout_masked_count": masked_count, "field_coverage": w.coverage.to_json(), "candles": candles, "receipt": rcpt_json(&w.receipt, &st.gate_verifying_key()) }),
    )
}

fn fv_json(v: &FieldValue) -> Value {
    match v {
        FieldValue::F64(x) => serde_json::Number::from_f64(*x).map_or(Value::Null, Value::Number),
        FieldValue::I64(n) => json!(n),
        FieldValue::Bool(b) => json!(b),
        FieldValue::Tag(s) => json!(s),
        FieldValue::Null => Value::Null,
    }
}
fn fk_str(k: FieldKind) -> String {
    format!("{k:?}")
}
fn causal_catalog() -> CausalCatalog {
    let mut cat = CausalCatalog::new();
    for u in ["sp500_pit", "crypto_perp_pit"] {
        let _ = cat.register_pit_universe(qdp_causal_ir::PitUniverseMeta::new(u));
    }
    let meta = qdp_causal_ir::AsOfTableMeta::new("fundamentals", "available_at")
        .with_field("eps", FieldKind::F64)
        .with_field("sector", FieldKind::Tag);
    let _ = cat.register_asof_table(meta);
    cat
}

#[derive(Deserialize)]
struct DraftReq {
    name: Option<String>,
    dsl_source: String,
    nl_session_id: Option<String>,
    table_fqn: String,
    symbol: String,
    limit: Option<usize>,
    as_of_cutoff_us: Option<i64>,
}

async fn indicator_nl_draft(State(st): St, h: HeaderMap, Json(b): Json<DraftReq>) -> JRes {
    let t0 = Instant::now();
    let who = st.require_auth(&h)?;
    let dsl = vcode("dsl_source", &b.dsl_source, MAX_DSL_BYTES)?;
    let name = vtext("name", b.name.as_deref().unwrap_or("draft_indicator"), 64)?;
    let (nl_sid, fam) = resolve_session_family(b.nl_session_id.as_deref(), None)?;
    let ind = compile_ir(name, dsl, &causal_catalog())?;
    let (req_fields, ext_ctx) = BarFieldSet::from_indicator(&ind);
    chk_bad(
        ext_ctx.is_empty(),
        &format!("external context unsupported: {}", ext_ctx.join(", ")),
    )?;
    let p = (
        b.table_fqn.as_str(),
        b.symbol.as_str(),
        vlimit(b.limit, 240)?,
        b.as_of_cutoff_us,
    );
    let w = load_window(&st, &who, &fam, p).await?;
    chk_bad(!w.rows.is_empty(), "no visible bars for symbol")?;
    let missing = req_fields.missing_from(&w.coverage);
    if !missing.is_empty() {
        return Err(cov_err(missing, "draft indicator fold"));
    }
    let inst = InstrumentId::from_canonical_key(&format!("QDP:{}", b.symbol.trim()));
    let mut bars = Vec::with_capacity(w.rows.len());
    for r in &w.rows {
        let ot = r.open_ts.unwrap_or_else(|| r.ts.saturating_sub(w.step_us));
        bars.push(
            r.to_closed_bar(inst, ot)
                .ok_or_else(|| bad(format!("invalid bar {}", r.ts)))?,
        );
    }
    let (f0, mut ir_st) = (Instant::now(), ind.init_state());
    let mut pts: Vec<Value> = bars.iter().map(|bar| {
        let out = ind.update(&mut ir_st, bar, NoAsOf.ctx_for(bar).as_ref());
        let vals: Map<String, Value> = out.fields.iter().map(|(k, v)| (k.clone(), fv_json(v))).collect();
        json!({ "timestamp_us": bar.close_time.0, "values": Value::Object(vals), "holdout_masked": false })
    }).collect();
    let (fold_ms, masked) = (
        f0.elapsed().as_secs_f64() * 1_000.0,
        !w.masked_ts.is_empty(),
    );
    pts.extend(
        w.masked_ts
            .into_iter()
            .map(|ts| json!({ "timestamp_us": ts, "values": Value::Null, "holdout_masked": true })),
    );
    let fields: Vec<Value> = ind.plan().emits.iter().map(|(k, (_, ty))| json!({ "name": k, "kind": fk_str(ty.value_kind), "warmup_bars": ty.warmup_bars })).collect();
    ok_json(
        json!({ "lifecycle_state": "draft", "indicator_id": name, "spec_hash": sha256_hex(&ind.plan().canonical_bytes()), "nl_session_id": nl_sid, "family_id": fam, "warmup_bars": ind.plan().warmup_bars, "field_coverage": w.coverage.to_json(), "output_fields": fields, "fold_elapsed_ms": fold_ms, "elapsed_ms": t0.elapsed().as_secs_f64() * 1_000.0, "holdout_cutoff_us": w.cutoff_us, "holdout_masked": masked, "points": pts, "receipt": rcpt_json(&w.receipt, &st.gate_verifying_key()) }),
    )
}

#[derive(Deserialize)]
pub(crate) struct RegisterIndicatorReq {
    pub indicator_id: String,
    pub dsl_source: String,
    pub nl_session_id: String,
    pub nl_prompt_raw: Option<String>,
    pub family_id: Option<String>,
    pub workspace_id: Option<String>,
    pub audit_mode: Option<String>,
}

fn is_transient_db_err(e: &sqlx::Error) -> bool {
    let s = e.to_string().to_ascii_lowercase();
    "busy locked unique duplicate 23505 40001"
        .split(' ')
        .any(|k| s.contains(k))
}

async fn record_edge(
    st: &QuantLabState,
    ws: Uuid,
    n: (&str, &str, &str, &str),
    rel: &str,
    run: Option<String>,
    meta: Value,
) -> Res<()> {
    let e = LineageEdge {
        workspace_id: ws,
        src: LineageNode::new(n.0, n.1),
        dst: LineageNode::new(n.2, n.3),
        relation: rel.into(),
        run_id: run,
        metadata_json: meta,
    };
    st.store.record_lineage_edge(&e).await.int().map(|_| ())
}

fn prov_bytes(body: &Value) -> Res<Vec<u8>> {
    Ok([
        TRIAL_PROVENANCE_DOMAIN,
        canonical_json_string(body).int()?.as_bytes(),
    ]
    .concat())
}

fn sign_provenance(sk: &SigningKey, body: &Value) -> Res<String> {
    Ok(hex::encode(sk.sign(&prov_bytes(body)?).to_bytes()))
}

fn verify_provenance(vk: &VerifyingKey, meta: &Value) -> Res<()> {
    let hex_s =
        jstr(meta, "signature_hex").ok_or_else(|| fob("missing trial provenance signature"))?;
    let raw = hex::decode(hex_s).map_err(|_| fob("invalid provenance sig hex"))?;
    let arr: [u8; 64] = raw
        .try_into()
        .map_err(|_| fob("invalid provenance sig len"))?;
    let mut body = meta.clone();
    if let Some(o) = body.as_object_mut() {
        o.remove("signature_hex");
    }
    vk.verify_strict(&prov_bytes(&body)?, &Signature::from_bytes(&arr))
        .map_err(|_| fob("trial provenance signature failed"))
}

pub(crate) async fn compile_audit_and_maybe_register(
    st: &QuantLabState,
    b: RegisterIndicatorReq,
    persist: bool,
) -> Res<Value> {
    let id = vtext("indicator_id", &b.indicator_id, 96)?;
    let dsl = vcode("dsl_source", &b.dsl_source, MAX_DSL_BYTES)?;
    let ws = parse_ws(b.workspace_id.as_deref(), st.config.workspace_id)?;
    let (nl_opt, fam) = resolve_session_family(Some(&b.nl_session_id), b.family_id.as_deref())?;
    let sid = nl_opt.ok_or_else(|| bad("missing `nl_session_id`"))?;
    let mode = match b.audit_mode.as_deref().map(str::trim) {
        Some("fast") if !persist => AuditMode::Fast,
        None | Some("" | "full" | "fast") => AuditMode::Full,
        Some(o) => return Err(bad(format!("invalid `audit_mode`: {o}"))),
    };
    let ind = compile_ir(id, dsl, &causal_catalog())?;
    let permit = st.audit_sem.clone().acquire_owned().await.int()?;
    let ind_a = ind.clone();
    let (aud, cmp) = tokio::task::spawn_blocking(move || -> Res<_> {
        let _permit = permit;
        let aud = ThreeAxisAuditor::default()
            .audit_compiled(&ind_a, mode)
            .map_err(|e| LabError::CausalAudit(e.to_string()))?;
        let ts: Vec<_> = (0..MIN_EQUIVALENCE_BARS)
            .map(|i| TimestampUs(1_704_067_200_000_000 + (i as i64) * 86_400_000_000))
            .collect();
        let eq = synth_bars_on(InstrumentId::from_canonical_key("QDP:EQ:CKPT"), &ts, 42);
        let pairs = random_split_pairs(eq.len(), 2, 0xC4EC_0001);
        let cmp = check_checkpoint_equivalence(erase(ind_a).as_ref(), &eq, &NoAsOf, &pairs)
            .map_err(|e| LabError::CausalAudit(format!("checkpoint equivalence: {e}")))?;
        Ok((aud, cmp))
    })
    .await
    .int()??;
    let out_s = Value::Object(
        ind.plan()
            .emits
            .iter()
            .map(|(k, (_, t))| {
                (
                    k.clone(),
                    json!({ "kind": fk_str(t.value_kind), "warmup_bars": t.warmup_bars }),
                )
            })
            .collect(),
    );
    let in_s = json!({ "bar_fields": FIELD_NAMES, "universes": ind.plan().universes });
    let ast = json!({ "node_count": ind.plan().nodes.len(), "warmup_bars": ind.plan().warmup_bars, "emits": ind.plan().emits.keys().collect::<Vec<_>>() });
    let aj = json!({ "mode": if mode == AuditMode::Fast { "fast" } else { "full" }, "elapsed_ms": aud.elapsed_ms, "temporal_cutpoints_checked": aud.temporal_cutpoints_checked, "survivorship_instruments_checked": aud.survivorship_instruments_checked, "asof_window_bars_checked": aud.asof_window_bars_checked, "checkpoint_equivalence_passed": true, "checkpoint_bars_compared": cmp, "family_id": fam });
    let plan_h = sha256_hex(&ind.plan().canonical_bytes());
    let sh = sha256_hex(format!("qdp.indicator_spec.v1:{ws}:{id}:{plan_h}").as_bytes());
    let (mut ver, mut state) = (1_i32, if persist { "registered" } else { "audited" });
    if persist {
        let lk = format!("qdp.ind_reg:{ws}:{id}");
        let (v, s) = retry_write_tx!(
            &st.store,
            &lk,
            "concurrent registration conflict",
            |tx, c| {
                type ExRow<U> = (i32, String, Option<U>);
                let q = "SELECT version, lifecycle_state, nl_session_id FROM indicator_specs WHERE spec_hash = $1 AND workspace_id = $2";
                let ex: Option<ExRow<c::Uid>> = tx_opt!(tx, q, &sh, c::uid(ws));
                if let Some((v, s, ex_sid)) = ex {
                    let ex_u = ex_sid
                        .map(c::from_uid)
                        .transpose()
                        .map_err(|e| sqlx::Error::Protocol(e.to_string()))?;
                    tx.commit().await?;
                    if let Some(ls) = ex_u
                        && ls != sid
                    {
                        return Ok(Err(fob(format!(
                            "indicator spec_hash locked to `{ls}`, not `{sid}`"
                        ))));
                    }
                    return Ok(Ok((v, s)));
                }
                let mq = "SELECT MAX(version) FROM indicator_specs WHERE workspace_id = $1 AND indicator_id = $2";
                let mv: Option<i32> = sqlx::query_scalar(mq)
                    .bind(c::uid(ws))
                    .bind(id)
                    .fetch_one(&mut *tx)
                    .await?;
                let nv = mv.unwrap_or(0) + 1;
                let iq = "INSERT INTO indicator_specs (spec_hash, workspace_id, indicator_id, version, tier, lifecycle_state, nl_session_id, nl_prompt_raw, dsl_source, ast_json, input_schema_json, output_schema_json, warmup_bars, causal_audit_json, target_table) VALUES ($1,$2,$3,$4,'L1_DSL','registered',$5,$6,$7,$8,$9,$10,$11,$12,$13)";
                let wb = ind.plan().warmup_bars as i32;
                tx_exec!(
                    tx,
                    iq,
                    &sh,
                    c::uid(ws),
                    id,
                    nv,
                    Some(c::uid(sid)),
                    b.nl_prompt_raw.as_deref(),
                    dsl,
                    SqlJson(&ast),
                    SqlJson(&in_s),
                    SqlJson(&out_s),
                    wb,
                    SqlJson(&aj),
                    "feature.custom_indicators_long"
                );
                tx.commit().await?;
                Ok(Ok((nv, "registered".into())))
            }
        );
        ver = v;
        if s == "promoted" {
            state = "promoted";
        }
    }
    Ok(
        json!({ "spec_hash": sh, "workspace_id": ws, "indicator_id": id, "version": ver, "tier": "L1_DSL", "lifecycle_state": state, "nl_session_id": sid, "family_id": fam, "warmup_bars": ind.plan().warmup_bars, "output_schema": out_s, "causal_audit": aj, "target_table": persist.then_some("feature.custom_indicators_long") }),
    )
}

async fn indicator_register(
    State(st): St,
    h: HeaderMap,
    Json(b): Json<RegisterIndicatorReq>,
) -> JRes {
    let _ = st.require_auth(&h)?;
    ok_json(compile_audit_and_maybe_register(&st, b, true).await?)
}

#[derive(Deserialize)]
struct PromoteReq {
    workspace_id: Option<String>,
    package_sha256: String,
}

async fn indicator_promote(
    State(st): St,
    h: HeaderMap,
    Path(sh): Path<String>,
    Json(b): Json<PromoteReq>,
) -> JRes {
    let _ = st.require_auth(&h)?;
    chk_bad(
        is_sha256_hex(&sh) && is_sha256_hex(&b.package_sha256),
        "invalid sha256",
    )?;
    let ws = parse_ws(b.workspace_id.as_deref(), st.config.workspace_id)?;
    let q1 = "SELECT indicator_id, lifecycle_state FROM indicator_specs WHERE workspace_id = $1 AND spec_hash = $2";
    let (id, cur): (String, String) =
        ws_opt!(&st.store, q1, ws, &sh).ok_or_else(|| nf("indicator not found"))?;
    chk_fob(
        matches!(cur.as_str(), "registered" | "promoted"),
        "only registered can promote",
    )?;
    let q2 = "SELECT indicator_hashes_json, trial_verdict_sha256 FROM promotion_packages WHERE workspace_id = $1 AND package_sha256 = $2";
    let (SqlJson(hv), vsha): (SqlJson<Value>, String) =
        ws_opt!(&st.store, q2, ws, &b.package_sha256)
            .ok_or_else(|| fob("promotion requires frozen package"))?;
    let has_ih = hv
        .as_array()
        .is_some_and(|a| a.iter().any(|v| v.as_str() == Some(sh.as_str())));
    chk_fob(has_ih, "package does not reference indicator")?;
    let q3 = "SELECT verdict FROM access_trial_ledger WHERE entry_sha256 = $1";
    let v: Option<(Option<String>,)> = sql_opt!(&st.store, q3, &vsha);
    chk_fob(
        v.and_then(|(x,)| x).as_deref() == Some("SURVIVOR"),
        "verdict is not SURVIVOR",
    )?;
    let tgt = format!("feature.{id}_promoted");
    let uq = "UPDATE indicator_specs SET lifecycle_state = 'promoted', target_table = $1 WHERE spec_hash = $2 AND workspace_id = $3";
    with_backend!(&st.store, |p, c| {
        sqlx::query(uq)
            .bind(&tgt)
            .bind(&sh)
            .bind(c::uid(ws))
            .execute(p)
            .await
            .int()?;
    });
    ok_json(
        json!({ "spec_hash": sh, "indicator_id": id, "lifecycle_state": "promoted", "target_table": tgt, "package_sha256": b.package_sha256 }),
    )
}

async fn query_indicator_rows(st: &QuantLabState, ws: Uuid) -> Res<Vec<Value>> {
    let mut out = Vec::new();
    let q = "SELECT spec_hash, indicator_id, version, lifecycle_state, nl_session_id, nl_prompt_raw, dsl_source, warmup_bars, output_schema_json, causal_audit_json, target_table, created_at FROM indicator_specs WHERE workspace_id = $1 ORDER BY created_at DESC, indicator_id ASC, version DESC";
    with_backend!(&st.store, |p, c| {
        for r in sqlx::query(q).bind(c::uid(ws)).fetch_all(p).await.int()? {
            let sid: Option<c::Uid> = r.try_get(4).int()?;
            let sid_u = sid.map(c::from_uid).transpose().int()?;
            let sh: String = r.try_get(0).int()?;
            let os: SqlJson<Value> = r.try_get(8).int()?;
            let ca: SqlJson<Value> = r.try_get(9).int()?;
            let ts: c::Ts = r.try_get(11).int()?;
            out.push(json!({ "spec_hash": sh.trim(), "indicator_id": r.try_get::<String, _>(1).int()?, "version": r.try_get::<i32, _>(2).int()?, "lifecycle_state": r.try_get::<String, _>(3).int()?, "nl_session_id": sid_u, "family_id": sid_u.map(|u| format!("nl-session-{u}")), "nl_prompt_raw": r.try_get::<Option<String>, _>(5).int()?, "dsl_source": r.try_get::<Option<String>, _>(6).int()?, "warmup_bars": r.try_get::<i32, _>(7).int()?, "output_schema": os.0, "causal_audit": ca.0, "target_table": r.try_get::<Option<String>, _>(10).int()?, "created_at_us": c::from_ts(ts).int()?.0 }));
        }
    });
    Ok(out)
}

async fn list_indicators(State(st): St, h: HeaderMap) -> JRes {
    let _ = st.require_auth(&h)?;
    let inds = query_indicator_rows(&st, st.config.workspace_id).await?;
    ok_json(json!({ "workspace_id": st.config.workspace_id, "indicators": inds }))
}

#[derive(Deserialize)]
pub(crate) struct BacktestRunReq {
    pub workspace_id: Option<String>,
    pub nl_session_id: Option<String>,
    pub family_id: Option<String>,
    pub candidate_id: String,
    pub strategy_id: Option<String>,
    pub trial_id: Option<String>,
    pub table_fqn: String,
    pub symbol: String,
    pub strategy_preset: Option<String>,
    pub indicator_spec_hash: Option<String>,
    pub dsl_source: Option<String>,
    pub signal_threshold: Option<f64>,
    pub asset_mode: Option<String>,
    pub initial_cash: Option<f64>,
    pub periods_per_year: Option<f64>,
    pub incumbent_returns: Option<Vec<Vec<f64>>>,
    pub receipt: Option<ReadReceiptV2>,
    pub ticks: Option<Vec<MarketTick>>,
}

async fn ledger_nn(st: &QSt, r: &ReadReceiptV2) -> Res<BarFieldSet> {
    let sha = r.ledger_entry_sha256.as_deref();
    let sha = sha.ok_or_else(|| fob("missing sha"))?;
    let psha = r.claim.public_claim_sha256().acc()?;
    let ch = chain_of(st, r.claim.workspace_id, &r.claim.family_id).await?;
    let ok = |x: &&LedgerEntry| {
        x.kind == "read_receipt"
            && x.seq == r.seq
            && x.entry_sha256 == sha
            && x.receipt_digests.contains(&psha)
    };
    let e = ch.iter().find(ok).ok_or_else(|| fob("receipt missing"))?;
    let nn = jstr_vec(&e.payload, "non_null_bar_fields");
    let has = |i: usize| i == 3 || nn.iter().any(|x| x == FIELD_NAMES[i]);
    Ok(BarFieldSet(std::array::from_fn(has)))
}

type JRow = (SqlJson<Value>,);
type BtRep = qdp_bt::BacktestReport;
type IntentChk<'a> = ([&'a str; 5], &'a [String]);
type ParsedIntent = (
    String,
    Vec<String>,
    String,
    String,
    Option<OrthogonalGateResult>,
);
type RecIn<'a> = (&'a ReadReceiptV2, &'a BtRep, IntentChk<'a>);
type RecOut = (JudgeOutcome, String, Vec<String>);
type QSt = QuantLabState;
const EDGE_Q: &str = "SELECT metadata_json FROM lineage_edges WHERE workspace_id=$1 AND src_kind='trial' AND src_id=$2 AND dst_kind='trial' AND dst_id=$3 AND relation=$4";
fn jdec<T: serde::de::DeserializeOwned>(v: &Value, k: &str) -> Res<T> {
    serde_json::from_value(v[k].clone()).int()
}
fn csha(v: &Value) -> Res<String> {
    Ok(sha256_hex(canonical_json_string(v).int()?.as_bytes()))
}

fn verify_intent(st: &QSt, it: &Value, (f, ih): IntentChk<'_>) -> Res<ParsedIntent> {
    let [id, strat, cfg, bsha, rsha] = f;
    verify_provenance(&st.judge_verifying_key(), it)?;
    let ok = jstr(it, "schema") == Some("qdp.trial_intent.v1")
        && jstr(it, "intent_id_sha256") == Some(id)
        && jstr(it, "strategy_id") == Some(strat)
        && jstr(it, "config_sha256") == Some(cfg)
        && jstr(it, "bt_result_entry_sha256") == Some(bsha)
        && jstr(it, "returns_sha256") == Some(rsha)
        && jstr_vec(it, "indicator_hashes") == ih;
    chk_conf(ok, "trial intent mismatch")?;
    let bm = jstr(it, "basis_mode").ok_or_else(|| conf("missing basis_mode"))?;
    let inc = jstr(it, "incumbent_returns_sha256").ok_or_else(|| conf("missing inc sha"))?;
    let jc = jstr(it, "judge_config_sha256").ok_or_else(|| conf("missing judge_config_sha256"))?;
    let ip = jstr_vec(it, "incumbent_package_shas");
    let cv = json!({ "intent_id_sha256": id, "judge_config_sha256": jc, "basis_mode": bm, "incumbent_package_shas": ip, "incumbent_returns_sha256": inc, "orthogonal_summary": it["orthogonal_summary"] });
    let exp = csha(&cv)?;
    let ok_c = jstr(it, "commitment_sha256") == Some(&exp);
    chk_conf(ok_c, "commitment mismatch")?;
    Ok((
        bm.into(),
        ip,
        inc.into(),
        jc.into(),
        jdec(it, "orthogonal_summary")?,
    ))
}

async fn claim_intent(st: &QSt, ws: Uuid, fam: &str, tid: &str, it: &Value) -> Res<Value> {
    let iq = "INSERT INTO lineage_edges (workspace_id,src_kind,src_id,dst_kind,dst_id,relation,run_id,metadata_json) VALUES ($1,'trial',$2,'trial',$3,'trial_intent',$4,$5) ON CONFLICT (workspace_id,src_kind,src_id,dst_kind,dst_id,relation) DO NOTHING";
    let res: Result<Option<JRow>, sqlx::Error> = with_backend!(&st.store, |p, c| {
        async {
            let mut tx = p.begin_with(c::BEGIN_WRITE).await?;
            tx_exec!(tx, iq, c::uid(ws), fam, tid, tid, SqlJson(it));
            let row: Option<JRow> = tx_opt!(tx, EDGE_Q, c::uid(ws), fam, tid, "trial_intent");
            tx.commit().await?;
            Ok(row)
        }
        .await
    });
    let row = res.int()?;
    Ok(row.ok_or_else(|| LabError::internal("intent missing"))?.0.0)
}

async fn recover_verdict(st: &QSt, ch: &[LedgerEntry], i: usize, x: RecIn<'_>) -> Res<RecOut> {
    let ((rcpt, rep, chk), s) = (x, &st.store);
    let (ve, p, w, tid) = (&ch[i], &ch[i].payload, ch[i].workspace_id, &rep.trial_id);
    let has: Option<JRow> = ws_opt!(s, EDGE_Q, w, &ve.entry_sha256, tid, "trial_provenance");
    chk_conf(has.is_none(), "candidate already adjudicated")?;
    let irow: Option<JRow> = ws_opt!(s, EDGE_Q, w, &ve.family_id, tid, "trial_intent");
    let (SqlJson(it),) = irow.ok_or_else(|| conf("verdict missing trial intent"))?;
    let (bm, ip, _, _, ortho) = verify_intent(st, &it, chk)?;
    let rlen = p["candidate_returns_len"].as_u64() == Some(rep.returns.len() as u64);
    let rsha = jstr(p, "candidate_returns_sha256") == Some(&rep.returns_sha256);
    chk_conf(rlen && rsha, "verdict mismatch")?;
    let (verdict, stats, lord) = (jdec(p, "verdict")?, jdec(p, "stats")?, jdec(p, "lord")?);
    let red = p["orthogonal_redundant"].as_bool().unwrap_or(false);
    let cer = p["allow_holdout_ceremony"].as_bool().unwrap_or(false);
    let ok_o = ortho.as_ref().is_some_and(|o| o.redundant) == red;
    chk_conf(ok_o, "orthogonal diverged")?;
    let it_p = ch[..=i].iter().map(LedgerEntry::to_public_proof);
    let pch: Vec<_> = it_p.collect::<Result<_, _>>().acc()?;
    let (gvk, jvk) = (st.gate_verifying_key(), st.judge_verifying_key());
    let mut bv = json!({ "schema": "qdp-proof-bundle-v1", "workspace_id": w, "family_id": ve.family_id, "candidate_id": rep.candidate_id, "candidate_trial_id": tid, "candidate_returns_len": rep.returns.len(), "candidate_returns_sha256": rep.returns_sha256, "allow_holdout_ceremony": cer, "ledger_head_sha256": pch[0].entry_sha256, "ledger_tail_sha256": ve.entry_sha256, "ledger_chain": pch, "receipts": [rcpt.to_public_receipt().acc()?], "gate_verifying_key_hex": hex::encode(gvk.to_bytes()), "judge_verifying_key_hex": hex::encode(jvk.to_bytes()), "stats_summary": stats, "lord_summary": lord, "orthogonal_summary": ortho, "verdict": verdict });
    let c = canonical_json_string(&bv).int()?;
    let sb = [b"qdp.proof_bundle.v1:".as_slice(), c.as_bytes()].concat();
    let sig = st.config.judge_signing_key.sign(&sb);
    bv["judge_signature_hex"] = json!(hex::encode(sig.to_bytes()));
    let pb: ProofBundle = serde_json::from_value(bv).int()?;
    verify_proof_bundle(&pb, &gvk, &jvk).map_err(|e| conf(e.to_string()))?;
    let out = JudgeOutcome {
        verdict,
        verdict_entry: ve.clone(),
        stats,
        lord,
        orthogonal: ortho,
        proof_bundle: pb,
    };
    Ok((out, bm, ip))
}

/// Strictly causal 1-bar lagged target builder (`HIGH 5`): bar `t` signals apply at `t + 1` (`t = 0` -> `0.0`).
fn build_targets(
    bars: &[AttestedBar],
    pinned: Option<&[RawBarRow]>,
    mf_ok: (bool, bool),
    (sleeve_id, preset): (&str, &str),
    ind: Option<&CompiledIrIndicator>,
    thr: f64,
) -> Res<Vec<Vec<SleeveTarget>>> {
    let mut desired = Vec::with_capacity(bars.len());
    if let Some(comp) = ind {
        let (inst, mut st) = (
            InstrumentId::from_canonical_key("QDP:BT:IND"),
            comp.init_state(),
        );
        for (i, b) in bars.iter().enumerate() {
            let prev = i
                .checked_sub(1)
                .map_or(b.timestamp_us - 3_600_000_000, |j| bars[j].timestamp_us);
            let ex = pinned.and_then(|p| p.get(i));
            let ot = ex.and_then(|r| r.open_ts).unwrap_or(prev);
            let row = RawBarRow {
                ts: b.timestamp_us,
                av: b.timestamp_us,
                open_ts: Some(ot),
                f: [
                    ex.and_then(|r| r.f[0]),
                    ex.and_then(|r| r.f[1]).or(Some(b.trade_high)),
                    ex.and_then(|r| r.f[2]).or(Some(b.trade_low)),
                    Some(b.trade_price),
                    ex.and_then(|r| r.f[4]),
                    mf_ok.0.then_some(b.mark_price),
                    mf_ok.1.then_some(b.funding_rate),
                ],
            };
            let bar = row
                .to_closed_bar(inst, ot)
                .ok_or_else(|| bad(format!("bad bar {i}")))?;
            let out = comp.update(&mut st, &bar, NoAsOf.ctx_for(&bar).as_ref());
            let sig = out.fields.values().find_map(|v| match v {
                FieldValue::F64(x) => Some(*x),
                FieldValue::I64(n) => Some(*n as f64),
                FieldValue::Bool(f) => Some(if *f { 1.0 } else { -1.0 }),
                _ => None,
            });
            let s = sig.unwrap_or(0.0);
            desired.push(if s > thr {
                1.0
            } else if s < -thr {
                -1.0
            } else {
                0.0
            });
        }
    } else {
        for (i, b) in bars.iter().enumerate() {
            let q = match preset {
                "funding_carry" if b.funding_rate > thr => -1.0,
                "funding_carry" if b.funding_rate < -thr => 1.0,
                "funding_carry" => 0.5,
                "mean_reversion" if i >= 5 => {
                    let ma = bars[i - 5..i].iter().map(|x| x.trade_price).sum::<f64>() / 5.0;
                    if b.trade_price < ma * (1.0 - thr.abs()) {
                        1.0
                    } else {
                        -0.5
                    }
                }
                "mean_reversion" => 0.0,
                "buy_and_hold" => 1.0,
                _ if i >= 4 => {
                    let p0 = bars[i - 4].trade_price;
                    if (b.trade_price - p0) / p0.max(1e-6) > thr {
                        1.0
                    } else {
                        -0.5
                    }
                }
                _ => 0.5,
            };
            desired.push(q);
        }
    }
    let mk = |t: usize| {
        vec![SleeveTarget {
            sleeve_id: sleeve_id.to_owned(),
            target_qty: if t == 0 { 0.0 } else { desired[t - 1] },
            is_maker: true,
        }]
    };
    Ok((0..bars.len()).map(mk).collect())
}

async fn resolve_active_incumbents(
    st: &QuantLabState,
    ws: Uuid,
    cand_len: usize,
    cand_tl: Option<&str>,
    only_shas: Option<&[String]>,
) -> Res<(Vec<String>, Vec<String>, Vec<Vec<f64>>)> {
    let rows: Vec<(String, String)> = match only_shas {
        None => {
            let q = "SELECT package_sha256, trial_verdict_sha256 FROM promotion_packages WHERE workspace_id = $1 AND lifecycle_stage IN ('frozen','paper_sim','paper_venue','gate2_pending','live') ORDER BY created_at ASC, package_sha256 ASC";
            ws_all!(&st.store, q, ws)
        }
        Some(shas) => {
            let q = "SELECT trial_verdict_sha256 FROM promotion_packages WHERE workspace_id=$1 AND package_sha256=$2";
            let mut out = Vec::with_capacity(shas.len());
            for s in shas {
                let r: Option<(String,)> = ws_opt!(&st.store, q, ws, s);
                let (v,) = r.ok_or_else(|| conf("committed incumbent package missing"))?;
                out.push((s.clone(), v));
            }
            out
        }
    };
    let (mut all_pkgs, mut matched_pkgs, mut rets) = (Vec::new(), Vec::new(), Vec::new());
    let vq = "SELECT family_id, payload_json FROM access_trial_ledger WHERE workspace_id = $1 AND entry_sha256 = $2";
    for (psha, vsha) in rows {
        let psha = psha.trim().to_owned();
        all_pkgs.push(psha.clone());
        let vrow: Option<(String, SqlJson<Value>)> = ws_opt!(&st.store, vq, ws, vsha.trim());
        let Some((pfam, SqlJson(vp))) = vrow else {
            continue;
        };
        let Some(ptid) = jstr(&vp, "candidate_trial_id") else {
            continue;
        };
        let ch = chain_of(st, ws, &pfam).await?;
        let Some(bt) = find_bt_result(&ch, ptid) else {
            continue;
        };
        let tl_ok = cand_tl.is_none() || jstr(&bt.payload, "timeline_sha256") == cand_tl;
        if tl_ok && let Some(r) = bt_returns(bt).filter(|r| r.len() == cand_len) {
            matched_pkgs.push(psha);
            rets.push(r);
        }
    }
    Ok((all_pkgs, matched_pkgs, rets))
}

async fn load_committed_incumbents(
    st: &QSt,
    ws: Uuid,
    (bm, ip, inc_sha): (&str, &[String], &str),
    (sup, n, tl): (Option<&[Vec<f64>]>, usize, Option<&str>),
) -> Res<Vec<Vec<f64>>> {
    let rets = match bm {
        "bootstrap_empty_active_portfolio" if ip.is_empty() => vec![],
        "exploratory_supplied_incumbents" if ip.is_empty() => sup.unwrap_or(&[]).to_vec(),
        "active_portfolio_incumbents" | "incompatible_active_portfolio" => {
            resolve_active_incumbents(st, ws, n, tl, Some(ip)).await?.2
        }
        _ => return Err(conf("invalid committed basis_mode")),
    };
    let ok = csha(&json!(&rets))? == inc_sha;
    chk_conf(ok, "committed incumbent returns diverged")?;
    Ok(rets)
}

fn bt_instrument(sym: &str, perp: bool) -> InstrumentSpec {
    InstrumentSpec {
        symbol: sym.to_owned(),
        mode: if perp {
            AssetMode::LinearPerp
        } else {
            AssetMode::Spot
        },
        contract_size: 1.0,
        funding_interval_h: if perp { 8 } else { 0 },
        margin_tiers: vec![MarginTier {
            max_notional: 10_000_000.0,
            mmr: 0.05,
        }],
        bankruptcy_fee_rate: 0.005,
        maker_fee_rate: 0.0002,
        taker_fee_rate: 0.0006,
        half_spread_bps: 1.5,
        slippage_bps: 2.0,
    }
}

async fn validate_supplied_receipt(
    st: &QuantLabState,
    r: &ReadReceiptV2,
    ts: &[MarketTick],
    (who, ws, fam, req_fqn, auth): (&str, Uuid, &str, &str, bool),
) -> Res<()> {
    r.verify_offline(&st.gate_verifying_key())
        .map_err(|e| fob(format!("invalid receipt: {e}")))?;
    let c = &r.claim;
    let scope_ok = c.principal == who && c.workspace_id == ws && c.family_id == fam;
    chk_fob(scope_ok, "receipt principal/scope mismatch")?;
    chk_fob(!c.table_fqns.is_empty(), "receipt missing table_fqns")?;
    for tf in &c.table_fqns {
        st.resolve_table(tf, auth)
            .await
            .map_err(|_| fob(format!("receipt table `{tf}` hidden")))?;
    }
    chk_fob(
        c.table_fqns.iter().any(|tf| tf == req_fqn),
        "receipt table mismatch",
    )?;
    let cov = c
        .coverage
        .as_ref()
        .ok_or_else(|| fob("receipt missing coverage"))?;
    if let Some(cut) = st.config.holdout_cutoff_us {
        let ok = c.effective_cutoff_us.is_some_and(|x| x <= cut)
            && !c.holdout_unlocked
            && c.holdout_rows_exposed == 0
            && cov.max_event_time_us <= cut
            && cov.max_available_at_us <= cut
            && ts.iter().all(|t| t.timestamp_us <= cut);
        chk_fob(ok, "receipt exceeds holdout_cutoff_us")?;
    }
    Ok(())
}

pub(crate) async fn evaluate_backtest_trial(
    st: &QuantLabState,
    principal: &str,
    auth: bool,
    b: BacktestRunReq,
) -> Res<Value> {
    let ws = parse_ws(b.workspace_id.as_deref(), st.config.workspace_id)?;
    let cand = vtext("candidate_id", &b.candidate_id, 128)?;
    let sym = vsymbol(&b.symbol)?;
    let strategy_id =
        trim_opt(&b.strategy_id).map_or(Ok(cand), |s| vtext("strategy_id", s, 128))?;
    let preset = trim_opt(&b.strategy_preset).unwrap_or("momentum_trend");
    let thr = b.signal_threshold.unwrap_or(0.0);
    let cash = b.initial_cash.unwrap_or(100_000.0);
    let ppy = b.periods_per_year.unwrap_or(1_095.0);
    chk_bad(
        thr.is_finite() && cash.is_finite() && cash > 0.0 && ppy.is_finite() && ppy > 0.0,
        "invalid numeric param",
    )?;
    let (mut locked_sid, mut used_hashes, mut inline_unreg) = (None, Vec::<String>::new(), false);
    let (comp, sleeve_id) = if let Some(ref sh) = b.indicator_spec_hash {
        chk_bad(is_sha256_hex(sh), "invalid indicator_spec_hash")?;
        let spec = find_spec(st, ws, sh)
            .await?
            .ok_or_else(|| nf("indicator_spec_hash not found"))?;
        let (Some(src), name, stored_sid) = spec else {
            return Err(nf("indicator_spec_hash has no dsl_source"));
        };
        (locked_sid, used_hashes) = (stored_sid, vec![sh.clone()]);
        (
            Some(compile_ir(&name, &src, &causal_catalog())?),
            format!("indicator:{sh}"),
        )
    } else if let Some(ref dsl) = b.dsl_source {
        let src = vcode("dsl_source", dsl, MAX_DSL_BYTES)?;
        inline_unreg = true;
        (
            Some(compile_ir("inline_bt_ind", src, &causal_catalog())?),
            format!("inline-dsl:{}", sha256_hex(src.as_bytes())),
        )
    } else {
        (None, format!("preset:{preset}"))
    };
    let req_fields = if let Some(ref ind) = comp {
        let (rf, ext_ctx) = BarFieldSet::from_indicator(ind);
        chk_bad(
            ext_ctx.is_empty(),
            &format!("external context unsupported: {}", ext_ctx.join(", ")),
        )?;
        rf
    } else {
        BarFieldSet::from_preset(preset)
    };
    let (nl_sid, fam) = if let Some(stored_sid) = locked_sid {
        let lfam = format!("nl-session-{stored_sid}");
        if let Some(raw) = trim_opt(&b.nl_session_id) {
            let u = Uuid::parse_str(raw).map_err(|_| bad("invalid nl_session_id"))?;
            chk_fob(
                u == stored_sid,
                &format!("indicator locked to nl_session_id `{stored_sid}`"),
            )?;
        }
        if let Some(rf) = trim_opt(&b.family_id) {
            chk_fob(
                rf == lfam,
                &format!("indicator locked to family_id `{lfam}`"),
            )?;
        }
        (Some(stored_sid), lfam)
    } else {
        resolve_session_family(b.nl_session_id.as_deref(), b.family_id.as_deref())?
    };
    let (req_fqn, pit) = st.resolve_table(&b.table_fqn, auth).await?;
    let (rcpt, bars, pinned) = match (b.receipt, b.ticks) {
        (Some(r), Some(ts)) => {
            validate_supplied_receipt(st, &r, &ts, (principal, ws, &fam, &req_fqn, auth)).await?;
            (r, ts.iter().map(|t| t.to_attested_bar(sym)).collect(), None)
        }
        (Some(_), None) | (None, Some(_)) => {
            return Err(bad("`receipt` and `ticks` must be paired"));
        }
        (None, None) => {
            let mut ctx = AccessRequestContext::new(principal, ws, &fam);
            ctx.as_of_cutoff_us = st.cutoff(None);
            let q = format!("SELECT * FROM {req_fqn} WHERE symbol = '{sym}' ORDER BY {pit} ASC");
            let (r, ohlcv) = st.gateway.export_market_ohlcv_bars(&ctx, &q).await.acc()?;
            let bs: Vec<_> = ohlcv.iter().map(|x| x.0.clone()).collect();
            let to_r = |AttestedOhlcvBar(b, av, open_ts, f)| RawBarRow {
                ts: b.timestamp_us,
                av,
                open_ts,
                f,
            };
            (r, bs, Some(ohlcv.into_iter().map(to_r).collect::<Vec<_>>()))
        }
    };
    chk_bad(bars.len() >= 4, "at least 4 attested bars required")?;
    let cov = rcpt
        .claim
        .coverage
        .as_ref()
        .ok_or_else(|| fob("receipt missing coverage"))?;
    let lnn = ledger_nn(st, &rcpt).await?;
    let rc = pinned.as_deref().map(BarFieldSet::from_rows);
    let avail = BarFieldSet(std::array::from_fn(|i| match i {
        0 | 4 | 7 => rc.is_some_and(|c| lnn.0[i] && c.0[i]),
        1 | 2 => lnn.0[i] && rc.is_none_or(|c| c.0[i]),
        3 => true,
        5 => lnn.0[5] && cov.mark_attested,
        _ => lnn.0[6] && cov.funding_attested,
    }));
    let missing = req_fields.missing_from(&avail);
    if !missing.is_empty() {
        return Err(cov_err(missing, "backtest trial"));
    }
    let perp = match b.asset_mode.as_deref() {
        Some("spot") => false,
        Some("linear_perp") => true,
        None => cov.funding_attested && cov.mark_attested,
        Some(o) => return Err(bad(format!("invalid asset_mode: {o}"))),
    };
    let pinned_sl = pinned.as_deref();
    let mf_ok = (cov.mark_attested, cov.funding_attested);
    let targets = build_targets(
        &bars,
        pinned_sl,
        mf_ok,
        (&sleeve_id, preset),
        comp.as_ref(),
        thr,
    )?;
    let ts_vec: Vec<i64> = bars.iter().map(|x| x.timestamp_us).collect();
    let tl_sha = timeline_sha256(&ts_vec);
    let sup_inc = b.incumbent_returns;
    let sup_s = canonical_json_string(&json!(&sup_inc)).int()?;
    let sup_sha = sup_inc.as_ref().map(|_| sha256_hex(sup_s.as_bytes()));
    let bt_req = BacktestRequest {
        config: BacktestConfig {
            workspace_id: ws,
            family_id: fam.clone(),
            candidate_id: cand.to_owned(),
            trial_id: b.trial_id,
            initial_cash: cash,
            collateral: None,
            periods_per_year: ppy,
        },
        instrument: bt_instrument(sym, perp),
        receipt: ReceiptEnvelope {
            receipt: rcpt.clone(),
            allow_holdout_ceremony: false,
        },
        ticks: bars.iter().map(MarketTick::from_attested_bar).collect(),
        sleeve_targets: targets,
        protective_stops: Vec::new(),
        cash_flows: Vec::new(),
    };
    let ledger = st.gateway.ledger();
    let rep = BacktestEngine::new(st.gate_verifying_key())
        .run(&bt_req, &ledger, None)
        .await
        .map_err(|e| match e {
            BacktestError::ReceiptGuard(m) => fob(m),
            BacktestError::IdempotencyConflict(m) => conf(format!("idempotency conflict: {m}")),
            BacktestError::InvalidInput(m) => bad(m),
            o => LabError::internal(o),
        })?;
    let post_bt = chain_of(st, ws, &fam).await?;
    let bt_e =
        find_bt_result(&post_bt, &rep.trial_id).ok_or_else(|| LabError::internal("no bt"))?;
    let bt_req_sha = jstr(&bt_e.payload, "request_sha256")
        .ok_or_else(|| LabError::internal("no rq"))?
        .to_owned();
    let sc_sha = sha256_hex(format!("qdp.strategy.v1:{strategy_id}:{sleeve_id}").as_bytes());
    let cfg_val = json!({ "schema": "qdp.trial_config.v1", "workspace_id": ws, "family_id": fam, "candidate_id": cand, "strategy_id": strategy_id, "trial_id": rep.trial_id, "table_fqn": req_fqn, "symbol": sym, "strategy_preset": preset, "indicator_hashes": used_hashes, "inline_unregistered": inline_unreg, "signal_threshold": thr, "asset_mode": if perp { "linear_perp" } else { "spot" }, "initial_cash": cash, "periods_per_year": ppy, "bt_request_sha256": bt_req_sha });
    let cfg_sha = sha256_hex(canonical_json_string(&cfg_val).int()?.as_bytes());
    let id_val = json!({ "schema": "qdp.trial_intent.v1", "workspace_id": ws, "family_id": fam, "candidate_id": cand, "trial_id": rep.trial_id, "bt_result_entry_sha256": bt_e.entry_sha256, "returns_sha256": rep.returns_sha256, "bt_request_sha256": bt_req_sha, "strategy_id": strategy_id, "strategy_code_sha256": sc_sha, "config_sha256": cfg_sha, "indicator_hashes": used_hashes, "inline_unregistered": inline_unreg, "supplied_incumbent_sha256": sup_sha });
    let (id_sha, bsha) = (csha(&id_val)?, bt_e.entry_sha256.as_str());
    let f = [&id_sha, strategy_id, &cfg_sha, bsha, &rep.returns_sha256];
    let chk = (f, used_hashes.as_slice());
    let fam_lock = st.family_lock(ws, &fam).await;
    let _guard = fam_lock.lock().await;
    let (out, basis_mode, incumbent_pkgs) = {
        let mut attempt = 0_u8;
        loop {
            attempt += 1;
            let ch = chain_of(st, ws, &fam).await?;
            let is_v = |e: &LedgerEntry| {
                e.kind == "verdict"
                    && e.candidate_id.as_deref() == Some(cand)
                    && jstr(&e.payload, "candidate_trial_id") == Some(&rep.trial_id)
            };
            if let Some(vi) = ch.iter().position(is_v) {
                break recover_verdict(st, &ch, vi, (&rcpt, &rep, chk)).await?;
            }
            let (s, cfg_o) = (&st.store, &st.config.judge_config.orthogonal);
            let jc_sha = csha(&json!(&st.config.judge_config))?;
            let ex: Option<JRow> = ws_opt!(s, EDGE_Q, ws, &fam, &rep.trial_id, "trial_intent");
            let stored = match ex {
                Some((SqlJson(v),)) => v,
                None => {
                    let (ap, mp, ar) =
                        resolve_active_incumbents(st, ws, bars.len(), Some(&tl_sha), None).await?;
                    let (ir, bm, ip) = if !ap.is_empty() {
                        let ok = mp.len() == ap.len();
                        if let Some(ref ri) = sup_inc {
                            chk_conf(ok && *ri == ar, "cannot override active incumbents")?;
                        }
                        let ms = [
                            "incompatible_active_portfolio",
                            "active_portfolio_incumbents",
                        ];
                        (ar, ms[usize::from(ok)], ap)
                    } else if let Some(ri) = sup_inc.as_ref().filter(|v| !v.is_empty()) {
                        (ri.clone(), "exploratory_supplied_incumbents", vec![])
                    } else {
                        (vec![], "bootstrap_empty_active_portfolio", vec![])
                    };
                    let ev_o = || evaluate_orthogonal_gate(&rep.returns, &ir, None, cfg_o).int();
                    let ortho = (!ir.is_empty()).then(ev_o).transpose()?;
                    let inc_sha = csha(&json!(&ir))?;
                    let cv = json!({ "intent_id_sha256": id_sha, "judge_config_sha256": jc_sha, "basis_mode": bm, "incumbent_package_shas": ip, "incumbent_returns_sha256": inc_sha, "orthogonal_summary": ortho });
                    let mut it = json!({ "schema": "qdp.trial_intent.v1", "intent_id_sha256": id_sha, "commitment_sha256": csha(&cv)?, "judge_config_sha256": jc_sha, "workspace_id": ws, "family_id": fam, "candidate_id": cand, "strategy_id": strategy_id, "trial_id": rep.trial_id, "bt_result_entry_sha256": bsha, "returns_sha256": rep.returns_sha256, "bt_request_sha256": bt_req_sha, "strategy_code_sha256": sc_sha, "config_sha256": cfg_sha, "indicator_hashes": used_hashes, "inline_unregistered": inline_unreg, "basis_mode": bm, "incumbent_package_shas": ip, "incumbent_returns_sha256": inc_sha, "orthogonal_summary": ortho });
                    let sig = sign_provenance(&st.config.judge_signing_key, &it)?;
                    it["signature_hex"] = json!(sig);
                    claim_intent(st, ws, &fam, &rep.trial_id, &it).await?
                }
            };
            let (bm, ip, inc_sha, it_jc, committed_ortho) = verify_intent(st, &stored, chk)?;
            chk_conf(it_jc == jc_sha, "judge config mismatch")?;
            let b_in = (sup_inc.as_deref(), bars.len(), Some(tl_sha.as_str()));
            let inc_rets = load_committed_incumbents(st, ws, (&bm, &ip, &inc_sha), b_in).await?;
            let ev_o = || evaluate_orthogonal_gate(&rep.returns, &inc_rets, None, cfg_o).int();
            let cur_ortho = (!inc_rets.is_empty()).then(ev_o).transpose()?;
            chk_conf(cur_ortho == committed_ortho, "orthogonal summary mismatch")?;
            let mut fam_rets: Vec<Vec<f64>> = ch.iter().filter_map(bt_returns).collect();
            if fam_rets.is_empty() {
                fam_rets.push(rep.returns.clone());
            }
            let lord = LordPlusPlus::new(st.config.lord_w0, st.config.lord_alpha).int()?;
            let mut judge = TrialJudge::new(
                ledger.clone(),
                st.gate_verifying_key(),
                st.config.judge_signing_key.clone(),
                st.config.judge_config.clone(),
                lord,
            );
            let inp = CandidateEvaluationInput {
                workspace_id: ws,
                family_id: fam.clone(),
                candidate_id: cand.to_owned(),
                trial_id: Some(rep.trial_id.clone()),
                candidate_returns: rep.returns.clone(),
                family_returns: fam_rets,
                incumbent_returns: inc_rets,
                crisis_mask: None,
                receipts: vec![ReceiptAttestation::from(rcpt.clone())],
                allow_holdout_ceremony: false,
                recorded_at: None,
            };
            match judge.judge_candidate(inp).await {
                Ok(v) => {
                    chk_conf(v.orthogonal == committed_ortho, "verdict ortho mismatch")?;
                    break (v, bm, ip);
                }
                Err(JudgeError::InvalidInput(ref m))
                    if m.contains("family_returns count") || m.contains("already adjudicated") =>
                {
                    if attempt < 12 {
                        tokio::task::yield_now().await;
                        continue;
                    }
                    return Err(conf(m.clone()));
                }
                Err(JudgeError::ReceiptRejected(m)) => return Err(fob(m)),
                Err(JudgeError::InvalidInput(m)) => return Err(bad(m)),
                Err(o) => return Err(LabError::internal(o)),
            }
        }
    };
    let vsha = &out.verdict_entry.entry_sha256;
    let mut prov = json!({ "schema": "qdp.trial_provenance.v1", "workspace_id": ws, "family_id": fam, "candidate_id": cand, "strategy_id": strategy_id, "trial_id": rep.trial_id, "verdict_entry_sha256": vsha, "bt_result_entry_sha256": rep.result_ledger_entry_sha256, "bt_request_sha256": bt_req_sha, "strategy_code_sha256": sc_sha, "config_sha256": cfg_sha, "indicator_hashes": used_hashes, "inline_unregistered": inline_unreg, "basis_mode": basis_mode, "incumbent_package_shas": incumbent_pkgs });
    let psig = sign_provenance(&st.config.judge_signing_key, &prov)?;
    if let Some(o) = prov.as_object_mut() {
        o.insert("signature_hex".into(), json!(psig));
    }
    let tid_opt = Some(rep.trial_id.clone());
    record_edge(
        st,
        ws,
        ("trial", vsha, "trial", &rep.trial_id),
        "trial_provenance",
        tid_opt.clone(),
        prov,
    )
    .await?;
    for ih in &used_hashes {
        let m = json!({ "family_id": fam, "trial_id": rep.trial_id });
        record_edge(
            st,
            ws,
            ("indicator", ih, "trial", vsha),
            "used_in_trial",
            tid_opt.clone(),
            m,
        )
        .await?;
    }
    Ok(
        json!({ "workspace_id": ws, "family_id": fam, "nl_session_id": nl_sid, "strategy_id": strategy_id, "strategy_code_sha256": sc_sha, "config_sha256": cfg_sha, "indicator_spec_hash": b.indicator_spec_hash, "indicator_hashes": used_hashes, "orthogonal_basis": { "basis_mode": basis_mode, "incumbent_package_shas": incumbent_pkgs }, "backtest": { "trial_id": rep.trial_id, "candidate_id": rep.candidate_id, "sharpe": rep.sharpe, "max_drawdown": rep.max_drawdown, "final_unit_nav": rep.final_unit_nav, "final_equity": rep.final_equity, "total_fees_paid": rep.total_fees_paid, "total_funding_pnl": rep.total_funding_pnl, "returns_len": rep.returns.len(), "returns_sha256": rep.returns_sha256, "unit_nav_series": rep.unit_nav_series, "attempt_ledger_entry_sha256": rep.attempt_ledger_entry_sha256, "result_ledger_entry_sha256": rep.result_ledger_entry_sha256 }, "verdict": out.verdict, "verdict_entry_sha256": vsha, "stats": out.stats, "lord": out.lord, "orthogonal": out.orthogonal, "proof_bundle": out.proof_bundle, "receipt": rcpt_json(&rcpt, &st.gate_verifying_key()), "trust_anchors": st.anchors() }),
    )
}

async fn backtest_run(State(st): St, h: HeaderMap, Json(b): Json<BacktestRunReq>) -> JRes {
    let who = st.require_auth(&h)?;
    ok_json(evaluate_backtest_trial(&st, &who, true, b).await?)
}

async fn list_families(State(st): St, h: HeaderMap) -> JRes {
    let _ = st.require_auth(&h)?;
    let ws = st.config.workspace_id;
    let q = "SELECT family_id, COUNT(*) FROM access_trial_ledger WHERE workspace_id = $1 AND family_id <> $2 GROUP BY family_id ORDER BY family_id ASC";
    let fams: Vec<(String, i64)> = ws_all!(&st.store, q, ws, LORD_CONTROLLER_FAMILY_ID);
    let ctrl = chain_of(&st, ws, LORD_CONTROLLER_FAMILY_ID).await?;
    let (mut cur_w, mut cur_step) = (st.config.lord_w0, 0usize);
    let traj: Vec<Value> = ctrl.iter().map(|e| {
        cur_w = e.payload.get("wealth_after").and_then(Value::as_f64).unwrap_or(cur_w);
        cur_step = e.payload.get("step").and_then(Value::as_u64).map_or(cur_step, |s| s as usize);
        json!({ "seq": e.seq, "step": e.payload.get("step"), "family_id": e.payload.get("target_family_id"), "candidate_id": e.candidate_id, "alpha_t": e.payload.get("alpha_t"), "p_value": e.payload.get("p_value"), "wealth_after": e.payload.get("wealth_after"), "discovery": e.payload.get("discovery"), "recorded_at": e.recorded_at })
    }).collect();
    let mut families = Vec::with_capacity(fams.len());
    for (fid, cnt) in fams {
        let ch = chain_of(&st, ws, &fid).await?;
        let lv = ch.iter().rev().find(|e| e.kind == "verdict");
        let bt_cnt = ch.iter().filter(|e| is_bt_result(e)).count();
        families.push(json!({ "family_id": fid, "entry_count": cnt, "backtest_count": bt_cnt, "latest_verdict": lv.and_then(|e| e.verdict.as_deref()), "latest_candidate": lv.and_then(|e| e.candidate_id.as_deref()), "latest_stats": lv.and_then(|e| e.payload.get("stats")), "latest_lord": lv.and_then(|e| e.payload.get("lord")), "tail_sha256": ch.last().map(|e| &e.entry_sha256) }));
    }
    ok_json(
        json!({ "workspace_id": ws, "lord": { "w0": st.config.lord_w0, "alpha_target": st.config.lord_alpha, "current_step": cur_step, "current_wealth": cur_w, "trajectory": traj }, "families": families }),
    )
}

async fn get_family_ledger(State(st): St, h: HeaderMap, Path(fid): Path<String>) -> JRes {
    let _ = st.require_auth(&h)?;
    let (fam, ws) = (vtext("family_id", &fid, 128)?, st.config.workspace_id);
    let ch = chain_of(&st, ws, fam).await?;
    let entries: Vec<Value> = ch.iter().map(|e| json!({ "seq": e.seq, "kind": e.kind, "phase": e.payload.get("phase"), "candidate_id": e.candidate_id, "verdict": e.verdict, "entry_sha256": e.entry_sha256, "prev_sha256": e.prev_sha256, "recorded_at": e.recorded_at, "stats": e.payload.get("stats"), "lord": e.payload.get("lord") })).collect();
    ok_json(
        json!({ "workspace_id": ws, "family_id": fam, "chain_verified": true, "entry_count": entries.len(), "entries": entries }),
    )
}

#[derive(Deserialize)]
struct FreezePromotionReq {
    workspace_id: Option<String>,
    package_id: Option<String>,
    strategy_id: String,
    indicator_spec_hashes: Vec<String>,
    proof_bundle: ProofBundle,
    strategy_code_sha256: Option<String>,
    config_sha256: Option<String>,
}

async fn freeze_promotion(State(st): St, h: HeaderMap, Json(b): Json<FreezePromotionReq>) -> JRes {
    let _ = st.require_auth(&h)?;
    let ws = parse_ws(b.workspace_id.as_deref(), st.config.workspace_id)?;
    let sid = vtext("strategy_id", &b.strategy_id, 128)?;
    let pb = &b.proof_bundle;
    verify_proof_bundle(pb, &st.gate_verifying_key(), &st.judge_verifying_key())
        .map_err(|e| fob(format!("ProofBundle verification failed: {e}")))?;
    chk_fob(
        pb.workspace_id == ws && pb.verdict == TrialVerdict::Survivor,
        "ProofBundle must match workspace and be SURVIVOR",
    )?;
    let vsha = pb.ledger_tail_sha256.clone();
    let pq = "SELECT metadata_json FROM lineage_edges WHERE workspace_id = $1 AND src_kind = 'trial' AND src_id = $2 AND dst_kind = 'trial' AND dst_id = $3 AND relation = 'trial_provenance'";
    let prov_row: Option<(SqlJson<Value>,)> =
        ws_opt!(&st.store, pq, ws, &vsha, &pb.candidate_trial_id);
    let (SqlJson(prov),) = prov_row.ok_or_else(|| conf("verdict missing trial provenance"))?;
    verify_provenance(&st.judge_verifying_key(), &prov)?;
    let (auth_sid, auth_csha, auth_cfg, auth_req, auth_basis) = (
        jstr(&prov, "strategy_id").unwrap_or(""),
        jstr(&prov, "strategy_code_sha256").unwrap_or(""),
        jstr(&prov, "config_sha256").unwrap_or(""),
        jstr(&prov, "bt_request_sha256").unwrap_or(""),
        jstr(&prov, "basis_mode").unwrap_or(""),
    );
    chk_bad(
        prov.get("inline_unregistered") != Some(&Value::Bool(true)),
        "inline DSL cannot freeze",
    )?;
    let auth_inc_shas = jstr_vec(&prov, "incumbent_package_shas");
    let auth_inc_set: BTreeSet<String> = auth_inc_shas.iter().cloned().collect();
    chk_conf(
        matches!(
            auth_basis,
            "bootstrap_empty_active_portfolio" | "active_portfolio_incumbents"
        ),
        &format!("basis_mode `{auth_basis}` cannot freeze"),
    )?;
    chk_conf(
        (auth_basis == "bootstrap_empty_active_portfolio") == auth_inc_set.is_empty(),
        "incumbent basis metadata inconsistent",
    )?;
    let ch = chain_of(&st, ws, &pb.family_id).await?;
    let has_v = ch
        .iter()
        .any(|e| e.entry_sha256 == vsha && e.verdict.as_deref() == Some("SURVIVOR"));
    let has_bt = find_bt_result(&ch, &pb.candidate_trial_id)
        .is_some_and(|e| jstr(&e.payload, "request_sha256") == Some(auth_req));
    chk_conf(has_v && has_bt, "ledger verdict/bt_result mismatch")?;
    chk_conf(sid == auth_sid, "strategy_id mismatch trial")?;
    let auth_ih = jstr_vec(&prov, "indicator_hashes");
    let mut seen = BTreeSet::new();
    for ih in &b.indicator_spec_hashes {
        chk_bad(is_sha256_hex(ih), "invalid indicator_spec_hash")?;
        chk_bad(seen.insert(ih.clone()), "duplicate indicator_spec_hash")?;
    }
    chk_conf(
        seen == auth_ih.iter().cloned().collect(),
        "indicator_spec_hashes mismatch",
    )?;
    for ih in &auth_ih {
        let (_, _, lsid) = find_spec(&st, ws, ih)
            .await?
            .ok_or_else(|| nf("indicator not found"))?;
        if let Some(u) = lsid {
            chk_conf(
                format!("nl-session-{u}") == pb.family_id,
                "indicator session mismatch",
            )?;
        }
    }
    if let Some(ref c) = b.strategy_code_sha256 {
        chk_conf(
            is_sha256_hex(c) && c == auth_csha,
            "strategy_code_sha256 mismatch",
        )?;
    }
    if let Some(ref c) = b.config_sha256 {
        chk_conf(is_sha256_hex(c) && c == auth_cfg, "config_sha256 mismatch")?;
    }
    let (csha, cfgsha, ih) = (auth_csha.to_owned(), auth_cfg.to_owned(), auth_ih);
    let pid = match b.package_id.as_deref() {
        Some(p) => vtext("package_id", p, 128)?.to_owned(),
        None => format!("pkg-{sid}-{}", &vsha[..12]),
    };
    let orth_basis = json!({ "basis_mode": auth_basis, "incumbent_package_shas": auth_inc_shas });
    let payload = json!({ "schema": "qdp-promotion-package-v1", "workspace_id": ws, "package_id": pid, "strategy_id": sid, "family_id": pb.family_id, "candidate_id": pb.candidate_id, "candidate_trial_id": pb.candidate_trial_id, "strategy_code_sha256": csha, "config_sha256": cfgsha, "indicator_hashes": ih, "orthogonal_basis": orth_basis, "trial_verdict_sha256": vsha, "proof_bundle": pb });
    let canon = canonical_json_string(&payload).int()?;
    let psha = sha256_hex(canon.as_bytes());
    let ih_json = json!(ih);
    let lk = format!("qdp.promo:{ws}");
    let stored_stage: String = retry_write_tx!(
        &st.store,
        &lk,
        "concurrent freeze conflict",
        |tx, c| {
            let q1 = "SELECT lifecycle_stage FROM promotion_packages WHERE package_sha256 = $1";
            if let Some((stage,)) = tx_opt!(tx, q1, &psha) {
                tx.commit().await?;
                return Ok(Ok(stage));
            }
            let q2 = "SELECT package_sha256 FROM promotion_packages WHERE package_id = $1";
            let ex2: Option<(String,)> = tx_opt!(tx, q2, &pid);
            if let Some((other,)) = ex2 {
                tx.commit().await?;
                return if other.trim() == psha {
                    Ok(Ok("frozen".into()))
                } else {
                    Ok(Err(conf(format!("package_id `{pid}` conflict"))))
                };
            }
            let aq = "SELECT package_sha256 FROM promotion_packages WHERE workspace_id = $1 AND lifecycle_stage IN ('frozen','paper_sim','paper_venue','gate2_pending','live')";
            let arows: Vec<(String,)> = sqlx::query_as(aq)
                .bind(c::uid(ws))
                .fetch_all(&mut *tx)
                .await?;
            let cur_active: BTreeSet<String> =
                arows.into_iter().map(|(s,)| s.trim().to_owned()).collect();
            if !cur_active.is_subset(&auth_inc_set) {
                tx.commit().await?;
                return Ok(Err(conf(
                    "active portfolio changed since verdict; re-adjudicate against current incumbents",
                )));
            }
            let iq = "INSERT INTO promotion_packages (package_sha256, workspace_id, package_id, strategy_id, strategy_code_sha256, config_sha256, indicator_hashes_json, trial_verdict_sha256, lifecycle_stage, offline_ed25519_sig, package_payload_json) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,'frozen',NULL,$9)";
            tx_exec!(
                tx,
                iq,
                &psha,
                c::uid(ws),
                &pid,
                sid,
                &csha,
                &cfgsha,
                SqlJson(&ih_json),
                &vsha,
                SqlJson(&payload)
            );
            tx.commit().await?;
            Ok(Ok("frozen".into()))
        }
    );
    let em = json!({ "package_id": pid, "strategy_id": sid, "basis_mode": auth_basis });
    record_edge(
        &st,
        ws,
        ("trial", &vsha, "promotion", &psha),
        "promoted_to",
        Some(pid.clone()),
        em,
    )
    .await?;
    ok_json(
        json!({ "package_sha256": psha, "package_id": pid, "strategy_id": sid, "strategy_code_sha256": csha, "config_sha256": cfgsha, "indicator_hashes": ih, "orthogonal_basis": orth_basis, "trial_verdict_sha256": vsha, "lifecycle_stage": stored_stage, "proof_verified": true, "signing_domain": "qdp.promotion_package.v1:", "signing_payload_canonical": canon, "trust_anchors": st.anchors(), "proof_bundle": pb }),
    )
}

async fn list_promotions(State(st): St, h: HeaderMap) -> JRes {
    let _ = st.require_auth(&h)?;
    let (ws, mut pkgs) = (st.config.workspace_id, Vec::new());
    let q = "SELECT package_sha256, package_id, strategy_id, strategy_code_sha256, config_sha256, indicator_hashes_json, trial_verdict_sha256, lifecycle_stage, offline_ed25519_sig, package_payload_json, created_at FROM promotion_packages WHERE workspace_id = $1 ORDER BY created_at DESC";
    with_backend!(&st.store, |p, c| {
        for r in sqlx::query(q).bind(c::uid(ws)).fetch_all(p).await.int()? {
            let sha: String = r.try_get(0).int()?;
            let csha: String = r.try_get(3).int()?;
            let cfg: String = r.try_get(4).int()?;
            let ih: SqlJson<Value> = r.try_get(5).int()?;
            let vsha: String = r.try_get(6).int()?;
            let pay: SqlJson<Value> = r.try_get(9).int()?;
            let ts: c::Ts = r.try_get(10).int()?;
            pkgs.push(json!({ "package_sha256": sha.trim(), "package_id": r.try_get::<String, _>(1).int()?, "strategy_id": r.try_get::<String, _>(2).int()?, "strategy_code_sha256": csha.trim(), "config_sha256": cfg.trim(), "indicator_hashes": ih.0, "orthogonal_basis": pay.0.get("orthogonal_basis"), "trial_verdict_sha256": vsha.trim(), "lifecycle_stage": r.try_get::<String, _>(7).int()?, "offline_ed25519_sig": r.try_get::<Option<String>, _>(8).int()?, "signing_domain": "qdp.promotion_package.v1:", "signing_payload_canonical": canonical_json_string(&pay.0).int()?, "proof_bundle": pay.0.get("proof_bundle"), "created_at_us": c::from_ts(ts).int()?.0 }));
        }
    });
    ok_json(json!({ "workspace_id": ws, "packages": pkgs, "trust_anchors": st.anchors() }))
}

#[derive(Deserialize)]
pub(crate) struct VerifyProofReq {
    pub proof_bundle: ProofBundle,
    pub gate_verifying_key_hex: Option<String>,
    pub judge_verifying_key_hex: Option<String>,
}

fn extract_vk(raw: Option<&str>, lbl: &str, fb: VerifyingKey) -> Res<VerifyingKey> {
    let Some(s) = raw else { return Ok(fb) };
    let b = hex::decode(s.trim()).map_err(|_| bad(format!("invalid `{lbl}`")))?;
    let a: [u8; 32] = b.try_into().map_err(|_| bad(format!("`{lbl}` len")))?;
    VerifyingKey::from_bytes(&a).map_err(|_| bad(format!("invalid `{lbl}`")))
}

pub(crate) fn verify_proof_payload(st: &QuantLabState, body: VerifyProofReq) -> Res<Value> {
    let gvk = extract_vk(
        body.gate_verifying_key_hex.as_deref(),
        "gate_vk",
        st.gate_verifying_key(),
    )?;
    let jvk = extract_vk(
        body.judge_verifying_key_hex.as_deref(),
        "judge_vk",
        st.judge_verifying_key(),
    )?;
    let b = &body.proof_bundle;
    match verify_proof_bundle(b, &gvk, &jvk) {
        Ok(()) => Ok(
            json!({ "valid": true, "verdict": b.verdict, "family_id": b.family_id, "candidate_id": b.candidate_id, "candidate_trial_id": b.candidate_trial_id, "ledger_head_sha256": b.ledger_head_sha256, "ledger_tail_sha256": b.ledger_tail_sha256, "chain_len": b.ledger_chain.len(), "receipts_count": b.receipts.len() }),
        ),
        Err(e) => Ok(
            json!({ "valid": false, "verdict": b.verdict, "family_id": b.family_id, "candidate_id": b.candidate_id, "error": e.to_string() }),
        ),
    }
}

async fn verify_proof_http(State(st): St, h: HeaderMap, Json(b): Json<VerifyProofReq>) -> JRes {
    let _ = st.require_auth(&h)?;
    ok_json(verify_proof_payload(&st, b)?)
}
