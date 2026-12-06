//! `/ext/quant-lab` (`quant-suite` feature): guarded SQL & K-line workbench with physical holdout
//! masking, `Causal-IR v2` `draft / register / promote` studio, `qdp-bt` + `qdp-trial-judge`
//! Cleanroom backtest & `LORD++ / DSR / BigRational` adjudication, and frozen `PromotionPackage`
//! persistence (`migrations/quant_apps`).

use arrow::array::{
    Array, Float64Array, Int64Array, RecordBatch, StringArray, TimestampMicrosecondArray,
};
use arrow::datatypes::{DataType as DT, TimeUnit};
use arrow::util::display::{ArrayFormatter, FormatOptions};
use async_trait::async_trait;
use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use ed25519_dalek::{SigningKey, VerifyingKey};
use futures::TryStreamExt;
use qdp_access::{
    AccessError, AccessGateway, AccessRequestContext, AttestedBar, HoldoutUnlockToken,
    ReadReceiptV2, canonical_json_string, is_sha256_hex, sha256_hex,
};
use qdp_api::{ExtensionHealth, RouteExtension};
use qdp_bt::{
    AssetMode, BacktestConfig, BacktestEngine, BacktestError, BacktestRequest, InstrumentSpec,
    MarginTier, MarketTick, ReceiptEnvelope, SleeveTarget,
};
use qdp_catalog::iceberg::spec::TableMetadata;
use qdp_catalog::{
    AccessClass, CatalogError, CatalogStore, MigrationSet, ObjectStoreResolver, TableOwner,
    with_backend,
};
use qdp_causal_ir::compiler::IrOp;
use qdp_causal_ir::{
    AuditMode, CausalCatalog, CompileError, CompiledIrIndicator, DiagnosticCode, ThreeAxisAuditor,
    compile as compile_ir, synth_bars_on,
};
use qdp_core::{ClosedBar, ClosedBarInput, InstrumentId, LicenseClass, TimestampUs};
use qdp_indicators::{
    CtxProvider, FieldKind, FieldValue, Indicator, MIN_EQUIVALENCE_BARS, NoAsOf,
    check_checkpoint_equivalence, erase, random_split_pairs,
};
use qdp_trial_judge::{
    CandidateEvaluationInput, JudgeConfig, JudgeError, LORD_CONTROLLER_FAMILY_ID, LordPlusPlus,
    ProofBundle, ReceiptAttestation, TrialJudge, TrialVerdict, verify_proof_bundle,
};
use serde::Deserialize;
use serde_json::{Map, Value, json};
use sqlx::types::Json as SqlJson;
use std::collections::{BTreeMap, BTreeSet};
use std::str::FromStr;
use std::sync::Arc;
use std::time::Instant;
use uuid::Uuid;

pub const QUANT_LAB_EXTENSION_NAME: &str = "qdp-quant-lab";
pub const QUANT_LAB_PREFIX: &str = "/ext/quant-lab";
pub const MAX_DSL_BYTES: usize = 16_384;
pub const MAX_SQL_BYTES: usize = 16_384;
const HOLDOUT_PAD_SLOTS: usize = 16;

pub static QUANT_APPS_MIGRATIONS: MigrationSet = MigrationSet {
    ledger: "_qdp_quant_apps_migrations",
    postgres: sqlx::migrate!("../../migrations/quant_apps/postgres"),
    sqlite: sqlx::migrate!("../../migrations/quant_apps/sqlite"),
};

macro_rules! sql_all {
    ($s:expr, $q:expr $(, $b:expr)*) => {
        with_backend!($s, |p| { sqlx::query_as($q) $(.bind($b))* .fetch_all(p).await.map_err(LabError::internal)? })
    };
}
macro_rules! sql_opt {
    ($s:expr, $q:expr $(, $b:expr)*) => {
        with_backend!($s, |p| { sqlx::query_as($q) $(.bind($b))* .fetch_optional(p).await.map_err(LabError::internal)? })
    };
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
fn req(ok: bool, e: impl FnOnce() -> LabError) -> Result<(), LabError> {
    if ok { Ok(()) } else { Err(e()) }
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
            (
                st,
                Json(json!({ "error": { "code": st.as_u16(), "type": ty, "message": msg } })),
            )
                .into_response()
        };
        match self {
            Self::CausalCompile(e) => (StatusCode::BAD_REQUEST, Json(json!({ "error": { "code": 400, "type": "CausalCompileError", "diagnostic_code": e.code_str(), "span": e.span, "message": e.message, "remediation": compile_hint(e.code) } }))).into_response(),
            Self::CausalAudit(m) => mk(StatusCode::BAD_REQUEST, "CausalAuditError", m),
            Self::BadRequest(m) => mk(StatusCode::BAD_REQUEST, "BadRequest", m),
            Self::Unauthorized(m) => mk(StatusCode::UNAUTHORIZED, "Unauthorized", m),
            Self::Forbidden(m) => mk(StatusCode::FORBIDDEN, "Forbidden", m),
            Self::NotFound(m) => mk(StatusCode::NOT_FOUND, "NotFound", m),
            Self::Internal => mk(StatusCode::INTERNAL_SERVER_ERROR, "InternalServerError", "Internal quant lab error.".into()),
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
    pub default_principal: String,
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
            default_principal: "local-researcher".into(),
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

#[derive(Clone)]
pub struct QuantLabState {
    pub(crate) store: CatalogStore,
    pub(crate) resolver: ObjectStoreResolver,
    pub(crate) gateway: AccessGateway,
    pub(crate) config: QuantLabConfig,
    pub(crate) audit_sem: Arc<tokio::sync::Semaphore>,
}

impl QuantLabState {
    pub fn new(
        store: CatalogStore,
        resolver: ObjectStoreResolver,
        gateway: AccessGateway,
        config: QuantLabConfig,
    ) -> Self {
        Self {
            store,
            resolver,
            gateway,
            config,
            audit_sem: Arc::new(tokio::sync::Semaphore::new(4)),
        }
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
        json!({ "gate_verifying_key_hex": hex::encode(self.gate_verifying_key().to_bytes()), "judge_verifying_key_hex": hex::encode(self.judge_verifying_key().to_bytes()) })
    }
    fn auth_opt(&self, h: &HeaderMap) -> Result<Option<String>, LabError> {
        let Some(raw) = h.get(axum::http::header::AUTHORIZATION) else {
            return Ok(None);
        };
        let ua = || LabError::Unauthorized("Authentication required".into());
        let v = raw.to_str().map_err(|_| ua())?;
        let tok = v
            .strip_prefix("Bearer ")
            .or_else(|| v.strip_prefix("bearer "))
            .map(str::trim)
            .filter(|t| !t.is_empty())
            .ok_or_else(ua)?;
        self.gateway
            .authenticate_bearer(tok)
            .map(Some)
            .map_err(|_| ua())
    }
    fn principal(&self, auth: Option<&str>) -> String {
        auth.map_or_else(|| self.config.default_principal.clone(), str::to_owned)
    }
    fn cutoff(&self, r: Option<i64>) -> Option<i64> {
        self.config
            .holdout_cutoff_us
            .map_or(r, |h| Some(r.map_or(h, |x| h.min(x))))
    }
    fn parse_fqn(&self, raw: &str) -> Result<(String, String), LabError> {
        let ps: Vec<&str> = vtext("table_fqn", raw, 256)?.split('.').collect();
        req(
            ps.len() >= 2
                && ps.iter().all(|p| {
                    !p.is_empty()
                        && p.bytes()
                            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'))
                }),
            || bad("invalid table_fqn"),
        )?;
        let n = ps.len() - 1;
        let ns = match ps.len() {
            2 => ps[0].to_owned(),
            _ if ps[0] == self.config.catalog_name => ps[1..n].join("."),
            _ => ps[..n].join("."),
        };
        Ok((ns, ps[n].to_owned()))
    }
    async fn owners(&self) -> Result<BTreeMap<String, TableOwner>, LabError> {
        let rows: Vec<(String, String, String, String, String)> = sql_all!(
            &self.store,
            "SELECT table_fqn, table_owner, access_class, pit_time_col, license_class FROM catalog_table_owners"
        );
        rows.into_iter()
            .map(|(f, o, a, pit, l)| {
                Ok((
                    f.clone(),
                    TableOwner {
                        table_fqn: f,
                        table_owner: o,
                        pit_time_col: pit,
                        access_class: AccessClass::from_str(&a).map_err(LabError::internal)?,
                        license_class: LicenseClass::from_str(&l).map_err(LabError::internal)?,
                    },
                ))
            })
            .collect()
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
        matches!(
            o.map(|x| x.access_class),
            Some(AccessClass::Open | AccessClass::Metered)
        ) || (auth && o.map(|x| x.access_class) == Some(AccessClass::Protected))
    }
    async fn resolve_table(&self, raw: &str, auth: bool) -> Result<(String, String), LabError> {
        let (ns, name) = self.parse_fqn(raw)?;
        let map = self.owners().await?;
        let o = self
            .owner_of(&map, &ns, &name)
            .filter(|o| Self::visible(Some(o), auth))
            .ok_or_else(|| nf(format!("Table not found: {raw}")))?;
        Ok((
            format!("{}.{ns}.{name}", self.config.catalog_name),
            o.pit_time_col.clone(),
        ))
    }
}

pub struct QuantLabExtension {
    state: QuantLabState,
    prefix: String,
}
impl QuantLabExtension {
    pub fn new(state: QuantLabState) -> Self {
        Self {
            state,
            prefix: QUANT_LAB_PREFIX.to_owned(),
        }
    }
    pub fn state(&self) -> &QuantLabState {
        &self.state
    }
    pub async fn ensure_quant_apps_schema(&self) -> Result<(), CatalogError> {
        self.state.ensure_quant_apps_schema().await
    }
}

#[async_trait]
impl RouteExtension for QuantLabExtension {
    fn name(&self) -> &str {
        QUANT_LAB_EXTENSION_NAME
    }
    fn prefix(&self) -> &str {
        &self.prefix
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
            .with_state(self.state.clone())
    }
    async fn health_check(&self) -> ExtensionHealth {
        let ok = with_backend!(&self.state.store, |p| {
            sqlx::query_scalar::<_, i32>("SELECT 1")
                .fetch_one(p)
                .await
                .is_ok()
        });
        ExtensionHealth {
            healthy: ok,
            detail: Some(
                if ok {
                    "quant-ide-lab ready"
                } else {
                    "quant-ide-lab db probe failed"
                }
                .into(),
            ),
        }
    }
}

fn vtext<'a>(f: &str, raw: &'a str, max: usize) -> Result<&'a str, LabError> {
    let t = raw.trim();
    (!t.is_empty() && t.len() <= max && !t.chars().any(char::is_control))
        .then_some(t)
        .ok_or_else(|| bad(format!("invalid `{f}`")))
}
fn vcode<'a>(f: &str, raw: &'a str, max: usize) -> Result<&'a str, LabError> {
    let t = raw.trim();
    (!t.is_empty()
        && t.len() <= max
        && !t
            .chars()
            .any(|c| c.is_control() && !matches!(c, '\n' | '\r' | '\t')))
    .then_some(t)
    .ok_or_else(|| bad(format!("invalid `{f}`")))
}
fn vsymbol(raw: &str) -> Result<&str, LabError> {
    let t = raw.trim();
    (!t.is_empty()
        && t.len() <= 64
        && t.bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b':' | b'/')))
    .then_some(t)
    .ok_or_else(|| bad("invalid `symbol`"))
}
fn vlimit(raw: Option<usize>, def: usize) -> Result<usize, LabError> {
    let n = raw.unwrap_or(def);
    (1..=1_000)
        .contains(&n)
        .then_some(n)
        .ok_or_else(|| bad("limit 1..=1000"))
}
fn parse_ws(raw: Option<&str>, fb: Uuid) -> Result<Uuid, LabError> {
    raw.map(str::trim)
        .filter(|s| !s.is_empty())
        .map_or(Ok(fb), |s| {
            Uuid::parse_str(s).map_err(|_| bad("invalid `workspace_id`"))
        })
}
pub(crate) fn resolve_session_family(
    nl_sid: Option<&str>,
    fam_in: Option<&str>,
) -> Result<(Option<Uuid>, String), LabError> {
    let sess = nl_sid
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|s| Uuid::parse_str(s).map_err(|_| bad("invalid `nl_session_id` UUID")))
        .transpose()?;
    if let Some(sid) = sess {
        let bound = format!("nl-session-{sid}");
        req(
            fam_in
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .is_none_or(|e| e == bound),
            || bad(format!("`nl_session_id` is immutably bound to `{bound}`")),
        )?;
        return Ok((Some(sid), bound));
    }
    let fam = vtext("family_id", fam_in.unwrap_or("default-research"), 128)?;
    req(fam != LORD_CONTROLLER_FAMILY_ID, || {
        bad("reserved family_id")
    })?;
    Ok((None, fam.to_owned()))
}
fn rcpt_json(r: &ReadReceiptV2, vk: &VerifyingKey) -> Value {
    json!({ "seq": r.seq, "ledger_entry_sha256": r.ledger_entry_sha256, "family_id": r.claim.family_id, "principal": r.claim.principal, "effective_cutoff_us": r.claim.effective_cutoff_us, "holdout_unlocked": r.claim.holdout_unlocked, "holdout_rows_exposed": r.claim.holdout_rows_exposed, "files_digest": r.claim.files_digest, "table_fqns": r.claim.table_fqns, "issued_at_us": r.claim.issued_at_us, "expires_at_us": r.claim.expires_at_us, "signature_hex": r.signature_hex, "verified": r.verify_offline(vk).is_ok() })
}

async fn ide_catalog(
    State(st): State<QuantLabState>,
    h: HeaderMap,
) -> Result<Json<Value>, LabError> {
    let auth = st.auth_opt(&h)?.is_some();
    let owners = st.owners().await?;
    let rows: Vec<(String, String, String)> = sql_all!(
        &st.store,
        "SELECT table_namespace, table_name, metadata_location FROM iceberg_tables WHERE catalog_name=$1 AND metadata_location IS NOT NULL AND TRIM(metadata_location)<>'' AND (iceberg_type IS NULL OR UPPER(iceberg_type)='TABLE') ORDER BY 1, 2",
        &st.config.catalog_name
    );
    let mut tables = Vec::new();
    for (ns, name, loc) in rows {
        let Some(o) = st
            .owner_of(&owners, &ns, &name)
            .filter(|o| QuantLabState::visible(Some(o), auth))
        else {
            continue;
        };
        let (schema, snap) = match st.resolver.read_bytes(&loc).await.ok().and_then(|b| serde_json::from_slice::<TableMetadata>(&b).ok()) {
            Some(m) => (m.current_schema().as_struct().fields().iter().map(|f| json!({ "name": f.name, "field_type": f.field_type.to_string(), "required": f.required, "is_pit": f.name == o.pit_time_col })).collect(), m.current_snapshot_id().map(|s| s.to_string())),
            None => (Vec::new(), None),
        };
        tables.push(json!({ "table_fqn": format!("{}.{ns}.{name}", st.config.catalog_name), "namespace": ns, "table_name": name, "access_class": o.access_class.as_str(), "license_class": o.license_class.as_str(), "pit_time_col": o.pit_time_col, "current_snapshot_id": snap, "schema": schema }));
    }
    Ok(Json(
        json!({ "catalog_name": st.config.catalog_name, "workspace_id": st.config.workspace_id, "authenticated": auth, "holdout_cutoff_us": st.config.holdout_cutoff_us, "tables": tables, "indicators": query_indicator_rows(&st, st.config.workspace_id).await? }),
    ))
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

async fn sql_execute(
    State(st): State<QuantLabState>,
    h: HeaderMap,
    Json(b): Json<SqlExecReq>,
) -> Result<Json<Value>, LabError> {
    let t0 = Instant::now();
    let who = st.auth_opt(&h)?;
    let (sql, lim, ws) = (
        vcode("sql", &b.sql, MAX_SQL_BYTES)?,
        vlimit(b.limit, 100)?,
        parse_ws(b.workspace_id.as_deref(), st.config.workspace_id)?,
    );
    let (nl_sid, fam) = resolve_session_family(b.nl_session_id.as_deref(), b.family_id.as_deref())?;
    let mut ctx = AccessRequestContext::new(st.principal(who.as_deref()), ws, &fam);
    ctx.as_of_cutoff_us = st.cutoff(b.as_of_cutoff_us);
    if let Some(tok) = b
        .unlock_token
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        ctx.unlock_token = Some(HoldoutUnlockToken::from_b64(tok).map_err(LabError::from_access)?);
    }
    let (rcpt, mut stream) = st
        .gateway
        .query_stream(&ctx, sql)
        .await
        .map_err(LabError::from_access)?;
    let cols: Vec<String> = stream
        .schema()
        .fields()
        .iter()
        .map(|f| f.name().clone())
        .collect();
    let (mut rows, mut trunc, opts) = (Vec::new(), false, FormatOptions::default());
    while let Some(res) = stream.try_next().await.transpose() {
        let batch = res.map_err(|e| LabError::from_access(AccessError::from_df(e)))?;
        let fmts: Vec<_> = batch
            .columns()
            .iter()
            .map(|c| ArrayFormatter::try_new(c.as_ref(), &opts))
            .collect::<Result<_, _>>()
            .map_err(LabError::internal)?;
        for r in 0..batch.num_rows() {
            if rows.len() >= lim {
                trunc = true;
                break;
            }
            rows.push(Value::Object(
                cols.iter()
                    .enumerate()
                    .map(|(c, n)| {
                        (
                            n.clone(),
                            if batch.column(c).is_null(r) {
                                Value::Null
                            } else {
                                Value::String(fmts[c].value(r).to_string())
                            },
                        )
                    })
                    .collect(),
            ));
        }
        if trunc {
            break;
        }
    }
    Ok(Json(
        json!({ "workspace_id": ws, "family_id": fam, "nl_session_id": nl_sid, "columns": cols, "row_count": rows.len(), "rows": rows, "truncated": trunc, "elapsed_ms": t0.elapsed().as_secs_f64() * 1_000.0, "holdout_cutoff_us": rcpt.claim.effective_cutoff_us.or(st.config.holdout_cutoff_us), "receipt": rcpt_json(&rcpt, &st.gate_verifying_key()) }),
    ))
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
struct LoadedWindow {
    table_fqn: String,
    pit_time_col: String,
    bars: Vec<ClosedBar>,
    masked_ts: Vec<i64>,
    cutoff_us: Option<i64>,
    receipt: ReadReceiptV2,
}

fn col_f64(b: &RecordBatch, ns: &[&str], r: usize) -> Option<f64> {
    ns.iter().find_map(|n| {
        let a = b.column(b.schema().index_of(n).ok()?);
        (!a.is_null(r))
            .then(|| {
                a.as_any()
                    .downcast_ref::<Float64Array>()
                    .map(|x| x.value(r))
            })
            .flatten()
            .filter(|v| v.is_finite())
    })
}
fn col_ts(b: &RecordBatch, ns: &[&str], r: usize) -> Option<i64> {
    for n in ns {
        let Ok(i) = b.schema().index_of(n) else {
            continue;
        };
        let a = b.column(i);
        if a.is_null(r) {
            continue;
        }
        if let Some(v) = a.as_any().downcast_ref::<Int64Array>() {
            return Some(v.value(r));
        }
        if let Ok(c) = arrow::compute::cast(a, &DT::Timestamp(TimeUnit::Microsecond, None))
            && let Some(v) = c.as_any().downcast_ref::<TimestampMicrosecondArray>()
        {
            return Some(v.value(r));
        }
    }
    None
}
fn mk_bar(
    id: InstrumentId,
    t: (i64, i64, i64),
    o: [f64; 5],
    mf: (Option<f64>, Option<f64>),
) -> Option<ClosedBar> {
    ClosedBar::try_new(ClosedBarInput {
        instrument_id: id,
        open_time: TimestampUs(t.0),
        close_time: TimestampUs(t.1),
        available_at: TimestampUs(t.2),
        open: o[0],
        high: o[1],
        low: o[2],
        close: o[3],
        volume: o[4],
        turnover: Some(o[3] * o[4]),
        mark_close: mf.0,
        funding_rate: mf.1,
    })
    .ok()
}

async fn load_window(
    st: &QuantLabState,
    auth: Option<&str>,
    fam: &str,
    fqn_in: &str,
    sym_in: &str,
    lim: usize,
    cut_in: Option<i64>,
) -> Result<LoadedWindow, LabError> {
    let sym = vsymbol(sym_in)?;
    let (fqn, pit) = st.resolve_table(fqn_in, auth.is_some()).await?;
    let cutoff = st.cutoff(cut_in);
    let mut ctx = AccessRequestContext::new(st.principal(auth), st.config.workspace_id, fam);
    ctx.as_of_cutoff_us = cutoff;
    let (rcpt, mut stream) = st
        .gateway
        .query_stream(
            &ctx,
            &format!("SELECT * FROM {fqn} WHERE symbol = '{sym}' ORDER BY {pit} DESC LIMIT {lim}"),
        )
        .await
        .map_err(LabError::from_access)?;
    let eff = rcpt.claim.effective_cutoff_us.or(cutoff);
    let (inst, mut raw) = (
        InstrumentId::from_canonical_key(&format!("QDP:{sym}")),
        Vec::new(),
    );
    while let Some(res) = stream.try_next().await.transpose() {
        let b = res.map_err(|e| LabError::from_access(AccessError::from_df(e)))?;
        let sc = b.schema().index_of("symbol").ok();
        for r in 0..b.num_rows() {
            if sc
                .and_then(|i| b.column(i).as_any().downcast_ref::<StringArray>())
                .is_some_and(|a| a.value(r) != sym)
            {
                continue;
            }
            let (Some(ts), Some(cl)) = (
                col_ts(&b, &["timestamp_us", "close_time_us", &pit], r),
                col_f64(&b, &["close", "trade_price"], r),
            ) else {
                continue;
            };
            let (av, op) = (
                col_ts(&b, &[&pit, "available_at"], r).unwrap_or(ts),
                col_f64(&b, &["open"], r).unwrap_or(cl),
            );
            let (hi, lo) = (
                col_f64(&b, &["high", "trade_high"], r)
                    .unwrap_or(op.max(cl))
                    .max(op.max(cl)),
                col_f64(&b, &["low", "trade_low"], r)
                    .unwrap_or(op.min(cl))
                    .min(op.min(cl)),
            );
            raw.push((
                ts,
                av,
                [
                    op,
                    hi,
                    lo,
                    cl,
                    col_f64(&b, &["volume"], r).unwrap_or(0.0).max(0.0),
                ],
                (
                    col_f64(&b, &["mark_close", "mark_price"], r),
                    col_f64(&b, &["funding_rate"], r),
                ),
            ));
        }
    }
    raw.sort_by_key(|r| r.0);
    let (mut vis, mut masked) = (Vec::new(), Vec::new());
    for row in raw {
        if eff.is_some_and(|c| row.0 > c || row.1 > c) {
            masked.push(row.0);
        } else {
            vis.push(row);
        }
    }
    if vis.len() > lim {
        vis.drain(0..(vis.len() - lim));
    }
    let step = vis
        .windows(2)
        .last()
        .map_or(3_600_000_000, |w| (w[1].0 - w[0].0).max(60_000_000));
    let bars: Vec<ClosedBar> = vis
        .into_iter()
        .filter_map(|(ts, av, o, mf)| mk_bar(inst, (ts.saturating_sub(step), ts, av), o, mf))
        .collect();
    if let Some(cut) = eff
        && masked.is_empty()
        && !bars.is_empty()
    {
        let s = bars.last().map_or(cut, |b| b.close_time.0.max(cut));
        masked.extend(
            (1..=HOLDOUT_PAD_SLOTS).map(|i| s.saturating_add(step.saturating_mul(i as i64))),
        );
    }
    Ok(LoadedWindow {
        table_fqn: fqn,
        pit_time_col: pit,
        bars,
        masked_ts: masked,
        cutoff_us: eff,
        receipt: rcpt,
    })
}

async fn market_candles(
    State(st): State<QuantLabState>,
    h: HeaderMap,
    Query(q): Query<CandlesQuery>,
) -> Result<Json<Value>, LabError> {
    let who = st.auth_opt(&h)?;
    let (_, fam) = resolve_session_family(q.nl_session_id.as_deref(), q.family_id.as_deref())?;
    let w = load_window(
        &st,
        who.as_deref(),
        &fam,
        &q.table_fqn,
        &q.symbol,
        vlimit(q.limit, 240)?,
        q.as_of_cutoff_us,
    )
    .await?;
    let mut candles: Vec<Value> = w.bars.iter().map(|b| json!({ "timestamp_us": b.close_time.0, "open": b.open, "high": b.high, "low": b.low, "close": b.close, "volume": b.volume, "mark_close": b.mark_close, "funding_rate": b.funding_rate, "holdout_masked": false })).collect();
    let masked_count = w.masked_ts.len();
    candles.extend(w.masked_ts.into_iter().map(|ts| json!({ "timestamp_us": ts, "open": Value::Null, "high": Value::Null, "low": Value::Null, "close": Value::Null, "volume": Value::Null, "mark_close": Value::Null, "funding_rate": Value::Null, "holdout_masked": true })));
    Ok(Json(
        json!({ "table_fqn": w.table_fqn, "symbol": q.symbol.trim(), "pit_time_col": w.pit_time_col, "holdout_cutoff_us": w.cutoff_us, "visible_count": w.bars.len(), "holdout_masked_count": masked_count, "candles": candles, "receipt": rcpt_json(&w.receipt, &st.gate_verifying_key()) }),
    ))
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
fn fk_str(k: FieldKind) -> &'static str {
    match k {
        FieldKind::F64 => "F64",
        FieldKind::I64 => "I64",
        FieldKind::Bool => "Bool",
        FieldKind::Tag => "Tag",
    }
}
fn causal_catalog() -> CausalCatalog {
    let mut cat = CausalCatalog::new();
    for u in ["sp500_pit", "crypto_perp_pit"] {
        let _ = cat.register_pit_universe(qdp_causal_ir::PitUniverseMeta::new(u));
    }
    let _ = cat.register_asof_table(
        qdp_causal_ir::AsOfTableMeta::new("fundamentals", "available_at")
            .with_field("eps", FieldKind::F64)
            .with_field("sector", FieldKind::Tag),
    );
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

async fn indicator_nl_draft(
    State(st): State<QuantLabState>,
    h: HeaderMap,
    Json(b): Json<DraftReq>,
) -> Result<Json<Value>, LabError> {
    let t0 = Instant::now();
    let who = st.auth_opt(&h)?;
    let (dsl, name, lim) = (
        vcode("dsl_source", &b.dsl_source, MAX_DSL_BYTES)?,
        vtext("name", b.name.as_deref().unwrap_or("draft_indicator"), 64)?,
        vlimit(b.limit, 240)?,
    );
    let (nl_sid, fam) = resolve_session_family(b.nl_session_id.as_deref(), None)?;
    let ind = compile_ir(name, dsl, &causal_catalog())?;
    let w = load_window(
        &st,
        who.as_deref(),
        &fam,
        &b.table_fqn,
        &b.symbol,
        lim,
        b.as_of_cutoff_us,
    )
    .await?;
    let f0 = Instant::now();
    let mut ir_st = ind.init_state();
    let mut pts: Vec<Value> = w.bars.iter().map(|bar| {
        let ctx = NoAsOf.ctx_for(bar);
        let vals: Map<String, Value> = ind.update(&mut ir_st, bar, ctx.as_ref()).fields.iter().map(|(k, v)| (k.clone(), fv_json(v))).collect();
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
    Ok(Json(
        json!({ "lifecycle_state": "draft", "indicator_id": name, "spec_hash": sha256_hex(&ind.plan().canonical_bytes()), "nl_session_id": nl_sid, "family_id": fam, "warmup_bars": ind.plan().warmup_bars, "output_fields": fields, "fold_elapsed_ms": fold_ms, "elapsed_ms": t0.elapsed().as_secs_f64() * 1_000.0, "holdout_cutoff_us": w.cutoff_us, "holdout_masked": masked, "points": pts, "receipt": rcpt_json(&w.receipt, &st.gate_verifying_key()) }),
    ))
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

pub(crate) async fn compile_audit_and_maybe_register(
    st: &QuantLabState,
    b: RegisterIndicatorReq,
    persist: bool,
) -> Result<Value, LabError> {
    let (id, dsl, ws) = (
        vtext("indicator_id", &b.indicator_id, 96)?,
        vcode("dsl_source", &b.dsl_source, MAX_DSL_BYTES)?,
        parse_ws(b.workspace_id.as_deref(), st.config.workspace_id)?,
    );
    let (nl_opt, fam) = resolve_session_family(Some(&b.nl_session_id), b.family_id.as_deref())?;
    let sid = nl_opt.ok_or_else(|| bad("missing `nl_session_id`"))?;
    let mode = match b.audit_mode.as_deref().map(str::trim) {
        Some("fast") if !persist => AuditMode::Fast,
        None | Some("" | "full" | "fast") => AuditMode::Full,
        Some(o) => return Err(bad(format!("invalid `audit_mode`: {o}"))),
    };
    let ind = compile_ir(id, dsl, &causal_catalog())?;
    let _permit = st
        .audit_sem
        .clone()
        .acquire_owned()
        .await
        .map_err(LabError::internal)?;
    let ind_for_audit = ind.clone();
    let (aud, cmp) = tokio::task::spawn_blocking(move || -> Result<_, LabError> {
        let aud = ThreeAxisAuditor::default()
            .audit_compiled(&ind_for_audit, mode)
            .map_err(|e| LabError::CausalAudit(e.to_string()))?;
        let ts: Vec<TimestampUs> = (0..MIN_EQUIVALENCE_BARS)
            .map(|i| TimestampUs(1_704_067_200_000_000 + (i as i64) * 86_400_000_000))
            .collect();
        let eq = synth_bars_on(InstrumentId::from_canonical_key("QDP:EQ:CKPT"), &ts, 42);
        let cmp = check_checkpoint_equivalence(
            erase(ind_for_audit).as_ref(),
            &eq,
            &NoAsOf,
            &random_split_pairs(eq.len(), 2, 0xC4EC_0001),
        )
        .map_err(|e| LabError::CausalAudit(format!("checkpoint equivalence: {e}")))?;
        Ok((aud, cmp))
    })
    .await
    .map_err(LabError::internal)??;
    let out_s: Value = json!(
        ind.plan()
            .emits
            .iter()
            .map(|(k, (_, t))| (
                k.clone(),
                json!({ "kind": fk_str(t.value_kind), "warmup_bars": t.warmup_bars })
            ))
            .collect::<BTreeMap<_, _>>()
    );
    let in_s = json!({ "bar_fields": ["open","high","low","close","volume","mark_close","funding_rate"], "universes": ind.plan().universes });
    let ast = json!({ "node_count": ind.plan().nodes.len(), "warmup_bars": ind.plan().warmup_bars, "emits": ind.plan().emits.keys().collect::<Vec<_>>() });
    let aj = json!({ "mode": if mode == AuditMode::Fast { "fast" } else { "full" }, "elapsed_ms": aud.elapsed_ms, "temporal_cutpoints_checked": aud.temporal_cutpoints_checked, "survivorship_instruments_checked": aud.survivorship_instruments_checked, "asof_window_bars_checked": aud.asof_window_bars_checked, "checkpoint_equivalence_passed": true, "checkpoint_bars_compared": cmp, "family_id": fam });
    let sh = sha256_hex(
        format!(
            "qdp.indicator_spec.v1:{ws}:{id}:{}",
            sha256_hex(&ind.plan().canonical_bytes())
        )
        .as_bytes(),
    );
    let (mut ver, mut state) = (1_i32, if persist { "registered" } else { "audited" });
    if persist {
        let mut existing: Option<(i32, String, Option<Uuid>)> = None;
        with_backend!(&st.store, |p, c| {
            type ExRow<U> = (i32, String, Option<U>);
            let row: Option<ExRow<c::Uid>> = sqlx::query_as(
                "SELECT version, lifecycle_state, nl_session_id FROM indicator_specs WHERE spec_hash = $1 AND workspace_id = $2",
            )
            .bind(&sh)
            .bind(c::uid(ws))
            .fetch_optional(p)
            .await
            .map_err(LabError::internal)?;
            if let Some((v, s, ex_sid)) = row {
                let ex_u = ex_sid
                    .map(c::from_uid)
                    .transpose()
                    .map_err(LabError::internal)?;
                existing = Some((v, s, ex_u));
            }
        });
        if let Some((v, s, ex_sid)) = existing {
            if let Some(locked_sid) = ex_sid {
                req(locked_sid == sid, || {
                    fob(format!(
                        "indicator spec_hash is already locked to nl_session_id `{locked_sid}` (family `nl-session-{locked_sid}`); cannot re-register under `{sid}`"
                    ))
                })?;
            }
            ver = v;
            if s == "promoted" {
                state = "promoted";
            }
        } else {
            let mv: Option<i32> = with_backend!(&st.store, |p, c| {
                sqlx::query_scalar("SELECT MAX(version) FROM indicator_specs WHERE workspace_id = $1 AND indicator_id = $2").bind(c::uid(ws)).bind(id).fetch_one(p).await.map_err(LabError::internal)?
            });
            ver = mv.unwrap_or(0) + 1;
            with_backend!(&st.store, |p, c| {
                sqlx::query("INSERT INTO indicator_specs (spec_hash, workspace_id, indicator_id, version, tier, lifecycle_state, nl_session_id, nl_prompt_raw, dsl_source, ast_json, input_schema_json, output_schema_json, warmup_bars, causal_audit_json, target_table) VALUES ($1,$2,$3,$4,'L1_DSL','registered',$5,$6,$7,$8,$9,$10,$11,$12,$13)")
                    .bind(&sh).bind(c::uid(ws)).bind(id).bind(ver).bind(Some(c::uid(sid))).bind(b.nl_prompt_raw.as_deref()).bind(dsl).bind(SqlJson(&ast)).bind(SqlJson(&in_s)).bind(SqlJson(&out_s)).bind(ind.plan().warmup_bars as i32).bind(SqlJson(&aj)).bind("feature.custom_indicators_long").execute(p).await.map_err(LabError::internal)?;
            });
        }
    }
    Ok(
        json!({ "spec_hash": sh, "workspace_id": ws, "indicator_id": id, "version": ver, "tier": "L1_DSL", "lifecycle_state": state, "nl_session_id": sid, "family_id": fam, "warmup_bars": ind.plan().warmup_bars, "output_schema": out_s, "causal_audit": aj, "target_table": persist.then_some("feature.custom_indicators_long") }),
    )
}

async fn indicator_register(
    State(st): State<QuantLabState>,
    h: HeaderMap,
    Json(b): Json<RegisterIndicatorReq>,
) -> Result<Json<Value>, LabError> {
    let _ = st.auth_opt(&h)?;
    Ok(Json(compile_audit_and_maybe_register(&st, b, true).await?))
}

#[derive(Deserialize)]
struct PromoteReq {
    workspace_id: Option<String>,
    package_sha256: String,
}

async fn indicator_promote(
    State(st): State<QuantLabState>,
    h: HeaderMap,
    Path(sh): Path<String>,
    Json(b): Json<PromoteReq>,
) -> Result<Json<Value>, LabError> {
    let _ = st.auth_opt(&h)?;
    req(
        is_sha256_hex(&sh) && is_sha256_hex(&b.package_sha256),
        || bad("invalid sha256 hash"),
    )?;
    let ws = parse_ws(b.workspace_id.as_deref(), st.config.workspace_id)?;
    let (id, cur): (String, String) = with_backend!(&st.store, |p, c| { sqlx::query_as("SELECT indicator_id, lifecycle_state FROM indicator_specs WHERE spec_hash = $1 AND workspace_id = $2").bind(&sh).bind(c::uid(ws)).fetch_optional(p).await.map_err(LabError::internal)? }).ok_or_else(|| nf("indicator spec not found"))?;
    req(matches!(cur.as_str(), "registered" | "promoted"), || {
        fob("only registered indicators can be promoted")
    })?;
    let (SqlJson(hv), vsha): (SqlJson<Value>, String) = with_backend!(&st.store, |p, c| { sqlx::query_as("SELECT indicator_hashes_json, trial_verdict_sha256 FROM promotion_packages WHERE package_sha256 = $1 AND workspace_id = $2").bind(&b.package_sha256).bind(c::uid(ws)).fetch_optional(p).await.map_err(LabError::internal)? }).ok_or_else(|| fob("promotion requires a frozen PromotionPackage"))?;
    req(
        hv.as_array()
            .is_some_and(|a| a.iter().any(|v| v.as_str() == Some(sh.as_str()))),
        || fob("PromotionPackage does not reference this indicator"),
    )?;
    let v: Option<(Option<String>,)> = sql_opt!(
        &st.store,
        "SELECT verdict FROM access_trial_ledger WHERE entry_sha256 = $1",
        &vsha
    );
    req(v.and_then(|(x,)| x).as_deref() == Some("SURVIVOR"), || {
        fob("PromotionPackage verdict is not SURVIVOR")
    })?;
    let tgt = format!("feature.{id}_promoted");
    with_backend!(&st.store, |p, c| {
        sqlx::query("UPDATE indicator_specs SET lifecycle_state = 'promoted', target_table = $1 WHERE spec_hash = $2 AND workspace_id = $3").bind(&tgt).bind(&sh).bind(c::uid(ws)).execute(p).await.map_err(LabError::internal)?;
    });
    Ok(Json(
        json!({ "spec_hash": sh, "indicator_id": id, "lifecycle_state": "promoted", "target_table": tgt, "package_sha256": b.package_sha256 }),
    ))
}

async fn query_indicator_rows(st: &QuantLabState, ws: Uuid) -> Result<Vec<Value>, LabError> {
    type Row<U, T> = (
        String,
        String,
        i32,
        String,
        Option<U>,
        Option<String>,
        Option<String>,
        i32,
        SqlJson<Value>,
        SqlJson<Value>,
        Option<String>,
        T,
    );
    let mut out = Vec::new();
    with_backend!(&st.store, |p, c| {
        let rows: Vec<Row<c::Uid, c::Ts>> = sqlx::query_as("SELECT spec_hash, indicator_id, version, lifecycle_state, nl_session_id, nl_prompt_raw, dsl_source, warmup_bars, output_schema_json, causal_audit_json, target_table, created_at FROM indicator_specs WHERE workspace_id = $1 ORDER BY created_at DESC, indicator_id ASC, version DESC").bind(c::uid(ws)).fetch_all(p).await.map_err(LabError::internal)?;
        for (sh, id, ver, state, sid, prompt, dsl, wu, SqlJson(os), SqlJson(ca), tgt, ts) in rows {
            let sid_u = sid
                .map(c::from_uid)
                .transpose()
                .map_err(LabError::internal)?;
            out.push(json!({ "spec_hash": sh.trim(), "indicator_id": id, "version": ver, "lifecycle_state": state, "nl_session_id": sid_u, "family_id": sid_u.map(|u| format!("nl-session-{u}")), "nl_prompt_raw": prompt, "dsl_source": dsl, "warmup_bars": wu, "output_schema": os, "causal_audit": ca, "target_table": tgt, "created_at_us": c::from_ts(ts).map_err(LabError::internal)?.0 }));
        }
    });
    Ok(out)
}

async fn list_indicators(
    State(st): State<QuantLabState>,
    h: HeaderMap,
) -> Result<Json<Value>, LabError> {
    let _ = st.auth_opt(&h)?;
    Ok(Json(
        json!({ "workspace_id": st.config.workspace_id, "indicators": query_indicator_rows(&st, st.config.workspace_id).await? }),
    ))
}

#[derive(Deserialize)]
pub(crate) struct BacktestRunReq {
    pub workspace_id: Option<String>,
    pub nl_session_id: Option<String>,
    pub family_id: Option<String>,
    pub candidate_id: String,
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

fn build_targets(
    bars: &[AttestedBar],
    preset: &str,
    ind: Option<&CompiledIrIndicator>,
    thr: f64,
) -> Result<Vec<Vec<SleeveTarget>>, LabError> {
    let mk = |id: &str, q: f64| {
        vec![SleeveTarget {
            sleeve_id: id.into(),
            target_qty: q,
            is_maker: true,
        }]
    };
    if let Some(comp) = ind {
        let (inst, mut st) = (
            InstrumentId::from_canonical_key("QDP:BT:IND"),
            comp.init_state(),
        );
        return bars
            .iter()
            .enumerate()
            .map(|(i, b)| {
                let prev = i
                    .checked_sub(1)
                    .map_or(b.timestamp_us - 3_600_000_000, |j| bars[j].timestamp_us);
                let low = b.trade_low.min(b.trade_price);
                let high = b.trade_high.max(b.trade_price);
                let o = [b.trade_price, high, low, b.trade_price, 1_000.0];
                let bar = mk_bar(
                    inst,
                    (prev, b.timestamp_us, b.timestamp_us),
                    o,
                    (Some(b.mark_price), Some(b.funding_rate)),
                )
                .ok_or_else(|| {
                    bad(format!(
                        "invalid attested OHLC bar at index {i} (timestamp_us={}): cannot reconstruct ClosedBar",
                        b.timestamp_us
                    ))
                })?;
                let ctx = NoAsOf.ctx_for(&bar);
                let sig = comp
                    .update(&mut st, &bar, ctx.as_ref())
                    .fields
                    .values()
                    .find_map(|v| match v {
                        FieldValue::F64(x) => Some(*x),
                        FieldValue::I64(n) => Some(*n as f64),
                        FieldValue::Bool(f) => Some(if *f { 1.0 } else { -1.0 }),
                        _ => None,
                    })
                    .unwrap_or(0.0);
                Ok(mk(
                    "causal-ir",
                    if sig > thr {
                        1.0
                    } else if sig < -thr {
                        -1.0
                    } else {
                        0.0
                    },
                ))
            })
            .collect();
    }
    Ok(bars
        .iter()
        .enumerate()
        .map(|(i, b)| {
            let q = match preset {
                "funding_carry" => {
                    if b.funding_rate > thr {
                        -1.0
                    } else if b.funding_rate < -thr {
                        1.0
                    } else {
                        0.5
                    }
                }
                "mean_reversion" if i >= 5 => {
                    if b.trade_price
                        < (bars[i - 5..i].iter().map(|x| x.trade_price).sum::<f64>() / 5.0)
                            * (1.0 - thr.abs())
                    {
                        1.0
                    } else {
                        -0.5
                    }
                }
                "mean_reversion" => 0.0,
                "buy_and_hold" => 1.0,
                _ if i >= 4 => {
                    if (b.trade_price - bars[i - 4].trade_price) / bars[i - 4].trade_price.max(1e-6)
                        > thr
                    {
                        1.0
                    } else {
                        -0.5
                    }
                }
                _ => 0.5,
            };
            mk(preset, q)
        })
        .collect())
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

pub(crate) async fn evaluate_backtest_trial(
    st: &QuantLabState,
    principal: &str,
    auth: bool,
    b: BacktestRunReq,
) -> Result<Value, LabError> {
    let ws = parse_ws(b.workspace_id.as_deref(), st.config.workspace_id)?;
    let (cand, sym) = (
        vtext("candidate_id", &b.candidate_id, 128)?,
        vsymbol(&b.symbol)?,
    );
    let preset = b
        .strategy_preset
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("momentum_trend");
    let (thr, cash, ppy) = (
        b.signal_threshold.unwrap_or(0.0),
        b.initial_cash.unwrap_or(100_000.0),
        b.periods_per_year.unwrap_or(1_095.0),
    );
    req(
        thr.is_finite() && cash.is_finite() && cash > 0.0 && ppy.is_finite() && ppy > 0.0,
        || bad("invalid numeric param"),
    )?;
    let mut locked_sid: Option<Uuid> = None;
    let comp = if let Some(ref sh) = b.indicator_spec_hash {
        req(is_sha256_hex(sh), || bad("invalid indicator_spec_hash"))?;
        let mut found: Option<(Option<String>, String, Option<Uuid>)> = None;
        with_backend!(&st.store, |p, c| {
            type SpecRow<U> = (Option<String>, String, Option<U>);
            let row: Option<SpecRow<c::Uid>> = sqlx::query_as(
                "SELECT dsl_source, indicator_id, nl_session_id FROM indicator_specs WHERE spec_hash = $1 AND workspace_id = $2",
            )
            .bind(sh)
            .bind(c::uid(ws))
            .fetch_optional(p)
            .await
            .map_err(LabError::internal)?;
            if let Some((src, name, sid)) = row {
                let sid_u = sid
                    .map(c::from_uid)
                    .transpose()
                    .map_err(LabError::internal)?;
                found = Some((src, name, sid_u));
            }
        });
        let (Some(src), name, stored_sid) =
            found.ok_or_else(|| nf("indicator_spec_hash not found"))?
        else {
            return Err(nf("indicator_spec_hash has no dsl_source"));
        };
        locked_sid = stored_sid;
        Some(compile_ir(&name, &src, &causal_catalog())?)
    } else if let Some(ref dsl) = b.dsl_source {
        Some(compile_ir(
            "inline_bt_ind",
            vcode("dsl_source", dsl, MAX_DSL_BYTES)?,
            &causal_catalog(),
        )?)
    } else {
        None
    };
    if let Some(ref ind) = comp {
        let mut unattested = Vec::new();
        let mut external_ctx = Vec::new();
        for node in &ind.plan().nodes {
            match &node.op {
                IrOp::BarField(0) if !unattested.contains(&"open") => unattested.push("open"),
                IrOp::BarField(4) if !unattested.contains(&"volume") => unattested.push("volume"),
                IrOp::AsOf(s, f, _) => {
                    let tag = format!("asof({s}.{f})");
                    if !external_ctx.contains(&tag) {
                        external_ctx.push(tag);
                    }
                }
                IrOp::CsStat(_, _, u) | IrOp::CsNeutralize(_, _, _, u) => {
                    let tag = format!("cross_section({u})");
                    if !external_ctx.contains(&tag) {
                        external_ctx.push(tag);
                    }
                }
                _ => {}
            }
        }
        req(unattested.is_empty(), || {
            bad(format!(
                "indicator references unattested bar field(s): {}; ReadReceiptV2 AttestedBar only attests high, low, close, mark_close, funding_rate",
                unattested.join(", ")
            ))
        })?;
        req(external_ctx.is_empty(), || {
            bad(format!(
                "indicator requires external PIT/cross-sectional context ({}) not populated in single-symbol backtest",
                external_ctx.join(", ")
            ))
        })?;
    }
    let (nl_sid, fam) = if let Some(stored_sid) = locked_sid {
        let locked_fam = format!("nl-session-{stored_sid}");
        if let Some(req_sid_raw) = b
            .nl_session_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            let req_sid = Uuid::parse_str(req_sid_raw).map_err(|_| bad("invalid nl_session_id"))?;
            req(req_sid == stored_sid, || {
                fob(format!(
                    "indicator_spec_hash is locked to nl_session_id `{stored_sid}` (family `{locked_fam}`); cannot evaluate under `{req_sid}`"
                ))
            })?;
        }
        if let Some(req_fam) = b
            .family_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            req(req_fam == locked_fam, || {
                fob(format!(
                    "indicator_spec_hash is locked to family_id `{locked_fam}`; cannot evaluate under `{req_fam}`"
                ))
            })?;
        }
        (Some(stored_sid), locked_fam)
    } else {
        resolve_session_family(b.nl_session_id.as_deref(), b.family_id.as_deref())?
    };
    let (rcpt, bars) = match (b.receipt, b.ticks) {
        (Some(r), Some(ts)) => (r, ts.iter().map(|t| t.to_attested_bar(sym)).collect()),
        (Some(_), None) | (None, Some(_)) => {
            return Err(bad("`receipt` and `ticks` must be paired"));
        }
        (None, None) => {
            let (fqn, pit) = st.resolve_table(&b.table_fqn, auth).await?;
            let mut ctx = AccessRequestContext::new(principal, ws, &fam);
            ctx.as_of_cutoff_us = st.cutoff(None);
            st.gateway
                .export_attested_bars(
                    &ctx,
                    &format!("SELECT * FROM {fqn} WHERE symbol = '{sym}' ORDER BY {pit} ASC"),
                )
                .await
                .map_err(LabError::from_access)?
        }
    };
    req(bars.len() >= 4, || bad("at least 4 attested bars required"))?;
    let cov = rcpt
        .claim
        .coverage
        .as_ref()
        .ok_or_else(|| fob("receipt missing coverage"))?;
    let perp = match b.asset_mode.as_deref() {
        Some("spot") => false,
        Some("linear_perp") => true,
        None => cov.funding_attested && cov.mark_attested,
        Some(o) => return Err(bad(format!("invalid asset_mode: {o}"))),
    };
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
        sleeve_targets: build_targets(&bars, preset, comp.as_ref(), thr)?,
        protective_stops: Vec::new(),
        cash_flows: Vec::new(),
    };
    let ledger = st.gateway.ledger();
    let rep = BacktestEngine::new(st.gate_verifying_key())
        .run(&bt_req, &ledger, None)
        .await
        .map_err(|e| match e {
            BacktestError::ReceiptGuard(m) => fob(m),
            BacktestError::InvalidInput(m) | BacktestError::IdempotencyConflict(m) => bad(m),
            o => LabError::internal(o),
        })?;
    let inc_rets = b.incumbent_returns.unwrap_or_default();
    let out = {
        let mut attempt = 0_u8;
        loop {
            attempt += 1;
            let ch = ledger
                .verify_ledger_chain(ws, &fam)
                .await
                .map_err(LabError::from_access)?;
            let mut fam_rets: Vec<Vec<f64>> = ch
                .iter()
                .filter_map(|e| {
                    (e.kind == "evaluation"
                        && e.payload.get("phase").and_then(Value::as_str) == Some("bt_result"))
                    .then(|| {
                        e.payload
                            .get("report")?
                            .get("returns")?
                            .as_array()?
                            .iter()
                            .map(Value::as_f64)
                            .collect::<Option<Vec<f64>>>()
                    })
                    .flatten()
                })
                .collect();
            if fam_rets.is_empty() {
                fam_rets.push(rep.returns.clone());
            }
            let lord = LordPlusPlus::new(st.config.lord_w0, st.config.lord_alpha)
                .map_err(LabError::internal)?;
            let mut judge = TrialJudge::new(
                ledger.clone(),
                st.gate_verifying_key(),
                st.config.judge_signing_key.clone(),
                st.config.judge_config.clone(),
                lord,
            );
            match judge
                .judge_candidate(CandidateEvaluationInput {
                    workspace_id: ws,
                    family_id: fam.clone(),
                    candidate_id: cand.to_owned(),
                    trial_id: Some(rep.trial_id.clone()),
                    candidate_returns: rep.returns.clone(),
                    family_returns: fam_rets,
                    incumbent_returns: inc_rets.clone(),
                    crisis_mask: None,
                    receipts: vec![ReceiptAttestation::from(rcpt.clone())],
                    allow_holdout_ceremony: false,
                    recorded_at: None,
                })
                .await
            {
                Ok(v) => break v,
                Err(JudgeError::InvalidInput(ref m))
                    if attempt < 4 && m.contains("family_returns count") =>
                {
                    continue;
                }
                Err(e) => {
                    return Err(match e {
                        JudgeError::ReceiptRejected(m) => fob(m),
                        JudgeError::InvalidInput(m) => bad(m),
                        o => LabError::internal(o),
                    });
                }
            }
        }
    };
    Ok(
        json!({ "workspace_id": ws, "family_id": fam, "nl_session_id": nl_sid, "indicator_spec_hash": b.indicator_spec_hash, "backtest": { "trial_id": rep.trial_id, "candidate_id": rep.candidate_id, "sharpe": rep.sharpe, "max_drawdown": rep.max_drawdown, "final_unit_nav": rep.final_unit_nav, "final_equity": rep.final_equity, "total_fees_paid": rep.total_fees_paid, "total_funding_pnl": rep.total_funding_pnl, "returns_len": rep.returns.len(), "returns_sha256": rep.returns_sha256, "unit_nav_series": rep.unit_nav_series, "attempt_ledger_entry_sha256": rep.attempt_ledger_entry_sha256, "result_ledger_entry_sha256": rep.result_ledger_entry_sha256 }, "verdict": out.verdict, "verdict_entry_sha256": out.verdict_entry.entry_sha256, "stats": out.stats, "lord": out.lord, "orthogonal": out.orthogonal, "proof_bundle": out.proof_bundle, "receipt": rcpt_json(&rcpt, &st.gate_verifying_key()), "trust_anchors": st.anchors() }),
    )
}

async fn backtest_run(
    State(st): State<QuantLabState>,
    h: HeaderMap,
    Json(b): Json<BacktestRunReq>,
) -> Result<Json<Value>, LabError> {
    let who = st.auth_opt(&h)?;
    Ok(Json(
        evaluate_backtest_trial(&st, &st.principal(who.as_deref()), who.is_some(), b).await?,
    ))
}

async fn list_families(
    State(st): State<QuantLabState>,
    h: HeaderMap,
) -> Result<Json<Value>, LabError> {
    let _ = st.auth_opt(&h)?;
    let ws = st.config.workspace_id;
    let fams: Vec<(String, i64)> = with_backend!(&st.store, |p, c| {
        sqlx::query_as("SELECT family_id, COUNT(*) FROM access_trial_ledger WHERE workspace_id = $1 AND family_id <> $2 GROUP BY family_id ORDER BY family_id ASC").bind(c::uid(ws)).bind(LORD_CONTROLLER_FAMILY_ID).fetch_all(p).await.map_err(LabError::internal)?
    });
    let ledger = st.gateway.ledger();
    let ctrl = ledger
        .verify_ledger_chain(ws, LORD_CONTROLLER_FAMILY_ID)
        .await
        .map_err(LabError::from_access)?;
    let (mut cur_w, mut cur_step) = (st.config.lord_w0, 0usize);
    let traj: Vec<Value> = ctrl.iter().map(|e| { cur_w = e.payload.get("wealth_after").and_then(Value::as_f64).unwrap_or(cur_w); cur_step = e.payload.get("step").and_then(Value::as_u64).map_or(cur_step, |s| s as usize); json!({ "seq": e.seq, "step": e.payload.get("step"), "family_id": e.payload.get("target_family_id"), "candidate_id": e.candidate_id, "alpha_t": e.payload.get("alpha_t"), "p_value": e.payload.get("p_value"), "wealth_after": e.payload.get("wealth_after"), "discovery": e.payload.get("discovery"), "recorded_at": e.recorded_at }) }).collect();
    let mut families = Vec::with_capacity(fams.len());
    for (fid, cnt) in fams {
        let ch = ledger
            .verify_ledger_chain(ws, &fid)
            .await
            .map_err(LabError::from_access)?;
        let lv = ch.iter().rev().find(|e| e.kind == "verdict");
        let bt_cnt = ch
            .iter()
            .filter(|e| {
                e.kind == "evaluation"
                    && e.payload.get("phase").and_then(Value::as_str) == Some("bt_result")
            })
            .count();
        families.push(json!({ "family_id": fid, "entry_count": cnt, "backtest_count": bt_cnt, "latest_verdict": lv.and_then(|e| e.verdict.as_deref()), "latest_candidate": lv.and_then(|e| e.candidate_id.as_deref()), "latest_stats": lv.and_then(|e| e.payload.get("stats")), "latest_lord": lv.and_then(|e| e.payload.get("lord")), "tail_sha256": ch.last().map(|e| &e.entry_sha256) }));
    }
    Ok(Json(
        json!({ "workspace_id": ws, "lord": { "w0": st.config.lord_w0, "alpha_target": st.config.lord_alpha, "current_step": cur_step, "current_wealth": cur_w, "trajectory": traj }, "families": families }),
    ))
}

async fn get_family_ledger(
    State(st): State<QuantLabState>,
    h: HeaderMap,
    Path(fid): Path<String>,
) -> Result<Json<Value>, LabError> {
    let _ = st.auth_opt(&h)?;
    let (fam, ws) = (vtext("family_id", &fid, 128)?, st.config.workspace_id);
    let ch = st
        .gateway
        .ledger()
        .verify_ledger_chain(ws, fam)
        .await
        .map_err(LabError::from_access)?;
    let entries: Vec<Value> = ch.iter().map(|e| json!({ "seq": e.seq, "kind": e.kind, "phase": e.payload.get("phase"), "candidate_id": e.candidate_id, "verdict": e.verdict, "entry_sha256": e.entry_sha256, "prev_sha256": e.prev_sha256, "recorded_at": e.recorded_at, "stats": e.payload.get("stats"), "lord": e.payload.get("lord") })).collect();
    Ok(Json(
        json!({ "workspace_id": ws, "family_id": fam, "chain_verified": true, "entry_count": entries.len(), "entries": entries }),
    ))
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

async fn freeze_promotion(
    State(st): State<QuantLabState>,
    h: HeaderMap,
    Json(b): Json<FreezePromotionReq>,
) -> Result<Json<Value>, LabError> {
    let _ = st.auth_opt(&h)?;
    let (ws, sid, pb) = (
        parse_ws(b.workspace_id.as_deref(), st.config.workspace_id)?,
        vtext("strategy_id", &b.strategy_id, 128)?,
        &b.proof_bundle,
    );
    verify_proof_bundle(pb, &st.gate_verifying_key(), &st.judge_verifying_key())
        .map_err(|e| fob(format!("ProofBundle verification failed: {e}")))?;
    req(
        pb.workspace_id == ws && pb.verdict == TrialVerdict::Survivor,
        || fob("ProofBundle must match workspace and be SURVIVOR"),
    )?;
    let mut uniq = BTreeSet::new();
    for ih in &b.indicator_spec_hashes {
        req(is_sha256_hex(ih), || {
            bad(format!("invalid indicator_spec_hash `{ih}`"))
        })?;
        let ex: Option<(String,)> = with_backend!(&st.store, |p, c| {
            sqlx::query_as(
                "SELECT spec_hash FROM indicator_specs WHERE spec_hash = $1 AND workspace_id = $2",
            )
            .bind(ih)
            .bind(c::uid(ws))
            .fetch_optional(p)
            .await
            .map_err(LabError::internal)?
        });
        req(ex.is_some(), || {
            nf(format!("indicator `{ih}` not registered"))
        })?;
        uniq.insert(ih.clone());
    }
    let (ih, vsha) = (
        uniq.into_iter().collect::<Vec<_>>(),
        pb.ledger_tail_sha256.clone(),
    );
    let opt_sha = |raw: Option<&str>, fb: String, lbl: &str| match raw {
        Some(x) if is_sha256_hex(x) => Ok(x.to_owned()),
        Some(_) => Err(bad(format!("invalid {lbl}"))),
        None => Ok(fb),
    };
    let csha = opt_sha(
        b.strategy_code_sha256.as_deref(),
        sha256_hex(format!("qdp.strategy.v1:{sid}").as_bytes()),
        "strategy_code_sha256",
    )?;
    let cfgsha = opt_sha(
        b.config_sha256.as_deref(),
        sha256_hex(
            format!(
                "qdp.config.v1:{}:{}:{}",
                pb.family_id, pb.candidate_id, pb.candidate_trial_id
            )
            .as_bytes(),
        ),
        "config_sha256",
    )?;
    let pid = match b.package_id.as_deref() {
        Some(p) => vtext("package_id", p, 128)?.to_owned(),
        None => format!("pkg-{sid}-{}", &vsha[..12]),
    };
    let payload = json!({ "schema": "qdp-promotion-package-v1", "workspace_id": ws, "package_id": pid, "strategy_id": sid, "family_id": pb.family_id, "candidate_id": pb.candidate_id, "candidate_trial_id": pb.candidate_trial_id, "strategy_code_sha256": csha, "config_sha256": cfgsha, "indicator_hashes": ih, "trial_verdict_sha256": vsha, "proof_bundle": pb });
    let canon = canonical_json_string(&payload).map_err(LabError::internal)?;
    let (psha, ih_json) = (sha256_hex(canon.as_bytes()), json!(ih));
    if (sql_opt!(
        &st.store,
        "SELECT package_sha256 FROM promotion_packages WHERE package_sha256 = $1",
        &psha
    ) as Option<(String,)>)
        .is_none()
    {
        with_backend!(&st.store, |p, c| {
            sqlx::query("INSERT INTO promotion_packages (package_sha256, workspace_id, package_id, strategy_id, strategy_code_sha256, config_sha256, indicator_hashes_json, trial_verdict_sha256, lifecycle_stage, offline_ed25519_sig, package_payload_json) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,'frozen',NULL,$9)")
                .bind(&psha).bind(c::uid(ws)).bind(&pid).bind(sid).bind(&csha).bind(&cfgsha).bind(SqlJson(&ih_json)).bind(&vsha).bind(SqlJson(&payload)).execute(p).await.map_err(LabError::internal)?;
        });
    }
    Ok(Json(
        json!({ "package_sha256": psha, "package_id": pid, "strategy_id": sid, "strategy_code_sha256": csha, "config_sha256": cfgsha, "indicator_hashes": ih, "trial_verdict_sha256": vsha, "lifecycle_stage": "frozen", "proof_verified": true, "signing_domain": "qdp.promotion_package.v1:", "signing_payload_canonical": canon, "trust_anchors": st.anchors(), "proof_bundle": pb }),
    ))
}

async fn list_promotions(
    State(st): State<QuantLabState>,
    h: HeaderMap,
) -> Result<Json<Value>, LabError> {
    let _ = st.auth_opt(&h)?;
    let ws = st.config.workspace_id;
    type Row<T> = (
        String,
        String,
        String,
        String,
        String,
        SqlJson<Value>,
        String,
        String,
        Option<String>,
        SqlJson<Value>,
        T,
    );
    let mut pkgs = Vec::new();
    with_backend!(&st.store, |p, c| {
        let rows: Vec<Row<c::Ts>> = sqlx::query_as("SELECT package_sha256, package_id, strategy_id, strategy_code_sha256, config_sha256, indicator_hashes_json, trial_verdict_sha256, lifecycle_stage, offline_ed25519_sig, package_payload_json, created_at FROM promotion_packages WHERE workspace_id = $1 ORDER BY created_at DESC").bind(c::uid(ws)).fetch_all(p).await.map_err(LabError::internal)?;
        for (sha, pid, sid, csha, cfgsha, SqlJson(ih), vsha, stage, sig, SqlJson(payload), ts) in
            rows
        {
            pkgs.push(json!({ "package_sha256": sha.trim(), "package_id": pid, "strategy_id": sid, "strategy_code_sha256": csha.trim(), "config_sha256": cfgsha.trim(), "indicator_hashes": ih, "trial_verdict_sha256": vsha.trim(), "lifecycle_stage": stage, "offline_ed25519_sig": sig, "signing_domain": "qdp.promotion_package.v1:", "signing_payload_canonical": canonical_json_string(&payload).map_err(LabError::internal)?, "proof_bundle": payload.get("proof_bundle"), "created_at_us": c::from_ts(ts).map_err(LabError::internal)?.0 }));
        }
    });
    Ok(Json(
        json!({ "workspace_id": ws, "packages": pkgs, "trust_anchors": st.anchors() }),
    ))
}

#[derive(Deserialize)]
pub(crate) struct VerifyProofReq {
    pub proof_bundle: ProofBundle,
    pub gate_verifying_key_hex: Option<String>,
    pub judge_verifying_key_hex: Option<String>,
}

fn parse_vk(raw: &str, lbl: &str) -> Result<VerifyingKey, LabError> {
    let b = hex::decode(raw.trim()).map_err(|_| bad(format!("invalid `{lbl}` hex")))?;
    VerifyingKey::from_bytes(
        &b.try_into()
            .map_err(|_| bad(format!("`{lbl}` must be 32 bytes")))?,
    )
    .map_err(|_| bad(format!("invalid `{lbl}` key")))
}

pub(crate) fn verify_proof_payload(
    st: &QuantLabState,
    body: VerifyProofReq,
) -> Result<Value, LabError> {
    let gvk = body
        .gate_verifying_key_hex
        .as_deref()
        .map(|h| parse_vk(h, "gate_verifying_key_hex"))
        .transpose()?
        .unwrap_or_else(|| st.gate_verifying_key());
    let jvk = body
        .judge_verifying_key_hex
        .as_deref()
        .map(|h| parse_vk(h, "judge_verifying_key_hex"))
        .transpose()?
        .unwrap_or_else(|| st.judge_verifying_key());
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

async fn verify_proof_http(
    State(st): State<QuantLabState>,
    h: HeaderMap,
    Json(b): Json<VerifyProofReq>,
) -> Result<Json<Value>, LabError> {
    let _ = st.auth_opt(&h)?;
    Ok(Json(verify_proof_payload(&st, b)?))
}
