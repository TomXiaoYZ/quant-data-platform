//! Native MCP JSON-RPC 2.0 governance tool service (`POST /mcp`).
//! Security invariant: `preview_query` ALWAYS executes through `AccessGateway::query_stream`.

use arrow::util::display::{ArrayFormatter, FormatOptions};
use axum::Json;
use axum::body::Bytes;
use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use futures::TryStreamExt;
use qdp_access::{AccessError, AccessGateway, AccessRequestContext, HoldoutUnlockToken};
use qdp_core::LicenseClass;
use serde::Deserialize;
use serde_json::{Value, json};
use std::str::FromStr;
use std::sync::atomic::Ordering;
use uuid::Uuid;

use crate::extension::McpToolError;
use crate::routes::{
    Qp, query_commits, query_lineage, query_streams, query_table_detail, query_visible_tables,
};
use crate::{
    ApiError, DEFAULT_PAGE_LIMIT, MAX_PAGE_LIMIT, PlatformState, validate_limit, validate_text,
};

const TOOLS_JSON: &str = r#"[
  {"name":"list_tables","description":"Discover visible catalog tables (hides protected tables unless authenticated).","inputSchema":{"type":"object","properties":{"namespace":{"type":"string"},"query":{"type":"string"},"limit":{"type":"integer"}}}},
  {"name":"describe_table","description":"Inspect table schema, ownership, PIT column, and snapshots.","inputSchema":{"type":"object","required":["table_fqn"],"properties":{"table_fqn":{"type":"string"}}}},
  {"name":"trace_lineage","description":"Traverse bounded upstream/downstream data lineage.","inputSchema":{"type":"object","required":["node_kind","node_id"],"properties":{"workspace_id":{"type":"string"},"node_kind":{"type":"string"},"node_id":{"type":"string"},"direction":{"type":"string"},"max_depth":{"type":"integer"},"max_nodes":{"type":"integer"}}}},
  {"name":"check_stream_health","description":"Inspect stream watermarks, uncompacted WAL lag, and commits.","inputSchema":{"type":"object","properties":{"venue":{"type":"string"},"symbol":{"type":"string"},"table_fqn":{"type":"string"},"limit":{"type":"integer"}}}},
  {"name":"preview_query","description":"Guarded read-only SQL preview strictly via AccessGateway (PIT/holdout ClipBarrierExec + ReadReceiptV2 ledger).","inputSchema":{"type":"object","required":["sql"],"properties":{"sql":{"type":"string"},"limit":{"type":"integer"},"workspace_id":{"type":"string"},"family_id":{"type":"string"},"as_of_cutoff_us":{"type":"integer"},"unlock_token":{"type":"string"},"allowed_licenses":{"type":"array","items":{"type":"string"}}}}}
]"#;

#[derive(Deserialize)]
struct RpcReq {
    jsonrpc: String,
    #[serde(default)]
    id: Option<Value>,
    method: String,
    #[serde(default)]
    params: Value,
}
#[derive(Deserialize)]
struct CallParams {
    name: String,
    #[serde(default)]
    arguments: Value,
}
#[derive(Deserialize, Default)]
struct PreviewArgs {
    sql: Option<String>,
    workspace_id: Option<String>,
    family_id: Option<String>,
    as_of_cutoff_us: Option<i64>,
    unlock_token: Option<String>,
    allowed_licenses: Option<Vec<String>>,
    limit: Option<usize>,
}

enum McpErr {
    Unknown(String),
    Params(String),
    Internal,
}
impl From<ApiError> for McpErr {
    fn from(e: ApiError) -> Self {
        match e {
            ApiError::Internal => Self::Internal,
            o => Self::Params(o.to_string()),
        }
    }
}

fn rpc_ok(id: Value, r: Value) -> Response {
    (
        StatusCode::OK,
        Json(json!({ "jsonrpc": "2.0", "id": id, "result": r })),
    )
        .into_response()
}
fn rpc_err(st: StatusCode, id: Value, code: i32, msg: impl Into<String>) -> Response {
    let e = json!({ "code": code, "message": msg.into() });
    (st, Json(json!({ "jsonrpc": "2.0", "id": id, "error": e }))).into_response()
}
fn tool_ok(p: Value) -> Value {
    let t = serde_json::to_string(&p).unwrap_or_else(|_| "{}".into());
    json!({ "content": [{ "type": "text", "text": t }], "structuredContent": p, "isError": false })
}
fn tool_err(m: impl Into<String>) -> Value {
    json!({ "content": [{ "type": "text", "text": m.into() }], "isError": true })
}
fn ot<'a>(k: &str, v: &'a Option<String>) -> Result<Option<&'a str>, McpErr> {
    v.as_deref()
        .map(|s| validate_text(k, s))
        .transpose()
        .map_err(McpErr::from)
}

pub(crate) async fn mcp_handler(
    State(st): State<PlatformState>,
    h: HeaderMap,
    b: Bytes,
) -> Response {
    let Ok(req) = serde_json::from_slice::<RpcReq>(&b) else {
        return rpc_err(StatusCode::BAD_REQUEST, Value::Null, -32700, "Parse error");
    };
    let id = req.id.clone().unwrap_or(Value::Null);
    let bad_m = req.method.trim().is_empty() || req.method.chars().any(char::is_control);
    if req.jsonrpc != "2.0" || bad_m {
        return rpc_err(StatusCode::BAD_REQUEST, id, -32600, "Invalid Request");
    }
    let who = match st.auth_opt(&h) {
        Ok(p) => p,
        Err(ApiError::Unauthorized(m)) => return rpc_err(StatusCode::UNAUTHORIZED, id, -32001, m),
        Err(_) => {
            return rpc_err(
                StatusCode::INTERNAL_SERVER_ERROR,
                id,
                -32603,
                "Internal platform error.",
            );
        }
    };
    if req.method == "notifications/initialized" && req.id.is_none() {
        return StatusCode::ACCEPTED.into_response();
    }
    match req.method.as_str() {
        "initialize" => rpc_ok(
            id,
            json!({ "protocolVersion": "2025-03-26", "capabilities": { "tools": { "listChanged": false } }, "serverInfo": { "name": "qdp-platform-mcp", "version": env!("CARGO_PKG_VERSION") } }),
        ),
        "ping" => rpc_ok(id, json!({})),
        "tools/list" => {
            let mut tools: Vec<Value> = serde_json::from_str(TOOLS_JSON).unwrap_or_default();
            for ext in st.mcp_extensions.iter() {
                for spec in ext.tools() {
                    if let Ok(v) = serde_json::to_value(spec) {
                        tools.push(v);
                    }
                }
            }
            rpc_ok(id, json!({ "tools": tools }))
        }
        "tools/call" => {
            let Ok(p) = serde_json::from_value::<CallParams>(req.params) else {
                return rpc_err(StatusCode::BAD_REQUEST, id, -32602, "Invalid params");
            };
            if p.name.trim().is_empty() {
                return rpc_err(StatusCode::BAD_REQUEST, id, -32602, "Invalid params");
            }
            st.mcp_calls.fetch_add(1, Ordering::Relaxed);
            let raw = if p.arguments.is_null() {
                json!({})
            } else {
                p.arguments
            };
            match dispatch(&st, who.as_deref(), &p.name, raw).await {
                Ok(v) => rpc_ok(id, v),
                Err(McpErr::Unknown(n)) => {
                    rpc_err(StatusCode::OK, id, -32601, format!("Unknown tool: {n}"))
                }
                Err(McpErr::Params(m)) => rpc_err(StatusCode::OK, id, -32602, m),
                Err(McpErr::Internal) => {
                    rpc_err(StatusCode::OK, id, -32603, "Internal platform error.")
                }
            }
        }
        _ => rpc_err(StatusCode::OK, id, -32601, "Method not found"),
    }
}

async fn dispatch(
    st: &PlatformState,
    who: Option<&str>,
    name: &str,
    raw: Value,
) -> Result<Value, McpErr> {
    let auth = who.is_some();
    let to_qp = |mut v: Value| {
        if let Some(m) = v.as_object_mut()
            && let Some(q) = m.remove("query")
        {
            m.entry("q").or_insert(q);
        }
        serde_json::from_value::<Qp>(v).map_err(|_| McpErr::Params("invalid arguments".into()))
    };
    match name {
        "list_tables" => Ok(tool_ok(query_visible_tables(st, auth, &to_qp(raw)?).await?)),
        "describe_table" => {
            let qp = to_qp(raw)?;
            let fqn = ot("table_fqn", &qp.table_fqn)?
                .ok_or_else(|| McpErr::Params("missing `table_fqn`".into()))?;
            match query_table_detail(st, auth, fqn).await {
                Ok((table, snapshots)) => {
                    Ok(tool_ok(json!({ "table": table, "snapshots": snapshots })))
                }
                Err(ApiError::NotFound(m)) => Ok(tool_err(m)),
                Err(e) => Err(e.into()),
            }
        }
        "trace_lineage" => match query_lineage(st, auth, &to_qp(raw)?).await {
            Ok(v) => Ok(tool_ok(v)),
            Err(ApiError::NotFound(m)) => Ok(tool_err(m)),
            Err(e) => Err(e.into()),
        },
        "check_stream_health" => {
            let qp = to_qp(raw)?;
            let s = query_streams(st, auth, &qp).await?;
            let c = query_commits(st, auth, &qp).await?;
            Ok(tool_ok(json!({ "streams": s, "commits": c })))
        }
        "preview_query" => {
            let a = serde_json::from_value::<PreviewArgs>(raw)
                .map_err(|_| McpErr::Params("invalid arguments".into()))?;
            run_preview(st, who, a).await
        }
        other => {
            for ext in st.mcp_extensions.iter() {
                if let Some(res) = ext.call_tool(other, who, raw.clone()).await {
                    return match res {
                        Ok(v) => Ok(tool_ok(v)),
                        Err(McpToolError::ToolError(m)) => Ok(tool_err(m)),
                        Err(McpToolError::InvalidParams(m)) => Err(McpErr::Params(m)),
                        Err(McpToolError::Internal) => Err(McpErr::Internal),
                    };
                }
            }
            Err(McpErr::Unknown(other.to_owned()))
        }
    }
}

async fn run_preview(
    st: &PlatformState,
    who: Option<&str>,
    a: PreviewArgs,
) -> Result<Value, McpErr> {
    let lim = validate_limit(a.limit, DEFAULT_PAGE_LIMIT, MAX_PAGE_LIMIT)?;
    let Some(principal) = who else {
        return Ok(tool_err("Authentication required"));
    };
    let sql = ot("sql", &a.sql)?.ok_or_else(|| McpErr::Params("missing `sql`".into()))?;
    if let Err(e) = validate_preview_sql(&st.gateway, sql, true).await {
        return Ok(tool_err(e.to_string()));
    }
    let ws = match ot("workspace_id", &a.workspace_id)? {
        Some(s) => Uuid::parse_str(s).map_err(|_| McpErr::Params("invalid workspace_id".into()))?,
        None => st.config.default_workspace_id,
    };
    let fam = ot("family_id", &a.family_id)?.unwrap_or("mcp-preview");
    let mut req = AccessRequestContext::new(principal, ws, fam);
    req.as_of_cutoff_us =
        crate::merge_holdout_cutoff(st.config.research_holdout_cutoff_us, a.as_of_cutoff_us);
    if let Some(tok) = ot("unlock_token", &a.unlock_token)? {
        match HoldoutUnlockToken::from_b64(tok) {
            Ok(t) => req.unlock_token = Some(t),
            Err(e) => return Ok(tool_err(e.to_grpc_status().message())),
        }
    }
    if let Some(raw_lics) = a.allowed_licenses {
        let mut lics = Vec::with_capacity(raw_lics.len());
        for s in raw_lics {
            let lic = LicenseClass::from_str(s.trim())
                .map_err(|_| McpErr::Params("invalid license".into()))?;
            if !st.gateway.default_allowed_licenses().contains(&lic) {
                return Ok(tool_err("License class not permitted"));
            }
            lics.push(lic);
        }
        req.allowed_licenses = Some(lics);
    }
    let (receipt, stream) = match st.gateway.query_stream(&req, sql).await {
        Ok(r) => r,
        Err(e) => return Ok(tool_err(e.to_grpc_status().message())),
    };
    let cols: Vec<String> = stream
        .schema()
        .fields()
        .iter()
        .map(|f| f.name().clone())
        .collect();
    let (rows, trunc) = match collect_preview_rows(&cols, stream, lim).await {
        Ok(v) => v,
        Err(Ok(e)) => return Ok(tool_err(AccessError::from_df(e).to_grpc_status().message())),
        Err(Err(_)) => return Err(McpErr::Internal),
    };
    let rcpt = json!({ "ledger_seq": receipt.seq, "ledger_entry_sha256": receipt.ledger_entry_sha256, "effective_cutoff_us": receipt.claim.effective_cutoff_us, "holdout_unlocked": receipt.claim.holdout_unlocked, "files_digest": receipt.claim.files_digest, "table_fqns": receipt.claim.table_fqns, "signature_hex": receipt.signature_hex });
    let out = json!({ "columns": cols, "row_count": rows.len(), "rows": rows, "truncated": trunc, "receipt": rcpt });
    Ok(tool_ok(out))
}

/// Shared bounded Arrow batch-to-JSON row materializer for `/mcp` `preview_query` and `/ext/quant-lab/sql/execute`.
pub async fn collect_preview_rows<E>(
    cols: &[String],
    mut stream: impl futures::Stream<Item = Result<arrow::record_batch::RecordBatch, E>> + Unpin,
    lim: usize,
) -> Result<(Vec<Value>, bool), Result<E, arrow::error::ArrowError>> {
    let (mut rows, mut trunc, opts) = (Vec::new(), false, FormatOptions::default());
    while let Some(res) = stream.try_next().await.transpose() {
        let b = res.map_err(Ok)?;
        let fmts: Vec<_> = b
            .columns()
            .iter()
            .map(|c| ArrayFormatter::try_new(c.as_ref(), &opts))
            .collect::<Result<_, _>>()
            .map_err(Err)?;
        for r in 0..b.num_rows() {
            if rows.len() >= lim {
                trunc = true;
                break;
            }
            let obj = cols
                .iter()
                .enumerate()
                .map(|(c, n)| {
                    let v = if b.column(c).is_null(r) {
                        Value::Null
                    } else {
                        Value::String(fmts[c].value(r).to_string())
                    };
                    (n.clone(), v)
                })
                .collect();
            rows.push(Value::Object(obj));
        }
        if trunc {
            break;
        }
    }
    Ok((rows, trunc))
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum PreviewSqlError {
    #[error("{0}")]
    InvalidSql(String),
    #[error("{0}")]
    ForbiddenTable(String),
    #[error("{0}")]
    AnalyticsNotAllowed(String),
}

/// Shared research preview SQL guard: delegates to DataFusion `LogicalPlan` auditing in [`AccessGateway`].
pub async fn validate_preview_sql(
    gw: &AccessGateway,
    sql: &str,
    auth: bool,
) -> Result<Vec<String>, PreviewSqlError> {
    use PreviewSqlError as P;
    gw.validate_preview_sql(sql, auth)
        .await
        .map_err(|e| match e {
            AccessError::PermissionDenied(m) if m.contains("Preview SQL") => {
                P::AnalyticsNotAllowed(m)
            }
            AccessError::PermissionDenied(m) | AccessError::UnownedTable(m) => P::ForbiddenTable(m),
            o => P::InvalidSql(o.to_string()),
        })
}
