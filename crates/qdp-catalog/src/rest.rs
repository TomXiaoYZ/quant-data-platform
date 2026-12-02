//! 只读 Apache Iceberg REST Catalog `axum::Router`（ADR-0002 D3）。
//!
//! 强制执行三级访问矩阵：`open` 直读元数据（零存储密钥）；`metered` 枚举并在 `loadTable`
//! 返 `403 AccessViaGateway`；`protected` 与未登记无主表从 `listTables` 隐藏且 `loadTable`
//! fail-closed 返 `403 AccessViaGateway`；全部写端点统一返 `405`。

use std::collections::BTreeMap;

use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, HeaderName, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use iceberg::spec::TableMetadata;
use iceberg::{NamespaceIdent, TableIdent};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::{AccessClass, CatalogError, IcebergSqlCatalog};

/// 403 `AccessViaGateway` 响应携带的 Arrow Flight SQL 网关端点头名。
pub const FLIGHT_SQL_ENDPOINT_HEADER: &str = "x-qdp-flight-sql-endpoint";
const NS_SEP: char = '\u{001f}';
const MAX_PAGE_SIZE: usize = 10_000;
const READ_ONLY_ENDPOINTS: [&str; 6] = [
    "GET /v1/{prefix}/namespaces",
    "GET /v1/{prefix}/namespaces/{namespace}",
    "HEAD /v1/{prefix}/namespaces/{namespace}",
    "GET /v1/{prefix}/namespaces/{namespace}/tables",
    "GET /v1/{prefix}/namespaces/{namespace}/tables/{table}",
    "HEAD /v1/{prefix}/namespaces/{namespace}/tables/{table}",
];
const READ_ONLY_ENDPOINTS_UNPREFIXED: [&str; 6] = [
    "GET /v1/namespaces",
    "GET /v1/namespaces/{namespace}",
    "HEAD /v1/namespaces/{namespace}",
    "GET /v1/namespaces/{namespace}/tables",
    "GET /v1/namespaces/{namespace}/tables/{table}",
    "HEAD /v1/namespaces/{namespace}/tables/{table}",
];

/// 只读 Iceberg REST Catalog 配置；仅含非敏感目录参数，绝不承载对象存储密钥。
#[derive(Debug, Clone)]
pub struct RestCatalogConfig {
    pub prefix: String,
    pub warehouse: String,
    pub flight_sql_endpoint: String,
}

impl RestCatalogConfig {
    pub fn new(
        prefix: impl Into<String>,
        warehouse: impl Into<String>,
        flight_sql_endpoint: impl Into<String>,
    ) -> Self {
        Self {
            prefix: prefix.into().trim().trim_matches('/').to_owned(),
            warehouse: warehouse.into(),
            flight_sql_endpoint: flight_sql_endpoint.into(),
        }
    }
}

#[derive(Clone)]
struct RestState {
    catalog: IcebergSqlCatalog,
    config: RestCatalogConfig,
}

struct RestError {
    status: StatusCode,
    kind: &'static str,
    message: String,
    endpoint: Option<String>,
}

impl RestError {
    fn new(status: StatusCode, kind: &'static str, msg: impl Into<String>) -> Self {
        Self {
            status,
            kind,
            message: msg.into(),
            endpoint: None,
        }
    }
    fn bad_request(msg: impl Into<String>) -> Self {
        Self::new(StatusCode::BAD_REQUEST, "BadRequestException", msg)
    }
    fn no_ns(ns: &NamespaceIdent) -> Self {
        Self::new(
            StatusCode::NOT_FOUND,
            "NoSuchNamespaceException",
            format!("Namespace does not exist: {ns}"),
        )
    }
    fn internal() -> Self {
        Self::new(
            StatusCode::INTERNAL_SERVER_ERROR,
            "InternalServerError",
            "Catalog backend error.",
        )
    }
    /// 服务端存储、数据库与元数据错误统一脱敏为固定 `500`，绝不透传宿主机路径或底层异常原文。
    fn from_catalog(_err: CatalogError) -> Self {
        Self::internal()
    }
}

impl IntoResponse for RestError {
    fn into_response(self) -> Response {
        let mut headers = HeaderMap::new();
        if let Some(ep) = self.endpoint
            && let Ok(val) = HeaderValue::from_str(&ep)
        {
            headers.insert(HeaderName::from_static(FLIGHT_SQL_ENDPOINT_HEADER), val);
        }
        let body = json!({ "error": { "message": self.message, "type": self.kind, "code": self.status.as_u16() } });
        (self.status, headers, Json(body)).into_response()
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ListQuery {
    parent: Option<String>,
    page_token: Option<String>,
    page_size: Option<String>,
}

#[derive(Serialize)]
#[serde(rename_all = "kebab-case")]
struct ListNamespacesResponse {
    namespaces: Vec<Vec<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    next_page_token: Option<String>,
}

#[derive(Serialize)]
struct TableIdentDto {
    namespace: Vec<String>,
    name: String,
}

#[derive(Serialize)]
#[serde(rename_all = "kebab-case")]
struct ListTablesResponse {
    identifiers: Vec<TableIdentDto>,
    #[serde(skip_serializing_if = "Option::is_none")]
    next_page_token: Option<String>,
}

#[derive(Serialize)]
#[serde(rename_all = "kebab-case")]
struct LoadTableResponse {
    metadata_location: String,
    metadata: TableMetadata,
    config: BTreeMap<String, String>,
}

/// 构建可无状态嵌入挂载的只读 Apache Iceberg REST Catalog `axum::Router`。
pub fn rest_catalog_router(catalog: IcebergSqlCatalog, config: RestCatalogConfig) -> Router {
    let state = RestState { catalog, config };
    let mut sub = Router::new()
        .route("/namespaces", get(list_namespaces).post(reject_mutation))
        .route(
            "/namespaces/{namespace}",
            get(get_namespace).delete(reject_mutation),
        )
        .route(
            "/namespaces/{namespace}/tables",
            get(list_tables).post(reject_mutation),
        )
        .route(
            "/namespaces/{namespace}/tables/{table}",
            get(load_table)
                .post(reject_mutation)
                .delete(reject_mutation),
        )
        .route(
            "/namespaces/{namespace}/tables/{table}/credentials",
            get(reject_mutation),
        )
        .route(
            "/namespaces/{namespace}/views/{view}",
            post(reject_mutation).delete(reject_mutation),
        );
    for path in [
        "/namespaces/{namespace}/properties",
        "/namespaces/{namespace}/register",
        "/tables/rename",
        "/transactions/commit",
        "/namespaces/{namespace}/views",
        "/namespaces/{namespace}/register-view",
        "/views/rename",
    ] {
        sub = sub.route(path, post(reject_mutation));
    }

    let router = if state.config.prefix.is_empty() {
        Router::new().nest("/v1", sub.route("/config", get(get_config)))
    } else {
        let mount = format!("/v1/{}", state.config.prefix);
        Router::new()
            .route("/v1/config", get(get_config))
            .route("/v1/transactions/commit", post(reject_mutation))
            .nest(&mount, sub)
    };
    router
        .method_not_allowed_fallback(reject_mutation)
        .fallback(not_found_handler)
        .with_state(state)
}

async fn get_config(State(state): State<RestState>) -> Json<Value> {
    let mut defaults = BTreeMap::new();
    let mut overrides = BTreeMap::new();
    if !state.config.warehouse.is_empty() {
        defaults.insert("warehouse", state.config.warehouse.as_str());
    }
    if !state.config.prefix.is_empty() {
        defaults.insert("prefix", state.config.prefix.as_str());
        overrides.insert("prefix", state.config.prefix.as_str());
    }
    let endpoints = if state.config.prefix.is_empty() {
        READ_ONLY_ENDPOINTS_UNPREFIXED
    } else {
        READ_ONLY_ENDPOINTS
    };
    Json(json!({ "defaults": defaults, "overrides": overrides, "endpoints": endpoints }))
}

async fn list_namespaces(
    State(state): State<RestState>,
    Query(q): Query<ListQuery>,
) -> Result<Json<ListNamespacesResponse>, RestError> {
    let parent = q.parent.as_deref().map(parse_namespace).transpose()?;
    let items = state
        .catalog
        .sql_list_namespaces(parent.as_ref())
        .await
        .map_err(RestError::from_catalog)?
        .ok_or_else(|| {
            parent.as_ref().map_or_else(
                || RestError::bad_request("invalid parent"),
                RestError::no_ns,
            )
        })?;
    let all = items.into_iter().map(NamespaceIdent::inner).collect();
    let (namespaces, next_page_token) =
        paginate(all, q.page_token.as_deref(), q.page_size.as_deref())?;
    Ok(Json(ListNamespacesResponse {
        namespaces,
        next_page_token,
    }))
}

async fn get_namespace(
    State(state): State<RestState>,
    Path(raw_ns): Path<String>,
) -> Result<Json<Value>, RestError> {
    let ns = parse_namespace(&raw_ns)?;
    let props: BTreeMap<String, String> = state
        .catalog
        .sql_get_namespace(&ns)
        .await
        .map_err(RestError::from_catalog)?
        .ok_or_else(|| RestError::no_ns(&ns))?
        .into_iter()
        .collect();
    Ok(Json(
        json!({ "namespace": ns.inner(), "properties": props }),
    ))
}

async fn list_tables(
    State(state): State<RestState>,
    Path(raw_ns): Path<String>,
    Query(q): Query<ListQuery>,
) -> Result<Json<ListTablesResponse>, RestError> {
    let ns = parse_namespace(&raw_ns)?;
    let entries = state
        .catalog
        .sql_list_tables(&ns)
        .await
        .map_err(RestError::from_catalog)?
        .ok_or_else(|| RestError::no_ns(&ns))?;
    let visible = entries
        .into_iter()
        .filter(|(_, c)| matches!(c, Some(AccessClass::Open | AccessClass::Metered)))
        .map(|(id, _)| TableIdentDto {
            namespace: id.namespace.inner(),
            name: id.name,
        })
        .collect();
    let (identifiers, next_page_token) =
        paginate(visible, q.page_token.as_deref(), q.page_size.as_deref())?;
    Ok(Json(ListTablesResponse {
        identifiers,
        next_page_token,
    }))
}

async fn load_table(
    State(state): State<RestState>,
    Path((raw_ns, raw_table)): Path<(String, String)>,
) -> Result<Json<LoadTableResponse>, RestError> {
    let ns = parse_namespace(&raw_ns)?;
    if raw_table.trim().is_empty() || raw_table.chars().any(char::is_control) {
        return Err(RestError::bad_request("invalid table name"));
    }
    let ident = TableIdent::new(ns, raw_table);
    let entry = state
        .catalog
        .sql_lookup_table(&ident)
        .await
        .map_err(RestError::from_catalog)?
        .ok_or_else(|| {
            RestError::new(
                StatusCode::NOT_FOUND,
                "NoSuchTableException",
                format!("Table does not exist: {ident}"),
            )
        })?;
    if entry.access_class != Some(AccessClass::Open) {
        let ep = &state.config.flight_sql_endpoint;
        return Err(RestError {
            status: StatusCode::FORBIDDEN,
            kind: "AccessViaGateway",
            message: format!(
                "Direct read disabled for `{ident}`; use Arrow Flight SQL gateway at {ep}."
            ),
            endpoint: Some(ep.clone()),
        });
    }
    let Some(metadata_location) = entry.metadata_location else {
        return Err(RestError::internal());
    };
    let metadata = state
        .catalog
        .read_table_metadata(&metadata_location)
        .await
        .map_err(RestError::from_catalog)?;
    Ok(Json(LoadTableResponse {
        metadata_location,
        metadata,
        config: BTreeMap::new(),
    }))
}

async fn reject_mutation() -> RestError {
    RestError::new(
        StatusCode::METHOD_NOT_ALLOWED,
        "ReadOnlyCatalogException",
        "QDP Iceberg REST Catalog is read-only; mutations are not allowed.",
    )
}

async fn not_found_handler() -> RestError {
    RestError::new(
        StatusCode::NOT_FOUND,
        "NotFoundException",
        "Requested Iceberg REST Catalog endpoint or prefix was not found.",
    )
}

fn parse_namespace(raw: &str) -> Result<NamespaceIdent, RestError> {
    if raw.is_empty() {
        return Err(RestError::bad_request("namespace must not be empty"));
    }
    let parts: Vec<String> = raw.split(NS_SEP).map(str::to_owned).collect();
    if parts
        .iter()
        .any(|p| p.trim().is_empty() || p.contains('.') || p.chars().any(char::is_control))
    {
        return Err(RestError::bad_request("invalid namespace segment"));
    }
    NamespaceIdent::from_vec(parts).map_err(|e| RestError::bad_request(e.to_string()))
}

fn paginate<T>(
    items: Vec<T>,
    page_token: Option<&str>,
    page_size: Option<&str>,
) -> Result<(Vec<T>, Option<String>), RestError> {
    let offset = match page_token {
        None | Some("") => 0,
        Some(t) => t
            .parse::<usize>()
            .map_err(|_| RestError::bad_request(format!("invalid pageToken: `{t}`")))?,
    };
    if offset > items.len() {
        return Err(RestError::bad_request(format!(
            "pageToken `{offset}` out of bounds"
        )));
    }
    let limit = match page_size {
        None => items.len().saturating_sub(offset),
        Some(raw) => {
            let n = raw
                .parse::<usize>()
                .map_err(|_| RestError::bad_request(format!("invalid pageSize: `{raw}`")))?;
            if n == 0 || n > MAX_PAGE_SIZE {
                return Err(RestError::bad_request(format!(
                    "pageSize must be in 1..={MAX_PAGE_SIZE}"
                )));
            }
            n
        }
    };
    let end = offset.saturating_add(limit).min(items.len());
    let next = (end < items.len()).then(|| end.to_string());
    Ok((
        items.into_iter().skip(offset).take(end - offset).collect(),
        next,
    ))
}
