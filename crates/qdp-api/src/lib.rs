//! Pure big-data lakehouse control plane (`axum`), Prometheus `/metrics`,
//! object-safe [`RouteExtension`] plugin interface, and native MCP JSON-RPC 2.0 tools.

mod extension;
mod mcp;
mod metrics;
mod routes;

use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use qdp_access::AccessGateway;
use qdp_catalog::{
    AccessClass, CatalogStore, IcebergSqlCatalog, ObjectStoreResolver, RestCatalogConfig,
    TableOwner, rest_catalog_router, with_backend,
};
use qdp_core::LicenseClass;
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::collections::{BTreeMap, HashMap};
use std::net::SocketAddr;
use std::str::FromStr;
use std::sync::{Arc, PoisonError, RwLock, atomic::AtomicU64};
use tokio::{net::TcpListener, task::JoinHandle};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

pub use extension::{
    BUILTIN_MCP_TOOLS, ExtensionHealth, McpToolError, McpToolExtension, McpToolSpec,
    RESERVED_PREFIXES, RouteExtension, prefixes_overlap, validate_prefix,
};
pub use mcp::{PreviewSqlError, collect_preview_rows, validate_preview_sql};

pub const MAX_PAGE_LIMIT: usize = 1_000;
pub const DEFAULT_PAGE_LIMIT: usize = 100;

macro_rules! sql_all {
    ($store:expr, $q:expr $(, $b:expr)*) => {
        with_backend!($store, |p| {
            sqlx::query_as($q) $(.bind($b))* .fetch_all(p).await.map_err(crate::ApiError::internal)?
        })
    };
}
pub(crate) use sql_all;

#[derive(Debug, thiserror::Error)]
pub enum ApiError {
    #[error("bad request: {0}")]
    BadRequest(String),
    #[error("unauthorized: {0}")]
    Unauthorized(String),
    #[error("not found: {0}")]
    NotFound(String),
    #[error("invalid extension: {0}")]
    InvalidExtension(String),
    #[error("extension conflict: {0}")]
    ExtensionConflict(String),
    #[error("internal platform error")]
    Internal,
}

impl ApiError {
    pub(crate) fn internal(e: impl std::fmt::Display) -> Self {
        tracing::error!(error = %e, "platform api internal error");
        Self::Internal
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        use StatusCode as S;
        let (st, ty, msg) = match self {
            Self::BadRequest(m) | Self::InvalidExtension(m) => (S::BAD_REQUEST, "BadRequest", m),
            Self::Unauthorized(m) => (S::UNAUTHORIZED, "Unauthorized", m),
            Self::NotFound(m) => (S::NOT_FOUND, "NotFound", m),
            Self::ExtensionConflict(m) => (S::CONFLICT, "ExtensionConflict", m),
            Self::Internal => (
                S::INTERNAL_SERVER_ERROR,
                "InternalServerError",
                "Internal platform error.".into(),
            ),
        };
        (
            st,
            Json(json!({ "error": { "code": st.as_u16(), "type": ty, "message": msg } })),
        )
            .into_response()
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RoleHealth {
    pub active: bool,
    pub healthy: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
}

#[derive(Debug, Clone, Default)]
pub struct RuntimeHealth(Arc<RwLock<BTreeMap<String, RoleHealth>>>);

impl RuntimeHealth {
    pub fn set_role(&self, r: impl Into<String>, active: bool, healthy: bool) {
        self.set_role_with_note(r, active, healthy, None);
    }
    pub fn set_role_with_note(
        &self,
        r: impl Into<String>,
        active: bool,
        healthy: bool,
        note: Option<String>,
    ) {
        let mut g = self.0.write().unwrap_or_else(PoisonError::into_inner);
        g.insert(
            r.into(),
            RoleHealth {
                active,
                healthy,
                note,
            },
        );
    }
    pub fn snapshot(&self) -> BTreeMap<String, RoleHealth> {
        self.0
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }
}

#[derive(Clone)]
pub struct PlatformApiConfig {
    pub catalog_name: String,
    pub warehouse: String,
    pub flight_sql_endpoint: String,
    pub default_workspace_id: Uuid,
    pub research_holdout_cutoff_us: Option<i64>,
}

impl PlatformApiConfig {
    pub fn new(cat: impl Into<String>, wh: impl Into<String>, ep: impl Into<String>) -> Self {
        Self {
            catalog_name: cat.into(),
            warehouse: wh.into(),
            flight_sql_endpoint: ep.into(),
            default_workspace_id: Uuid::nil(),
            research_holdout_cutoff_us: None,
        }
    }
    pub fn with_research_holdout_cutoff_us(mut self, cutoff_us: i64) -> Self {
        self.research_holdout_cutoff_us = Some(cutoff_us);
        self
    }
}

/// Computes the effective research holdout cutoff as `min(server_cutoff, request_cutoff)`.
pub fn merge_holdout_cutoff(server_cutoff: Option<i64>, req_cutoff: Option<i64>) -> Option<i64> {
    server_cutoff.map_or(req_cutoff, |h| Some(req_cutoff.map_or(h, |x| h.min(x))))
}

#[derive(Clone)]
pub(crate) struct PlatformState {
    pub(crate) store: CatalogStore,
    pub(crate) resolver: ObjectStoreResolver,
    pub(crate) gateway: AccessGateway,
    pub(crate) config: PlatformApiConfig,
    pub(crate) health: RuntimeHealth,
    pub(crate) extensions: Arc<Vec<Arc<dyn RouteExtension>>>,
    pub(crate) mcp_extensions: Arc<Vec<Arc<dyn McpToolExtension>>>,
    pub(crate) mcp_calls: Arc<AtomicU64>,
}

impl PlatformState {
    pub(crate) fn auth_opt(&self, hdrs: &HeaderMap) -> Result<Option<String>, ApiError> {
        let Some(raw) = hdrs.get(axum::http::header::AUTHORIZATION) else {
            return Ok(None);
        };
        let ua = || ApiError::Unauthorized("Authentication required".into());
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

    pub(crate) async fn owner_map(&self) -> Result<HashMap<String, TableOwner>, ApiError> {
        let q = "SELECT table_fqn, table_owner, access_class, pit_time_col, license_class FROM catalog_table_owners";
        let rows: Vec<(String, String, String, String, String)> = sql_all!(&self.store, q);
        let mut out = HashMap::with_capacity(rows.len());
        for (table_fqn, table_owner, acc, pit_time_col, lic) in rows {
            let access_class = AccessClass::from_str(&acc).map_err(ApiError::internal)?;
            let license_class = LicenseClass::from_str(&lic).map_err(ApiError::internal)?;
            let o = TableOwner {
                table_fqn: table_fqn.clone(),
                table_owner,
                access_class,
                pit_time_col,
                license_class,
            };
            out.insert(table_fqn, o);
        }
        Ok(out)
    }

    pub(crate) fn owner_of<'a>(
        &self,
        m: &'a HashMap<String, TableOwner>,
        ns: &str,
        t: &str,
    ) -> Option<&'a TableOwner> {
        let cat = &self.config.catalog_name;
        if cat.contains('.') || t.contains('.') {
            return None;
        }
        m.get(&format!("{cat}.{ns}.{t}")).or_else(|| {
            (!ns.contains('.'))
                .then(|| m.get(&format!("{ns}.{t}")))
                .flatten()
        })
    }

    pub(crate) fn owner_fqn<'a>(
        &self,
        m: &'a HashMap<String, TableOwner>,
        raw: &str,
    ) -> Option<&'a TableOwner> {
        m.get(raw).or_else(|| {
            self.parse_fqn(raw)
                .ok()
                .and_then(|(n, t)| self.owner_of(m, &n, &t))
        })
    }

    pub(crate) fn is_visible(owner: Option<&TableOwner>, auth: bool) -> bool {
        let c = owner.map(|o| o.access_class);
        matches!(c, Some(AccessClass::Open | AccessClass::Metered))
            || (auth && c == Some(AccessClass::Protected))
    }

    /// External boundary ①: validates and splits `ns.table` or `catalog.ns.table`.
    pub(crate) fn parse_fqn(&self, raw: &str) -> Result<(String, String), ApiError> {
        let p: Vec<&str> = validate_text("table_fqn", raw)?.split('.').collect();
        if p.len() < 2 || p.iter().any(|s| s.trim().is_empty()) {
            return Err(ApiError::BadRequest("invalid table_fqn".into()));
        }
        let n = p.len() - 1;
        let ns = match p.len() {
            2 => p[0].to_owned(),
            _ if p[0] == self.config.catalog_name => p[1..n].join("."),
            _ => p[..n].join("."),
        };
        Ok((ns, p[n].to_owned()))
    }
}

pub(crate) fn validate_text<'a>(field: &str, raw: &'a str) -> Result<&'a str, ApiError> {
    let t = raw.trim();
    (!t.is_empty() && !t.chars().any(char::is_control))
        .then_some(t)
        .ok_or_else(|| ApiError::BadRequest(format!("invalid `{field}`")))
}

pub(crate) fn validate_limit(
    raw: Option<usize>,
    def: usize,
    max: usize,
) -> Result<usize, ApiError> {
    let n = raw.unwrap_or(def);
    (1..=max)
        .contains(&n)
        .then_some(n)
        .ok_or_else(|| ApiError::BadRequest(format!("limit 1..={max}")))
}

pub struct PlatformApiBuilder {
    st: PlatformState,
    exts: Vec<Arc<dyn RouteExtension>>,
    mcp_exts: Vec<Arc<dyn McpToolExtension>>,
}

impl PlatformApiBuilder {
    pub fn new(
        store: CatalogStore,
        resolver: ObjectStoreResolver,
        gateway: AccessGateway,
        config: PlatformApiConfig,
    ) -> Self {
        let health = RuntimeHealth::default();
        health.set_role("serve", true, true);
        let st = PlatformState {
            store,
            resolver,
            gateway,
            config,
            health,
            extensions: Arc::new(Vec::new()),
            mcp_extensions: Arc::new(Vec::new()),
            mcp_calls: Arc::new(AtomicU64::new(0)),
        };
        Self {
            st,
            exts: Vec::new(),
            mcp_exts: Vec::new(),
        }
    }
    pub fn with_health(mut self, h: RuntimeHealth) -> Self {
        self.st.health = h;
        self
    }
    pub fn with_extension(mut self, ext: Arc<dyn RouteExtension>) -> Self {
        self.exts.push(ext);
        self
    }
    pub fn with_mcp_extension(mut self, ext: Arc<dyn McpToolExtension>) -> Self {
        self.mcp_exts.push(ext);
        self
    }
    pub fn build(mut self) -> Result<Router, ApiError> {
        let prefixes = extension::validate_extensions(&self.exts)?;
        extension::validate_mcp_extensions(&self.mcp_exts)?;
        self.st.extensions = Arc::new(self.exts);
        self.st.mcp_extensions = Arc::new(self.mcp_exts);
        use routes as r;
        let c = &self.st.config;
        let ice = IcebergSqlCatalog::new(
            self.st.store.clone(),
            &c.catalog_name,
            self.st.resolver.clone(),
        );
        let rcfg = RestCatalogConfig::new(&c.catalog_name, &c.warehouse, &c.flight_sql_endpoint);
        let mut app = Router::new()
            .route("/healthz", get(r::healthz))
            .route("/readyz", get(r::readyz))
            .route("/metrics", get(metrics::metrics_handler))
            .route("/mcp", post(mcp::mcp_handler))
            .route("/api/v1/catalog/namespaces", get(r::list_namespaces))
            .route("/api/v1/catalog/tables", get(r::list_tables))
            .route("/api/v1/catalog/search", get(r::search_tables))
            .route("/api/v1/catalog/tables/{table_fqn}", get(r::get_table))
            .route(
                "/api/v1/catalog/tables/{table_fqn}/snapshots",
                get(r::get_table_snapshots),
            )
            .route("/api/v1/lineage", get(r::trace_lineage))
            .route("/api/v1/streams", get(r::list_streams))
            .route("/api/v1/maintenance/commits", get(r::list_commit_events))
            .with_state(self.st.clone())
            .nest("/iceberg", rest_catalog_router(ice, rcfg));
        for (ext, pfx) in self.st.extensions.iter().zip(prefixes) {
            app = app.nest(&pfx, ext.router());
        }
        Ok(app)
    }
}

pub struct PlatformServerHandle {
    pub addr: SocketAddr,
    cancel: CancellationToken,
    join: JoinHandle<Result<(), std::io::Error>>,
}

impl PlatformServerHandle {
    pub fn base_url(&self) -> String {
        format!("http://{}", self.addr)
    }
    pub fn trigger_shutdown(&self) {
        self.cancel.cancel();
    }
    pub async fn wait(&mut self) -> Result<(), String> {
        match (&mut self.join).await {
            Ok(Ok(())) => Ok(()),
            Ok(Err(e)) => Err(e.to_string()),
            Err(e) => Err(format!("http task failed: {e}")),
        }
    }
    pub async fn shutdown(self) {
        self.cancel.cancel();
        let _ = self.join.await;
    }
}

pub async fn spawn_platform_server(
    router: Router,
    bind: SocketAddr,
    cancel: CancellationToken,
) -> Result<PlatformServerHandle, ApiError> {
    let l = TcpListener::bind(bind).await.map_err(ApiError::internal)?;
    let (addr, stop) = (l.local_addr().map_err(ApiError::internal)?, cancel.clone());
    let join = tokio::spawn(async move {
        axum::serve(l, router)
            .with_graceful_shutdown(async move { stop.cancelled().await })
            .await
    });
    Ok(PlatformServerHandle { addr, cancel, join })
}
