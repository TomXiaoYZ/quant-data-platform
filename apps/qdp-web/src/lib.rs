//! Unified big-data lakehouse operations web shell (`rust-embed` + `axum`) and
//! `qdp-api::RouteExtension` (`/ext/web-ops`) for Lakehouse Operations & Pipelines observability.

mod ops;
mod quality;
#[cfg(feature = "quant-suite")]
mod quant_lab;
#[cfg(feature = "quant-suite")]
mod quant_mcp;

use async_trait::async_trait;
use axum::Router;
use axum::extract::Path;
use axum::http::{HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use qdp_access::AccessGateway;
use qdp_api::{ApiError, ExtensionHealth, PlatformApiBuilder, PlatformApiConfig, RouteExtension};
use qdp_catalog::{CatalogStore, ObjectStoreResolver};
use qdp_scheduler::SchedulerStore;
use rust_embed::Embed;
use std::sync::Arc;

pub use ops::{
    DEFAULT_PARTITION_LIMIT, DEFAULT_SMALL_FILE_THRESHOLD_BYTES, MAX_PARTITION_LIMIT, OpsError,
};
#[cfg(feature = "quant-suite")]
pub use quant_lab::{
    LabError, QUANT_APPS_MIGRATIONS, QUANT_LAB_EXTENSION_NAME, QUANT_LAB_PREFIX, QuantLabConfig,
    QuantLabExtension, QuantLabState,
};
#[cfg(feature = "quant-suite")]
pub use quant_mcp::{QUANT_MCP_EXTENSION_NAME, QuantMcpExtension};

pub const WEB_OPS_EXTENSION_NAME: &str = "qdp-web-ops";
pub const WEB_OPS_PREFIX: &str = "/ext/web-ops";
const CSP: &str = "default-src 'self'; script-src 'self'; style-src 'self'; img-src 'self' data:; \
    connect-src 'self'; font-src 'self'; object-src 'none'; base-uri 'self'; frame-ancestors 'none'";

#[derive(Embed)]
#[folder = "assets/"]
struct WebAssets;

#[derive(Debug, Clone)]
pub struct WebOpsConfig {
    pub catalog_name: String,
    pub small_file_threshold_bytes: u64,
}
impl WebOpsConfig {
    pub fn new(catalog_name: impl Into<String>) -> Self {
        Self {
            catalog_name: catalog_name.into(),
            small_file_threshold_bytes: DEFAULT_SMALL_FILE_THRESHOLD_BYTES,
        }
    }
    pub fn with_small_file_threshold(mut self, bytes: u64) -> Self {
        self.small_file_threshold_bytes = bytes;
        self
    }
}

/// Object-safe `qdp-api::RouteExtension` mounting `/ext/web-ops/*` observability endpoints.
pub struct WebOpsExtension {
    state: ops::WebOpsState,
    prefix: String,
}
impl WebOpsExtension {
    pub fn new(
        store: CatalogStore,
        resolver: ObjectStoreResolver,
        gateway: AccessGateway,
        config: WebOpsConfig,
    ) -> Self {
        Self {
            state: ops::WebOpsState {
                store,
                resolver,
                gateway,
                catalog_name: config.catalog_name,
                small_file_threshold_bytes: config.small_file_threshold_bytes,
            },
            prefix: WEB_OPS_PREFIX.to_owned(),
        }
    }
    pub fn with_prefix(mut self, prefix: impl Into<String>) -> Self {
        self.prefix = prefix.into();
        self
    }
    pub async fn ensure_scheduler_schema(&self) -> Result<(), qdp_scheduler::SchedulerError> {
        SchedulerStore::from_pool(self.state.store.pool().clone())
            .init_schema()
            .await
    }
}

#[async_trait]
impl RouteExtension for WebOpsExtension {
    fn name(&self) -> &str {
        WEB_OPS_EXTENSION_NAME
    }
    fn prefix(&self) -> &str {
        &self.prefix
    }
    fn router(&self) -> Router {
        Router::new()
            .route("/lakehouse/tables", get(ops::lakehouse_tables))
            .route("/lakehouse/table-detail", get(ops::lakehouse_table_detail))
            .route("/pipelines/overview", get(ops::pipelines_overview))
            .route("/pipelines/partitions", get(ops::pipelines_partitions))
            .route("/lineage/graph", get(quality::lineage_graph))
            .route("/quality/health", get(quality::quality_health))
            .with_state(self.state.clone())
    }
    async fn health_check(&self) -> ExtensionHealth {
        let healthy = self.state.db_healthy().await;
        ExtensionHealth {
            healthy,
            detail: Some(if healthy {
                "lakehouse-web-ops ready".into()
            } else {
                "catalog database probe failed".into()
            }),
        }
    }
}

pub fn web_shell_router() -> Router {
    Router::new()
        .route(
            "/",
            get(|| async { asset_response("index.html", "no-cache") }),
        )
        .route(
            "/index.html",
            get(|| async { asset_response("index.html", "no-cache") }),
        )
        .route("/assets/{*path}", get(serve_asset))
}

pub fn build_web_app(
    store: CatalogStore,
    resolver: ObjectStoreResolver,
    gateway: AccessGateway,
    api_config: PlatformApiConfig,
    web_config: WebOpsConfig,
) -> Result<Router, ApiError> {
    let ext = Arc::new(WebOpsExtension::new(
        store.clone(),
        resolver.clone(),
        gateway.clone(),
        web_config,
    ));
    let api = PlatformApiBuilder::new(store, resolver, gateway, api_config)
        .with_extension(ext)
        .build()?;
    Ok(api.merge(web_shell_router()))
}

#[cfg(feature = "quant-suite")]
pub fn build_quant_web_app(
    store: CatalogStore,
    resolver: ObjectStoreResolver,
    gateway: AccessGateway,
    mut api_config: PlatformApiConfig,
    web_config: WebOpsConfig,
    mut quant_config: QuantLabConfig,
) -> Result<Router, ApiError> {
    let eff_cut = qdp_api::merge_holdout_cutoff(
        api_config.research_holdout_cutoff_us,
        quant_config.holdout_cutoff_us,
    );
    api_config.research_holdout_cutoff_us = eff_cut;
    quant_config.holdout_cutoff_us = eff_cut;
    let ops_ext = Arc::new(WebOpsExtension::new(
        store.clone(),
        resolver.clone(),
        gateway.clone(),
        web_config,
    ));
    let quant_state = QuantLabState::new(
        store.clone(),
        resolver.clone(),
        gateway.clone(),
        quant_config,
    );
    let quant_ext = Arc::new(QuantLabExtension::new(quant_state.clone()));
    let mcp_ext = Arc::new(QuantMcpExtension::new(quant_state));
    let api = PlatformApiBuilder::new(store, resolver, gateway, api_config)
        .with_extension(ops_ext)
        .with_extension(quant_ext)
        .with_mcp_extension(mcp_ext)
        .build()?;
    Ok(api.merge(web_shell_router()))
}

pub fn attach_web_shell(platform_router: Router) -> Router {
    platform_router.merge(web_shell_router())
}

pub fn embedded_asset_paths() -> Vec<String> {
    WebAssets::iter().map(|p| p.into_owned()).collect()
}

pub fn read_embedded_utf8(path: &str) -> Option<String> {
    String::from_utf8(WebAssets::get(path)?.data.into_owned()).ok()
}

async fn serve_asset(Path(path): Path<String>) -> Response {
    let clean = path.trim_start_matches('/');
    if clean.is_empty()
        || clean.contains("..")
        || clean.contains('\\')
        || clean.chars().any(char::is_control)
    {
        return (StatusCode::BAD_REQUEST, "Invalid asset path").into_response();
    }
    asset_response(clean, "public, max-age=300")
}

fn asset_response(path: &str, cache_control: &'static str) -> Response {
    let Some(file) = WebAssets::get(path) else {
        return (StatusCode::NOT_FOUND, "Asset not found").into_response();
    };
    let ct = if path.ends_with(".html") {
        "text/html; charset=utf-8"
    } else if path.ends_with(".css") {
        "text/css; charset=utf-8"
    } else if path.ends_with(".js") {
        "text/javascript; charset=utf-8"
    } else if path.ends_with(".svg") {
        "image/svg+xml"
    } else if path.ends_with(".json") {
        "application/json; charset=utf-8"
    } else {
        "application/octet-stream"
    };
    let mut resp = (StatusCode::OK, file.data.into_owned()).into_response();
    let h = resp.headers_mut();
    h.insert(header::CONTENT_TYPE, HeaderValue::from_static(ct));
    h.insert(
        header::CONTENT_SECURITY_POLICY,
        HeaderValue::from_static(CSP),
    );
    h.insert(
        header::X_CONTENT_TYPE_OPTIONS,
        HeaderValue::from_static("nosniff"),
    );
    h.insert(
        header::CACHE_CONTROL,
        HeaderValue::from_static(cache_control),
    );
    resp
}
