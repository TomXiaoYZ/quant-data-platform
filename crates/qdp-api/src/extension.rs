//! Object-safe [`RouteExtension`] and [`McpToolExtension`] plugin interfaces
//! (zero `crates/* -> apps/*` dependency).

use async_trait::async_trait;
use axum::Router;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{collections::HashSet, sync::Arc};

use crate::ApiError;

pub const RESERVED_PREFIXES: [&str; 6] = [
    "/iceberg", "/api/v1", "/mcp", "/healthz", "/readyz", "/metrics",
];

pub const BUILTIN_MCP_TOOLS: [&str; 5] = [
    "list_tables",
    "describe_table",
    "trace_lineage",
    "check_stream_health",
    "preview_query",
];

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct McpToolSpec {
    pub name: String,
    pub description: String,
    #[serde(rename = "inputSchema")]
    pub input_schema: Value,
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum McpToolError {
    #[error("{0}")]
    InvalidParams(String),
    #[error("{0}")]
    ToolError(String),
    #[error("internal tool error")]
    Internal,
}

#[async_trait]
pub trait McpToolExtension: Send + Sync {
    fn name(&self) -> &str;
    fn tools(&self) -> Vec<McpToolSpec>;
    async fn call_tool(
        &self,
        tool_name: &str,
        principal: Option<&str>,
        arguments: Value,
    ) -> Option<Result<Value, McpToolError>>;
}

pub(crate) fn validate_mcp_extensions(exts: &[Arc<dyn McpToolExtension>]) -> Result<(), ApiError> {
    let mut ext_names = HashSet::new();
    let mut tool_names: HashSet<String> =
        BUILTIN_MCP_TOOLS.iter().map(|s| (*s).to_owned()).collect();
    for ext in exts {
        let name = ext.name().trim();
        if name.is_empty() || name.chars().any(char::is_control) {
            return Err(ApiError::InvalidExtension(
                "invalid mcp extension name".into(),
            ));
        }
        if !ext_names.insert(name.to_owned()) {
            return Err(ApiError::ExtensionConflict(format!(
                "duplicate mcp extension `{name}`"
            )));
        }
        for spec in ext.tools() {
            let tn = spec.name.trim();
            if tn.is_empty() || tn.chars().any(char::is_control) {
                return Err(ApiError::InvalidExtension(format!(
                    "invalid mcp tool name in `{name}`"
                )));
            }
            if !tool_names.insert(tn.to_owned()) {
                return Err(ApiError::ExtensionConflict(format!(
                    "duplicate mcp tool `{tn}`"
                )));
            }
        }
    }
    Ok(())
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExtensionHealth {
    pub healthy: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
}

#[async_trait]
pub trait RouteExtension: Send + Sync {
    fn name(&self) -> &str;
    fn prefix(&self) -> &str;
    fn router(&self) -> Router;
    async fn health_check(&self) -> ExtensionHealth {
        ExtensionHealth {
            healthy: true,
            detail: None,
        }
    }
}

/// External boundary ③: validates and normalizes a static extension mount prefix
/// (allows only `[A-Za-z0-9._~-]` path segments to prevent `axum`/`matchit` route panics).
pub fn validate_prefix(raw: &str) -> Result<String, ApiError> {
    let norm = raw.trim_end_matches('/');
    let seg_ok = |s: &str| {
        !s.is_empty()
            && s != "."
            && s != ".."
            && s.bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'~' | b'-'))
    };
    if !raw.starts_with('/') || norm.is_empty() || !norm.split('/').skip(1).all(seg_ok) {
        return Err(ApiError::InvalidExtension(format!(
            "invalid prefix `{raw}`"
        )));
    }
    Ok(norm.to_owned())
}

pub fn prefixes_overlap(a: &str, b: &str) -> bool {
    let (al, bl) = (a.to_ascii_lowercase(), b.to_ascii_lowercase());
    let sub = |p: &str, c: &str| c.strip_prefix(p).is_some_and(|r| r.starts_with('/'));
    al == bl || sub(&al, &bl) || sub(&bl, &al)
}

pub(crate) fn validate_extensions(
    exts: &[Arc<dyn RouteExtension>],
) -> Result<Vec<String>, ApiError> {
    let mut names = HashSet::new();
    let mut out: Vec<(String, String)> = Vec::with_capacity(exts.len());
    for ext in exts {
        let name = ext.name().trim();
        if name.is_empty() || name.chars().any(char::is_control) {
            return Err(ApiError::InvalidExtension("invalid extension name".into()));
        }
        let err = |m: String| Err(ApiError::ExtensionConflict(m));
        if !names.insert(name.to_owned()) {
            return err(format!("duplicate `{name}`"));
        }
        let pfx = validate_prefix(ext.prefix())?;
        if let Some(r) = RESERVED_PREFIXES.iter().find(|r| prefixes_overlap(&pfx, r)) {
            return err(format!("`{name}` overlaps `{r}`"));
        }
        if let Some((o, _)) = out.iter().find(|(_, op)| prefixes_overlap(&pfx, op)) {
            return err(format!("`{name}` overlaps `{o}`"));
        }
        out.push((name.to_owned(), pfx));
    }
    Ok(out.into_iter().map(|(_, p)| p).collect())
}
