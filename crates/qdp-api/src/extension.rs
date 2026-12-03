//! Object-safe [`RouteExtension`] plugin interface (zero `crates/* -> apps/*` dependency).

use async_trait::async_trait;
use axum::Router;
use serde::{Deserialize, Serialize};
use std::{collections::HashSet, sync::Arc};

use crate::ApiError;

pub const RESERVED_PREFIXES: [&str; 6] = [
    "/iceberg", "/api/v1", "/mcp", "/healthz", "/readyz", "/metrics",
];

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

/// External boundary ③: validates and normalizes an extension mount prefix.
pub fn validate_prefix(raw: &str) -> Result<String, ApiError> {
    let norm = raw.trim_end_matches('/');
    let seg_bad = norm
        .split('/')
        .skip(1)
        .any(|s| s.is_empty() || s == "." || s == "..");
    let bad = !raw.starts_with('/')
        || raw.contains(['?', '#', '\\'])
        || raw.chars().any(|c| c.is_control() || c.is_whitespace())
        || norm.is_empty()
        || seg_bad;
    if bad {
        return Err(ApiError::InvalidExtension(format!(
            "invalid prefix `{raw}`"
        )));
    }
    Ok(norm.to_owned())
}

pub fn prefixes_overlap(a: &str, b: &str) -> bool {
    let sub = |p: &str, c: &str| c.strip_prefix(p).is_some_and(|r| r.starts_with('/'));
    a == b || sub(a, b) || sub(b, a)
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
        if !names.insert(name.to_owned()) {
            return Err(ApiError::ExtensionConflict(format!("duplicate `{name}`")));
        }
        let pfx = validate_prefix(ext.prefix())?;
        if let Some(r) = RESERVED_PREFIXES.iter().find(|r| prefixes_overlap(&pfx, r)) {
            return Err(ApiError::ExtensionConflict(format!(
                "`{name}` overlaps `{r}`"
            )));
        }
        if let Some((o, _)) = out.iter().find(|(_, op)| prefixes_overlap(&pfx, op)) {
            return Err(ApiError::ExtensionConflict(format!(
                "`{name}` overlaps `{o}`"
            )));
        }
        out.push((name.to_owned(), pfx));
    }
    Ok(out.into_iter().map(|(_, p)| p).collect())
}
