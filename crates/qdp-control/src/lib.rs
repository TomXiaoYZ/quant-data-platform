//! Axum REST/SSE API, embedded web UI, MCP server, and WebAuthn control plane.

pub mod catalog_store;

pub use catalog_store::{CatalogError, QuantAppsError, UnityCatalogStore};
