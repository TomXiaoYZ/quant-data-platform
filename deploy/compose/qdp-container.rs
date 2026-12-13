//! Container-only adapter for the existing catalog migration and readiness APIs.

use qdp_catalog::{CatalogDbConfig, CatalogStore};
use std::{env, fs};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    match env::args().nth(1).as_deref() {
        Some("migrate") => {
            let url = env::var("QDP_CATALOG_URL")?;
            let store = CatalogStore::from_pool(CatalogDbConfig::new(&url).connect().await?);
            store.run_migrations().await?;
            store.close().await;
        }
        Some("ready") => {
            reqwest::get("http://127.0.0.1:8080/readyz")
                .await?
                .error_for_status()?;
        }
        Some("alive") => {
            if fs::read_link("/proc/1/exe")? != std::path::Path::new("/usr/local/bin/qdp") {
                return Err("qdp is not PID 1".into());
            }
        }
        _ => return Err("expected migrate, ready, or alive".into()),
    }
    Ok(())
}
