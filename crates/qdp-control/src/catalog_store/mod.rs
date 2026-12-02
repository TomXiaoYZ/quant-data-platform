//! 兼容层：平台目录仓储已下沉至 `qdp-catalog`，此处薄重导出并叠加量化应用治理（`migrations/quant_apps`）。

mod quant_apps;

use std::ops::Deref;

pub use qdp_catalog::{
    AccessClass, CatalogDbConfig, CatalogError, CatalogPool, CatalogStore, ConnectorRegistration,
    InstrumentVersion, LineageDirection, LineageEdge, LineageHop, LineageNode, LineageTrace,
    TableOwner,
};
pub use quant_apps::{
    InstrumentMapping, KillOrder, MAX_KILL_TTL_US, QUANT_APPS_MIGRATIONS, QuantAppsError,
};

/// 平台目录 + 量化应用表的组合仓储；平台方法经 `Deref` 直达 [`CatalogStore`]。
pub struct UnityCatalogStore {
    inner: CatalogStore,
}

impl Deref for UnityCatalogStore {
    type Target = CatalogStore;

    fn deref(&self) -> &CatalogStore {
        &self.inner
    }
}

impl UnityCatalogStore {
    pub async fn connect(url: &str) -> Result<Self, CatalogError> {
        Ok(Self {
            inner: CatalogStore::connect(url).await?,
        })
    }

    /// 先跑平台轨道（`_qdp_platform_migrations`），再跑应用轨道（`_qdp_quant_apps_migrations`）。
    pub async fn run_migrations(&self) -> Result<(), CatalogError> {
        self.inner.run_migrations().await?;
        self.inner.apply_migrations(&QUANT_APPS_MIGRATIONS).await
    }
}
