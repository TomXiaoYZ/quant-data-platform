//! QDP 平台目录仓储：PostgreSQL 16（生产）与内嵌 SQLite（零 Docker 演示）双后端。
//!
//! 大数据底座组件只依赖本 crate 并执行 `migrations/platform`；上层量化应用以 [`MigrationSet`] 追加
//! 自己的迁移轨道。每个方法的 SQL 只写一份，由 [`with_backend!`] 在两个分支里用各自的 [`codec`]
//! 模块完成类型绑定与解码。

#[doc(hidden)]
pub mod codec;
mod credentials;
mod governance;
mod instruments;
mod model;
mod rest;
mod sql_catalog;
mod stream_wal;

use std::collections::HashMap;
use std::str::FromStr;
use std::time::Duration;

pub use iceberg;
use sqlx::migrate::{MigrateError, Migrator};
use sqlx::postgres::{PgPool, PgPoolOptions};
use sqlx::sqlite::{SqliteConnectOptions, SqliteJournalMode, SqlitePool, SqlitePoolOptions};

pub use credentials::{
    CredentialRequest, CredentialVendor, DEFAULT_CREDENTIAL_TTL, GcsDownscopedConfig,
    GcsDownscopedVendor, LocalFsPassthroughVendor, MAX_CREDENTIAL_TTL_SECS, S3StsConfig,
    S3StsCredentialVendor, SchemeRouterVendor, StorageScheme, ValidatedTableLocation,
    VendedCredentials, build_gcs_cab_options, build_s3_session_policy, validate_ttl,
};
pub use governance::MAX_LINEAGE_NODES;
pub use instruments::{INSTRUMENT_BATCH_CHUNK, instruments_to_record_batch};
pub use model::{
    AccessClass, ConnectorRegistration, InstrumentVersion, LineageDirection, LineageEdge,
    LineageHop, LineageNode, LineageTrace, TableOwner,
};
pub use rest::{
    ACCESS_DELEGATION_HEADER, FLIGHT_SQL_ENDPOINT_HEADER, RestCatalogConfig, rest_catalog_router,
};
pub use sql_catalog::{CatalogAccessMode, IcebergSqlCatalog, ObjectStoreResolver};
pub use stream_wal::{
    EncodedWal, StreamTableSpec, WAL_HW_SUMMARY_KEY, WalSegment, check_contiguous,
    encode_wal_segment, read_wal_segment, wal_high_watermark,
};

/// SQLite 写锁等待上限：同进程多个连接池并发写同一库文件时排队而非立即 `SQLITE_BUSY`。
pub const SQLITE_BUSY_TIMEOUT: Duration = Duration::from_secs(5);

/// 一条独立记账的迁移轨道：`ledger` 为该轨道专属的迁移记录表，避免不同轨道的同号版本互相冲突。
pub struct MigrationSet {
    pub ledger: &'static str,
    pub postgres: Migrator,
    pub sqlite: Migrator,
}

/// 大数据底座平台目录迁移（`migrations/platform`），零外键指向应用表。
pub static PLATFORM_MIGRATIONS: MigrationSet = MigrationSet {
    ledger: "_qdp_platform_migrations",
    postgres: sqlx::migrate!("../../migrations/platform/postgres"),
    sqlite: sqlx::migrate!("../../migrations/platform/sqlite"),
};

/// 仓储对外唯一错误类型；返回 `Err` 时当前事务已随 `Transaction` 析构回滚。
#[derive(Debug, thiserror::Error)]
pub enum CatalogError {
    #[error(
        "unsupported catalog url scheme `{0}` (expected postgres://, postgresql:// or sqlite:)"
    )]
    UnsupportedUrl(String),
    #[error("instrument id drift for {venue}:{symbol}: active {active}, proposed {proposed}")]
    InstrumentIdDrift {
        venue: String,
        symbol: String,
        active: i64,
        proposed: i64,
    },
    #[error("scd2 temporal conflict: {0}")]
    Scd2Conflict(String),
    #[error("table `{table_fqn}` is already owned by `{owner}`")]
    OwnerConflict { table_fqn: String, owner: String },
    #[error(
        "connector config contains plaintext secret key `{0}`; store a secret reference instead"
    )]
    PlaintextSecret(String),
    #[error("invalid argument: {0}")]
    InvalidArgument(String),
    #[error("timestamp {0}us outside storable range 0000-01-01..=9999-12-31T23:59:59.999999Z")]
    TimestampOutOfRange(i64),
    #[error("stored value cannot be decoded: {0}")]
    Decode(String),
    #[error("object storage error: {0}")]
    Storage(String),
    #[error(transparent)]
    Database(#[from] sqlx::Error),
    #[error(transparent)]
    Migrate(#[from] MigrateError),
    #[error(transparent)]
    Arrow(#[from] arrow::error::ArrowError),
}

/// 唯一连接池工厂产出的连接池；`Clone` 只复制句柄，多个组件共享同一池。
#[derive(Debug, Clone)]
pub enum CatalogPool {
    Postgres(PgPool),
    Sqlite(SqlitePool),
}

/// 唯一连接池工厂：SQLite 强制 `WAL + busy_timeout(5s) + foreign_keys`，两端共享 `max_connections` 与
/// `acquire_timeout`。
#[derive(Debug, Clone)]
pub struct CatalogDbConfig {
    url: String,
    max_connections: u32,
    acquire_timeout: Duration,
}

impl CatalogDbConfig {
    pub fn new(url: impl Into<String>) -> Self {
        Self {
            url: url.into(),
            max_connections: 10,
            acquire_timeout: Duration::from_secs(30),
        }
    }

    pub fn max_connections(mut self, max_connections: u32) -> Self {
        self.max_connections = max_connections;
        self
    }

    pub fn acquire_timeout(mut self, acquire_timeout: Duration) -> Self {
        self.acquire_timeout = acquire_timeout;
        self
    }

    /// 按连接串协议选择后端；协议之外的输入在此边界拒收（错误信息只含协议名，不回显凭据）。
    pub async fn connect(&self) -> Result<CatalogPool, CatalogError> {
        let url = self.url.as_str();
        if url.starts_with("postgres://") || url.starts_with("postgresql://") {
            let opts = PgPoolOptions::new()
                .max_connections(self.max_connections)
                .acquire_timeout(self.acquire_timeout);
            Ok(CatalogPool::Postgres(opts.connect(url).await?))
        } else if url.starts_with("sqlite:") {
            let conn = SqliteConnectOptions::from_str(url)?
                .create_if_missing(true)
                .foreign_keys(true)
                .journal_mode(SqliteJournalMode::Wal)
                .busy_timeout(SQLITE_BUSY_TIMEOUT);
            let opts = SqlitePoolOptions::new()
                .max_connections(self.max_connections)
                .acquire_timeout(self.acquire_timeout);
            Ok(CatalogPool::Sqlite(opts.connect_with(conn).await?))
        } else {
            let scheme = url.split(':').next().unwrap_or_default();
            Err(CatalogError::UnsupportedUrl(scheme.to_owned()))
        }
    }
}

/// 同一段查询体在两个后端分支各展开一次：`$c` 绑定到对应方言的 codec 模块。
/// `$store` 只需提供 `pool() -> &CatalogPool`（含经 `Deref` 包装的下游仓储）。
#[macro_export]
macro_rules! with_backend {
    ($store:expr, |$pool:ident| $body:block) => {
        match $store.pool() {
            $crate::CatalogPool::Postgres($pool) => $body,
            $crate::CatalogPool::Sqlite($pool) => $body,
        }
    };
    ($store:expr, |$pool:ident, $c:ident| $body:block) => {
        match $store.pool() {
            $crate::CatalogPool::Postgres($pool) => {
                use $crate::codec::pg as $c;
                $body
            }
            $crate::CatalogPool::Sqlite($pool) => {
                use $crate::codec::sqlite as $c;
                $body
            }
        }
    };
}

#[derive(Debug, Clone)]
pub struct CatalogStore {
    pool: CatalogPool,
}

impl CatalogStore {
    /// 以默认 [`CatalogDbConfig`] 建池。
    pub async fn connect(url: &str) -> Result<Self, CatalogError> {
        Ok(Self::from_pool(CatalogDbConfig::new(url).connect().await?))
    }

    pub fn from_pool(pool: CatalogPool) -> Self {
        Self { pool }
    }

    pub fn pool(&self) -> &CatalogPool {
        &self.pool
    }

    /// 幂等执行平台目录迁移（`_qdp_platform_migrations` 记账）。
    pub async fn run_migrations(&self) -> Result<(), CatalogError> {
        self.apply_migrations(&PLATFORM_MIGRATIONS).await
    }

    /// 在单个写事务内（PostgreSQL 先持事务级咨询锁，覆盖记账表首次冷建）应用 `set` 中尚未记账的
    /// up 版本；已记账版本的校验和不一致时拒绝执行。
    pub async fn apply_migrations(&self, set: &MigrationSet) -> Result<(), CatalogError> {
        let ledger = set.ledger;
        let migrator = match &self.pool {
            CatalogPool::Postgres(_) => &set.postgres,
            CatalogPool::Sqlite(_) => &set.sqlite,
        };
        let create = format!(
            "CREATE TABLE IF NOT EXISTS {ledger} (version BIGINT PRIMARY KEY, description TEXT NOT NULL, \
             checksum TEXT NOT NULL, applied_at TEXT NOT NULL)"
        );
        let insert = format!(
            "INSERT INTO {ledger} (version, description, checksum, applied_at) VALUES ($1, $2, $3, $4)"
        );
        with_backend!(self, |pool, c| {
            let mut tx = pool.begin_with(c::BEGIN_WRITE).await?;
            if let Some(lock) = c::advisory_xact_lock(ledger) {
                sqlx::raw_sql(&lock).execute(&mut *tx).await?;
            }
            sqlx::raw_sql(&create).execute(&mut *tx).await?;
            let applied: HashMap<i64, String> =
                sqlx::query_as(&format!("SELECT version, checksum FROM {ledger}"))
                    .fetch_all(&mut *tx)
                    .await?
                    .into_iter()
                    .collect();
            for m in migrator
                .iter()
                .filter(|m| !m.migration_type.is_down_migration())
            {
                let checksum: String = m.checksum.iter().map(|b| format!("{b:02x}")).collect();
                match applied.get(&m.version) {
                    Some(prev) if *prev == checksum => continue,
                    Some(_) => return Err(MigrateError::VersionMismatch(m.version).into()),
                    None => {}
                }
                sqlx::raw_sql(&m.sql).execute(&mut *tx).await?;
                sqlx::query(&insert)
                    .bind(m.version)
                    .bind(&*m.description)
                    .bind(checksum)
                    .bind(chrono::Utc::now().to_rfc3339())
                    .execute(&mut *tx)
                    .await?;
            }
            tx.commit().await?;
        });
        Ok(())
    }

    pub fn backend_name(&self) -> &'static str {
        match self.pool {
            CatalogPool::Postgres(_) => "postgres",
            CatalogPool::Sqlite(_) => "sqlite",
        }
    }

    /// 执行一段不带参数的 SQL（可多语句），返回受影响行数；仅供测试夹具。
    #[cfg(any(test, feature = "test-utils"))]
    pub async fn execute_sql(&self, sql: &str) -> Result<u64, CatalogError> {
        Ok(with_backend!(self, |pool| {
            sqlx::raw_sql(sql).execute(pool).await?.rows_affected()
        }))
    }

    /// 执行返回单个整数的查询（如 `SELECT COUNT(*) ...`）；仅供测试夹具。
    #[cfg(any(test, feature = "test-utils"))]
    pub async fn query_i64(&self, sql: &str) -> Result<i64, CatalogError> {
        Ok(with_backend!(self, |pool| {
            sqlx::query_scalar::<_, i64>(sql).fetch_one(pool).await?
        }))
    }

    pub async fn close(&self) {
        with_backend!(self, |pool| { pool.close().await })
    }
}
