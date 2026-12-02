//! Quant Unity Catalog 双后端仓储：PostgreSQL 16（生产）与内嵌 SQLite（零 Docker 演示）。
//!
//! `UnityCatalogStore` 内部按枚举分发连接池，对外方法与领域模型完全一致；每个方法的 SQL 只写一份，
//! 由 [`with_backend!`] 在两个分支里用各自的 [`codec`] 模块完成类型绑定与解码。

mod codec;
mod governance;
mod instruments;
mod model;

use std::str::FromStr;

use sqlx::postgres::{PgPool, PgPoolOptions};
use sqlx::sqlite::{SqliteConnectOptions, SqliteJournalMode, SqlitePool, SqlitePoolOptions};

pub use model::{
    ConnectorRegistration, InstrumentMapping, InstrumentVersion, KillOrder, LineageEdge,
    LineageHop, LineageNode, TableOwner,
};

static PG_MIGRATOR: sqlx::migrate::Migrator = sqlx::migrate!("../../migrations/postgres");
static SQLITE_MIGRATOR: sqlx::migrate::Migrator = sqlx::migrate!("../../migrations/sqlite");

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
    #[error("kill order rejected: {0}")]
    KillOrderRejected(String),
    #[error("timestamp {0}us outside storable range 0000-01-01..=9999-12-31T23:59:59.999999Z")]
    TimestampOutOfRange(i64),
    #[error("stored value cannot be decoded: {0}")]
    Decode(String),
    #[error(transparent)]
    Database(#[from] sqlx::Error),
    #[error(transparent)]
    Migrate(#[from] sqlx::migrate::MigrateError),
}

enum Backend {
    Postgres(PgPool),
    Sqlite(SqlitePool),
}

/// 同一段查询体在两个后端分支各展开一次：`$c` 绑定到对应方言的 codec 模块。
macro_rules! with_backend {
    ($store:expr, |$pool:ident| $body:block) => {
        match &$store.backend {
            $crate::catalog_store::Backend::Postgres($pool) => $body,
            $crate::catalog_store::Backend::Sqlite($pool) => $body,
        }
    };
    ($store:expr, |$pool:ident, $c:ident| $body:block) => {
        match &$store.backend {
            $crate::catalog_store::Backend::Postgres($pool) => {
                use $crate::catalog_store::codec::pg as $c;
                $body
            }
            $crate::catalog_store::Backend::Sqlite($pool) => {
                use $crate::catalog_store::codec::sqlite as $c;
                $body
            }
        }
    };
}
pub(crate) use with_backend;

pub struct UnityCatalogStore {
    backend: Backend,
}

impl UnityCatalogStore {
    /// 按连接串协议选择后端；协议之外的输入在此边界拒收（错误信息只含协议名，不回显凭据）。
    pub async fn connect(url: &str) -> Result<Self, CatalogError> {
        let backend = if url.starts_with("postgres://") || url.starts_with("postgresql://") {
            Backend::Postgres(PgPoolOptions::new().connect(url).await?)
        } else if url.starts_with("sqlite:") {
            let opts = SqliteConnectOptions::from_str(url)?
                .create_if_missing(true)
                .foreign_keys(true)
                .journal_mode(SqliteJournalMode::Wal);
            Backend::Sqlite(SqlitePoolOptions::new().connect_with(opts).await?)
        } else {
            let scheme = url.split(':').next().unwrap_or_default();
            return Err(CatalogError::UnsupportedUrl(scheme.to_owned()));
        };
        Ok(Self { backend })
    }

    /// 幂等执行内嵌迁移（`_sqlx_migrations` 记账，已应用版本跳过）。
    pub async fn run_migrations(&self) -> Result<(), CatalogError> {
        match &self.backend {
            Backend::Postgres(pool) => PG_MIGRATOR.run(pool).await?,
            Backend::Sqlite(pool) => SQLITE_MIGRATOR.run(pool).await?,
        }
        Ok(())
    }

    pub fn backend_name(&self) -> &'static str {
        match self.backend {
            Backend::Postgres(_) => "postgres",
            Backend::Sqlite(_) => "sqlite",
        }
    }

    /// 执行一段不带参数的 SQL（可多语句），返回受影响行数；供运维脚本与集成测试使用。
    pub async fn execute_sql(&self, sql: &str) -> Result<u64, CatalogError> {
        Ok(with_backend!(self, |pool| {
            sqlx::raw_sql(sql).execute(pool).await?.rows_affected()
        }))
    }

    /// 执行返回单个整数的查询（如 `SELECT COUNT(*) ...`）。
    pub async fn query_i64(&self, sql: &str) -> Result<i64, CatalogError> {
        Ok(with_backend!(self, |pool| {
            sqlx::query_scalar::<_, i64>(sql).fetch_one(pool).await?
        }))
    }

    pub async fn close(&self) {
        with_backend!(self, |pool| { pool.close().await })
    }
}
