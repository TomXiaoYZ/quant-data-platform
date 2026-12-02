//! 量化应用治理（`migrations/quant_apps`）：研究→执行标的折算映射与 KillOrder 单向熔断审计。

use qdp_catalog::{CatalogError, MigrationSet, with_backend};
use qdp_core::{InstrumentId, TimestampUs};
use rust_decimal::Decimal;
use sqlx::Row;
use uuid::Uuid;

use super::UnityCatalogStore;

/// 应用轨道迁移：独立记账表，版本号与平台轨道互不冲突；须在平台轨道之后执行。
pub static QUANT_APPS_MIGRATIONS: MigrationSet = MigrationSet {
    ledger: "_qdp_quant_apps_migrations",
    postgres: sqlx::migrate!("../../migrations/quant_apps/postgres"),
    sqlite: sqlx::migrate!("../../migrations/quant_apps/sqlite"),
};

/// 量化应用治理错误：平台目录错误原样包装，交易领域的熔断拒收只在应用层出现。
#[derive(Debug, thiserror::Error)]
pub enum QuantAppsError {
    #[error(transparent)]
    Catalog(#[from] CatalogError),
    #[error("kill order rejected: {0}")]
    KillOrderRejected(String),
}

impl From<sqlx::Error> for QuantAppsError {
    fn from(e: sqlx::Error) -> Self {
        Self::Catalog(e.into())
    }
}

/// KillOrder 有效期上限：10 分钟。
pub const MAX_KILL_TTL_US: i64 = 600_000_000;

/// `instrument_mappings`：研究标的到执行标的的折算规则。
#[derive(Debug, Clone, PartialEq)]
pub struct InstrumentMapping {
    pub research_inst_id: InstrumentId,
    pub exec_inst_id: InstrumentId,
    pub conversion_mode: String,
    pub fixed_multiplier: Option<Decimal>,
    pub price_ratio_basis: Option<String>,
    pub effective_from: TimestampUs,
    pub effective_to: Option<TimestampUs>,
    pub available_at: TimestampUs,
}

/// 待追加的 KillOrder；`action` 保留原始字符串以便在边界校验并拒收非法值。
#[derive(Debug, Clone, PartialEq)]
pub struct KillOrder {
    pub nonce: i64,
    pub workspace_id: Uuid,
    pub target_scope: String,
    pub action: String,
    pub signer_method: String,
    pub credential_id: String,
    pub signature_b64: String,
    pub issued_at: TimestampUs,
    pub expires_at: TimestampUs,
}

const MAPPING_AS_OF_SQL: &str = "SELECT research_inst_id, exec_inst_id, conversion_mode, fixed_multiplier, \
    price_ratio_basis, effective_from, effective_to, available_at FROM instrument_mappings \
    WHERE workspace_id = $1 AND research_inst_id = $2 AND available_at <= $3 AND effective_from <= $3 \
    AND (effective_to IS NULL OR effective_to > $3) ORDER BY exec_inst_id";

const MAPPING_UPSERT_SQL: &str = "INSERT INTO instrument_mappings (workspace_id, research_inst_id, exec_inst_id, \
    conversion_mode, fixed_multiplier, price_ratio_basis, effective_from, effective_to, available_at) \
    VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9) \
    ON CONFLICT (workspace_id, research_inst_id, exec_inst_id, effective_from) DO UPDATE SET \
    conversion_mode = excluded.conversion_mode, fixed_multiplier = excluded.fixed_multiplier, \
    price_ratio_basis = excluded.price_ratio_basis, effective_to = excluded.effective_to, \
    available_at = excluded.available_at";

impl UnityCatalogStore {
    /// 写入一条折算规则；`(workspace_id, research_inst_id, exec_inst_id, effective_from)` 已存在时覆盖其余列。
    pub async fn upsert_instrument_mapping(
        &self,
        workspace_id: Uuid,
        m: &InstrumentMapping,
    ) -> Result<(), CatalogError> {
        with_backend!(self, |pool, c| {
            sqlx::query(MAPPING_UPSERT_SQL)
                .bind(c::uid(workspace_id))
                .bind(m.research_inst_id.as_i64())
                .bind(m.exec_inst_id.as_i64())
                .bind(&m.conversion_mode)
                .bind(m.fixed_multiplier.map(c::dec))
                .bind(&m.price_ratio_basis)
                .bind(c::ts(m.effective_from)?)
                .bind(c::opt_ts(m.effective_to)?)
                .bind(c::ts(m.available_at)?)
                .execute(pool)
                .await?;
        });
        Ok(())
    }

    /// 返回 `as_of` 时点对某研究标的生效的全部执行标的折算规则（按 `exec_inst_id` 排序）。
    pub async fn get_mapping_as_of(
        &self,
        workspace_id: Uuid,
        research_inst_id: InstrumentId,
        as_of: TimestampUs,
    ) -> Result<Vec<InstrumentMapping>, CatalogError> {
        with_backend!(self, |pool, c| {
            let rows = sqlx::query(MAPPING_AS_OF_SQL)
                .bind(c::uid(workspace_id))
                .bind(research_inst_id.as_i64())
                .bind(c::ts(as_of)?)
                .fetch_all(pool)
                .await?;
            rows.into_iter()
                .map(|r| {
                    Ok(InstrumentMapping {
                        research_inst_id: InstrumentId(r.try_get("research_inst_id")?),
                        exec_inst_id: InstrumentId(r.try_get("exec_inst_id")?),
                        conversion_mode: r.try_get("conversion_mode")?,
                        fixed_multiplier: r
                            .try_get::<Option<c::Dec>, _>("fixed_multiplier")?
                            .map(c::from_dec)
                            .transpose()?,
                        price_ratio_basis: r.try_get("price_ratio_basis")?,
                        effective_from: c::from_ts(r.try_get("effective_from")?)?,
                        effective_to: c::from_opt_ts(r.try_get("effective_to")?)?,
                        available_at: c::from_ts(r.try_get("available_at")?)?,
                    })
                })
                .collect()
        })
    }

    /// 追加 KillOrder：`action` 只允许 `HALT_NEW` / `FLATTEN`，有效期须在 (0, 10 分钟]，
    /// 并在同一事务内（PostgreSQL 先持表锁）校验 `nonce` 严格大于已记录最大值。
    pub async fn append_kill_order(&self, k: &KillOrder) -> Result<(), QuantAppsError> {
        if !matches!(k.action.as_str(), "HALT_NEW" | "FLATTEN") {
            return Err(QuantAppsError::KillOrderRejected(format!(
                "illegal action `{}`",
                k.action
            )));
        }
        let ttl = k.expires_at.0.saturating_sub(k.issued_at.0);
        if ttl <= 0 || ttl > MAX_KILL_TTL_US {
            return Err(QuantAppsError::KillOrderRejected(format!(
                "ttl {ttl}us outside (0, {MAX_KILL_TTL_US}]us"
            )));
        }
        with_backend!(self, |pool, c| {
            let mut tx = pool.begin_with(c::BEGIN_WRITE).await?;
            if let Some(lock) = c::lock_table("kill_orders_log") {
                sqlx::raw_sql(&lock).execute(&mut *tx).await?;
            }
            let max: Option<i64> = sqlx::query_scalar("SELECT MAX(nonce) FROM kill_orders_log")
                .fetch_one(&mut *tx)
                .await?;
            if let Some(max) = max.filter(|m| k.nonce <= *m) {
                return Err(QuantAppsError::KillOrderRejected(format!(
                    "nonce {} not greater than recorded max {max}",
                    k.nonce
                )));
            }
            sqlx::query(
                "INSERT INTO kill_orders_log (nonce, workspace_id, target_scope, action, signer_method, \
                 credential_id, signature_b64, issued_at, expires_at) \
                 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)",
            )
            .bind(k.nonce)
            .bind(c::uid(k.workspace_id))
            .bind(&k.target_scope)
            .bind(&k.action)
            .bind(&k.signer_method)
            .bind(&k.credential_id)
            .bind(&k.signature_b64)
            .bind(c::ts(k.issued_at)?)
            .bind(c::ts(k.expires_at)?)
            .execute(&mut *tx)
            .await?;
            tx.commit().await?;
        });
        Ok(())
    }
}
