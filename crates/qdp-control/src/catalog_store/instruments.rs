//! SCD2 时态标的主数据与研究→执行标的折算映射。

use std::str::FromStr;

use qdp_core::{InstrumentId, LicenseClass, TimestampUs};
use serde_json::Value;
use sqlx::Row;
use sqlx::types::Json;
use uuid::Uuid;

use super::{CatalogError, InstrumentMapping, InstrumentVersion, UnityCatalogStore, with_backend};

/// 时点查询（双时态）：
/// - 已被 `as_of` 时可知（`available_at <= as_of`）且已生效（`effective_from <= as_of`）的继任版本取代的旧版本不再返回，
///   因此标的改代码（同一 `instrument_id` 从旧 `symbol` 演进到新 `symbol`）后按旧代码查询得到 `None`；
/// - 旧版本的 `effective_to` 只有在继任版本于 `as_of` 时已可知时才暴露，避免把未来才写入的关闭信息泄漏给历史时点。
const INSTRUMENT_AS_OF_SQL: &str = "SELECT m.workspace_id, m.instrument_id, m.venue, m.asset_class, m.symbol, \
    m.base_asset, m.quote_asset, m.settle_asset, m.calendar_id, m.contract_size, m.tick_size, m.qty_step, \
    m.min_order_qty, m.min_notional_usd, m.max_leverage, m.funding_interval_h, m.copy_trading_eligible, \
    m.margin_tiers_json, m.fee_tiers_json, m.status, m.license_class, m.listed_at, m.delisted_at, \
    m.effective_from, m.available_at, m.source_batch, \
    CASE WHEN EXISTS (SELECT 1 FROM instrument_master_scd2 n WHERE n.workspace_id = m.workspace_id \
        AND n.instrument_id = m.instrument_id AND n.effective_from = m.effective_to AND n.available_at <= $4) \
    THEN m.effective_to END AS effective_to \
    FROM instrument_master_scd2 m \
    WHERE m.workspace_id = $1 AND m.venue = $2 AND m.symbol = $3 AND m.available_at <= $4 AND m.effective_from <= $4 \
    AND NOT EXISTS (SELECT 1 FROM instrument_master_scd2 n WHERE n.workspace_id = m.workspace_id \
        AND n.instrument_id = m.instrument_id AND n.effective_from = m.effective_to \
        AND n.effective_from <= $4 AND n.available_at <= $4) \
    ORDER BY m.effective_from DESC LIMIT 1";

const INSTRUMENT_INSERT_SQL: &str = "INSERT INTO instrument_master_scd2 (workspace_id, instrument_id, venue, \
    asset_class, symbol, base_asset, quote_asset, settle_asset, calendar_id, contract_size, tick_size, qty_step, \
    min_order_qty, min_notional_usd, max_leverage, funding_interval_h, copy_trading_eligible, margin_tiers_json, \
    fee_tiers_json, status, license_class, listed_at, delisted_at, effective_from, available_at, source_batch) \
    VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20, $21, \
    $22, $23, $24, $25, $26)";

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

fn license(raw: String) -> Result<LicenseClass, CatalogError> {
    LicenseClass::from_str(&raw).map_err(|e| CatalogError::Decode(e.to_string()))
}

impl UnityCatalogStore {
    /// 写入新 SCD2 版本：同一写事务内锁定活跃版本，校验 `(venue, symbol)` 不漂移到其他 `instrument_id`、
    /// 新版本严格晚于活跃版本（含同点冲突），关闭旧版本 `effective_to` 后插入新版本。任一步失败整体回滚。
    pub async fn upsert_instrument_version(
        &self,
        v: &InstrumentVersion,
    ) -> Result<(), CatalogError> {
        with_backend!(self, |pool, c| {
            let mut tx = pool.begin_with(c::BEGIN_WRITE).await?;
            let active = sqlx::query(&format!(
                "SELECT version_id, instrument_id, effective_from, available_at FROM instrument_master_scd2 \
                 WHERE workspace_id = $1 AND effective_to IS NULL \
                 AND (instrument_id = $2 OR (venue = $3 AND symbol = $4)){}",
                c::FOR_UPDATE
            ))
            .bind(c::uid(v.workspace_id))
            .bind(v.instrument_id.as_i64())
            .bind(&v.venue)
            .bind(&v.symbol)
            .fetch_all(&mut *tx)
            .await?;
            for row in active {
                let active_id: i64 = row.try_get("instrument_id")?;
                if active_id != v.instrument_id.as_i64() {
                    return Err(CatalogError::InstrumentIdDrift {
                        venue: v.venue.clone(),
                        symbol: v.symbol.clone(),
                        active: active_id,
                        proposed: v.instrument_id.as_i64(),
                    });
                }
                let from = c::from_ts(row.try_get("effective_from")?)?;
                let available = c::from_ts(row.try_get("available_at")?)?;
                if v.effective_from <= from || v.available_at < available {
                    return Err(CatalogError::Scd2Conflict(format!(
                        "new version (effective_from {}, available_at {}) must follow active version \
                         (effective_from {}, available_at {})",
                        v.effective_from.0, v.available_at.0, from.0, available.0
                    )));
                }
                sqlx::query(
                    "UPDATE instrument_master_scd2 SET effective_to = $1 WHERE version_id = $2",
                )
                .bind(c::ts(v.effective_from)?)
                .bind(row.try_get::<i64, _>("version_id")?)
                .execute(&mut *tx)
                .await?;
            }
            sqlx::query(INSTRUMENT_INSERT_SQL)
                .bind(c::uid(v.workspace_id))
                .bind(v.instrument_id.as_i64())
                .bind(&v.venue)
                .bind(&v.asset_class)
                .bind(&v.symbol)
                .bind(&v.base_asset)
                .bind(&v.quote_asset)
                .bind(&v.settle_asset)
                .bind(&v.calendar_id)
                .bind(c::dec(v.contract_size))
                .bind(c::dec(v.tick_size))
                .bind(c::dec(v.qty_step))
                .bind(c::dec(v.min_order_qty))
                .bind(c::dec(v.min_notional_usd))
                .bind(c::dec(v.max_leverage))
                .bind(v.funding_interval_h)
                .bind(v.copy_trading_eligible)
                .bind(Json(&v.margin_tiers_json))
                .bind(Json(&v.fee_tiers_json))
                .bind(&v.status)
                .bind(v.license_class.as_str())
                .bind(c::opt_ts(v.listed_at)?)
                .bind(c::opt_ts(v.delisted_at)?)
                .bind(c::ts(v.effective_from)?)
                .bind(c::ts(v.available_at)?)
                .bind(&v.source_batch)
                .execute(&mut *tx)
                .await?;
            tx.commit().await?;
            Ok(())
        })
    }

    /// 返回 `as_of` 时点已可知（`available_at <= as_of`）、已生效且尚未被已可知继任版本取代的版本。
    pub async fn get_instrument_as_of(
        &self,
        workspace_id: Uuid,
        venue: &str,
        symbol: &str,
        as_of: TimestampUs,
    ) -> Result<Option<InstrumentVersion>, CatalogError> {
        with_backend!(self, |pool, c| {
            let row = sqlx::query(INSTRUMENT_AS_OF_SQL)
                .bind(c::uid(workspace_id))
                .bind(venue)
                .bind(symbol)
                .bind(c::ts(as_of)?)
                .fetch_optional(pool)
                .await?;
            let Some(r) = row else { return Ok(None) };
            Ok(Some(InstrumentVersion {
                workspace_id: c::from_uid(r.try_get("workspace_id")?)?,
                instrument_id: InstrumentId(r.try_get("instrument_id")?),
                venue: r.try_get("venue")?,
                asset_class: r.try_get("asset_class")?,
                symbol: r.try_get("symbol")?,
                base_asset: r.try_get("base_asset")?,
                quote_asset: r.try_get("quote_asset")?,
                settle_asset: r.try_get("settle_asset")?,
                calendar_id: r.try_get("calendar_id")?,
                contract_size: c::from_dec(r.try_get("contract_size")?)?,
                tick_size: c::from_dec(r.try_get("tick_size")?)?,
                qty_step: c::from_dec(r.try_get("qty_step")?)?,
                min_order_qty: c::from_dec(r.try_get("min_order_qty")?)?,
                min_notional_usd: c::from_dec(r.try_get("min_notional_usd")?)?,
                max_leverage: c::from_dec(r.try_get("max_leverage")?)?,
                funding_interval_h: r.try_get("funding_interval_h")?,
                copy_trading_eligible: r.try_get("copy_trading_eligible")?,
                margin_tiers_json: r.try_get::<Json<Value>, _>("margin_tiers_json")?.0,
                fee_tiers_json: r.try_get::<Json<Value>, _>("fee_tiers_json")?.0,
                status: r.try_get("status")?,
                license_class: license(r.try_get("license_class")?)?,
                listed_at: c::from_opt_ts(r.try_get("listed_at")?)?,
                delisted_at: c::from_opt_ts(r.try_get("delisted_at")?)?,
                effective_from: c::from_ts(r.try_get("effective_from")?)?,
                effective_to: c::from_opt_ts(r.try_get("effective_to")?)?,
                available_at: c::from_ts(r.try_get("available_at")?)?,
                source_batch: r.try_get("source_batch")?,
            }))
        })
    }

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
}
