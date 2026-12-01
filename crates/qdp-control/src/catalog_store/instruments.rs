//! SCD2 时态标的主数据与研究→执行标的折算映射。

use std::str::FromStr;

use qdp_core::{InstrumentId, LicenseClass, TimestampUs};
use sqlx::Row;
use uuid::Uuid;

use super::{CatalogError, InstrumentMapping, InstrumentVersion, UnityCatalogStore, with_backend};

/// 时点查询：旧版本的 `effective_to` 只有在继任版本于 `as_of` 时已可见（`available_at <= as_of`）时才暴露，
/// 避免把未来才写入的关闭信息泄漏给历史时点。
const INSTRUMENT_AS_OF_SQL: &str = "SELECT m.workspace_id, m.instrument_id, m.venue, m.asset_class, m.symbol, \
    m.base_asset, m.quote_asset, m.settle_asset, m.calendar_id, m.contract_size, m.tick_size, m.qty_step, \
    m.min_order_qty, m.status, m.license_class, m.effective_from, m.available_at, m.source_batch, \
    CASE WHEN EXISTS (SELECT 1 FROM instrument_master_scd2 n WHERE n.workspace_id = m.workspace_id \
        AND n.instrument_id = m.instrument_id AND n.effective_from = m.effective_to AND n.available_at <= $4) \
    THEN m.effective_to END AS effective_to \
    FROM instrument_master_scd2 m \
    WHERE m.workspace_id = $1 AND m.venue = $2 AND m.symbol = $3 AND m.available_at <= $4 AND m.effective_from <= $4 \
    ORDER BY m.effective_from DESC LIMIT 1";

const INSTRUMENT_INSERT_SQL: &str = "INSERT INTO instrument_master_scd2 (workspace_id, instrument_id, venue, \
    asset_class, symbol, base_asset, quote_asset, settle_asset, calendar_id, contract_size, tick_size, qty_step, \
    min_order_qty, status, license_class, effective_from, available_at, source_batch) \
    VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18)";

const MAPPING_AS_OF_SQL: &str = "SELECT research_inst_id, exec_inst_id, conversion_mode, fixed_multiplier, \
    price_ratio_basis, effective_from, effective_to, available_at FROM instrument_mappings \
    WHERE workspace_id = $1 AND research_inst_id = $2 AND available_at <= $3 AND effective_from <= $3 \
    AND (effective_to IS NULL OR effective_to > $3) ORDER BY exec_inst_id";

fn license(raw: String) -> Result<LicenseClass, CatalogError> {
    LicenseClass::from_str(&raw).map_err(|e| CatalogError::Decode(e.to_string()))
}

impl UnityCatalogStore {
    /// 写入新 SCD2 版本：同一事务内锁定活跃版本，校验 `(venue, symbol)` 不漂移到其他 `instrument_id`、
    /// 新版本严格晚于活跃版本（含同点冲突），关闭旧版本 `effective_to` 后插入新版本。任一步失败整体回滚。
    pub async fn upsert_instrument_version(
        &self,
        v: &InstrumentVersion,
    ) -> Result<(), CatalogError> {
        with_backend!(self, |pool, c| {
            let mut tx = pool.begin().await?;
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
                .bind(c::ts(v.effective_from))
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
                .bind(&v.status)
                .bind(v.license_class.as_str())
                .bind(c::ts(v.effective_from))
                .bind(c::ts(v.available_at))
                .bind(&v.source_batch)
                .execute(&mut *tx)
                .await?;
            tx.commit().await?;
            Ok(())
        })
    }

    /// 返回 `as_of` 时点已可知（`available_at <= as_of`）且已生效的最新版本。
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
                .bind(c::ts(as_of))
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
                status: r.try_get("status")?,
                license_class: license(r.try_get("license_class")?)?,
                effective_from: c::from_ts(r.try_get("effective_from")?)?,
                effective_to: r
                    .try_get::<Option<c::Ts>, _>("effective_to")?
                    .map(c::from_ts)
                    .transpose()?,
                available_at: c::from_ts(r.try_get("available_at")?)?,
                source_batch: r.try_get("source_batch")?,
            }))
        })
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
                .bind(c::ts(as_of))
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
                        effective_to: r
                            .try_get::<Option<c::Ts>, _>("effective_to")?
                            .map(c::from_ts)
                            .transpose()?,
                        available_at: c::from_ts(r.try_get("available_at")?)?,
                    })
                })
                .collect()
        })
    }
}
