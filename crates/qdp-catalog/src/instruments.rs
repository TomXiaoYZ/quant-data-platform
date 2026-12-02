//! SCD2 时态标的主数据：单标的时点查询与批量 Arrow `RecordBatch` 维表导出。

use std::str::FromStr;
use std::sync::Arc;

use arrow::array::{
    ArrayRef, BooleanArray, Decimal128Array, Int16Array, Int64Array, StringArray,
    TimestampMicrosecondArray,
};
use arrow::record_batch::RecordBatch;
use qdp_core::{InstrumentId, LicenseClass, TimestampUs};
use rust_decimal::Decimal;
use serde_json::Value;
use sqlx::Row;
use sqlx::types::Json;
use uuid::Uuid;

use crate::{CatalogError, CatalogStore, InstrumentVersion, with_backend};

/// 时点查询（双时态），`$1 = workspace_id`、`$2 = as_of`，`filter` 追加标的过滤条件：
/// - 已被 `as_of` 时可知（`available_at <= as_of`）且已生效（`effective_from <= as_of`）的继任版本取代的旧版本不再返回，
///   因此标的改代码（同一 `instrument_id` 从旧 `symbol` 演进到新 `symbol`）后按旧代码查询得到 `None`；
/// - 旧版本的 `effective_to` 只有在继任版本于 `as_of` 时已可知时才暴露，避免把未来才写入的关闭信息泄漏给历史时点。
fn instrument_as_of_sql(filter: &str, order: &str) -> String {
    format!(
        "SELECT m.workspace_id, m.instrument_id, m.venue, m.asset_class, m.symbol, \
    m.base_asset, m.quote_asset, m.settle_asset, m.calendar_id, m.contract_size, m.tick_size, m.qty_step, \
    m.min_order_qty, m.min_notional_usd, m.max_leverage, m.funding_interval_h, m.copy_trading_eligible, \
    m.margin_tiers_json, m.fee_tiers_json, m.status, m.license_class, m.listed_at, m.delisted_at, \
    m.effective_from, m.available_at, m.source_batch, \
    CASE WHEN EXISTS (SELECT 1 FROM instrument_master_scd2 n WHERE n.workspace_id = m.workspace_id \
        AND n.instrument_id = m.instrument_id AND n.effective_from = m.effective_to AND n.available_at <= $2) \
    THEN m.effective_to END AS effective_to \
    FROM instrument_master_scd2 m \
    WHERE m.workspace_id = $1 AND {filter} AND m.available_at <= $2 AND m.effective_from <= $2 \
    AND NOT EXISTS (SELECT 1 FROM instrument_master_scd2 n WHERE n.workspace_id = m.workspace_id \
        AND n.instrument_id = m.instrument_id AND n.effective_from = m.effective_to \
        AND n.effective_from <= $2 AND n.available_at <= $2) \
    ORDER BY {order}"
    )
}

/// 两个后端共用的行解码：`$c` 为对应方言的 codec 模块。
macro_rules! decode_instrument {
    ($r:expr, $c:ident) => {{
        let r = $r;
        InstrumentVersion {
            workspace_id: $c::from_uid(r.try_get("workspace_id")?)?,
            instrument_id: InstrumentId(r.try_get("instrument_id")?),
            venue: r.try_get("venue")?,
            asset_class: r.try_get("asset_class")?,
            symbol: r.try_get("symbol")?,
            base_asset: r.try_get("base_asset")?,
            quote_asset: r.try_get("quote_asset")?,
            settle_asset: r.try_get("settle_asset")?,
            calendar_id: r.try_get("calendar_id")?,
            contract_size: $c::from_dec(r.try_get("contract_size")?)?,
            tick_size: $c::from_dec(r.try_get("tick_size")?)?,
            qty_step: $c::from_dec(r.try_get("qty_step")?)?,
            min_order_qty: $c::from_dec(r.try_get("min_order_qty")?)?,
            min_notional_usd: $c::from_dec(r.try_get("min_notional_usd")?)?,
            max_leverage: $c::from_dec(r.try_get("max_leverage")?)?,
            funding_interval_h: r.try_get("funding_interval_h")?,
            copy_trading_eligible: r.try_get("copy_trading_eligible")?,
            margin_tiers_json: r.try_get::<Json<Value>, _>("margin_tiers_json")?.0,
            fee_tiers_json: r.try_get::<Json<Value>, _>("fee_tiers_json")?.0,
            status: r.try_get("status")?,
            license_class: license(r.try_get("license_class")?)?,
            listed_at: $c::from_opt_ts(r.try_get("listed_at")?)?,
            delisted_at: $c::from_opt_ts(r.try_get("delisted_at")?)?,
            effective_from: $c::from_ts(r.try_get("effective_from")?)?,
            effective_to: $c::from_opt_ts(r.try_get("effective_to")?)?,
            available_at: $c::from_ts(r.try_get("available_at")?)?,
            source_batch: r.try_get("source_batch")?,
        }
    }};
}

/// 批量主数据查询每条语句绑定的标的 ID 上限：语句形状固定（满块 + 尾块），单语句准备开销恒定。
pub const INSTRUMENT_BATCH_CHUNK: usize = 1_000;

const INSTRUMENT_INSERT_SQL: &str = "INSERT INTO instrument_master_scd2 (workspace_id, instrument_id, venue, \
    asset_class, symbol, base_asset, quote_asset, settle_asset, calendar_id, contract_size, tick_size, qty_step, \
    min_order_qty, min_notional_usd, max_leverage, funding_interval_h, copy_trading_eligible, margin_tiers_json, \
    fee_tiers_json, status, license_class, listed_at, delisted_at, effective_from, available_at, source_batch) \
    VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20, $21, \
    $22, $23, $24, $25, $26)";

fn license(raw: String) -> Result<LicenseClass, CatalogError> {
    LicenseClass::from_str(&raw).map_err(|e| CatalogError::Decode(e.to_string()))
}

impl CatalogStore {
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
            let sql = instrument_as_of_sql(
                "m.venue = $3 AND m.symbol = $4",
                "m.effective_from DESC LIMIT 1",
            );
            let row = sqlx::query(&sql)
                .bind(c::uid(workspace_id))
                .bind(c::ts(as_of)?)
                .bind(venue)
                .bind(symbol)
                .fetch_optional(pool)
                .await?;
            row.map(|r| Ok(decode_instrument!(r, c))).transpose()
        })
    }

    /// 批量双时态时点查询：输入 ID 排序去重后按 [`INSTRUMENT_BATCH_CHUNK`] 分块查询（语句形状固定、
    /// 远离 SQLite 32,766 绑定参数上限），取回各标的在 `as_of` 时点的生效版本（含改代码后的新代码），
    /// 按 `instrument_id` 升序导出为 Arrow `RecordBatch`，供 DataFusion 维表直接关联；未知标的不出行。
    pub async fn get_instruments_as_of_batch(
        &self,
        workspace_id: Uuid,
        instrument_ids: &[InstrumentId],
        as_of: TimestampUs,
    ) -> Result<RecordBatch, CatalogError> {
        let mut ids: Vec<i64> = instrument_ids.iter().map(|id| id.as_i64()).collect();
        ids.sort_unstable();
        ids.dedup();
        let mut rows = Vec::new();
        for chunk in ids.chunks(INSTRUMENT_BATCH_CHUNK) {
            let params: Vec<String> = (3..chunk.len() + 3).map(|i| format!("${i}")).collect();
            let filter = format!("m.instrument_id IN ({})", params.join(", "));
            let sql = instrument_as_of_sql(&filter, "m.instrument_id, m.effective_from DESC");
            with_backend!(self, |pool, c| {
                let mut query = sqlx::query(&sql)
                    .bind(c::uid(workspace_id))
                    .bind(c::ts(as_of)?);
                for id in chunk {
                    query = query.bind(*id);
                }
                for r in query.fetch_all(pool).await? {
                    rows.push(decode_instrument!(r, c));
                }
            });
        }
        rows.dedup_by_key(|v| v.instrument_id);
        instruments_to_record_batch(&rows)
    }
}

type Col = (&'static str, ArrayRef, bool);

/// 定点列统一导出为 `Decimal128(38, 10)`（覆盖迁移中全部 `NUMERIC(p, s≤10)` 列）：规范化后小数位超过 10
/// 或放大到 10 位小数后超出 38 位十进制精度时返回 [`CatalogError::Decode`]，绝不静默舍入或缩放。
fn decimal_col<'a>(
    name: &'static str,
    rows: &'a [InstrumentVersion],
    f: impl Fn(&'a InstrumentVersion) -> Decimal,
) -> Result<Col, CatalogError> {
    let values = rows
        .iter()
        .map(|v| {
            let d = f(v).normalize();
            10_i128
                .checked_pow(10_u32.saturating_sub(d.scale()))
                .filter(|_| d.scale() <= 10)
                .and_then(|factor| d.mantissa().checked_mul(factor))
                .filter(|m| m.unsigned_abs() < 10_u128.pow(38))
                .map(Some)
                .ok_or_else(|| {
                    CatalogError::Decode(format!("{name} {d} exceeds Decimal128(38, 10)"))
                })
        })
        .collect::<Result<Vec<_>, _>>()?;
    let array = Decimal128Array::from_iter(values).with_precision_and_scale(38, 10)?;
    Ok((name, Arc::new(array), false))
}

fn str_col<'a>(
    name: &'static str,
    rows: &'a [InstrumentVersion],
    f: impl Fn(&'a InstrumentVersion) -> Option<String>,
) -> Col {
    (
        name,
        Arc::new(StringArray::from_iter(rows.iter().map(f))),
        false,
    )
}

fn ts_col<'a>(
    name: &'static str,
    nullable: bool,
    rows: &'a [InstrumentVersion],
    f: impl Fn(&'a InstrumentVersion) -> Option<TimestampUs>,
) -> Col {
    let values = rows.iter().map(|v| f(v).map(|t| t.0));
    let array = TimestampMicrosecondArray::from_iter(values).with_timezone("UTC");
    (name, Arc::new(array), nullable)
}

/// SCD2 版本列表转 Arrow：时间列为 `Timestamp(Microsecond, "UTC")`，JSON 列为 UTF-8 文本。
pub fn instruments_to_record_batch(
    rows: &[InstrumentVersion],
) -> Result<RecordBatch, CatalogError> {
    let s = |f: fn(&InstrumentVersion) -> &String| move |v: &InstrumentVersion| Some(f(v).clone());
    let columns = vec![
        str_col("workspace_id", rows, |v| Some(v.workspace_id.to_string())),
        (
            "instrument_id",
            Arc::new(Int64Array::from_iter_values(
                rows.iter().map(|v| v.instrument_id.as_i64()),
            )),
            false,
        ),
        str_col("venue", rows, s(|v| &v.venue)),
        str_col("asset_class", rows, s(|v| &v.asset_class)),
        str_col("symbol", rows, s(|v| &v.symbol)),
        (
            "base_asset",
            Arc::new(StringArray::from_iter(
                rows.iter().map(|v| v.base_asset.as_deref()),
            )),
            true,
        ),
        str_col("quote_asset", rows, s(|v| &v.quote_asset)),
        str_col("settle_asset", rows, s(|v| &v.settle_asset)),
        str_col("calendar_id", rows, s(|v| &v.calendar_id)),
        decimal_col("contract_size", rows, |v| v.contract_size)?,
        decimal_col("tick_size", rows, |v| v.tick_size)?,
        decimal_col("qty_step", rows, |v| v.qty_step)?,
        decimal_col("min_order_qty", rows, |v| v.min_order_qty)?,
        decimal_col("min_notional_usd", rows, |v| v.min_notional_usd)?,
        decimal_col("max_leverage", rows, |v| v.max_leverage)?,
        (
            "funding_interval_h",
            Arc::new(Int16Array::from_iter(
                rows.iter().map(|v| v.funding_interval_h),
            )),
            true,
        ),
        (
            "copy_trading_eligible",
            Arc::new(BooleanArray::from_iter(
                rows.iter().map(|v| v.copy_trading_eligible),
            )),
            true,
        ),
        str_col("margin_tiers_json", rows, |v| {
            Some(v.margin_tiers_json.to_string())
        }),
        str_col("fee_tiers_json", rows, |v| {
            Some(v.fee_tiers_json.to_string())
        }),
        str_col("status", rows, s(|v| &v.status)),
        str_col("license_class", rows, |v| {
            Some(v.license_class.as_str().to_owned())
        }),
        ts_col("listed_at", true, rows, |v| v.listed_at),
        ts_col("delisted_at", true, rows, |v| v.delisted_at),
        ts_col("effective_from", false, rows, |v| Some(v.effective_from)),
        ts_col("effective_to", true, rows, |v| v.effective_to),
        ts_col("available_at", false, rows, |v| Some(v.available_at)),
        str_col("source_batch", rows, s(|v| &v.source_batch)),
    ];
    Ok(RecordBatch::try_from_iter_with_nullable(columns)?)
}
