//! 平台目录强类型领域模型；枚举类列多以 `String` 承载，由迁移脚本的 `CHECK` 约束兜底。

use std::str::FromStr;

use qdp_core::{InstrumentId, LicenseClass, TimestampUs};
use rust_decimal::Decimal;
use serde_json::Value;
use uuid::Uuid;

use crate::CatalogError;

/// `instrument_master_scd2` 的一个版本。写入时 `effective_to` 被忽略，由仓储在关闭旧版本时维护。
#[derive(Debug, Clone, PartialEq)]
pub struct InstrumentVersion {
    pub workspace_id: Uuid,
    pub instrument_id: InstrumentId,
    pub venue: String,
    pub asset_class: String,
    pub symbol: String,
    pub base_asset: Option<String>,
    pub quote_asset: String,
    pub settle_asset: String,
    pub calendar_id: String,
    pub contract_size: Decimal,
    pub tick_size: Decimal,
    pub qty_step: Decimal,
    pub min_order_qty: Decimal,
    pub min_notional_usd: Decimal,
    pub max_leverage: Decimal,
    /// 永续资金费结算周期（小时）：`1 | 2 | 4 | 8`，非永续为 `None`。
    pub funding_interval_h: Option<i16>,
    pub copy_trading_eligible: Option<bool>,
    pub margin_tiers_json: Value,
    pub fee_tiers_json: Value,
    pub status: String,
    pub license_class: LicenseClass,
    pub listed_at: Option<TimestampUs>,
    pub delisted_at: Option<TimestampUs>,
    pub effective_from: TimestampUs,
    pub effective_to: Option<TimestampUs>,
    pub available_at: TimestampUs,
    pub source_batch: String,
}

/// `catalog_table_owners`：湖表唯一写者登记。
#[derive(Debug, Clone, PartialEq)]
pub struct TableOwner {
    pub table_fqn: String,
    pub table_owner: String,
    pub access_class: AccessClass,
    pub pit_time_col: String,
    pub license_class: LicenseClass,
}

/// 三级表访问分类：`open` 直读、`metered` 经读计量网关、`protected` 仅受控评估可读。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum AccessClass {
    Open,
    #[default]
    Metered,
    Protected,
}

impl AccessClass {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Open => "open",
            Self::Metered => "metered",
            Self::Protected => "protected",
        }
    }
}

impl FromStr for AccessClass {
    type Err = CatalogError;

    fn from_str(s: &str) -> Result<Self, CatalogError> {
        match s {
            "open" => Ok(Self::Open),
            "metered" => Ok(Self::Metered),
            "protected" => Ok(Self::Protected),
            other => Err(CatalogError::InvalidArgument(format!(
                "access_class `{other}` (expected open | metered | protected)"
            ))),
        }
    }
}

/// `connector_registry`：`config_json` 只允许 Secret 引用名（如 `api_key_ref`），禁止明文密钥。
#[derive(Debug, Clone, PartialEq)]
pub struct ConnectorRegistration {
    pub connector_id: String,
    pub workspace_id: Uuid,
    pub kind: String,
    pub plugin_entrypoint: String,
    pub license_class: LicenseClass,
    pub terms_url: Option<String>,
    pub export_allowed: bool,
    pub config_json: Value,
    pub enabled: bool,
}

/// 血缘图节点：`kind` 取值见 `lineage_edges` 的 `CHECK` 枚举。
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct LineageNode {
    pub kind: String,
    pub id: String,
}

impl LineageNode {
    pub fn new(kind: &str, id: &str) -> Self {
        Self {
            kind: kind.to_owned(),
            id: id.to_owned(),
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct LineageEdge {
    pub workspace_id: Uuid,
    pub src: LineageNode,
    pub dst: LineageNode,
    pub relation: String,
    pub run_id: Option<String>,
    pub metadata_json: Value,
}

/// 遍历结果：节点及其距起点的最短跳数（从 1 开始）。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LineageHop {
    pub node: LineageNode,
    pub depth: i32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LineageDirection {
    /// 沿入边反向遍历祖先。
    Upstream,
    /// 沿出边正向遍历后代。
    Downstream,
}

/// 有界遍历结果：`truncated` 表示达到 `max_nodes` 后仍有未收录节点，`round_trips` 为实际 SQL 往返数。
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct LineageTrace {
    pub hops: Vec<LineageHop>,
    pub truncated: bool,
    pub round_trips: usize,
}
