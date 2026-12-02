//! Unity Catalog 强类型领域模型；枚举类列以 `String` 承载，由迁移脚本的 `CHECK` 约束兜底。

use qdp_core::{InstrumentId, LicenseClass, TimestampUs};
use rust_decimal::Decimal;
use serde_json::Value;
use uuid::Uuid;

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

/// `catalog_table_owners`：湖表唯一写者登记。
#[derive(Debug, Clone, PartialEq)]
pub struct TableOwner {
    pub table_fqn: String,
    pub table_owner: String,
    pub pit_time_col: String,
    pub license_class: LicenseClass,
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
