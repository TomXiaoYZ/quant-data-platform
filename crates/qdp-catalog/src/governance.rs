//! 写者身份、单写者所有权与三级访问分类、连接器注册与有界批量血缘遍历。

use std::collections::HashSet;
use std::str::FromStr;

use chrono::Utc;
use qdp_core::{LicenseClass, TimestampUs};
use serde_json::Value;
use sqlx::types::Json;
use uuid::Uuid;

use crate::{
    AccessClass, CatalogError, CatalogStore, ConnectorRegistration, LineageDirection, LineageEdge,
    LineageHop, LineageNode, LineageTrace, TableOwner, with_backend,
};

/// 单次血缘遍历可收录节点数的硬上限，同时约束单层 `IN` 绑定参数个数（SQLite 上限 32766）。
pub const MAX_LINEAGE_NODES: usize = 10_000;
/// 键名按驼峰与 `-`/`_`/`.`/空白拆词并转小写后，去分隔拼接的串含这些片段即视为明文密钥。
const SECRET_KEY_MARKERS: [&str; 6] = [
    "secret",
    "password",
    "passwd",
    "apikey",
    "privatekey",
    "accesstoken",
];

/// 拆词后出现独立的 `token` 词即敏感（`auth_token`、`bearerToken`）；复数配额词 `max_tokens` 不受影响；
/// 末词为 `ref` 的 Secret 引用名（`api_key_ref`、`tokenRef`）放行。
fn is_plaintext_secret_key(key: &str) -> bool {
    let mut words: Vec<String> = Vec::new();
    let mut prev_lower = false;
    for ch in key.chars() {
        if ch == '-' || ch == '_' || ch == '.' || ch.is_whitespace() {
            words.push(String::new());
        } else if words.is_empty() || (ch.is_uppercase() && prev_lower) {
            words.push(ch.to_lowercase().collect());
        } else if let Some(word) = words.last_mut() {
            word.extend(ch.to_lowercase());
        }
        prev_lower = ch.is_lowercase() || ch.is_ascii_digit();
    }
    words.retain(|w| !w.is_empty());
    if words.last().is_some_and(|w| w == "ref") {
        return false;
    }
    let joined = words.concat();
    words.iter().any(|w| w == "token") || SECRET_KEY_MARKERS.iter().any(|m| joined.contains(m))
}

fn find_plaintext_secret(v: &Value) -> Option<String> {
    match v {
        Value::Object(map) => map.iter().find_map(|(k, child)| {
            if is_plaintext_secret_key(k) {
                Some(k.clone())
            } else {
                find_plaintext_secret(child)
            }
        }),
        Value::Array(items) => items.iter().find_map(find_plaintext_secret),
        _ => None,
    }
}

fn now() -> TimestampUs {
    TimestampUs::from_datetime_utc(Utc::now())
}

impl CatalogStore {
    /// 幂等登记写入身份（`kind` 为 `internal` / `external`），使新写者无需改迁移即可持有湖表。
    pub async fn register_writer_identity(
        &self,
        writer_id: &str,
        kind: &str,
    ) -> Result<(), CatalogError> {
        with_backend!(self, |pool| {
            sqlx::query(
                "INSERT INTO writer_identities (writer_id, kind) VALUES ($1, $2) \
                 ON CONFLICT (writer_id) DO NOTHING",
            )
            .bind(writer_id)
            .bind(kind)
            .execute(pool)
            .await?;
        });
        Ok(())
    }

    /// 登记湖表唯一写者；同一表已被其他写者持有时拒绝（同一写者重复登记则更新访问分类、PIT 列与许可）。
    pub async fn register_table_owner(&self, owner: &TableOwner) -> Result<(), CatalogError> {
        let affected = with_backend!(self, |pool, c| {
            sqlx::query(
                "INSERT INTO catalog_table_owners (table_fqn, table_owner, access_class, pit_time_col, \
                 license_class, updated_at) VALUES ($1, $2, $3, $4, $5, $6) ON CONFLICT (table_fqn) DO UPDATE SET \
                 access_class = excluded.access_class, pit_time_col = excluded.pit_time_col, \
                 license_class = excluded.license_class, updated_at = excluded.updated_at \
                 WHERE catalog_table_owners.table_owner = excluded.table_owner",
            )
            .bind(&owner.table_fqn)
            .bind(&owner.table_owner)
            .bind(owner.access_class.as_str())
            .bind(&owner.pit_time_col)
            .bind(owner.license_class.as_str())
            .bind(c::ts(now())?)
            .execute(pool)
            .await?
            .rows_affected()
        });
        if affected == 0 {
            let current = self.get_table_owner(&owner.table_fqn).await?;
            return Err(CatalogError::OwnerConflict {
                table_fqn: owner.table_fqn.clone(),
                owner: current.map(|o| o.table_owner).unwrap_or_default(),
            });
        }
        Ok(())
    }

    pub async fn get_table_owner(
        &self,
        table_fqn: &str,
    ) -> Result<Option<TableOwner>, CatalogError> {
        let row: Option<(String, String, String, String, String)> = with_backend!(self, |pool| {
            sqlx::query_as(
                "SELECT table_fqn, table_owner, access_class, pit_time_col, license_class \
                 FROM catalog_table_owners WHERE table_fqn = $1",
            )
            .bind(table_fqn)
            .fetch_optional(pool)
            .await?
        });
        row.map(|(table_fqn, table_owner, access, pit_time_col, license)| {
            Ok(TableOwner {
                table_fqn,
                table_owner,
                access_class: AccessClass::from_str(&access)?,
                pit_time_col,
                license_class: LicenseClass::from_str(&license)
                    .map_err(|e| CatalogError::Decode(e.to_string()))?,
            })
        })
        .transpose()
    }

    /// 注册或更新连接器；`config_json` 任意层级出现疑似明文密钥键名即拒收。
    pub async fn register_connector(
        &self,
        reg: &ConnectorRegistration,
    ) -> Result<(), CatalogError> {
        if let Some(key) = find_plaintext_secret(&reg.config_json) {
            return Err(CatalogError::PlaintextSecret(key));
        }
        with_backend!(self, |pool, c| {
            sqlx::query(
                "INSERT INTO connector_registry (connector_id, workspace_id, kind, plugin_entrypoint, license_class, \
                 terms_url, export_allowed, config_json, enabled, updated_at) \
                 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10) ON CONFLICT (connector_id) DO UPDATE SET \
                 workspace_id = excluded.workspace_id, kind = excluded.kind, \
                 plugin_entrypoint = excluded.plugin_entrypoint, license_class = excluded.license_class, \
                 terms_url = excluded.terms_url, export_allowed = excluded.export_allowed, \
                 config_json = excluded.config_json, enabled = excluded.enabled, updated_at = excluded.updated_at",
            )
            .bind(&reg.connector_id)
            .bind(c::uid(reg.workspace_id))
            .bind(&reg.kind)
            .bind(&reg.plugin_entrypoint)
            .bind(reg.license_class.as_str())
            .bind(&reg.terms_url)
            .bind(reg.export_allowed)
            .bind(Json(&reg.config_json))
            .bind(reg.enabled)
            .bind(c::ts(now())?)
            .execute(pool)
            .await?;
        });
        Ok(())
    }

    /// 幂等写入一条血缘边；返回 `true` 表示新插入，`false` 表示已存在。
    pub async fn record_lineage_edge(&self, edge: &LineageEdge) -> Result<bool, CatalogError> {
        let affected = with_backend!(self, |pool, c| {
            sqlx::query(
                "INSERT INTO lineage_edges (workspace_id, src_kind, src_id, dst_kind, dst_id, relation, run_id, \
                 metadata_json, created_at) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9) \
                 ON CONFLICT (workspace_id, src_kind, src_id, dst_kind, dst_id, relation) DO NOTHING",
            )
            .bind(c::uid(edge.workspace_id))
            .bind(&edge.src.kind)
            .bind(&edge.src.id)
            .bind(&edge.dst.kind)
            .bind(&edge.dst.id)
            .bind(&edge.relation)
            .bind(&edge.run_id)
            .bind(Json(&edge.metadata_json))
            .bind(c::ts(now())?)
            .execute(pool)
            .await?
            .rows_affected()
        });
        Ok(affected == 1)
    }

    /// 沿入边反向遍历：返回 `start` 的祖先及最短跳数，最多 `max_depth` 跳、[`MAX_LINEAGE_NODES`] 个节点。
    pub async fn trace_upstream(
        &self,
        workspace_id: Uuid,
        start: &LineageNode,
        max_depth: i32,
    ) -> Result<Vec<LineageHop>, CatalogError> {
        let dir = LineageDirection::Upstream;
        let trace = self.trace_lineage(workspace_id, start, dir, max_depth, MAX_LINEAGE_NODES);
        Ok(trace.await?.hops)
    }

    /// 沿出边正向遍历：返回 `start` 的后代及最短跳数，最多 `max_depth` 跳、[`MAX_LINEAGE_NODES`] 个节点。
    pub async fn trace_downstream(
        &self,
        workspace_id: Uuid,
        start: &LineageNode,
        max_depth: i32,
    ) -> Result<Vec<LineageHop>, CatalogError> {
        let dir = LineageDirection::Downstream;
        let trace = self.trace_lineage(workspace_id, start, dir, max_depth, MAX_LINEAGE_NODES);
        Ok(trace.await?.hops)
    }

    /// 按层 BFS，每层只发一条 `(kind, id) IN (...)` 批量查询，SQL 往返数不超过 `max_depth`；
    /// `visited` 预置起点，环上已访问节点不再入队。每层新节点按 `(kind, id)` 排序后收录，
    /// 收满 `max_nodes` 即停止并置 `truncated`；恰好收满时下一层只发 `LIMIT 1` 探测是否仍有出边
    /// （保守标记：出边指向已访问节点时也会置位）。`max_depth <= 0` 或 `max_nodes == 0` 返回空结果，
    /// `max_nodes` 超过 [`MAX_LINEAGE_NODES`] 返回 [`CatalogError::InvalidArgument`]。
    pub async fn trace_lineage(
        &self,
        workspace_id: Uuid,
        start: &LineageNode,
        direction: LineageDirection,
        max_depth: i32,
        max_nodes: usize,
    ) -> Result<LineageTrace, CatalogError> {
        if max_nodes > MAX_LINEAGE_NODES {
            return Err(CatalogError::InvalidArgument(format!(
                "max_nodes {max_nodes} exceeds {MAX_LINEAGE_NODES}"
            )));
        }
        let (near, far) = match direction {
            LineageDirection::Upstream => ("dst", "src"),
            LineageDirection::Downstream => ("src", "dst"),
        };
        let mut trace = LineageTrace::default();
        let mut visited = HashSet::from([start.clone()]);
        let mut frontier = vec![start.clone()];
        for depth in 1..=max_depth {
            if frontier.is_empty() || max_nodes == 0 {
                break;
            }
            let pairs: Vec<String> = (0..frontier.len())
                .map(|i| format!("(${}, ${})", 2 * i + 2, 2 * i + 3))
                .collect();
            let room = max_nodes - trace.hops.len();
            let sql = format!(
                "SELECT {far}_kind, {far}_id FROM lineage_edges \
                 WHERE workspace_id = $1 AND ({near}_kind, {near}_id) IN ({}){}",
                pairs.join(", "),
                if room == 0 { " LIMIT 1" } else { "" }
            );
            let rows: Vec<(String, String)> = with_backend!(self, |pool, c| {
                let mut query = sqlx::query_as(&sql).bind(c::uid(workspace_id));
                for node in &frontier {
                    query = query.bind(&node.kind).bind(&node.id);
                }
                query.fetch_all(pool).await?
            });
            trace.round_trips += 1;
            if room == 0 {
                trace.truncated = !rows.is_empty();
                break;
            }
            let mut layer: Vec<LineageNode> = rows
                .into_iter()
                .map(|(kind, id)| LineageNode { kind, id })
                .filter(|node| visited.insert(node.clone()))
                .collect();
            layer.sort_by(|a, b| (&a.kind, &a.id).cmp(&(&b.kind, &b.id)));
            trace.truncated = layer.len() > room;
            layer.truncate(room);
            trace.hops.extend(layer.iter().map(|node| LineageHop {
                node: node.clone(),
                depth,
            }));
            if trace.truncated {
                break;
            }
            frontier = layer;
        }
        Ok(trace)
    }
}
