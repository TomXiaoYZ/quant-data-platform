//! 单写者所有权、连接器注册、有向血缘图与 KillOrder 单向熔断审计。

use std::str::FromStr;

use chrono::Utc;
use qdp_core::{LicenseClass, TimestampUs};
use serde_json::Value;
use sqlx::types::Json;
use uuid::Uuid;

use super::{
    CatalogError, ConnectorRegistration, KillOrder, LineageEdge, LineageHop, LineageNode,
    TableOwner, UnityCatalogStore, with_backend,
};

/// KillOrder 有效期上限：10 分钟。
pub const MAX_KILL_TTL_US: i64 = 600_000_000;
/// 键名（小写、`-` 归一为 `_`）包含这些片段即视为明文密钥；以 `_ref` 结尾的 Secret 引用名放行。
const SECRET_KEY_MARKERS: [&str; 7] = [
    "secret",
    "api_key",
    "apikey",
    "password",
    "passwd",
    "private_key",
    "access_token",
];

fn find_plaintext_secret(v: &Value) -> Option<String> {
    match v {
        Value::Object(map) => map.iter().find_map(|(k, child)| {
            let key = k.to_ascii_lowercase().replace('-', "_");
            let sensitive = SECRET_KEY_MARKERS.iter().any(|m| key.contains(m));
            if sensitive && !key.ends_with("_ref") {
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

impl UnityCatalogStore {
    /// 登记湖表唯一写者；同一表已被其他写者持有时拒绝（同一写者重复登记则更新 PIT 列与许可）。
    pub async fn register_table_owner(&self, owner: &TableOwner) -> Result<(), CatalogError> {
        let affected = with_backend!(self, |pool, c| {
            sqlx::query(
                "INSERT INTO catalog_table_owners (table_fqn, table_owner, pit_time_col, license_class, updated_at) \
                 VALUES ($1, $2, $3, $4, $5) ON CONFLICT (table_fqn) DO UPDATE SET \
                 pit_time_col = excluded.pit_time_col, license_class = excluded.license_class, \
                 updated_at = excluded.updated_at WHERE catalog_table_owners.table_owner = excluded.table_owner",
            )
            .bind(&owner.table_fqn)
            .bind(&owner.table_owner)
            .bind(&owner.pit_time_col)
            .bind(owner.license_class.as_str())
            .bind(c::ts(now()))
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
        let row: Option<(String, String, String, String)> = with_backend!(self, |pool| {
            sqlx::query_as(
                "SELECT table_fqn, table_owner, pit_time_col, license_class FROM catalog_table_owners \
                 WHERE table_fqn = $1",
            )
            .bind(table_fqn)
            .fetch_optional(pool)
            .await?
        });
        row.map(|(table_fqn, table_owner, pit_time_col, license)| {
            Ok(TableOwner {
                table_fqn,
                table_owner,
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
            .bind(c::ts(now()))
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
            .bind(c::ts(now()))
            .execute(pool)
            .await?
            .rows_affected()
        });
        Ok(affected == 1)
    }

    /// 沿入边反向遍历：返回 `start` 的全部祖先及最短跳数，最多 `max_depth` 跳。
    pub async fn trace_upstream(
        &self,
        workspace_id: Uuid,
        start: &LineageNode,
        max_depth: i32,
    ) -> Result<Vec<LineageHop>, CatalogError> {
        self.trace(workspace_id, start, max_depth, ("dst", "src"))
            .await
    }

    /// 沿出边正向遍历：返回 `start` 的全部后代及最短跳数，最多 `max_depth` 跳。
    pub async fn trace_downstream(
        &self,
        workspace_id: Uuid,
        start: &LineageNode,
        max_depth: i32,
    ) -> Result<Vec<LineageHop>, CatalogError> {
        self.trace(workspace_id, start, max_depth, ("src", "dst"))
            .await
    }

    /// 递归 CTE 遍历；`UNION` 去重加深度上限保证在异常环上也会终止。
    async fn trace(
        &self,
        workspace_id: Uuid,
        start: &LineageNode,
        max_depth: i32,
        (near, far): (&str, &str),
    ) -> Result<Vec<LineageHop>, CatalogError> {
        let sql = format!(
            "WITH RECURSIVE walk(kind, id, depth) AS ( \
             SELECT {far}_kind, {far}_id, 1 FROM lineage_edges \
             WHERE workspace_id = $1 AND {near}_kind = $2 AND {near}_id = $3 \
             UNION SELECT e.{far}_kind, e.{far}_id, w.depth + 1 FROM lineage_edges e \
             JOIN walk w ON e.{near}_kind = w.kind AND e.{near}_id = w.id \
             WHERE e.workspace_id = $1 AND w.depth < $4) \
             SELECT kind, id, MIN(depth) AS depth FROM walk GROUP BY kind, id ORDER BY depth, kind, id"
        );
        let rows: Vec<(String, String, i32)> = with_backend!(self, |pool, c| {
            sqlx::query_as(&sql)
                .bind(c::uid(workspace_id))
                .bind(&start.kind)
                .bind(&start.id)
                .bind(max_depth)
                .fetch_all(pool)
                .await?
        });
        Ok(rows
            .into_iter()
            .map(|(kind, id, depth)| LineageHop {
                node: LineageNode { kind, id },
                depth,
            })
            .collect())
    }

    /// 追加 KillOrder：`action` 只允许 `HALT_NEW` / `FLATTEN`，有效期须在 (0, 10 分钟]，
    /// 并在同一事务内（PostgreSQL 先持表锁）校验 `nonce` 严格大于已记录最大值。
    pub async fn append_kill_order(&self, k: &KillOrder) -> Result<(), CatalogError> {
        if !matches!(k.action.as_str(), "HALT_NEW" | "FLATTEN") {
            return Err(CatalogError::KillOrderRejected(format!(
                "illegal action `{}`",
                k.action
            )));
        }
        let ttl = k.expires_at.0.saturating_sub(k.issued_at.0);
        if ttl <= 0 || ttl > MAX_KILL_TTL_US {
            return Err(CatalogError::KillOrderRejected(format!(
                "ttl {ttl}us outside (0, {MAX_KILL_TTL_US}]us"
            )));
        }
        with_backend!(self, |pool, c| {
            let mut tx = pool.begin().await?;
            if let Some(lock) = c::LOCK_KILL_LOG {
                sqlx::query(lock).execute(&mut *tx).await?;
            }
            let max: Option<i64> = sqlx::query_scalar("SELECT MAX(nonce) FROM kill_orders_log")
                .fetch_one(&mut *tx)
                .await?;
            if let Some(max) = max.filter(|m| k.nonce <= *m) {
                return Err(CatalogError::KillOrderRejected(format!(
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
            .bind(c::ts(k.issued_at))
            .bind(c::ts(k.expires_at))
            .execute(&mut *tx)
            .await?;
            tx.commit().await?;
        });
        Ok(())
    }
}
