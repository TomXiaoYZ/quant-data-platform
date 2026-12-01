//! 规格书第 1 节双数据库类型映射：同一份查询体通过 `pg` / `sqlite` 两个同构模块绑定与解码，
//! SQL 文本本身不分叉（两端都用 `$N` 占位符）。

use super::CatalogError;

fn decode_err(what: &str, raw: &str) -> CatalogError {
    CatalogError::Decode(format!("{what}: {raw}"))
}

/// PostgreSQL 16：`UUID` / `TIMESTAMPTZ` / `NUMERIC` 原生类型。
pub(crate) mod pg {
    use chrono::{DateTime, Utc};
    use qdp_core::TimestampUs;
    use rust_decimal::Decimal;
    use uuid::Uuid;

    use super::super::CatalogError;

    pub type Ts = DateTime<Utc>;
    pub type Uid = Uuid;
    pub type Dec = Decimal;
    /// 行锁后缀：SCD2 读取活跃版本时串行化并发写者。
    pub const FOR_UPDATE: &str = " FOR UPDATE";
    /// `kill_orders_log` 读 `max(nonce)` 前持有的表锁，防止并发事务读到同一最大值。
    pub const LOCK_KILL_LOG: Option<&str> = Some("LOCK TABLE kill_orders_log IN EXCLUSIVE MODE");

    pub fn ts(t: TimestampUs) -> Ts {
        t.to_datetime_utc()
            .expect("TimestampUs within chrono range")
    }
    pub fn from_ts(v: Ts) -> Result<TimestampUs, CatalogError> {
        Ok(TimestampUs::from_datetime_utc(v))
    }
    pub fn uid(u: Uuid) -> Uid {
        u
    }
    pub fn from_uid(v: Uid) -> Result<Uuid, CatalogError> {
        Ok(v)
    }
    pub fn dec(d: Decimal) -> Dec {
        d
    }
    pub fn from_dec(v: Dec) -> Result<Decimal, CatalogError> {
        Ok(v)
    }
}

/// Embedded SQLite：全部落为 `TEXT`（小写 UUID、RFC3339 UTC 定长微秒、定点十进制串），定长格式保证字典序即时间序。
pub(crate) mod sqlite {
    use std::str::FromStr;

    use chrono::DateTime;
    use qdp_core::TimestampUs;
    use rust_decimal::Decimal;
    use uuid::Uuid;

    use super::super::CatalogError;
    use super::decode_err;

    pub type Ts = String;
    pub type Uid = String;
    pub type Dec = String;
    /// SQLite 写事务天然串行（升级写锁冲突即报 BUSY），无需行锁语法。
    pub const FOR_UPDATE: &str = "";
    pub const LOCK_KILL_LOG: Option<&str> = None;

    pub fn ts(t: TimestampUs) -> Ts {
        super::pg::ts(t)
            .format("%Y-%m-%dT%H:%M:%S%.6fZ")
            .to_string()
    }
    pub fn from_ts(v: Ts) -> Result<TimestampUs, CatalogError> {
        DateTime::parse_from_rfc3339(&v)
            .map(|dt| TimestampUs::from_micros(dt.timestamp_micros()))
            .map_err(|_| decode_err("timestamp", &v))
    }
    pub fn uid(u: Uuid) -> Uid {
        u.hyphenated().to_string()
    }
    pub fn from_uid(v: Uid) -> Result<Uuid, CatalogError> {
        Uuid::parse_str(&v).map_err(|_| decode_err("uuid", &v))
    }
    pub fn dec(d: Decimal) -> Dec {
        d.to_string()
    }
    pub fn from_dec(v: Dec) -> Result<Decimal, CatalogError> {
        Decimal::from_str(&v).map_err(|_| decode_err("decimal", &v))
    }
}
