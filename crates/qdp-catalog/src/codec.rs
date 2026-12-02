//! 规格书第 1 节双数据库类型映射：同一份查询体通过 `pg` / `sqlite` 两个同构模块绑定与解码，
//! SQL 文本本身不分叉（两端都用 `$N` 占位符）。

use crate::CatalogError;

fn decode_err(what: &str, raw: &str) -> CatalogError {
    CatalogError::Decode(format!("{what}: {raw}"))
}

/// 可落库时间范围 `[0000-01-01T00:00:00Z, 9999-12-31T23:59:59.999999Z]`：4 位年份保证 SQLite 定长串字典序即时间序。
const MIN_TS_US: i64 = -62_167_219_200_000_000;
const MAX_TS_US: i64 = 253_402_300_799_999_999;

/// PostgreSQL 16：`UUID` / `TIMESTAMPTZ` / `NUMERIC` 原生类型。
pub mod pg {
    use chrono::{DateTime, Utc};
    use qdp_core::TimestampUs;
    use rust_decimal::Decimal;
    use uuid::Uuid;

    use super::{MAX_TS_US, MIN_TS_US};
    use crate::CatalogError;

    pub type Ts = DateTime<Utc>;
    pub type Uid = Uuid;
    pub type Dec = Decimal;
    /// 行锁后缀：SCD2 读取活跃版本时串行化并发写者。
    pub const FOR_UPDATE: &str = " FOR UPDATE";
    /// 先读后写前持有的表锁（如读取某表当前最大序号再追加），防止并发事务读到同一最大值。
    pub fn lock_table(table: &str) -> Option<String> {
        Some(format!("LOCK TABLE {table} IN EXCLUSIVE MODE"))
    }
    /// 事务级咨询锁：在目标表可能尚不存在时（如首次冷建 `_qdp_platform_migrations`）串行化多实例。
    pub fn advisory_xact_lock(key: &str) -> Option<String> {
        Some(format!("SELECT pg_advisory_xact_lock(hashtext('{key}'))"))
    }
    /// 写事务起始语句：PostgreSQL 靠行锁/表锁串行化，普通 `BEGIN` 即可。
    pub const BEGIN_WRITE: &str = "BEGIN";

    pub fn ts(t: TimestampUs) -> Result<Ts, CatalogError> {
        (MIN_TS_US..=MAX_TS_US)
            .contains(&t.0)
            .then(|| t.to_datetime_utc())
            .flatten()
            .ok_or(CatalogError::TimestampOutOfRange(t.0))
    }
    pub fn from_ts(v: Ts) -> Result<TimestampUs, CatalogError> {
        Ok(TimestampUs::from_datetime_utc(v))
    }
    pub fn opt_ts(t: Option<TimestampUs>) -> Result<Option<Ts>, CatalogError> {
        t.map(ts).transpose()
    }
    pub fn from_opt_ts(v: Option<Ts>) -> Result<Option<TimestampUs>, CatalogError> {
        v.map(from_ts).transpose()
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
pub mod sqlite {
    use std::str::FromStr;

    use chrono::DateTime;
    use qdp_core::TimestampUs;
    use rust_decimal::Decimal;
    use uuid::Uuid;

    use super::decode_err;
    use crate::CatalogError;

    pub type Ts = String;
    pub type Uid = String;
    pub type Dec = String;
    /// SQLite 无行锁语法：写事务以 `BEGIN IMMEDIATE` 开启，读前即持写锁，
    /// 避免 WAL 下先读后写的快照升级冲突（`SQLITE_BUSY_SNAPSHOT`）。
    pub const FOR_UPDATE: &str = "";
    pub fn lock_table(_table: &str) -> Option<String> {
        None
    }
    pub fn advisory_xact_lock(_key: &str) -> Option<String> {
        None
    }
    pub const BEGIN_WRITE: &str = "BEGIN IMMEDIATE";

    pub fn ts(t: TimestampUs) -> Result<Ts, CatalogError> {
        Ok(super::pg::ts(t)?
            .format("%Y-%m-%dT%H:%M:%S%.6fZ")
            .to_string())
    }
    pub fn from_ts(v: Ts) -> Result<TimestampUs, CatalogError> {
        DateTime::parse_from_rfc3339(&v)
            .map(|dt| TimestampUs::from_micros(dt.timestamp_micros()))
            .map_err(|_| decode_err("timestamp", &v))
    }
    pub fn opt_ts(t: Option<TimestampUs>) -> Result<Option<Ts>, CatalogError> {
        t.map(ts).transpose()
    }
    pub fn from_opt_ts(v: Option<Ts>) -> Result<Option<TimestampUs>, CatalogError> {
        v.map(from_ts).transpose()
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
