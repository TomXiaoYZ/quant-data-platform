---
type: spec
owner: quant-data-platform
author: antigravity/de-lab
updated: 2026-12-01
sources: [../adr/0001-pure-rust-single-binary-architecture.md, ../architecture/lakehouse-and-unity-catalog.md]
confidence: verified
review_by: 2027-03-01
---
# M0 技术规格书（一）：Workspace 基线、`qdp-core` 时态类型与 `qdp-lake` 分区原子提交器

本文面向存储与核心领域层实现者，定义 QDP 16-Crate 纯血 Rust 工作区编译约束、`qdp-core` 时态防前视基础类型、五层 Apache Iceberg v2 物理表结构及 `qdp-lake` 单写者分区原子提交协议。读完本文可直接实现并通过 `M0` 存储互通门禁（`G0`）。

## 1. Cargo Workspace 全局编译与合规铁律

根 `Cargo.toml` 统一管理 16 个服务端 Crate（`bindings/qdp-py` 作为独立客户端目录隔离在服务端依赖图之外）：

```toml
[workspace]
resolver = "3"
members = ["crates/*"]

[workspace.package]
edition = "2024"
rust-version = "1.85"
license = "Apache-2.0"

[workspace.lints.rust]
unsafe_code = "forbid"
unused_must_use = "deny"

[workspace.lints.clippy]
all = "deny"
dbg_macro = "deny"
todo = "deny"
unwrap_used = "deny"
```

- **零 C/C++ 捆绑铁律**：禁止引入 `duckdb`（bundled）、`openssl-sys` 或任何非纯 Rust 原生存储引擎；TLS 统一采用 `rustls`，压缩统一采用纯 Rust 或静态受控 `zstd`/`flate2`。
- **许可证门禁（`deny.toml`）**：仅放行 `Apache-2.0`、`MIT`、`BSD-2-Clause`、`BSD-3-Clause`、`ISC`、`Unicode-3.0`、`Zlib`；物理拒收 `GPL-*`、`AGPL-*`、`SSPL` 与 `Commons Clause`。

## 2. `crates/qdp-core` 基础领域与时态原语

### 2.1 确定性标的身份与双时点时间戳

```rust
/// UTC 微秒时间戳（禁止使用无时区 NaiveDateTime 参与跨表对齐或复权判断）
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct TimestampUs(pub i64);

/// 跨改名/拆股稳定的 63-bit 正整数标的 ID：sha256(canonical_key)[0..8] 大端掩码
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct InstrumentId(pub i64);

impl InstrumentId {
    pub fn from_canonical_key(key: &str) -> Self {
        let digest = sha2::Sha256::digest(key.as_bytes());
        let raw = u64::from_be_bytes([
            digest[0], digest[1], digest[2], digest[3],
            digest[4], digest[5], digest[6], digest[7],
        ]);
        Self((raw & (i64::MAX as u64)) as i64)
    }
}
```

### 2.2 编译期收盘隔离（`ClosedBar` vs `PartialBar`）

`PartialBar` 不实现 `Into<ClosedBar>` 或 `AsRef<ClosedBar>`，在类型层面阻断盘中未封存数据进入特征计算或回测内核：

```rust
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ClosedBar {
    pub instrument_id: InstrumentId,
    pub open_time: TimestampUs,
    pub close_time: TimestampUs,
    pub available_at: TimestampUs, // 构造不变量：available_at >= close_time
    pub open: f64,
    pub high: f64,
    pub low: f64,
    pub close: f64,
    pub volume: f64,
    pub turnover: Option<f64>,
    pub mark_close: Option<f64>,
    pub funding_rate: Option<f64>,
}

impl ClosedBar {
    pub fn try_new(/* fields */) -> Result<Self, CoreInvariantError> {
        // 强制校验：
        // 1. close_time > open_time && available_at >= close_time
        // 2. low > 0.0 && low <= open.min(close) && high >= open.max(close) && volume >= 0.0
        // 3. 所有数值 is_finite()
    }
}

/// 仅供实时监控面板消费的盘中快照，禁止进入 Indicator::update 或 Strategy::on_bar
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PartialBar {
    pub instrument_id: InstrumentId,
    pub open_time: TimestampUs,
    pub observed_at: TimestampUs,
    pub last_price: f64,
    pub mark_price: Option<f64>,
    pub bid_price: Option<f64>,
    pub ask_price: Option<f64>,
}
```

### 2.3 只读时点上下文与金融交易日历

```rust
pub trait AsOfCtx: Send + Sync {
    fn cutoff_time(&self) -> TimestampUs;
    fn get_asof_f64(&self, source: &str, field: &str) -> Option<f64>;
    fn get_asof_str(&self, source: &str, field: &str) -> Option<&str>;
    fn is_in_pit_universe(&self, universe_id: &str, inst: InstrumentId) -> bool;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SessionKind {
    RegularClose, // 如 XNYS 16:00 ET
    EarlyClose,   // 如感恩节次日 / 独立日前日 / 平安夜 13:00 ET 半日市
}

pub trait TradingCalendar: Send + Sync {
    fn calendar_id(&self) -> &'static str; // "XNYS" | "US_FED_FILING" | "CRYPTO_24X7"
    fn is_session(&self, date: chrono::NaiveDate) -> bool;
    fn session_bounds(&self, date: chrono::NaiveDate) -> Option<(TimestampUs, TimestampUs, SessionKind)>;
    fn prev_sessions(&self, date: chrono::NaiveDate, count: usize) -> Vec<chrono::NaiveDate>;
}
```

- **日历强制不变量**：美股日线法定 `available_at = session_close(day) + 20m`（常规盘 `16:20 ET`，半日市 `13:20 ET`）；美国联邦监管申报日历须显式处理周末顺延（周六前移周五、周日后移周一、2021 年起纳入六月节、跨年元旦观察日落在 `12-31`）。

## 3. 五层 Apache Iceberg v2 湖表物理规范

所有表统一 `format-version = 2`，Parquet 采用 `ZSTD(level=3)` 压缩，每个列显式绑定稳定 `PARQUET:field_id`：

| 层级 | 命名空间与核心表 | 唯一合法写者 | 分区规范（Identity / Month） | 物理排序键（Sort Order） | Parquet 统计与写约束 |
|---|---|---|---|---|---|
| `bronze` | `equity_bars_raw`, `corporate_actions_raw`, `regulatory_submissions_rle`, `regulatory_facts_raw` | `qdp-worker` | `(workspace_id, partition_date)` | `(endpoint, received_at)` | `raw_json` 大载荷列**显式关闭** `min/max` 统计与字典编码（防 Footer 膨胀）；单行上限 `32 MiB` |
| `stream_bronze` | `perp_kline_1m`, `perp_kline_4h`, `perp_funding`, `perp_mark_bbo` | `qdp-runner` | `(workspace_id, venue, partition_date)` | `(symbol, open_time)` | 每小时 1 次 `FastAppend`；每日 `00:30 UTC` 压实覆写前日 24 段为单文件 |
| `silver` | `instrument`, `equity_bar_1d`, `perp_bar_1h`, `perp_funding_rate`, `corporate_action`, `fundamentals` | `qdp-worker` | `(workspace_id, partition_date)` | `(instrument_id, event_time)` | 价格保持 `Float64`；写前硬断言 `available_at >= event_time` |
| `gold` | `equity_daily_adj`, `universe_membership`, `trading_calendar` | `qdp-worker` | `(workspace_id, partition_date)` | `(instrument_id, trade_date)` | OHLC/`close_adj` 为 `Decimal128(18,6)`，`adj_factor` 为 `Decimal128(24,12)`；零删除文件覆写 |
| `feature` | `custom_indicators_long`（注册长表）、`<group>_<freq>`（晋升宽表） | `qdp-worker` | 长表：`(workspace_id, indicator_id, month(bar_end))`<br/>宽表：`(workspace_id, partition_date)` | `(instrument_id, bar_end)` | 宽表分区元数据附带 `state_checkpoint_uri` 供流端毫秒热恢复 |

## 4. `crates/qdp-lake` 单写者分区原子提交器（`G0` 协议）

### 4.1 核心 Trait 定义

```rust
#[derive(Debug, Clone)]
pub enum CommitOp {
    FastAppend {
        added_files: Vec<DataFileMeta>,
        properties_patch: BTreeMap<String, String>,
    },
    OverwritePartitions {
        partition_filter: PartitionPredicate, // 命中分区的旧文件标记 DELETED(2)
        replacement_files: Vec<DataFileMeta>, // 新文件标记 ADDED(1)，产生 0 个 delete file
        properties_patch: BTreeMap<String, String>,
    },
    SetSnapshotTag {
        tag_name: String,
        snapshot_id: i64,
        max_ref_age_ms: i64,
    },
    RollbackMainToSnapshot {
        expected_current_snapshot_id: i64, // 等价 AssertRefSnapshotId CAS 回滚
        target_snapshot_id: i64,
    },
}

#[async_trait]
pub trait LakeCommitter: Send + Sync {
    async fn commit(
        &self,
        caller_role: WriterRole, // 校验 catalog_table_owners 表级单写者权限
        table_fqn: &str,
        op: CommitOp,
    ) -> Result<CommittedSnapshot, LakeError>;
}
```

### 4.2 四步乐观 CAS 事务状态机

1. **所有权门禁预检**：查询 `catalog_table_owners`，若 `caller_role != registered_owner`（例如 `qdp-control` 尝试写表，或 `qdp-worker` 尝试写 `stream_bronze.*`），立即返回 `LakeError::UnauthorizedWriter`。
2. **数据与清单写出**：
   - 数据文件经 `object_store`（支持 `file://`、`gs://`、`s3://`）流式写完并校验字节长度与 `PARQUET:field_id`；
   - 读取当前 `v{N}.metadata.json`，对 `OverwritePartitions` 拆分既有 Manifest：未触及分区的 Manifest 原样复用；被覆盖分区的旧文件生成 `status = DELETED (2)` Manifest 条目，新文件生成 `status = ADDED (1)` Manifest，合并写入新 `manifest-list-{uuid}.avro`；
   - 构造 `v{N+1}-{uuid}.metadata.json`（含 `snapshots` 追加、`current-snapshot-id` 切换、`properties` 同事务合并及 `refs` Tag 指针更新）并落盘。
3. **Catalog 原子指针交换（PG / SQLite 通用 SQL CAS）**：
   ```sql
   UPDATE iceberg_tables
   SET metadata_location = $1,
       previous_metadata_location = $2
   WHERE catalog_name = $3
     AND table_namespace = $4
     AND table_name = $5
     AND metadata_location = $2;
   ```
   - 若受影响行数 `== 1`，提交成功；
   - 若受影响行数 `== 0`（偶发与快照清理或 Tag 操作竞争），重读最新 `metadata.json` 重建 Manifest-List 并按 `50ms → 150ms → 400ms` 指数退避重试最多 5 次；首次建表走 `INSERT ... ON CONFLICT DO NOTHING`。
4. **开放生态互操作验收铁门**：CI 测试必须覆盖 `FastAppend`、`OverwritePartitions`（同事务改表属性）、`SetSnapshotTag` 与 `RollbackMainToSnapshot` 四种操作，并调用外部 DuckDB `iceberg_scan()` 与 PyIceberg 读回核对快照 ID、表属性、行数与列级 SHA-256 **100% 一致**。
