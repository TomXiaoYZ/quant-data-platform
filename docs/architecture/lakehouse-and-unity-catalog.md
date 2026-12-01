---
type: spec
owner: quant-data-platform
author: antigravity/de-lab
updated: 2026-12-01
sources: [./system-overview.md]
confidence: verified
review_by: 2027-03-01
---
# 五层开放湖仓、分区原子提交器与 Quant Unity Catalog 规范

本文面向存储与数据工程研发者，定义 QDP 的五层 Apache Iceberg v2 湖仓物理契约、`qdp-lake` 单写者分区原子提交协议、`qdp-query` DataFusion 查询引擎配置以及 Quant Unity Catalog 的 11 张核心元数据表结构。

![五层开放湖仓、Typestate 质量门与 Quant Unity Catalog](../assets/qdp-lakehouse-unity-catalog.svg)

## 一、五层时态湖仓模型（Medallion + Feature）

所有湖表统一采用 **Apache Iceberg Format v2**（ZSTD Parquet 列存），强制区分事件发生时刻 `event_time` 与研究端法定可知时刻 `available_at`（写前硬断言 `available_at >= event_time`）：

| 层级 | 命名空间与代表表 | 唯一写者 | 核心职责与分区/排序规范 |
|---|---|---|---|
| **1. Bronze** | `bronze.equity_bars_raw`, `bronze.regulatory_submissions_rle` | `qdp-worker` | 保存带 `content_sha256`、`received_at` 与 `source_batch` 的不可变原始载荷或无损 RLE 状态跃迁流；按 `(workspace_id, partition_date)` 分区 |
| **2. Stream Bronze** | `stream_bronze.perp_kline_*`, `stream_bronze.perp_funding` | `qdp-runner` | 承接 7×24 权威封存流段；每小时 1 次 `FastAppend`，每日 `00:30 UTC` 自动将前日 24 个小段压实覆写为单个标准 Parquet 文件 |
| **3. Silver** | `silver.equity_bar_1d`, `silver.perp_bar_1h`, `silver.corporate_action`, `silver.fundamentals` | `qdp-worker` | 去重、时区标准化、双时点对齐与许可等级（`license_class`）打标；按 `(instrument_id, event_time)` 物理排序 |
| **4. Gold** | `gold.equity_daily_adj`, `gold.universe_membership`, `gold.trading_calendar` | `qdp-worker` | 经精确复权因子折算的研究就绪宽表与时态成分股池（彻底杜绝幸存者偏差）；关键基线强制锚定原生 Iceberg Snapshot Tag |
| **5. Feature** | `feature.custom_indicators_long`（注册长表）<br/>`feature.<group>_<freq>`（晋升宽表） | `qdp-worker` | 注册态探索指标零 DDL 落入统一分区长表；晋升态生产指标落入带末尾序列化 `State` 检查点的正式宽表 |

## 二、`qdp-lake` 单写者分区原子提交协议

由于 QDP 严格执行 **表级单写者（Single-Writer-Per-Table）** 与 **零行级删除文件（Copy-On-Write 分区替换）**，`qdp-lake` 无需引入笨重的 JVM REST 服务，直接基于 `iceberg` 元数据类型、`parquet`、`apache-avro`、`object_store` 与 `sqlx` 完成标准 Iceberg v2 事务提交：

1. **流式写 Parquet**：通过 `AsyncArrowWriter` 流式写出带精确 `PARQUET:field_id` 与列级 `min/max/null_count` 统计的数据文件（对大体积原始 JSON 列显式关闭 min/max 统计以防 Footer 膨胀），直落本地 `file://`、GCS `gs://` 或 AWS `s3://`。
2. **构造 Manifest 与快照元数据**：保留未触及分区的既有 Manifest；对 `overwrite_filter` 命中的旧分区文件写入 `DELETED (2)` 条目并追加新文件 `ADDED (1)` 条目，生成新 `manifest-list.avro` 与 `v{N+1}-{uuid}.metadata.json`（含 `refs` 快照标签更新）。
3. **数据库乐观 CAS 提交**：在 `iceberg_tables` 上执行原子比较交换更新：
   ```sql
   UPDATE iceberg_tables
   SET metadata_location = $1, previous_metadata_location = $2
   WHERE catalog_name = $3 AND table_namespace = $4 AND table_name = $5
     AND metadata_location = $2;
   ```
   仅当受影响行数为 `1` 时事务生效；若遇维护任务偶发竞争则自动重读最新快照指数退避重试。每次提交在 CI 中通过外部 DuckDB 与 PyIceberg 双读者交叉读取核验，确保 100% 开放生态互操作。

## 三、`qdp-query` 纯 Rust DataFusion 查询执行规范

1. **确定性内存预算**：每个 `SessionContext` 挂载 `FairSpillPool`（默认 `1.2 GB`）与本地高速临时目录 `DiskManager`，排序、哈希聚合与连接超限时自动溢写磁盘，绝不触发宿主机 OOM。
2. **快照绑定与词法只读门禁**：SQL IDE 与语义层执行前先经 `sql_guard` 拒绝一切 DDL/DML 语句，再由 `qdp-lake` 解析目标快照（或 `ReadReceipt` 锁定快照）的精确 Parquet 文件清单注册为隔离临时视图，配合 `tokio::select!` 实现 60 秒超时毫秒级中断。

## 四、Quant Unity Catalog 核心元数据表（`sqlx migrate`）

单一 PostgreSQL 16（零 Docker 模式下无缝兼容 SQLite）管理 11 张核心治理表：

| 序号 | 表名 | 主键 / 唯一键 | 核心字段与治理职责 |
|---|---|---|---|
| 1 | `instrument_master_scd2` | `(workspace_id, instrument_id, effective_from)` | 跨资产统一时态主数据：合约乘数、`tick_size`、`qty_step`、最小名义额、资金费结算周期（`1/2/4/8h`）、`license_class` 与双时点有效区间 |
| 2 | `instrument_mappings` | `(workspace_id, research_inst_id, exec_inst_id, effective_from)` | 研究标的到执行标的的时态映射与量纲折算规则（`direct_1to1`、`live_price_ratio`、`fixed_multiplier`） |
| 3 | `connector_registry` | `connector_id` | 连接器入口、`license_class`、条款链接、管理员许可确认哈希与 `export_allowed` 导出硬开关 |
| 4 | `catalog_table_owners` | `table_fqn` | 登记每张湖表的唯一合法写入进程（`qdp-runner` 或 `qdp-worker`）与法定 PIT 时间列名 |
| 5 | `stream_watermarks` | `(venue, symbol, interval_code)` | 实时维护权威封存水位线 `sealed_upto`、健康态（`HEALTHY` / `BACKFILLING` / `DATA_DEGRADED`）、缺口数与重连统计 |
| 6 | `bar_revisions` | `revision_id` | 记录交易所事后修订前后的 OHLCV 及内容哈希，触发指标检查点重放并供给 `L4` 修订漂移归因 |
| 7 | `indicator_specs` | `spec_hash` | 指标全生命周期（`draft/registered/promoted`）、原始自然语言 Prompt、绑定会话族 `nl_session_id`、因果 AST 与 3 轴审计报告 |
| 8 | `lineage_edges` | `(workspace_id, src_kind, src_id, dst_kind, dst_id, relation)` | 统一存储连接器、表、列、快照、指标、读取回执、试验裁决、晋级包与实盘账户之间的有向血缘边 |
| 9 | `trial_ledger_index` | `entry_sha256` | 不可篡改哈希链试验账本文件的查询加速索引（记录 `family_id`、$N_{\text{eff}}$、`LORD++` 财富余额与三态裁决） |
| 10 | `promotion_packages` | `package_sha256` | 冻结策略代码哈希、指标哈希集、成本模型版本、离线 Ed25519 签名与晋级状态机 |
| 11 | `kill_orders_log` | `nonce`（严格单调递增） | WebAuthn 硬件通行密钥或离线 CLI 签发的单向降风险指令审计表（含 10 分钟过期窗口与执行确认回执） |
