---
type: decision
owner: quant-data-platform
author: claude-code/quant-data-platform
updated: 2026-12-01
sources:
  - docs/adr/0001-pure-rust-single-binary-architecture.md
  - https://github.com/TomXiaoYZ/quant-data-platform/issues/28
  - git:quant-data-platform@7a41d57
confidence: reported
status: active
---
# ADR-0002：大数据湖仓底座优先的双层架构与同构伸缩准则

本文面向平台架构师与核心贡献者。结论：QDP 的本体是一个**开放、可横向扩展、带双时态与读取计量护城河的纯 Rust 湖仓底座**（`crates/*`），量化研究与交易能力是建立在其上的**可选应用套件**（`apps/*`）；两层单向依赖，由 CI 硬门禁守住。读完可以判断一个新功能该放哪一层、走哪条读写路径、按哪组质量场景验收。

本 ADR 修订 [ADR-0001](./0001-pure-rust-single-binary-architecture.md) 中“单机 4 GB 形态即协议”“本地热段”“Cleanroom 位于应用层”“16 Crate 平铺”几处；ADR-0001 的纯 Rust、零 JVM、零捆绑 C++、单二进制、读取计量与零信任执行原则保持不变。

## 背景

在 `main@7a41d57` 的只读架构评审中（M0-1 至 M0-3 已合入），发现原方案把 Scale-down 演示形态写进了核心协议，形成五类结构性缺陷：

1. **文件级剪枝失效**：`qdp-lake` 的 manifest 缺分区摘要与列上下界统计，任何引擎查单标的都无法跳过无关文件。
2. **零表维护平面**：快照、元数据日志与孤儿文件无界增长，没有 expire、rewrite、compaction。
3. **并发覆写可能静默丢数**：CAS 重试时缺少基于 `base_snapshot_id` 的同分区语义冲突校验；为规避竞争又把同表并发锁成 1，分布式回补退化为串行。
4. **职责倒置**：目录存储放在顶层 `qdp-control`，而底层 `qdp-lake` 需要复制 DDL 与连接逻辑；目录迁移混入交易应用表。
5. **未开工规格写死单机瓶颈**：每次查询重建会话、结果集硬截断、本地盘 `hot_ipc` 热段（宿主机故障 RPO 约 1 小时）、Cleanroom 可被外部引擎直读湖表绕过；全仓无 `tracing` 与表级新鲜度观测；`ClosedBar` 硬拒非正价格，与负利率资产冲突。

## 决策

### D1 双层工作区与单向依赖

同一个 Cargo Workspace 分两层，`crates/*` 对 `apps/*` 的依赖边恒为 0（normal、dev、build 三类都算）：

| 层 | 目录 | 定位 | 可独立发行 |
|---|---|---|---|
| Platform Core | `crates/*` | 大数据湖仓本体：类型、目录、存储、访问网关、查询、摄取、加工、质量、调度、API 与 `qdp` 二进制 | 是 |
| Quant Application Suite | `apps/*` | 平台消费者：指标、因果编译、试验判官、策略、回测、仿真、隔离实盘 | 依赖平台 |

门禁实现：`scripts/check_layer_deps.py` 用 `cargo metadata --no-deps` 构建工作区内部依赖有向图，从每个 `crates/*` 包出发遍历可达性，任何经中间包抵达 `apps/*` 的路径都打印完整依赖链并以退出码 1 阻断；不在 `crates/` 或 `apps/` 下的工作区成员同样直接拒绝。它在 `qdp-core` 集成测试与 `ci-rust.yml` 中各跑一次，测试带直接反向依赖与跨桥接包传递依赖两个负向夹具。

目标 Crate 拓扑与当前迁移状态：

| Crate | 层 | 职责 | 状态 |
|---|---|---|---|
| `qdp-core` | crates | 时态类型、`PriceDomain`、`AsOfCtx`、日历、遥测命名契约 | 已落地 |
| `qdp-catalog` | crates | 表注册、单写者归属、`access_class`、唯一连接工厂、只读 Iceberg REST | 空壳；M0-3b 从 `qdp-control` 抽离 |
| `qdp-lake` | crates | Iceberg v2 提交内核与 `maintenance` 子模块 | 已落地提交器；M0-2b 起补统计与维护 |
| `qdp-access` | crates | 数据访问网关：PIT 与留出期裁剪、`ReadReceiptV2`、`ScanTask` 签名、试验账本 | 空壳；M0-5' 落地读侧守卫与回执 |
| `qdp-query` | crates | 常驻 DataFusion 会话、统计剪枝、元数据缓存、`AsofSortMergeExec`、Flight SQL | 空壳；M0-4' |
| `qdp-ingest` | crates | 批连接器与流采集、对象存储 WAL 段 | 空壳；M1 落地连接器与流采集 |
| `qdp-etl` / `qdp-quality` / `qdp-scheduler` | crates | 加工、Typestate 质量门与分支 WAP、分区租约调度 | 空壳 |
| `qdp-api` + `qdp-cli` | crates | 控制 API 与 `qdp --roles ...` 单二进制 | `qdp-cli` 已有；`qdp-api` 于 M0-3b 从 `qdp-control` 拆出 |
| `qdp-indicators` / `qdp-causal-ir` | apps | 单一 `Indicator::update` fold 与因果编译器 | 空壳，已迁入 `apps/` |
| `qdp-trial-judge` | apps | 有效试验数、DSR/PSR、LORD++ 在线 FDR | 本 PR 新建空壳；M0-5' 落地判官 |
| `qdp-strategy` / `qdp-bt` / `qdp-exec` | apps | 策略、回测、零入站隔离实盘 | 空壳，已迁入 `apps/` |
| `qdp-sim` | apps | 仿真盘与交易所演练 | 本 PR 新建空壳 |

原零代码空壳 `qdp-cleanroom`、`qdp-connectors`、`qdp-runner` 已在 M0-6 删除，职责分别由 `qdp-access` + `apps/qdp-trial-judge`、`qdp-ingest`、`apps/qdp-sim` 承接；`crates/*` 收敛为 11 个成员。已有实质代码的 `qdp-control` 暂留，M0-3b 拆为 `qdp-catalog` 与 `qdp-api`。应用侧迁移脚本将独立到 `migrations/quant_apps/`（随 M0-3b）。

### D2 存储引擎：规范层借力、提交与维护内核自持

`qdp-lake` 先跑 M0-2b 有界 Spike：用 `iceberg` 0.11 接管规范模型与带统计的滚动写出，经 `object_store` 薄适配避免双 I/O 栈；同分区冲突校验（`409`）、压实、分支 WAP、孤儿回收、`RewriteManifests` 与 SQL CAS 由 `qdp-lake` 自持。Spike 不达标（工具链或 Arrow/DataFusion 版本锁受阻）时回退为在现有提交器上补齐分区摘要、列统计、`Decimal128` 与时间分桶变换，`iceberg` 0.11 只进测试作为第三个一致性读者。MSRV 与 Arrow/DataFusion 版本基线随 Spike 结论一并改。

### D3 开放目录与三级访问矩阵

M0–M2 只开放**只读** Iceberg REST Catalog（写端点返回 `405`）。每张表登记 `access_class`：

| 级别 | 典型表 | REST `loadTable` | 法定读路径 |
|---|---|---|---|
| `open` | 日历、参考数据、公开示例 | 返回元数据与前缀受限短期只读凭据 | 外部引擎直连对象存储 |
| `metered` | 研究行情、特征 | `403 AccessViaGateway`，不下发存储凭据 | `qdp-access` 网关 + Flight SQL |
| `protected` | 含留出期或受限许可的表 | 同上，且 `listTables` 隐藏 | `qdp-access` 网关 + Flight SQL |

理由：对象存储前缀凭据既拦不住跨留出期文件与 manifest 统计侧信道，也记录不了外部读取的列与谓词；只要向研究表下发直读凭据，读取计量就被整体绕过。外部写入在 M2 只经服务端逐行校验双时态的 Flight `DoPut`，M3 起可选开放 `wap/ext/*` 隔离分支并经全扫描质量门后快进。

### D4 流式热路径：1 分钟对象存储 WAL + 15 分钟入湖

每 1 分钟把不可变 Arrow IPC 段写入对象存储（RPO ≤ 1 分钟），段索引记入目录库 `stream_wal_segments` 以免 `LIST` 放大；默认每 15 分钟合并为一次 `FastAppend` 入湖（每表每日约 96 个快照）；查询端由 `StreamTailProvider` 对“已入湖 + 未入湖 WAL”做恰好一次合并读；流表保留 72 小时快照并做日级压实。不提供 1 分钟级 `FastAppend`：其元数据重写放大约为每表每日数 GB。本地盘不再持有唯一热数据，摄取节点可无状态替换。

### D5 计算横向扩展：签名 `ScanTask` 为唯一分片单元

`qdp-query` 使用进程级常驻 `SessionContext`，取消结果硬截断，配 L1 内存元数据/Footer 缓存与可选 L2 本地 NVMe 块缓存，时态连接默认用流式有界内存的 `AsofSortMergeExec`。由网关 MAC 签名、可序列化的 `ScanTask` 是唯一执行与分片单元：M1 只有单节点内嵌后端；M2 支持 N 个无状态 `qdp-query` 副本按文件亲和路由并行 `DoGet`。跨节点 Shuffle 不提前开发，只有在单机大内存加溢写的基准不达标时才立卡。

### D6 同构三档部署

同一个 `qdp` 二进制按 `--roles` 组合角色，协议在三档之间不变：

| 档位 | 组成 | 用途 |
|---|---|---|
| Tier 1 Scale-down | 单进程，SQLite WAL + `file://`，L2 缓存关闭 | 笔记本或 4 GB VM 演示与开发；常驻 < 1.5 GB，冷启动 < 3 s |
| Tier 2 单机云生产 | PG16 + GCS/S3 + 本地 NVMe 缓存，按角色分进程 | 个人与小团队 7×24 生产 |
| Tier 3 Scale-out | 高可用 PG16 + S3/GCS + 多副本无状态 `query`/`ingest`/`etl`/`maintainer` 池 | 架构上限，不作为首期验收 |

### D7 首期容量包络

首期验收包络（Issue #28 立项）：湖内数据 **1–5 TB**、**2 个查询节点**、流写入峰值 **≤ 5 万行/秒**、Flight SQL 单节点 **≥ 1 GB/s**、交互查询 **p99 < 2 s**。10 TB 至 PB 级是架构不封顶的方向，不作为首期门禁。

### D8 横切基线（M0-6 落地）

- **价格域**：`qdp_core::PriceDomain { PositiveOnly, Signed }`。`ClosedBar::try_new_with_domain` 与 `PartialBar::seal_with_domain` 必须显式传入；`Signed` 放行零与负值（利率、价差、负价期货），但继续校验有限值与 OHLC 包络。`PositiveOnly` 下 `open`/`high`/`low`/`close` 与 `mark_close` 必须严格为正，任何价格域下 `volume` 与 `turnover` 不得为负，`NonPositivePrice` 错误携带具体字段名。`PartialBar::seal_with_domain` 额外校验封存输入与盘中快照的标的、`open_time` 一致，且 `observed_at` 不早于 `open_time`。`ClosedBar::try_new` 保留为正价入口。价格域随 `ClosedBar` 一起序列化，反序列化按记录的价格域重新校验，签名域 K 线可以往返且不能被改标。
- **PIT 参考实现**：`InMemoryAsOfCtx` 定位为测试参考实现，插入与查询都用 `partition_point` 二分，查询以借用 `&str` 进行、零堆分配；生产读取走湖表支撑的上下文。
- **遥测命名契约**：`qdp_core::telemetry` 定义 span 名、指标名（含 UCUM 单位）与两类字段键：`metric_attr` 是允许进入指标维度的有界低基数标签（表、归属、访问级别、角色、结果）；`span_field` 只用于 span 与事件（快照 ID、分区、试验 ID、行数、字节数），禁止作为指标标签以免时间序列基数爆炸。每次表提交产出 `TableCommitMetrics` 结构化事件（耗时、行数、文件数、字节数、CAS 尝试次数、新鲜度滞后），滞后按饱和减法计算，极端时间戳不会溢出。各 Crate 接入 `tracing` 与 OTel 导出时只引用这些常量。
- **供应链门禁**：根目录 `deny.toml` 只允许常见宽松开源许可，显式封禁 `duckdb`、`libduckdb-sys`、`openssl-sys`、`openssl` 与 `native-tls`（后者在 macOS/Windows 上不经 `openssl-sys` 也会引入系统 TLS 栈），TLS 统一走 `rustls`；CI 执行 `cargo deny check licenses bans`。
- **S3 兼容对象存储 CI**：`ci-rust.yml` 在测试任务里启动无状态临时 MinIO，完成建桶、写入、列举、读回比对与删除的冒烟校验，并以 `QDP_TEST_S3_ENDPOINT`、`QDP_TEST_S3_BUCKET` 等环境变量提供给后续 S3 后端测试。官方 `minio/minio` 镜像已停止在 Docker Hub 发布，CI 使用社区维护的同源构建，并钉死多架构 OCI index 的 `@sha256` 摘要。`qdp-lake` 解除并行隔离后（M0-2b 收口），必须新增读取 `QDP_TEST_S3_ENDPOINT` 的 Rust `object_store` S3 端到端提交测试，把这条冒烟升级为真实提交路径验证。

## 质量场景

阈值目前为 **Draft**，在 M2-5 容量基准报告中按 D7 包络逐项实测后转为 Accepted。

| 编号 | 关注点 | 场景与度量 | Draft 阈值 | 负责模块 |
|---|---|---|---|---|
| S1 | 元数据可扩展性 | 单表累计 1 万次提交后，expire 与 rewrite 保持元数据有界；度量 `metadata.json` 大小与提交 p95 | < 1 MB；p95 < 1 s（本地）、< 3 s（GCS） | `qdp-lake` |
| S2 | 读放大 | 10 年分钟线做单标的 1 日查询，manifest 与列统计裁剪；度量读取字节 / 命中字节 | ≤ 3× | `qdp-query` |
| S3 | 并发正确性 | 两个写者对同一分区分别覆写与追加；度量行数守恒 | 0 丢失；冲突 100% 显式报错 | `qdp-lake` |
| S4 | 回补吞吐 | N 个 worker 回补 2,520 个日分区，分区租约 + CAS 并行提交；度量分区/分钟 | 随 N 近线性增长，直到对象存储带宽瓶颈 | `qdp-scheduler` |
| S5 | 写内存 | 单分区达 2 GB 时滚动写出；度量峰值 RSS | < 512 MB | `qdp-lake` |
| S6 | 流式 RPO | 摄取宿主机丢失；度量丢失窗口 | ≤ 1 分钟 | `qdp-ingest` |
| S7 | 结果吞吐 | 客户端经 Flight SQL 拉取 5,000 万行；度量行/秒 | ≥ 1,000 万行/s（局域网） | `qdp-query` |
| S8 | 可观测性 | 连接器停更时新鲜度检查告警；度量 MTTD | ≤ 2 个调度周期 | `qdp-quality` |
| S9 | 读计量完整性 | 任一路径读取 `metered`/`protected` 表；度量回执覆盖率 | 100% | `qdp-access` |
| S10 | Scale-down | 全部角色同跑在一个 4 GB VM；度量常驻内存与冷启动 | < 1.5 GB；< 3 s | `qdp-cli` |
| S11 | 票据防伪 | 篡改或伪造 `ScanTask` 票据后发起 `DoGet`；度量拒绝率 | 100% 拒绝 | `qdp-access` |
| S12 | 凭据隔离 | 对 `metered` 表调用 REST `loadTable`；度量 `403` 比例与下发凭据数 | 100% 返回 `403`；0 凭据 | `qdp-catalog` |
| S13 | 流表元数据 | 15 分钟入湖节奏运行 72 小时；度量 `metadata.json` 大小 | < 256 KB | `qdp-lake` |

## 后果与权衡

- **正面**：平台可脱离量化应用独立发行与评估；外部引擎通过标准 Iceberg REST 与 Flight SQL 接入，读取计量不可旁路；同一协议从笔记本伸缩到多节点。
- **代价**：引入一张 Spike 卡的进度风险与可能的工具链升级；外部引擎读 `metered`/`protected` 表只能经 Flight SQL/ADBC；`qdp-control` 拆分前，目录代码暂不在 `qdp-catalog`。
- **被否决的备选**：全量采用 `iceberg` 的 Transaction（缺覆写与重写，扩展点不可达）；继续全自研规范层；全读写 REST + 前缀凭据隔离留出期；1–5 分钟直接 `FastAppend`；提前开发分布式 Shuffle。

## 与 ADR-0001 的关系

| ADR-0001 原表述 | 本 ADR 修订为 |
|---|---|
| 单一 Workspace、16 个核心 Crate 平铺 | `crates/*` 平台底座 + `apps/*` 应用套件，单向依赖由 CI 门禁守住（D1） |
| Cleanroom 读取守卫在应用层 | 读取守卫下沉到平台 `qdp-access`，判官留在 `apps/qdp-trial-judge`（D1、D3） |
| 单写者提交器 + 单机热段 | 提交内核加语义冲突校验与维护平面；热数据进对象存储 WAL（D2、D4） |
| 4 GB VM 与月成本即部署目标 | 4 GB VM 只是 Tier 1；协议按三档同构设计（D6、D7） |
