# Quant Data Platform (QDP)

**[English](./README.md)** | **简体中文** | **[架构设计总览](./docs/INDEX.md)**

> **面向 AI 原生量化研发的 100% 纯血 Rust 单二进制开放湖仓与读取计量式投研交易底座。**
>
> *零 JVM · 零服务端 Python · 零捆绑 C++ · Apache Iceberg v2 + Apache DataFusion + 内置防过拟合认知洁净室（Epistemic Cleanroom）。*

[![License: Apache-2.0](https://img.shields.io/badge/License-Apache_2.0-2563eb.svg)](./LICENSE)
[![Rust: Edition 2024](https://img.shields.io/badge/Rust-Edition_2024-f59e0b.svg)](#双层工作区拓扑平台底座--量化应用)
[![Lakehouse: Iceberg v2](https://img.shields.io/badge/Storage-Apache_Iceberg_v2-38bdf8.svg)](./docs/architecture/lakehouse-and-unity-catalog.md)
[![Safety: unsafe_code=forbid](https://img.shields.io/badge/Safety-unsafe__code%3Dforbid-10b981.svg)](#六大核心工程不变量)

---

## 为什么构建 QDP？

现代量化团队与独立研究者长期困于三重割裂：

1. **通用大数据栈过重且不懂金融时态**：拼装 Spark、Trino、Kafka、Flink、Airflow 与 DataHub 动辄消耗数十 GB 内存，却依然缺乏原生的双时点（`event_time` vs. `available_at`）防前视语义、交易所半日市日历、公司行动复权守卫与 WebSocket 断流自动补洞。
2. **单机回测库与数据工程、实盘执行严重脱节**：研究阶段用 Python 写一套清洗与信号逻辑，上线模拟盘与实盘时又在另一套工程栈手工重写并反复核对回放一致性，每次迭代都背负沉重的“胶水税”。
3. **AI Coding Agent 正在放大过拟合灾难**：在智能体时代，一晚自动跑 5,000 次回测轻而易举。现有开源框架依赖研究者**自报试验次数**，缺乏物理级留出集隔离与强制多重假设扣减，极易沦为自动化过拟合工厂。

**QDP** 将 **现代湖仓数据平台**（Medallion 五层存储、Unity Catalog 式资产与血缘治理、金融日历感知 DAG 调度、交互式 SQL + K 线主副图叠图 IDE、自然语言因果指标编译器）与 **四态同构交易引擎**（`Backtest → Paper-Sim → Paper-Venue → 零信任物理隔离实盘`）浓缩进 **单个约 65 MB 的纯静态 Rust 二进制文件**，并在数据读取闸门处内嵌密码学 **Read-Metered Cleanroom**——由数据闸门替你和你的 AI Agent 计数，从根源阻断自欺与过拟合。

![QDP 全局系统架构](./docs/assets/qdp-system-architecture.svg)

---

## 四大核心架构支柱

### 1. 纯血 Rust 开放湖仓与计算底座（`qdp-lake` + `Apache DataFusion`）
- **开放存储、告别中间件动物园**：通过 Rust `object_store` 原生读写本地磁盘（`file://`）、Google Cloud Storage（`gs://`）或 AWS S3（`s3://`）上的标准 **Apache Iceberg v2** 表，彻底剔除 Trino、JVM REST Catalog 与重型消息队列。
- **有界内存极速查询**：内嵌 100% 纯 Rust **Apache DataFusion**，配 `FairSpillPool` 字节级内存上限与 SSD 溢出保护、快照锁定视图与只读词法门禁。
- **Quant Unity Catalog**：单一 PostgreSQL 16（零 Docker 演示模式自动切换内嵌 SQLite）统一纳管 Iceberg `SqlCatalog` 乐观 CAS 指针、SCD2 时态标的主数据与跨标的折算映射、自然语言指标溯源及从原始批次穿透至实盘账户的完整血缘图。

![五层时态湖仓与 Quant Unity Catalog](./docs/assets/qdp-lakehouse-unity-catalog.svg)

### 2. 7×24 权威封存流采集与断流防脏状态机（`qdp-runner`）
- **收盘权威封存（Authoritative Seal）**：融合实时 WebSocket 流（标记价、盘口、K 线收盘信号）与收盘后 `close + δ` 秒权威 REST 核验，单调推进 `sealed_upto` 水位线并落盘 Arrow IPC 热段、每小时提交 `stream_bronze`、每日自动压实合并小文件。
- **断流零脏状态**：网络中断产生缺口时，`sealed_upto` 原地冻结，递归状态指标绝不吃进残缺 Bar；调仓时刻由 `DATA_DEGRADED` 硬决策门接管（超时未封存强制输出 `HOLD`，交易所服务端 `MarkPrice` 保护止损照常生效）。

![7x24 流采集权威封存状态机](./docs/assets/qdp-stream-seal-fsm.svg)

### 3. 双层因果指标编译器与读取计量式防过拟合免疫系统
- **单一 Rust `fold` 语义真源**：无论是自然语言编译生成的 `Causal-IR v2` 表达式，还是复杂多字段离散状态色带 Rust 插件，全部执行同一个 `Indicator::update(&mut State, &ClosedBar, &dyn AsOfCtx)` 增量状态机；历史批回填即按标的并行回放同一状态机，由 CI 检查点续算测试证明逐字节等价。
- **编译期 + 3 轴微扰双锁防穿越**：静态类型系统直接拒收负向滞后、无界全局归一化、静态成分股幸存者偏差、未收盘高周期数据与按财报期末日（`period_end`）对齐的偷看行为；注册前强制通过时序截断微扰、成分股增删与披露延迟 **3 轴动态不变性审计**。
- **认知免疫账本（`ReadReceipt v2` + `MeteredTrialLedger`）**：任何涉及收益/IC/回测的评估必须先经 `GuardedMarketReader` 签发 Ed25519 读取回执并记入不可篡改哈希链账本，由相关矩阵有效试验数 $N_{\text{eff}}$、DSR/PSR、**LORD++ 在线 FDR** 与精确有理数 `BigRational` 组合正交增量门自动裁决。

![双层因果指标编译器与 Cleanroom](./docs/assets/qdp-causal-cleanroom.svg)

### 4. 四态同构交易晋级链与零信任物理隔离实盘
- **一次编写、四态零重写**：策略仅实现纯粹的 `Strategy::on_bar() -> TargetPortfolio`；多袖口有符号轧差、防追价调仓时间窗锁、碎单保护、持久意图 WAL、两步安全翻仓、服务端 `MarkPrice` 止损回读校验、现金流免疫 **Unit NAV** 份额净值熔断（`-25% HALF` / `-35% HARD_KILL`）与每日 `L1..L4` 因果漂移对账全部下沉至运行时。
- **零信任物理隔离边界**：Web 工作台与 AI Agent 控制面**不持有任何交易所写密钥**，独立实盘机**不开放任何入站端口**——实盘进程仅单向主动拉取并验签离线 Ed25519 签发的 `PromotionPackage`（配合本地 Gate 2 双锁）以及浏览器 **WebAuthn 硬件通行密钥（Touch ID / YubiKey）** 签名的单向降风险 `KillOrder`。

![四态同构交易生命周期与零信任边界](./docs/assets/qdp-isomorphic-lifecycle.svg)

---

## 双层工作区拓扑：平台底座 + 量化应用

依据 [ADR-0002](./docs/adr/0002-big-data-lakehouse-first-architecture.md)，同一个 Cargo Workspace 分两层且单向依赖：`crates/*` 是开放、可横向扩展的湖仓平台本体，永不依赖 `apps/*`；`apps/*` 是建立在其上的可选量化套件。`scripts/check_layer_deps.py` 在测试与 CI 中硬断言 `crates/* -> apps/*` 依赖边为 0。

**平台底座（`crates/*`）**

| Crate | 核心职责 |
|---|---|
| `qdp-core` | 双时态类型、带显式 `PriceDomain`（`PositiveOnly` / `Signed`）的 `ClosedBar`/`PartialBar`、`AsOfCtx`、金融日历、遥测命名契约 |
| `qdp-catalog` | 表注册、单写者归属、`access_class`（`open` / `metered` / `protected`）、只读 Iceberg REST Catalog |
| `qdp-lake` | Iceberg v2 提交内核（`file://` / `gs://` / `s3://`）、语义冲突校验、表维护 |
| `qdp-access` | 数据访问网关：PIT 与留出期裁剪、`ReadReceipt v2`、签名 `ScanTask`、试验账本 |
| `qdp-query` | 常驻 Apache DataFusion 会话、统计剪枝、元数据缓存、Flight SQL |
| `qdp-ingest` | 批连接器与流采集、1 分钟对象存储 WAL 段与 15 分钟入湖 |
| `qdp-etl` / `qdp-quality` / `qdp-scheduler` | 清洗加工、Typestate 质量门、分区租约调度 |
| `qdp-control` / `qdp-cli` | 控制 API 与统一的 `qdp --roles ...` 静态二进制 |

过渡期旧空壳 `qdp-cleanroom`、`qdp-connectors`、`qdp-runner` 仍在 `crates/`，后续里程碑并入 `qdp-access`、`apps/qdp-trial-judge`、`qdp-ingest` 与 `apps/qdp-sim`。

**量化应用套件（`apps/*`）**

| Crate | 核心职责 |
|---|---|
| `qdp-indicators` | 唯一增量 `Indicator` fold Trait、检查点序列化 |
| `qdp-causal-ir` | `Causal-IR v2` 解析器、静态因果类型规则、动态微扰审计 |
| `qdp-trial-judge` | 有效试验数、DSR/PSR、`LORD++` 在线 FDR |
| `qdp-strategy` | `Strategy` Trait、`DecisionCtx`、`TargetPortfolio` |
| `qdp-bt` | 确定性回测内核与会计原语 |
| `qdp-sim` | 仿真盘与交易所演练 |
| `qdp-exec` | 零入站端口的隔离实盘执行 |

---|---|---|
| `qdp-core` | 基础领域 | `ClosedBar`/`PartialBar`、`AsOfCtx`、SCD2 标的主数据、美股半日市与加密日历、许可分类、封存水位线 |
| `qdp-lake` | 存储目录 | Apache Iceberg v2 读取与表级单写者分区原子提交器（`file://`/`gs://`/`s3://`）、`SqlCatalog` CAS、Tag 与压实 |
| `qdp-query` | 分析查询 | 内嵌 Apache DataFusion、`FairSpillPool` 内存池、快照绑定视图、只读 SQL 门禁、PIT 金融自定义函数 |
| `qdp-connectors` | 数据接入 | 纯 Rust 异步批/流连接器（股票与公司行动、监管披露流式解压、衍生品 WS+REST、100% 合成跨资产流生成器） |
| `qdp-etl` | 清洗复权 | 监管披露状态跃迁流式 RLE 无损压缩、XBRL 流式解析、`Decimal128` 公司行动精确复权引擎 |
| `qdp-quality` | 数据质量 | 编译期 Typestate 质量阻断门（`Staged → Gate::enforce → Committable`，未过门禁编译期禁止提交） |
| `qdp-scheduler` | 编排调度 | `sqlx` 分区状态矩阵、金融日历触发器、强类型拓扑依赖、断点续传重试与 Web SSE 实时进度流 |
| `qdp-indicators` | 特征内核 | 唯一增量 `Indicator` Trait（支持标量与多字段离散 `Tag` 状态色带）、检查点序列化与续算等价证明 |
| `qdp-causal-ir` | 因果编译 | `Causal-IR v2` 解析器、7 条静态因果类型规则、3 轴动态不变性测试引擎、NL 三态工作流 |
| `qdp-cleanroom` | 统计免疫 | `GuardedMarketReader`、`ReadReceipt v2`、`MeteredTrialLedger`（`LORD++` / 精确增量门）、`forward_watchdog` |
| `qdp-strategy` | 策略契约 | `Strategy` Trait、构造期硬截断 `DecisionCtx`、多袖口 `TargetPortfolio` |
| `qdp-bt` | 回测内核 | 确定性事件与 Rayon 并行回测引擎、线性永续与生息抵押品会计原语 |
| `qdp-runner` | 流与仿真 | 7×24 采集封存、`DATA_DEGRADED` 硬决策门、`Paper-Sim` 多策略赛马与 `Paper-Venue` 演练引擎 |
| `qdp-control` | 控制与IDE | `axum` REST/SSE API、`rust-embed` 内嵌 React 18 五大工作面、纯 Rust MCP 服务、WebAuthn 挑战接口 |
| `qdp-exec` | 隔离实盘 | 零信任实盘骨架、`VenueAdapter`、持久意图 WAL、止损回读、Unit NAV 本地熔断、签名信箱拉取器 |
| `qdp-cli` | 顶层入口 | 单一静态二进制 `qdp`（`serve` / `worker` / `runner` / `exec` / `demo` / `migrate` / `verify` / `sign` / `kill`） |

---

## 六大核心工程不变量

1. **单一 Fold 语义真源**：所有落库指标在历史回填、回测、Demo 盘与实盘中执行同一份 Rust `Indicator::update` 代码。
2. **表级单写者所有权**：每张 Iceberg 表在目录中登记唯一合法写者，`qdp-control` 控制面永不直接改写湖表。
3. **强制读取与试验记账**：任何含未来收益/IC/回测的评估必须先经 `GuardedMarketReader` 出具回执并写入哈希链 `MeteredTrialLedger`。
4. **权威封存先于状态推进**：指标状态机绝不消费未封存或存在缺口的 Bar，缺口期调仓强制降级为 `HOLD`。
5. **实盘零信任物理隔离**：控制面零交易写密钥、实盘机零入站端口，增风险动作须离线私钥签名 + 本地双锁，降风险熔断须硬件通行密钥签名。
6. **开源基础设施与私有 Alpha 编译期隔离**：公共仓库 100% Apache-2.0 且内置纯合成行情生成器（0 字节第三方真实行情与私有策略）；私有指标与策略通过 Cargo 编译期依赖反转挂载于用户私有仓库。

---

## 三档轻快部署账本

| 部署模式 | 运行形态 | 常驻空闲内存 | 预估云月度成本 | 适用场景 |
|---|---|---|---|---|
| **1. 零 Docker 秒开体验**（`qdp demo`） | **1 个静态二进制**（~65 MB，内置 Web + SQLite + `file://`） | ~80–150 MB | **$0** | 3 秒本地拉起完整 5 大工作面 Web IDE 与合成跨资产实时流 |
| **2. 本地工作站全栈**（`docker compose up`） | **2–3 容器**（`postgres:16-alpine` + `qdp`） | ~250–400 MB | **$0** | 本地全市场湖仓、7×24 流录制与多策略影子赛马 |
| **3. GCP / AWS 云生产栈**（`deploy/gcp` · `deploy/aws`） | **4 GB 研究数据机** + 原生 **GCS/S3** + **独立 2 GB 实盘机** | < 400 MB / < 50 MB | **~$41–$48 / 月** | 7×24 云端生产运行，研究机故障与实盘执行物理隔离 |

---

## 详细架构设计文档

> **当前阶段**：架构与详细工程规格书（RFC-0008）已定稿发布，即将按里程碑启动 `M0` 核心工作区建设。

- **[文档导航地图 (`docs/INDEX.md`)](./docs/INDEX.md)**
- **[ADR-0001：确立 100% 纯血 Rust 单二进制与读取计量式 Cleanroom 架构](./docs/adr/0001-pure-rust-single-binary-architecture.md)**
- **[ADR-0002：大数据湖仓底座优先的双层架构与同构伸缩准则](./docs/adr/0002-big-data-lakehouse-first-architecture.md)**
- **[全局系统架构与 16-Crate 拓扑详解](./docs/architecture/system-overview.md)**
- **[五层开放湖仓、分区原子提交器与 Quant Unity Catalog DDL](./docs/architecture/lakehouse-and-unity-catalog.md)**
- **[批流一体接入、权威封存、流式 RLE 压缩与 Typestate 质量门](./docs/architecture/ingestion-etl-and-quality.md)**
- **[双层因果指标编译器与读取计量式 Cleanroom 规范](./docs/architecture/causal-indicators-and-cleanroom.md)**
- **[四态同构交易生命周期、漂移归因与零信任执行安全](./docs/architecture/trading-lifecycle-and-zero-trust.md)**
- **[多云轻快部署蓝图与 M0–M5 演进路线图](./docs/architecture/deployment-and-roadmap.md)**

### 分阶段可编码级工程规格书（`docs/specs/`）

- **[M0-1：Workspace 编译基线、`qdp-core` 时态类型与 `qdp-lake` 原子提交器](./docs/specs/2026-12-01-m0-core-and-iceberg-committer.md)**
- **[M0-2：Quant Unity Catalog 11 表完整 DDL 与 `qdp-query` DataFusion 引擎](./docs/specs/2026-12-01-m0-unity-catalog-and-datafusion.md)**
- **[M0-3：`qdp-cleanroom` 统计免疫审判与 `qdp-bt` 确定性回测原语](./docs/specs/2026-12-01-m0-cleanroom-and-backtest-kernel.md)**
- **[M1：`qdp-runner` 7×24 权威封存、`DATA_DEGRADED` 状态机与冷热压实](./docs/specs/2026-12-01-m1-streaming-seal-and-ops.md)**
- **[M2：单一 `fold` 指标内核、`Causal-IR v2` 编译器与双轨模拟盘](./docs/specs/2026-12-01-m2-causal-ir-and-paper-trading.md)**
- **[M3：金融日历 DAG 调度、纯血批 ETL 不变量、Typestate 质量门与 `qdp-exec`](./docs/specs/2026-12-01-m3-batch-etl-and-zero-trust-exec.md)**
- **[M4：控制面 REST/MCP 契约、Web 五工作面、`qdp demo` 合成流与双云打包](./docs/specs/2026-12-01-m4-web-mcp-and-cloud-packaging.md)**

---

## 开源许可与数据合规

本项目基于 **[Apache License 2.0](./LICENSE)** 开源。平台所有外部数据源连接器均遵循 **BYOD（自带凭据与合规授权）** 原则，仓库与发行包内不包含任何受版权或条款限制的第三方真实市场行情数据。
