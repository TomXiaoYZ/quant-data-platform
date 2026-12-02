---
type: decision
owner: quant-data-platform
author: antigravity/de-lab
updated: 2026-12-01
sources: []
confidence: verified
status: active
---
# ADR-0001：确立 100% 纯血 Rust 单二进制底座与读取计量式 Cleanroom 架构

本文面向平台架构师与核心贡献者，记录 QDP v2.0 底层技术栈、查询与存储引擎、防过拟合治理机制及实盘安全隔离边界的基础架构决议。

## 背景与问题

构建兼具“现代数据湖仓治理（批流接入、清洗衍生、元数据血缘、调度编排、交互式 SQL IDE）”与“机构级量化投研交易闭环（指标研发、回测、模拟盘、实盘与归因风控）”的开源平台时，传统技术路线面临三大结构性困境：

1. **JVM / 多中间件组合的运维泥潭**：拼装 Trino、Spark、Kafka、Flink、Airflow 与 DataHub 动辄占用 10–30 GB 常驻内存，不仅劝退个人量化开发者，也让公有云部署成本居高不下。
2. **研究与实盘双语言撕裂**：用 Python 构建控制面、特征计算与回测，再用 Rust/C++ 重写流式采集与实盘网关，必然引入 IEEE-754 浮点累加顺序分叉、指数平滑初值语义差异以及跨语言 FFI 维护负担。
3. **AI 智能体时代的静默过拟合危机**：大语言模型与代码智能体可以在数小时内穷举数千组因子与参数变体；传统实验追踪工具依赖用户自愿登记，无法在物理层阻止留出集（Holdout）偷看与多重检验虚高夏普。

## 关键架构决策

### 1. 100% 纯血 Rust 单一工作区（零 JVM、零服务端 Python、零捆绑 C++）
- 全平台服务端、数据接入与清洗管道、调度器、查询引擎、指标编译器、回测、模拟盘与实盘执行内核统一收敛进单一 Cargo Workspace（16 个核心 Crate），全局强制启用 `unsafe_code = "forbid"`。
- 前端 Web 控制台（React 18 + TypeScript）构建为静态资源后通过 `rust-embed` 直接编入同一个静态二进制 `qdp`（约 65 MB），实现零 Docker、零外部运行时依赖的秒级冷启动体验；面向外部 Notebook 研究者的 Python 支持仅以轻量客户端 `PyO3` Wheel（`bindings/qdp-py`）形式提供。

> **修订说明（2026-12-01）**：“单一 Workspace、16 个核心 Crate 平铺”已由 [ADR-0002](./0002-big-data-lakehouse-first-architecture.md) D1 修订为 `crates/*` 平台底座 + `apps/*` 量化应用的双层单向依赖拓扑；纯 Rust、零 JVM、零捆绑 C++ 与单二进制原则不变。外部 Python 与 Notebook 研究者改经标准 Flight SQL / ADBC 读取（经 `qdp-access` 网关计量），不再维护 `bindings/qdp-py` 专用绑定。

### 2. 纯 Rust `Apache DataFusion` + 单写者 Iceberg v2 分区原子提交器
- **弃用 Trino 与捆绑 C++ 的 `duckdb-rs`**：服务端 SQL 查询与分区转换统一采用 100% 纯 Rust `Apache DataFusion`，通过 `FairSpillPool` 与 `DiskManager` 实现字节级内存上限与 SSD 溢出控制，并彻底消除 C++ 交叉编译与 `libstdc++` 动态库耦合。
- **表级单写者 `qdp-lake`**：依托 `object_store` 原生直连 `file://`、`gs://` 与 `s3://`，基于“每张表唯一合法写者 + 零行级删除文件（Zero Row-Level Delete Files）+ 分区级 Copy-On-Write 原子替换”不变量，在 PostgreSQL / SQLite `SqlCatalog` 上通过乐观 CAS 更新 `metadata_location`。

> **修订说明（2026-12-01）**：单写者提交器补语义冲突校验与表维护平面、流式热数据改走对象存储 WAL，见 [ADR-0002](./0002-big-data-lakehouse-first-architecture.md) D2、D4。

### 3. 单一增量 `fold` 语义真源 + 双锁防穿越指标编译器
- 废除“向量化批后端 + 增量流后端”双编译路线。所有自然语言生成的 `Causal-IR v2` 表达式与自定义多字段状态机插件均编译至同一 `qdp_indicators::Indicator::update` 增量状态机。
- 指标注册前必须同时通过 **7 条编译期静态因果类型规则** 与 **3 轴动态不变性微扰测试**（时序截断微扰、成分股未来增删不变性、财报披露延迟不变性）。

### 4. 内置读取计量式认知洁净室（Read-Metered Epistemic Cleanroom）
- 所有面向评估的数据读取强制经过 `GuardedMarketReader`（基于 Parquet Footer 预检物理阻断留出期越界读取）并签发 Ed25519 `ReadReceipt v2`；每次含收益/IC/回测的评估在放行前强制写入不可篡改哈希链 `MeteredTrialLedger`，由有效独立试验数 $N_{\text{eff}}$、DSR/PSR 与 **LORD++ 在线 FDR** 自动裁决晋级资格。

> **修订说明（2026-12-01）**：读取守卫下沉到平台层 `qdp-access`，外部引擎读 `metered`/`protected` 表只能经网关；统计判官留在 `apps/qdp-trial-judge`，见 [ADR-0002](./0002-big-data-lakehouse-first-architecture.md) D1、D3。

### 5. 零信任物理隔离实盘与编译期私有插件反转
- 控制面（Web / SQL IDE / MCP）永远不持有交易所写密钥；独立实盘主机零入站端口，仅主动拉取并验签离线 Ed25519 `PromotionPackage` 与浏览器 WebAuthn 硬件通行密钥签名的单向降风险 `KillOrder`。
- 公开主仓保持 100% Apache-2.0 与纯合成数据演示；用户私有指标与专有策略通过 Cargo 编译期依赖反转在私有仓库静态注入，零动态库 ABI 风险、零源码外泄面。

## 后果与权衡

- **正面收益**：单文件二进制 3 秒拉起完整 5 工作面量化平台；研究到实盘共享同一编译产物消除回放漂移；GCP / AWS 全栈生产月度固定成本压降至约 `$41–$48/月`。

> **修订说明（2026-12-01）**：4 GB VM 与上述月成本只对应 Tier 1 / Tier 2 形态，不再是协议约束；三档同构部署与首期 1–5 TB 容量包络见 [ADR-0002](./0002-big-data-lakehouse-first-architecture.md) D6、D7。
- **工程代价与缓释**：需维护约 1,000–1,500 行单写者 Iceberg v2 提交器与高精度数值舍入对齐逻辑——通过在 CI 中引入外部 DuckDB / PyIceberg 双读者互操作校验与不可变快照逐行 SHA-256 神谕测试予以闭环保障。
