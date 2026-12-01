---
type: design
owner: quant-data-platform
author: antigravity/de-lab
updated: 2026-12-01
sources: [../adr/0001-pure-rust-single-binary-architecture.md]
confidence: verified
review_by: 2027-03-01
---
# 全局系统架构与 16-Crate 拓扑详解

本文面向平台研发者与架构评审者，定义 QDP 的单二进制多角色进程模型、16 个纯 Rust Crate 的单向依赖契约以及统一 Web 控制台的五大工作面设计。

![QDP 全景系统拓扑](../assets/qdp-system-architecture.svg)

## 一、单二进制多角色运行模型

QDP 编译产出单一静态可执行文件 `qdp`（以及面向隔离实盘环境裁剪构建的 `qdp-exec`）。根据部署规模，同一二进制支持两种运行拓扑：

1. **单进程零依赖模式（`qdp demo`）**：在单一 Tokio 运行时内同时拉起控制面、内嵌 SQLite 目录、本地 `file://` Iceberg 仓库、合成跨资产实时流与模拟撮合赛马场，空闲内存仅 `80–150 MB`，无需安装 Docker 或外部数据库。
2. **生产多进程内存隔离模式（`qdp serve` / `qdp worker` / `qdp runner`）**：在本地容器栈或云主机上以同一镜像启动三个职责正交的进程，配合 Linux cgroup `mem_limit` 与 `oom_score_adj` 实现故障硬隔离：
   - **`qdp serve`（控制与交互查询面）**：承载 `axum` REST/SSE API、`rust-embed` 前端静态资源、内嵌 `Apache DataFusion` 查询会话池（硬设 `FairSpillPool` 内存上限与本地 SSD 溢出目录）、NL 指标内存草稿预览及原生 MCP Server。
   - **`qdp worker`（调度与批处理转换面）**：运行金融日历感知 DAG 调度器、异步历史回填连接器、流式文件清洗与复权计算、编译期 Typestate 质量阻断门以及正式特征表物化。
   - **`qdp runner`（7×24 流录制与仿真面，`oom_score_adj = -900`）**：独占维护交易所 WebSocket 连接、收盘后 REST 权威封存水位线、`stream_bronze` 小时级追加与每日文件压实，并驱动实时 `Paper-Sim` 与 `Paper-Venue` 模拟盘。即便大跨度历史查询占满分析内存池，7×24 流录制进程也绝不受波及。

## 二、16-Crate 单向分层依赖图

工作区严格执行自底向上的无环依赖（通过 `cargo-deny` 与工作区可见性规则门禁）：

```mermaid
flowchart BT
    C01["01. qdp-core<br/>(时态原语 · 日历 · 主数据模型)"]
    C02["02. qdp-lake<br/>(Iceberg v2 · SqlCatalog · object_store)"]
    C03["03. qdp-query<br/>(DataFusion · FairSpillPool · SQL Guard)"]
    C04["04. qdp-connectors<br/>(异步批/流连接器 · 合成市场生成器)"]
    C05["05. qdp-etl<br/>(流式 RLE · XBRL · Decimal128 复权)"]
    C06["06. qdp-quality<br/>(编译期 Typestate 阻断质量门)"]
    C07["07. qdp-scheduler<br/>(日历触发器 · 分区状态矩阵 · 重试)"]
    C08["08. qdp-indicators<br/>(唯一增量 Fold 内核 · 状态检查点)"]
    C09["09. qdp-causal-ir<br/>(静态因果类型编译器 · 3轴微扰引擎)"]
    C10["10. qdp-cleanroom<br/>(GuardedReader · ReadReceipt · LORD++)"]
    C11["11. qdp-strategy<br/>(Strategy Trait · TargetPortfolio)"]
    C12["12. qdp-bt<br/>(确定性事件与永续/生息会计内核)"]
    C13["13. qdp-runner<br/>(7x24 封存采集 · Paper-Sim / Venue)"]
    C14["14. qdp-control<br/>(Axum API · 嵌入 Web · MCP · WebAuthn)"]
    C15["15. qdp-exec<br/>(零信任隔离实盘 · 意图 WAL · 本地熔断)"]
    C16["16. qdp-cli<br/>(顶层单静态二进制入口)"]

    C01 --> C02 & C04 & C08 & C11
    C02 --> C03 & C05 & C06 & C10 & C13
    C04 & C05 & C06 --> C07
    C08 --> C09 & C12 & C13 & C15
    C10 & C11 --> C12
    C03 & C07 & C09 & C10 & C12 --> C14
    C11 & C12 --> C13 & C15
    C07 & C13 & C14 & C15 --> C16
```

## 三、统一 Web 控制台五大工作面

前端基于 React 18、Monaco Editor、`lightweight-charts` 与 `@xyflow/react` 收敛为五个高信噪比工作面（彻底摒弃服务端任意代码执行 Notebook 沙箱、多租户复杂权限配置台与拖拽式仪表盘构建器，消除远程代码执行攻击面与维护冗余）：

1. **Catalog（数据与指标治理中心）**：浏览五层湖表物理 Schema、双时点列约束、快照标签、已注册指标的原始自然语言 Prompt 与 3 轴因果审计徽章、数据源 `LicenseDecl` 合规锁，以及从实盘/模拟账户反向穿透至 `PromotionPackage → TrialLedger → ReadReceipt → Iceberg Snapshot` 的端到端血缘图。
2. **Query & Indicator IDE（分析查询与看盘造指标工作台）**：左侧资产树、中部 Monaco 只读 SQL 编辑器与多副图 K 线联动视图（支持主图通道、副图振荡器、离散状态背景色带及留出期斜纹灰色遮罩）、右侧可折叠 **NL-to-Indicator Studio**（一键完成 `<300ms` 内存预览叠图、注册长表与晋升宽表）。
3. **Pipelines & Streams（批流统一运维台）**：分区状态热力矩阵、框选区间回填、7×24 流采集 `sealed_upto` 水位线 SSE 实时看板、热增删订阅标的与手动补洞入口。
4. **Strategy Lab（防过拟合回测与赛马场）**：触发 `qdp-bt` 回测、实时查看当前试验族剩余 `LORD++` $\alpha$ 财富与独立试验数 $N_{\text{eff}}$、检验组合正交增量（`ΔSharpe` / `ΔCalmar` / `ρ_crisis`）、检视 `Paper-Sim` 多策略影子赛马榜并导出待签名冻结包。
5. **Operations（模拟与实盘观测熔断台）**：首页直达；展示多账户现金流免疫份额净值（Unit NAV）与回撤水位线、服务端 `MarkPrice` 保护止损回读状态、`L1..L4` 四维漂移归因柱状图，以及唤起浏览器硬件通行密钥（Touch ID / YubiKey）签名的紧急降风险 `KillOrder` 按钮。
