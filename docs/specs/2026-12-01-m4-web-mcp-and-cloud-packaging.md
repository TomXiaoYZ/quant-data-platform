---
type: spec
owner: quant-data-platform
author: antigravity/de-lab
updated: 2026-12-01
sources: [../architecture/system-overview.md, ../architecture/deployment-and-roadmap.md]
confidence: verified
review_by: 2027-03-01
---
# M4 技术规格书：控制面 API、原生 MCP 服务、Web 五大工作面与零 Docker 合成演示打包

本文面向全栈控制面、AI 工具集成与云基础设施实现者，定义 `crates/qdp-control` REST/SSE 与原生 MCP JSON-RPC 契约、React 18 五大统一工作面架构、`qdp demo` 100% 合成跨资产流生成器数学模型，以及公私双仓编译期隔离与双云 Terraform 规格。

## 1. `crates/qdp-control` 控制面 API 与原生 MCP 服务

### 1.1 REST / SSE 核心路由契约（`axum` + `tower`）

所有接口统一挂载请求追踪 ID、超时中间件与基于 `connector_registry.export_allowed` 的响应头导出控制：

| 领域 | 路由与方法 | 核心职责与安全不变量 |
|---|---|---|
| **Catalog & Lineage** | `GET /api/v1/catalog/assets`<br/>`GET /api/v1/catalog/assets/{fqn}/snapshots`<br/>`GET /api/v1/lineage/graph?node_kind=&node_id=` | 读取 5 层湖表 Schema、PIT 时间列、快照标签与有向血缘子图（穿透连接器 → 快照 → 指标 → 回执 → 裁决 → 实盘账户） |
| **SQL & Market** | `POST /api/v1/sql/execute`<br/>`POST /api/v1/sql/{query_id}/cancel`<br/>`GET /api/v1/market/candles` | 强制经 `sql_guard` 只读校验与 `GuardedMarketReader` 快照绑定，响应体附带签发的 `ReadReceiptV2`；K 线接口对 `> holdout_cutoff` 区间打 `holdout_masked: true` 标记 |
| **Causal Studio** | `POST /api/v1/indicators/nl-draft`<br/>`POST /api/v1/indicators/register`<br/>`POST /api/v1/indicators/{spec_hash}/promote` | `nl-draft` 仅编译 `Causal-IR v2` 并在内存对可视窗口 `< 300 ms` 执行 `fold`；`register` 强制跑完 3 轴审计并绑定 `nl_session_id` |
| **Cleanroom & Lab** | `POST /api/v1/backtests/run`<br/>`GET /api/v1/ledger/families/{id}`<br/>`POST /api/v1/cleanroom/verify-bundle` | 触发 `qdp-bt` 并在执行前强制追加 `MeteredTrialLedger` 记录，返回 $N_{\text{eff}}$、`DSR`、`LORD++` 财富余额与三态裁决 |
| **Pipelines & Ops** | `GET /api/v1/pipelines/partitions`<br/>`GET /api/v1/pipelines/events` (`SSE`)<br/>`GET /api/v1/ops/accounts/{id}/drift`<br/>`POST /api/v1/ops/kill/challenge` & `/submit` | 展示分区状态热力图与实时进度；展示 `Unit NAV` 与 `L1..L4` 漂移分解；生成 WebAuthn 挑战并将硬件签名后的 `KillOrder` 投递至受控信箱 |

### 1.2 原生 Rust MCP Server 工具集（`stdio` & HTTP SSE）

内置于 `qdp serve --mcp` 与 `qdp mcp-stdio`，供外部 AI Coding Agent 受控调用（Agent 无法绕过读取与试验计量门）：
1. `catalog.search_assets`：检索湖表、SCD2 合约规格、PIT 时间列与许可分类；
2. `sql.query_readonly`：在指定快照或 Tag 上执行只读 DataFusion SQL 并返回 `ReadReceiptV2`；
3. `indicator.compile_and_audit`：提交 `Causal-IR v2` 表达式，返回静态类型推导与 3 轴因果不变性报告；
4. `backtest.evaluate_trial`：运行策略回测并自动记入 `MeteredTrialLedger`，返回统计审判结果与现役组合正交增量指标；
5. `cleanroom.verify_proof`：离线验证 `ProofBundle` 哈希链与 Ed25519 签名真伪。

## 2. Web 统一五大工作面规格（React 18 + `rust-embed`）

前端构建产物通过 `rust-embed` 编译进 `qdp-control`，实现零外部静态服务器单文件分发，且**零外部字体/脚本 CDN 依赖**：
1. **`Operations`（默认首页 `/`）**：多账户切换栏、实时连接心跳、`Unit NAV` 份额净值与回撤双轨图（标示 `-25% HALF` / `-35% HARD_KILL` 阈值线）、`L1..L4` 四维漂移归因条形图与 E-Value 状态灯、持仓与服务端 `MarkPrice` 止损回读核验表、WebAuthn 硬件通行密钥紧急熔断弹窗。
2. **`Query & Indicator IDE`（`/ide`）**：左栏目录树 + 中央 Monaco SQL 编辑器与 `lightweight-charts` 多副图叠图画布（原生支持主图均线/通道、副图振荡器、背景离散 `Tag` 状态色带及留出期半透明斜纹灰罩）+ 右侧可折叠 `NL Indicator Studio` 三态面板。
3. **`Catalog`（`/catalog`）**：5 层湖表 Schema 与双时点列检查器、Iceberg 快照与 Tag 时间线、质量门规则结果与豁免审计、`@xyflow/react` 端到端交互血缘图。
4. **`Pipelines & Streams`（`/pipelines`）**：金融日历批作业分区状态矩阵（框选一键重算/回填）、7×24 流订阅 `sealed_upto` 水位线实时跳动表、热增删订阅弹窗与手动区间补洞入口。
5. **`Strategy Lab`（`/lab`）**：回测配置器、`LORD++` $\alpha$ 财富仪表与试验族哈希链明细、精确有理数正交增量对比卡、`Paper-Sim` 多候选前向赛马排行榜与 `PromotionPackage` 离线签名导出器。

## 3. 零 Docker 秒开演示与 100% 合成跨资产流生成器（`qdp demo`）

为彻底消除开源示例中的第三方行情版权污染并提供确定性教学基准，`qdp-connectors::synthetic` 按固定随机种子（默认 `seed = 42`）实时生成 2 年历史 + 持续实时流（6 只线性永续合约 + 4 只股票/ETF）：
- **价格与跳跃过程**：带体制切换的耦合几何布朗运动 + 泊松跳跃扩散（自动满足跨资产因子协方差结构）；
- **永续资金费率与基差**：Ornstein–Uhlenbeck 均值回归过程生成 `8h` 资金费率与 `Mark/Trade` 基差，并在高拥挤体制触发持续正资金费；
- **股票日历与公司行动**：严格遵循 `XNYS` 休市与半日市日历，自动注入确定性 `2:1` 拆股与现金分红事件验证复权引擎；
- **内建防过拟合基准集（Planted Signal Benchmark）**：合成市场中精确埋入 **1 条真实因果套息/趋势复合信号** 与 **100 条纯随机游走伪因子**，运行 `./qdp demo` 可在 3 秒内直观验证 `LORD++` 与 `DSR` 准确放行真实信号并拦截伪因子。

## 4. 公私双仓编译期隔离、四道防泄密门与多云打包

### 4.1 Cargo 编译期依赖反转与可选客户端 `bindings/qdp-py`

- **私有扩展挂载方式**：用户私有仓库在 `Cargo.toml` 中单向依赖公开仓固定发布标签（`qdp-indicators`、`qdp-strategy`、`qdp-exec`），在私有 `main.rs` 中将专有状态机与策略静态注册进 `RuntimeRegistry` 编译出独立静态实盘二进制（零动态库热加载、零 ABI 漂移）。
- **可选薄客户端 SDK（`bindings/qdp-py`）**：独立于服务端构建的 `PyO3 + maturin` Python Wheel，仅封装通过 `GuardedMarketReader` 零拷贝拉取 Arrow `RecordBatch` 与提交 `qdp-bt` 试验的客户端接口。

### 4.2 四道自动化防泄密 CI 门禁

1. **全新干净 Git 历史**；
2. **加盐哈希敏感词扫描（`.ci/denylist.sha256`）**：对标识符与 1–3 元词组计算 `SHA256(salt || lower(token))` 比对不可逆黑名单哈希集，零反向泄密；
3. **`gitleaks` 全历史扫描 + `cargo-deny` 许可证阻断**；
4. **发布制品符号审计**：对预编译二进制执行字符串与符号表扫描，断言零私有路径或未授权依赖残留。

### 4.3 三档部署交付物规格

1. **单二进制**：`qdp`（macOS `aarch64` / Linux `x86_64` & `aarch64` musl 静态链接，体积 `~65 MB`，空闲内存 `< 150 MB`）；
2. **容器栈（`deploy/compose/`）**：一次性迁移容器 `qdp-init` + `postgres:16-alpine`（`512m`）+ `qdp serve`（`1800m`）+ `qdp worker`（`1200m`）+ `qdp runner`（`256m`, `oom_score_adj: -900`）；
3. **双云同构 Terraform（`deploy/gcp/` & `deploy/aws/`）**：4 GB 研究数据机（零公网入站，IAP / SSM 访问）+ 原生版本保护对象存储桶（GCS / S3）+ 独立 2 GB 物理隔离实盘机（固定出口静态 IP + Secret Manager / KMS，0 入站端口）。
