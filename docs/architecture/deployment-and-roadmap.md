---
type: plan
owner: quant-data-platform
author: antigravity/de-lab
updated: 2026-12-01
sources: [../adr/0001-pure-rust-single-binary-architecture.md]
confidence: verified
review_by: 2027-03-01
---
# 多云轻快部署蓝图与 M0–M5 演进路线图

本文面向平台部署运维者与开源贡献者，给出 QDP 从本地零依赖秒级演示到 GCP / AWS 双云同构生产环境的部署架构、内存隔离账本以及 M0–M5 分阶段实施路线。

## 一、三档极简部署架构（Laptop → GCP → AWS）

### 1. 档位一：零 Docker 单二进制即开即用（`qdp demo`）
面向开源评估者与笔记本快速验证：下载单个预编译静态二进制 `qdp`（约 `65 MB`，零 JVM、零 Python、零外部数据库），执行一条命令即可在 3 秒内自动初始化内嵌 SQLite 目录、本地 `file://` Iceberg 湖仓与高保真合成跨资产实时流（内置几何布朗运动、跳跃扩散、均值回归资金费率、休市日历及预设真实信号/噪声对照集），并在浏览器打开完整五大工作面控制台，常驻内存仅 `80–150 MB`。

### 2. 档位二：本地全栈持久化容器编排（`deploy/compose/`）
仅由 `postgres:16-alpine` 与 `qdp` Distroless 镜像组成（镜像总拉取量约 `360 MB`），按角色拆分为三个资源受控进程：
- `postgres`：`mem_limit = 512m`，`oom_score_adj = -500`；
- `qdp serve`（控制面 + DataFusion）：`mem_limit = 1800m`，`FairSpillPool = 1024m` + `2 GB` 本地高速溢出卷；
- `qdp worker`（调度 + 流式批处理 ETL）：`mem_limit = 1200m`，64K 行流式 Arrow 批次；
- `qdp runner`（7×24 流录制 + 模拟盘）：`mem_limit = 256m`，`oom_score_adj = -900`（最高存活优先级）。

### 3. 档位三：GCP 与 AWS 一键 Terraform 同构生产栈（`deploy/gcp/` & `deploy/aws/`）

| 基础设施单元 | Google Cloud (GCP) 蓝图 | Amazon Web Services (AWS) 蓝图 | 预估月固定成本 |
|---|---|---|---|
| **研究与数据宿主机** | `e2-medium`（2 vCPU / 4 GB RAM + 2 GB zram），零公网裸奔端口，经 IAP Tunnel / Tailscale 零信任接入 | `t4g.medium` Graviton ARM64（2 vCPU / 4 GB RAM + 2 GB zram），经 AWS SSM / Tailscale 零信任接入 | **~$24–$25 / 月** |
| **开放对象湖仓与备份** | 原生 **GCS Standard** 桶（开启版本保护 + 每日加密数据库备份归档） | 原生 **AWS S3** 桶（开启 Block Public Access + 版本控制 + 每日备份归档） | **~$1–$2 / 月**（40–60 GB） |
| **物理隔离实盘执行机** | 独立 `e2-small` 极简容器系统实例（2 GB RAM）+ **固定出口静态 IP** + Secret Manager | 独立 `t4g.small` 实例（2 GB RAM）+ **Elastic IP** + Secrets Manager | **~$15–$22 / 月** |
| **全栈月度总计** | **约 `$41–$48 / 月`**（研究机重启或满载绝不波及实盘执行机） | **约 `$41–$49 / 月`**（大规模历史全量重算可按需临时拉起 8 GB / Spot 实例） | 随区域实时单价微调 |

## 二、分阶段工程实施路线图（M0 → M5）

采用“核心底座先行、逐模块严苛快照哈希对账、端到端闭环演进”的六个里程碑推进：

```mermaid
flowchart LR
    M0["M0: 湖仓与查询换芯<br/>qdp-core / lake / query / cleanroom<br/>DataFusion + 存量账本兼容"]
    M1["M1: 7x24 流封存与观测台<br/>qdp-runner 权威封存<br/>L1..L4 漂移雷达 + Ops 工作面"]
    M2["M2: 因果指标工坊与双轨模拟盘<br/>Causal-IR v2 + 3轴微扰门<br/>Paper-Sim / Paper-Venue 零移植"]
    M3["M3: 全纯血批管线与零信任实盘<br/>qdp-connectors / etl / quality / scheduler<br/>qdp-exec + Ed25519/WebAuthn 验签"]
    M4["M4: 零 Docker 单二进制与双云模板<br/>65MB qdp demo + 合成市场流<br/>GCP / AWS Terraform 实测"]
    M5["M5: 社区正式发布 v0.1.0<br/>跨平台静态制品 + GHCR 镜像<br/>公开验证套件与插件开发手册"]

    M0 --> M1 --> M2 --> M3 --> M4 --> M5
```

| 里程碑 | 核心工程交付物 | 不可妥协的自动化验收判据 |
|---|---|---|
| **M0：纯血湖仓、查询与免疫地基** | 建立 16-Crate Cargo Workspace（`unsafe_code = "forbid"`）；交付 `qdp-lake` 分区原子提交器、`qdp-query` DataFusion 引擎、`qdp-cleanroom` 统计审判内核、`axum` + `rust-embed` 控制面与原生 MCP 服务 | 跨生态读写互操作（`qdp-lake` 写入后由外部 DuckDB / PyIceberg 读回逐行哈希 100% 一致）；480+ 项统计与回执黄金测试向量零误差通过；SQL IDE 百万行扫描亚秒响应 |
| **M1：7×24 流采集封存与统一运维** | 交付 `qdp-runner` 多场所 WS + REST 权威封存采集器、`DATA_DEGRADED` 硬决策门、`stream_bronze` 小时追加与每日自动压实；上线实时流大盘与 `L1..L4` 前向漂移观测工作面 | 注入 17 分钟断网与周期边界 `SIGKILL` 故障注入测试：重启后自动补洞、零丢数、零重复、零脏状态；前向漂移分解守恒残差 `<= 1e-8` |
| **M2：因果指标工坊与四态策略契约** | 交付 `qdp-indicators` 唯一增量 `fold` 内核、`Causal-IR v2` 静态/3 轴动态防穿越编译器、Web NL 三态工坊（`<300ms` 内存叠图 → 长表 → 宽表）、`qdp-strategy` 与双轨模拟盘（`Paper-Sim` + `Paper-Venue`） | 6 类典型未来函数 100% 被静态或微扰门拦截；检查点序列化续算逐字节等价；新策略从指标定义到模拟网关运行全程零代码重写且连续 14 天 `L1` 信号漂移为 `0` |
| **M3：纯血批管线收官与零信任实盘** | 交付纯 Rust `qdp-scheduler` 金融日历调度器、`qdp-connectors`、`qdp-etl`（流式 RLE 压缩与 `Decimal128` 复权守卫）、编译期 Typestate `qdp-quality` 阻断门以及 `qdp-exec`（离线 Ed25519 + WebAuthn `KillOrder` 信箱验签） | 全历史不可变快照基准逐表逐行 SHA-256 对账 `diff_rows == 0`；控制面失陷模拟演练证实零密钥泄漏、零伪造熔断或晋级指令 |
| **M4：零 Docker 演示与多云一键模板** | 交付 100% 合成跨资产流生成器、单文件二进制 `qdp demo`、`deploy/gcp` 与 `deploy/aws` Terraform 模块以及全套 CI 许可与机密扫描门禁 | 全新环境执行 `./qdp demo` 3 秒拉起完整交互工作台；全新 GCP / AWS 账号 `terraform apply` 10 分钟内完成冷启动与首轮回测验收 |
| **M5：v0.1.0 正式发布与生态扩展** | 发布 macOS / Linux (`x86_64` & `aarch64`) 预编译静态二进制、签名 GHCR Distroless 容器镜像、可选客户端 `qdp-py` Wheel 及插件开发者文档 | 全平台 CI 矩阵、许可证合规（`cargo-deny`）与安全审计 100% 绿灯 |
