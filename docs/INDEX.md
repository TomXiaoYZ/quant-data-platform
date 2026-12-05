---
type: index
owner: quant-data-platform
author: antigravity/de-lab
updated: 2026-12-04
sources: []
confidence: verified
review_by: 2027-03-01
---
# Quant Data Platform (QDP) 知识地图

本索引提供 QDP 全栈架构决策、核心子系统导览、分阶段可编码级工程规格书及原生矢量蓝图集的唯一导航入口。

## 架构决策记录（ADR）

| 想知道什么 | 去哪看 |
|---|---|
| 为什么选择 100% 纯血 Rust 单二进制、Apache DataFusion 与读取计量式 Cleanroom | [ADR-0001：纯血 Rust 单二进制与读取计量式架构](./adr/0001-pure-rust-single-binary-architecture.md) |
| 为什么拆成 `crates/*` 湖仓底座 + `apps/*` 量化应用、三级访问矩阵、1 分钟 WAL + 15 分钟入湖、S1–S13 质量场景与首期 1–5 TB 容量包络 | [ADR-0002：大数据湖仓底座优先的双层架构](./adr/0002-big-data-lakehouse-first-architecture.md) |

## 核心子系统全景导览（Architecture Overviews）

| 想知道什么 | 去哪看 |
|---|---|
| 全局拓扑、六大工程不变量、16-Crate 工作区划分与 Web 五大工作面 | [全局系统架构总览](./architecture/system-overview.md) |
| 五层 Apache Iceberg v2 湖仓规范、分区原子提交器、DataFusion 内存池与 11 张 Unity Catalog 核心表概览 | [开放湖仓与 Quant Unity Catalog 规范](./architecture/lakehouse-and-unity-catalog.md) |
| 批流一体连接器、7×24 权威封存水位线、流式状态跃迁 RLE 压缩、精确复权与编译期 Typestate 质量门 | [批流一体接入、清洗与质量门规范](./architecture/ingestion-etl-and-quality.md) |
| 单一 Rust `fold` 内核、`Causal-IR v2` 静态因果类型系统、3 轴微扰测试与 `MeteredTrialLedger` 统计审判 | [双层因果指标编译器与读取计量式 Cleanroom](./architecture/causal-indicators-and-cleanroom.md) |
| 四态同构策略晋级、8 项执行脏活下沉、`L1..L4` 因果漂移归因、Ed25519/WebAuthn 零信任边界与公私插件隔离 | [四态同构交易生命周期与零信任执行安全](./architecture/trading-lifecycle-and-zero-trust.md) |
| 零 Docker 单二进制演示、Docker Compose、GCP/AWS Terraform 生产账本与 M0–M5 分阶段里程碑 | [多云轻快部署蓝图与演进路线图](./architecture/deployment-and-roadmap.md) |

## 分阶段详细工程技术规格书（Implementation Specs · M0–M4）

| 所属阶段 | 规格书主题与可直接编码契约 | 文件路径 |
|---|---|---|
| **M0 地基** | Cargo Workspace 铁律、`qdp-core` 时态类型、5 层湖表物理规范与 `qdp-lake` 分区原子 CAS 提交器 | [`specs/2026-12-01-m0-core-and-iceberg-committer.md`](./specs/2026-12-01-m0-core-and-iceberg-committer.md) |
| **M0 地基** | Quant Unity Catalog 11 张表完整 SQL DDL（PG16/SQLite）与 `qdp-query` DataFusion 内存池/舍入链规范 | [`specs/2026-12-01-m0-unity-catalog-and-datafusion.md`](./specs/2026-12-01-m0-unity-catalog-and-datafusion.md) |
| **M0 地基** | `qdp-cleanroom`（`GuardedMarketReader` / `ReadReceipt v2` / `LORD++` / 精确有理数正交门 / 漂移看门狗）与 `qdp-bt` 原语 | [`specs/2026-12-01-m0-cleanroom-and-backtest-kernel.md`](./specs/2026-12-01-m0-cleanroom-and-backtest-kernel.md) |
| **M1 流与运维** | `qdp-runner` 7×24 权威封存水位线、`DATA_DEGRADED` 状态转移表、Arrow IPC 热段与冷湖压实协议 | [`specs/2026-12-01-m1-streaming-seal-and-ops.md`](./specs/2026-12-01-m1-streaming-seal-and-ops.md) |
| **M2 指标与仿真** | 单一 `Indicator::update` 内核、`Causal-IR v2` 语法与 7 条静态规则、3 轴动态不变性测试与双轨模拟盘 | [`specs/2026-12-01-m2-causal-ir-and-paper-trading.md`](./specs/2026-12-01-m2-causal-ir-and-paper-trading.md) |
| **M3 批与实盘** | `qdp-scheduler` 日历 DAG、流式双序无损 RLE 与复权不变量、Typestate 质量门及 `qdp-exec` 零信任验签协议 | [`specs/2026-12-01-m3-batch-etl-and-zero-trust-exec.md`](./specs/2026-12-01-m3-batch-etl-and-zero-trust-exec.md) |
| **M4 控制与云** | REST/SSE 与原生 MCP 工具 Schema、Web 五工作面、`qdp demo` 合成流随机过程及双云 Terraform 打包 | [`specs/2026-12-01-m4-web-mcp-and-cloud-packaging.md`](./specs/2026-12-01-m4-web-mcp-and-cloud-packaging.md) |

## 实证与验收报告（Evidence）

| 想知道什么 | 去哪看 |
|---|---|
| M2 收口 S1–S13 规模包络：`qdp bench` scale 档在真实引擎上的实测值、ADR-0002 D7 草案阈值对照、1–5 TB 外推与复现命令 | [M2-5 S1–S13 规模基准报告](./evidence/2026-12-04-m2-5-s1-s13-scale-benchmark-report.md)（原始数据：[JSON](./evidence/2026-12-04-m2-5-s1-s13-scale-benchmark.json)） |

## 工程制图级矢量架构蓝图（Blueprint Plates）

| 图号与主题 | 文件路径 |
|---|---|
| **Plate 01** · 单二进制 16-Crate 全景拓扑与零入站物理隔离墙 | [`assets/qdp-system-architecture.svg`](./assets/qdp-system-architecture.svg) |
| **Plate 02** · 五层时态湖仓传送带、Typestate 质量门与 7 跳血缘链 | [`assets/qdp-lakehouse-unity-catalog.svg`](./assets/qdp-lakehouse-unity-catalog.svg) |
| **Plate 03** · 7×24 流采集权威封存时间轴与 `DATA_DEGRADED` 状态机 | [`assets/qdp-stream-seal-fsm.svg`](./assets/qdp-stream-seal-fsm.svg) |
| **Plate 04** · 双层因果编译漏斗与读取计量式哈希链 Cleanroom | [`assets/qdp-causal-cleanroom.svg`](./assets/qdp-causal-cleanroom.svg) |
| **Plate 05** · 四态同构晋级铁轨、漂移归因分解图与公私插件反转 | [`assets/qdp-isomorphic-lifecycle.svg`](./assets/qdp-isomorphic-lifecycle.svg) |
