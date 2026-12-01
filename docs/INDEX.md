---
type: index
owner: quant-data-platform
author: antigravity/de-lab
updated: 2026-12-01
sources: []
confidence: verified
review_by: 2027-03-01
---
# Quant Data Platform (QDP) 知识地图

本索引提供 QDP 全栈架构设计、数据湖规范、因果指标引擎、防过拟合洁净室、四态交易运行骨架及多云部署蓝图的唯一导航入口。

## 架构决策记录（ADR）

| 想知道什么 | 去哪看 |
|---|---|
| 为什么选择 100% 纯血 Rust 单二进制、Apache DataFusion 与读取计量式 Cleanroom | [ADR-0001：纯血 Rust 单二进制与读取计量式架构](./adr/0001-pure-rust-single-binary-architecture.md) |

## 核心子系统设计规范（Architecture）

| 想知道什么 | 去哪看 |
|---|---|
| 全局拓扑、六大工程不变量、16-Crate 工作区划分与 Web 五大工作面 | [全局系统架构总览](./architecture/system-overview.md) |
| 五层 Apache Iceberg v2 湖仓规范、分区原子提交器、DataFusion 内存池与 11 张 Unity Catalog 核心表 DDL | [开放湖仓与 Quant Unity Catalog 规范](./architecture/lakehouse-and-unity-catalog.md) |
| 批流一体连接器、7×24 权威封存水位线、流式状态跃迁 RLE 压缩、精确复权与编译期 Typestate 质量门 | [批流一体接入、清洗与质量门规范](./architecture/ingestion-etl-and-quality.md) |
| 单一 Rust `fold` 内核、`Causal-IR v2` 静态因果类型系统、3 轴微扰测试与 `MeteredTrialLedger` 统计审判 | [双层因果指标编译器与读取计量式 Cleanroom](./architecture/causal-indicators-and-cleanroom.md) |
| 四态同构策略晋级、8 项执行脏活下沉、`L1..L4` 因果漂移归因、Ed25519/WebAuthn 零信任边界与公私插件隔离 | [四态同构交易生命周期与零信任执行安全](./architecture/trading-lifecycle-and-zero-trust.md) |
| 零 Docker 单二进制演示、Docker Compose、GCP/AWS Terraform 生产账本与 M0–M5 分阶段里程碑 | [多云轻快部署蓝图与演进路线图](./architecture/deployment-and-roadmap.md) |

## 原生矢量架构图集（SVG Assets）

| 图表主题 | 文件路径 |
|---|---|
| QDP 单二进制全景系统与存储/执行拓扑图 | [`assets/qdp-system-architecture.svg`](./assets/qdp-system-architecture.svg) |
| 五层时态湖仓、Typestate 质量门与 Quant Unity Catalog 治理图 | [`assets/qdp-lakehouse-unity-catalog.svg`](./assets/qdp-lakehouse-unity-catalog.svg) |
| 7×24 流采集权威封存与 `DATA_DEGRADED` 状态机图 | [`assets/qdp-stream-seal-fsm.svg`](./assets/qdp-stream-seal-fsm.svg) |
| 双层因果指标编译与读取计量式 Cleanroom 流程图 | [`assets/qdp-causal-cleanroom.svg`](./assets/qdp-causal-cleanroom.svg) |
| 四态同构交易生命周期、漂移归因与公私隔离边界图 | [`assets/qdp-isomorphic-lifecycle.svg`](./assets/qdp-isomorphic-lifecycle.svg) |
