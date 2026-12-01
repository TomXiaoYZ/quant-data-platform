---
type: spec
owner: quant-data-platform
author: antigravity/de-lab
updated: 2026-12-01
sources: [./lakehouse-and-unity-catalog.md]
confidence: verified
review_by: 2027-03-01
---
# 批流一体接入、清洗复权与编译期 Typestate 质量门规范

本文面向数据摄取与金融数据质量工程师，规定 QDP 在批处理与 7×24 流式接入、监管文件流式无损压缩、公司行动精确复权以及编译期强制质量门禁上的工程标准。

![7x24 流采集权威封存与防脏状态机](../assets/qdp-stream-seal-fsm.svg)

## 一、7×24 流数据采集与权威封存协议（`qdp-runner`）

针对永续合约、现货与跨资产实时行情流，平台拒绝引入重型外部消息集群，由纯 Rust `qdp-runner` 执行确定性封存状态机：

1. **热监控与权威封存分离**：WebSocket 实时推送的盘口（BBO）与标记价（MarkPrice）直接服务于实时看板与模拟盘盘中止损触发，但**绝不直接推进收盘驱动指标的内部状态**；每当 K 线收盘经过缓冲窗口 `δ`（30–60 秒，规避上游索引异步延迟）后，采集器拉取权威 REST 历史接口比对确认（若与 WS 聚合值存在差异则记入 `ws_mismatch` 并以权威值为准）。
2. **单调水位线与本地热段持久化**：仅当前序周期已封存且当前周期通过权威核验时，才向本地 Arrow IPC 热段追加记录并执行 `fsync`，随后单调推进 `stream_watermarks.sealed_upto`。
3. **断流防脏与 `DATA_DEGRADED` 硬决策门**：
   - 网络闪断或上游缺数期间，`sealed_upto` 原地停驻，`Indicator::update()` 不会被调用，从根本上杜绝递归指标（如指数移动平均或多状态切换模型）吃进断档数据把内部状态永久算脏；
   - 后台有界指数退避队列自动通过 REST 补齐缺失区间并按严格时间序追算；若直至策略调仓时刻任一依赖标的（含截面池全员）仍未封存到位，运行时触发 `DATA_DEGRADED` 硬门，强制输出 `HOLD`（不发新单，维持已在交易所挂妥的服务端保护止损）。
4. **小时追加与每日压实**：`qdp-runner` 每小时将已封口热段 `FastAppend` 至 `stream_bronze.*`，并于每日 `00:30 UTC` 将前日 24 个小时段原子压实为单个 Parquet 文件，使每张流表每年仅增长约 365 个数据文件，彻底根除小文件元数据爆炸。

## 二、流式状态跃迁 RLE 压缩与公司行动精确复权（`qdp-etl`）

### 1. 监管披露文件流式状态跃迁 RLE 无损压缩
高频轮询或按日归档监管申报索引（如公司申报历史 JSON）会产生高达 99% 以上的跨日重复快照。`qdp-etl` 在流式摄入与维护阶段采用**状态跃迁游程编码（State-Transition RLE）**：
- 对每个端点维护接收序转折点、分区序转折点与可见性秩最优代表行，仅在原始字节 `content_sha256` 发生真实状态变化时落盘完整载荷，并通过表属性标记稀疏分区与前驱补物化规则（支持乱序历史回填而保持任意历史时点 `as_of` 查询逐字节无损还原，实测可将数百万行归档压缩超 99% 且峰值内存低于 `256 MB`）。
- 针对大型嵌套财务报告（如 XBRL JSON），采用 `serde_json::Deserializer` 配合自定义 `DeserializeSeed` 流式下钻目标会计概念，跳过无关分支，杜绝巨型 DOM 树撑爆内存。

### 2. 公司行动护栏与 `Decimal128` 精确复权
股票与 ETF 历史复权是最易产生隐蔽前视偏差与精度漂移的环节，`qdp-etl` 固化以下防线：
- **双时点可见性门禁**：公司行动仅在 `ex_date <= trading_day` 且 `announced_at <= session_close(trading_day)` 时计入复权因子（完美依赖包含历史半日市与临时休市的交易日历，缺失日历行直接报错阻断而非静默回退为 `1.0`）。
- **完备边界守卫**：严格校验 `YYYY-MM-DD` 往返格式与有效年份边界；隔离缺失前收盘价或同日现金分红合计不低于除权前价格的异常记录；同代码重组（Reorganization）比率在全部分页收齐后强制与同日配套拆股比率交叉核验。
- **确定性定点数舍入链**：Silver 层保留原始 `Float64` 报价，Gold 层输出 `Decimal128(18, 6)` 价格与 `Decimal128(24, 12)` 复权因子，显式采用确定性十进制 `HALF_UP` 转换并配跨引擎位级回归校验套件。

## 三、编译期 Typestate 质量阻断门（`qdp-quality`）

为防止未经校验或阻断门失败的脏分区意外流入下游表，`qdp-quality` 利用 Rust 类型系统将“先验真、后提交”固化为编译期不变量：

```rust
pub struct Staged;
pub struct Committable;

#[must_use = "blocking quality verdict must be enforced before commit"]
pub struct PartitionWrite<T: LakeTable, State> { /* ... */ }

impl<T: LakeTable> QualityGate<T> {
    /// 唯一能将 Staged 晋升为 Committable 的入口；任一 Blocking 规则失败即返回 Err 阻断提交
    pub fn enforce(
        &self,
        staged: PartitionWrite<T, Staged>,
    ) -> Result<(PartitionWrite<T, Committable>, Vec<WarningReport>), QualityFailure>;
}

// qdp-lake 的提交接口仅接受 PartitionWrite<T, Committable>，绕过质量门的代码无法通过编译！
```

内置阻断规则涵盖：主键唯一性、交易日历对齐、可核实活跃标的覆盖率、连续交易日孤立缺口比例上限、OHLCV 几何合法性、`available_at >= session_close` 时序铁律以及独立复权因子 `5e-13` 容差交叉复算。

## 四、内置金融日历 DAG 调度器（`qdp-scheduler`）

取代重型外部编排框架，基于 `sqlx` 分区状态矩阵提供原生金融调度：内置 NYSE 常规盘/半日市（`13:00 ET` 收盘）与加密市场 `4h/1d` 日历触发器；按强类型拓扑链自动级联推进下游分区；支持基于 `checkpoint_json` 的指数退避断点续传，并通过 SSE 向前端实时推送分区构建进度。
