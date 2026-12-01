---
type: spec
owner: quant-data-platform
author: antigravity/de-lab
updated: 2026-12-01
sources: [../adr/0001-pure-rust-single-binary-architecture.md]
confidence: verified
review_by: 2027-03-01
---
# 双层因果指标编译器与读取计量式 Cleanroom 规范

本文面向因子研究者、AI Agent 开发者与核心引擎工程师，详述 QDP 如何同时实现“自然语言 30 秒新增指标落库”、“复杂多状态机指标批流零误差同构”以及“物理级防过拟合试验记账”。

![双层因果指标编译器与 Cleanroom](../assets/qdp-causal-cleanroom.svg)

## 一、唯一执行内核：`qdp-indicators` 增量状态机

为彻底根除向量化批处理引擎与流式引擎在指数平滑初值、滚动方差数值稳定性及浮点结合律上的细微差异（在阈值触发与状态切换策略中，`1e-15` 的浮点差异即可翻转离散状态并导致整条持仓路径分叉），QDP 确立 **所有指标唯一执行语义为 Rust 增量 `fold`**：

```rust
pub enum FieldValue {
    F64(f64),
    I64(i64),
    Bool(bool),
    Tag(String), // 离散状态标签，供前端 K 线主副图直接渲染多维背景状态色带
    Null,
}

pub trait Indicator: Send + Sync {
    type State: Serialize + DeserializeOwned + Clone + Send;

    fn spec(&self) -> IndicatorSpec;
    fn init_state(&self) -> Self::State;

    /// ClosedBar 仅由运行时在已封存且 available_at <= decision_time 时构造
    /// AsOfCtx 在构造期硬截断外部低频与截面表可见范围，算子无法触碰原始全表
    fn update(
        &self,
        state: &mut Self::State,
        bar: &ClosedBar,
        ctx: &dyn AsOfCtx,
    ) -> BTreeMap<String, FieldValue>;
}
```

- **性能与同构保障**：全市场数百万行日线在 8 核 Rayon 按标的并行执行 Rust `fold` 纯计算耗时低于 `0.2 秒`（端到端含 Parquet 读写仅 `1–3 秒`）；CI 对每个注册指标在随机截断点执行 `State` 序列化落盘再恢复续算，强制断言与不间断运行输出**逐字节完全相等**。

## 二、`Causal-IR v2` 与双锁防前视安检门

### 1. 第一把锁：7 条编译期静态因果类型规则
自然语言需求通过受控编译器仅允许生成类型化 `Causal-IR v2` 表达式（**严禁生成或执行裸 Python 脚本**），编译器为每个节点推导 $\text{CausalSeries}\langle\tau, L, D\rangle$ 并强制执行：
1. **`T-Lag`**：`lag(e, k)` 仅接受静态非负整数常量 $k \ge 0$，`lead` 或负向移位直接拒绝；
2. **`T-NoGlobal`**：词法表不设无界全局归约函数（不存在全局 `zscore(x)` 或 `mean(x)`），强制显式声明 `rolling_*(x, w)` 或单调因果 `expanding_*(x)`；
3. **`T-CrossSection`**：截面算子 `cs_rank(e, U)` / `cs_zscore(e, U)` 的股票池参数类型强制为时态 `PitUniverse`，静态标的列表无法通过类型检查（封死幸存者偏差）；
4. **`T-Resample`**：跨周期聚合仅开放 `resample_closed(e, freq, calendar)`，周中决策时刻仅可见上一完整封口周期值；
5. **`T-AsOf`**：关联财务或宏观数据仅开放 `asof(source.field)`，由目录元数据锁死法定披露时间列 `filed_at`，报告期末日 `period_end` 不可作为时间连接键；
6. **`T-BarBoundary`**：盘中未收盘 `PartialBar` 与 `ClosedBar` 类型物理隔离，无法流入特征表或回测策略；
7. **`T-NoArbitraryCode`**：Web 工作台彻底移除任意脚本执行沙箱。

### 2. 第二把锁：3 轴动态因果不变性审计
无论来自 `Causal-IR v2` 还是自定义 Rust `Indicator` 插件，正式注册前必须在合成与真实样本上通过三轴微扰测试：
- **轴 1（时序截断与未来价格微扰）**：在随机切点 $t$ 截断序列并对 $t$ 之后的数据注入 `±50%` 噪声与行置换，断言 $[0..t]$ 输出逐位不变；
- **轴 2（成分股未来退市/新增微扰）**：在 $t$ 之后人为注入 30% 标的退市与新增，断言 $t$ 及之前留存标的的截面排名输出逐位不变；
- **轴 3（低频事件披露延迟微扰）**：固定报告期 `period_end`，将 `filed_at` 向后推迟 40 天，断言推迟窗口内算子绝不提前读出新值。

### 3. 自然语言指标三态敏捷流转
- **`draft`（内存秒级预览）**：直接调用 Rust `fold` 计算当前可视窗口（`< 300 ms` 叠图，留出期自动打上灰色斜纹遮罩），签发 `visual_check` 读取回执，零湖表写入、不消耗试验预算；
- **`registered`（通用长表评估）**：全量通过 3 轴审计后写入零 DDL 长表 `feature.custom_indicators_long`，并将同一自然语言会话绑定至同一试验族 `family_id`；
- **`promoted`（生产宽表托管）**：随策略晋级包物化为独立特征宽表，持久化末尾 `State` 供实时流毫秒级热启动。

## 三、读取计量式防过拟合免疫系统（`qdp-cleanroom`）

1. **`GuardedMarketReader` 与 `ReadReceipt v2`**：在解码 Parquet 数据页前先检查 Footer 行组时间边界，物理阻断留出集（Holdout）越界读取；每次合规读取均签发包含精确快照 ID、查询摘要与截止时点的 Ed25519 签名回执。留出集终身仅允许经离线签名仪式执行一次性盲测解锁。
2. **`MeteredTrialLedger` 与分层统计审判官**：
   - 任何涉及未来收益、IC、分层单调性或回测的调用，必须在数据读取闸门处先追加写入不可变哈希链账本（`N_trials += 1`）；
   - **族内去冗余检验**：利用收益相关矩阵特征值谱估算有效独立试验数 $N_{\text{eff}}$，结合偏度/峰度修正计算 Deflated Sharpe Ratio（DSR）与 Probabilistic Sharpe Ratio（PSR）；
   - **跨族跨时间控制**：采用 **LORD++ 在线错误发现率（Online FDR）** 控制器动态管理全局 $\alpha$ 财富；
   - **组合正交增量门**：采用 `num-rational::BigRational` 精确有理数 Gram 矩阵判定候选策略对现役组合的边际贡献，输出三态结论：`SURVIVOR`、`REDUNDANT_WITH_INCUMBENT` 或 `REJECTED`。
3. **零收益泄露公开验真（`qdp verify`）**：支持导出不含任何策略源码与敏感盈亏明文的密码学 `proof-bundle.json`，供外部审计方离线核验试验分母完整性与回执签名链。
