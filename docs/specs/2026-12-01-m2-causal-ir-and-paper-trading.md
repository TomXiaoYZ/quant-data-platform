---
type: spec
owner: quant-data-platform
author: antigravity/de-lab
updated: 2026-12-01
sources: [./2026-12-01-m0-cleanroom-and-backtest-kernel.md, ../architecture/causal-indicators-and-cleanroom.md]
confidence: verified
review_by: 2027-03-01
---
# M2 技术规格书：单一 `fold` 指标内核、`Causal-IR v2` 编译器与四态同构模拟盘

本文面向特征工程编译器与策略运行时实现者，定义 `crates/qdp-indicators` 唯一增量状态机接口、`crates/qdp-causal-ir` 形式化语法与 7 条静态防穿越规则、3 轴动态不变性测试算法，以及 `crates/qdp-strategy` 与双轨模拟盘（`Paper-Sim` / `Paper-Venue`）契约。

## 1. 唯一指标执行内核（`crates/qdp-indicators`）

### 1.1 `Indicator` Trait 与多字段状态色带输出

不论是自然语言编译生成的表达式指标，还是产出十余个连续数值与离散象限色带的复杂私有状态机，均实现同一接口：

```rust
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum FieldValue {
    F64(f64),
    I64(i64),
    Bool(bool),
    Tag(String), // 离散状态色带标签（如趋势阶段、波动率体制分档）
    Null,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct IndicatorOutput {
    pub fields: BTreeMap<String, FieldValue>, // 字典序固定，保障哈希确定性
}

pub trait Indicator: Send + Sync {
    type State: Serialize + DeserializeOwned + Clone + Send + Sync;

    fn spec(&self) -> &IndicatorSpecMeta;
    fn init_state(&self) -> Self::State;

    /// 唯一执行真源：历史批回填 = 按标的并行遍历 ClosedBar 调用 update；实盘流 = 加载检查点调用 update
    fn update(
        &self,
        state: &mut Self::State,
        bar: &ClosedBar,
        ctx: &dyn AsOfCtx,
    ) -> IndicatorOutput;
}
```

### 1.2 检查点序列化续算逐字节等价证明（CI 硬门禁）

每个注册指标必须在 CI 通过 `assert_checkpoint_equivalence` 测试：给定长度 $N \ge 500$ 的 `ClosedBar` 序列，随机抽取两个切分点 $1 \le t_1 < t_2 < N$，在 $t_1, t_2$ 处将 `State` 序列化为字节流再反序列化恢复并继续运行至 $N$，断言全序列输出与不间断运行 `0..N` **逐字节完全相等（`NaN` 已在构造期归一化为 `FieldValue::Null`）**。

## 2. `Causal-IR v2` 语法与静态因果类型系统（`crates/qdp-causal-ir`）

### 2.1 受限无环表达式语法（EBNF 核心子集）

```text
program     := (let_stmt ";")* output_stmt ";" ;
let_stmt    := "let" IDENT "=" expr ;
output_stmt := "emit" "{" field_bind ("," field_bind)* "}" ;
field_bind  := IDENT ":" expr ;
expr        := literal | bar_field | IDENT | unary_op expr | expr bin_op expr | call_expr ;
bar_field   := "open" | "high" | "low" | "close" | "volume" | "mark_close" | "funding_rate" ;
call_expr   := FUNC_NAME "(" (arg ("," arg)*)? ")" ;
```

### 2.2 七条静态因果类型规则（编译期拒收 6 类未来函数）

类型推导器为每个子表达式赋予类型 $\text{CausalSeries}\langle\tau, L, D\rangle$（值类型 $\tau$、非负预热窗口 $L \in \mathbb{N}_0$、域 $D \in \{\text{Single}, \text{CrossSection}(U_{\text{pit}})\}$）：
1. **`T-Lag`（禁负滞后）**：`lag(e, k)` / `diff(e, k)` / `pct_change(e, k)` 要求 $k$ 为字面非负整数常量（`diff/pct_change` 要求 $k \ge 1$），任何负偏移或 `lead` 直接编译报错。
2. **`T-NoGlobal`（禁无界全样本统计）**：词法与函数表物理剔除无窗口参数的全局 `mean`、`std`、`zscore`、`min`、`max`、`pca`；仅提供显式正整数窗口 `rolling_*(e, w)`（`min_samples == w`）或单调前向 `expanding_*(e)`。
3. **`T-CrossSection`（禁静态股票池幸存者偏差）**：`cs_rank(e, U)`、`cs_zscore(e, U)`、`cs_neutralize(e, by, U)` 强制要求 $U$ 引用 Catalog 已登记双时点有效期的 `PitUniverse` ID，拒收静态标的字符串数组。
4. **`T-Resample`（禁未收盘高周期偷看）**：仅允许 `resample_closed(e, freq, cal)`，高周期聚合值仅在该高周期所属日历窗口完全封口后更新，窗口内仅可见上一已收盘高周期值。
5. **`T-AsOf`（禁财报期末日对齐）**：跨表引用仅允许 `asof(source.field)`，时间对齐列由 `catalog_table_owners.pit_time_col` 锁死为披露可知时刻（如 `available_at`），禁止按报告期末 `period_end` 关联。
6. **`T-BarBoundary`（禁未收盘价格输入）**：所有行情字段仅绑定 `ClosedBar`，`PartialBar` 无编译通路进入算子图。
7. **`T-NoArbitraryCode`（禁任意动态脚本）**：NL Studio 仅接收 LLM 生成的 `Causal-IR v2` 纯文本 AST，服务端零 Python `exec/eval`。

## 3. 三轴动态因果不变性测试引擎

`registered` 与 `promoted` 阶段对所有 L1 编译产物及 L2 手写 Rust `Indicator` 强制执行三轴黑盒不变性审计：
- **轴 1（时序截断与未来剧烈扰动）**：在 $K=20$ 个截断点 $t_k$ 比较：① 仅喂入前缀 `bars[..=t_k]` 的输出；② 将 `bars[t_k+1..]` 价格乘以随机 `0.5x..1.5x` 并打乱顺序后的前缀输出——断言 `[0..=t_k]` 区间与基准输出逐位恒等。
- **轴 2（未来退市/新上市扰动）**：对使用截面的指标，在中点 $t_{\text{mid}}$ 之后随机移除 30% 成分并注入 30% 虚拟新标的，断言 $t \le t_{\text{mid}}$ 存续标的的输出逐位恒等。
- **轴 3（低频基本面披露延迟平移）**：对调用 `asof()` 的指标，固定报告期 `period_end = t_0`，将披露时刻 `available_at` 从 `t_0 + 5d` 推迟至 `t_0 + 45d`，断言 `[t_0 + 5d, t_0 + 44d]` 区间绝不提前出现新财报值。

## 4. NL-to-Indicator 三态演进与防刷分会话绑定

1. **`draft`（`< 300 ms` 内存叠图）**：仅对单标的当前可视窗口（`<= holdout_cutoff`）在内存执行 `fold`，留出期返回空值并由前端渲染斜纹灰罩，签发 `VisualCheck` 回执，零湖表写入。
2. **`registered`（零 DDL 长表 + 会话族锁死）**：通过完整 3 轴审计与检查点续算测试后写入 `feature.custom_indicators_long`，并将 `family_id` 硬绑定至 `nl_session_id`——同一会话内微调措辞或参数统一计入同一试验族，杜绝重置计数器刷高 DSR。
3. **`promoted`（生产宽表托管）**：被通过统计审判的 `PromotionPackage` 引用后，提升为 `feature.<group>_<freq>` 宽表并在分区末尾持久化 `State` 检查点。

## 5. 四态同构策略契约与双轨模拟盘（`crates/qdp-strategy`）

### 5.1 `Strategy` 纯函数式状态契约

```rust
pub trait DecisionCtx: Send + Sync {
    fn decision_time(&self) -> TimestampUs;
    fn indicator(&self, inst: InstrumentId, spec_hash: &str, field: &str) -> Option<&FieldValue>;
    fn last_bar(&self, inst: InstrumentId) -> Option<&ClosedBar>;
    fn portfolio(&self) -> &PortfolioSnapshot;
    fn is_degraded(&self, inst: InstrumentId) -> bool;
}

pub trait Strategy: Send + Sync {
    type State: Serialize + DeserializeOwned + Clone + Send + Sync;
    fn spec(&self) -> &StrategySpec;
    fn init_state(&self) -> Self::State;
    fn on_bar(&self, state: &mut Self::State, ctx: &dyn DecisionCtx) -> TargetPortfolio;
}
```

### 5.2 `Paper-Sim` 赛马场与 `Paper-Venue` Gate 1 准出标准

1. **`Paper-Sim`（零资金并行前向赛马）**：在 `qdp-runner` 内消费实时封存 `ClosedBar` 与盘中 `MarkPrice`/`BBO`，以 `qdp-bt` 同核会计引擎同时运行 10–50 个候选策略，每日追加哈希链 `ShadowForwardLedger`，积累真实样本外（True OOS）统计功效。
2. **`Paper-Venue`（场所官方沙盒演练）**：连接交易所沙盒/Demo 端点执行真实报撤单、分页查询与服务端 `MarkPrice` 止损挂载回读。晋级实盘的 **Gate 1 硬门槛**：连续运行满策略声明周期（默认 `>= 14` 天且 `>= 20` 笔调仓），全程 **`L1` 信号漂移 `== 0`**、服务端保护止损回读确认率 `100%`、未对账差异 `0` 次。
