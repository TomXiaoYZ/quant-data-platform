---
type: spec
owner: quant-data-platform
author: antigravity/de-lab
updated: 2026-12-01
sources: [./2026-12-01-m0-core-and-iceberg-committer.md, ../architecture/causal-indicators-and-cleanroom.md]
confidence: verified
review_by: 2027-03-01
---
# M0 技术规格书（三）：`qdp-cleanroom` 统计免疫系统与 `qdp-bt` 确定性回测内核

本文面向统计防过拟合治理与回测引擎实现者，定义 `crates/qdp-cleanroom`（`GuardedMarketReader`、`ReadReceipt v2`、`PyCompatFormatter`、`MeteredTrialLedger` 统计审判与 `L0..L4` 漂移看门狗）以及 `crates/qdp-bt` 跨资产永续与生息抵押品会计原语的精确数学与二进制接口规范。

## 1. 跨语言确定性哈希规范（`PyCompatFormatter`）

所有密码学回执、哈希链账本条目与冻结晋级包的 SHA-256 摘要，均对规范化 JSON 字节串计算：
1. 对象键按 UTF-8 字节序严格升序排列（`BTreeMap`），键值分隔符固定为紧凑 `","` 与 `":"`（无多余空格）；
2. 严禁 `NaN`、`Infinity`、`-Infinity` 进入载荷（序列化期直接返回 `CleanroomError::NonFiniteFloat`）；
3. `PyCompatFormatter` 实现 `serde_json::ser::Formatter`，对齐标准最短往返十进制浮点文本规则（整数值浮点保留 `.0`，指数格式与跨语言黄金向量逐字节一致），确保历史与新增 `entry_sha256`、`package_sha256` 100% 可复现。

## 2. `GuardedMarketReader` 与 `ReadReceipt v2` 协议

### 2.1 Parquet Footer 物理留出期门禁

任何读取行情、基本面或特征用于收益/IC/回测评估的调用，必须经由 `GuardedMarketReader`：
1. **元数据预检（零数据页读取）**：在打开 Parquet RowGroup 数据页前，先读取文件 Footer 中法定时间列（由 `catalog_table_owners.pit_time_col` 指定，默认 `available_at`）的 `max_value` 统计量；
2. **默认拦截**：当 `AccessMode::DiscoveryOrValidation` 时，任何 `row_group.min_available_at > policy.holdout_cutoff_us` 的 RowGroup 被物理裁剪跳过；对跨越边界的 RowGroup 注入精确行级谓词 `available_at <= holdout_cutoff_us`；
3. **一次性留出集解锁仪式（`HoldoutCeremony`）**：仅当调用方传入离线 Ed25519 私钥签名的 `HoldoutUnlockToken`（绑定冻结 `candidate_spec_sha256`）时方才放行留出期数据，且在同一事务中向 `MeteredTrialLedger` 追加不可逆 `kind = "holdout_unlock"` 记录。

### 2.2 `ReadReceipt v2` 载荷结构与签名

```rust
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReadReceiptV2 {
    pub schema: String,                  // 固定 "qdp-read-receipt-v2"
    pub receipt_id: String,              // UUIDv7
    pub receipt_kind: ReceiptKind,       // VisualCheck | DiscoveryRead | BacktestEval | HoldoutCeremony
    pub workspace_id: String,
    pub family_id: String,               // 绑定假设族或 nl_session_id
    pub table_snapshots: BTreeMap<String, i64>, // table_fqn -> pinned snapshot_id
    pub query_or_spec_sha256: String,
    pub min_event_time_us: i64,
    pub max_available_at_us: i64,
    pub holdout_cutoff_us: i64,
    pub holdout_rows_exposed: u64,       // 非仪式模式下硬断言 == 0
    pub rows_scanned: u64,
    pub issued_at_us: i64,
    pub gate_pubkey_id: String,
    pub gate_ed25519_sig_b64: String,    // 对除本字段外规范化 JSON 的 Ed25519 签名
}
```

- **记账分流规则**：仅 `VisualCheck`（单标的、截断至 `<= holdout_cutoff_us`、不含未来收益关联的 K 线叠图预览）免计试验次数；其余读取若进入 IC 筛选、网格搜索或回测，必须携带有效 `ReadReceiptV2` 方可调用 `qdp-bt` 或评估器。

## 3. `MeteredTrialLedger` 与 Ledger Judge v2 数学规格

### 3.1 不可篡改哈希链文件格式（`trial_ledger.jsonl`）

每行一条 JSON 记录，第 $k$ 条摘要计算为：
$$\text{entry\_sha256}_k = \text{SHA256}\big(\text{ASCII}(\text{entry\_sha256}_{k-1}) \;\|\; \text{ : } \;\|\; \text{CanonicalJSON}(\text{payload}_k)\big)$$
创世前驱固定为 64 个 `'0'`。每次追加先 `write_all + fsync` 落盘哈希链文件，再异步同步至 `trial_ledger_index` SQL 索引表。

### 3.2 三重统计与正交增量审判门

1. **族内相关性折算有效试验数（$N_{\text{eff}}$）与 DSR**：
   - 设同一 `family_id` 内 $M$ 次试验的日收益（或 IC）序列相关矩阵为 $\Sigma \in \mathbb{R}^{M \times M}$，特征值为 $\{\lambda_1, \dots, \lambda_M\}$（裁剪负数值噪声 $\lambda_i^+ = \max(\lambda_i, 0)$），有效独立试验数为：
     $$N_{\text{eff}} = \frac{\left(\sum_{i=1}^M \lambda_i^+\right)^2}{\sum_{i=1}^M (\lambda_i^+)^2}, \quad 1 \le N_{\text{eff}} \le M$$
   - 基于样本偏度 $\hat{\gamma}_3$、峰度 $\hat{\gamma}_4$ 与期望最大夏普基准 $SR_0(N_{\text{eff}})$ 计算概率夏普比 `PSR` 与扣减夏普比 `DSR`（要求 `DSR >= 0.95`）。
2. **跨族在线多重假设控制（LORD++）**：
   - 维护非负财富序列 $W_t \ge 0$（默认初始财富 $W_0 = 0.025$，发现奖励 $\psi = 0.05 - W_0$，单调递减序列 $\sum_{m=1}^{\infty} \gamma_m = 1$）：
     $$\alpha_t = \gamma_t W_0 + (R_{t-1}\text{?})\,\gamma_1 (\psi - W_0) + \sum_{\tau < t-1,\, R_\tau=1} \gamma_{t - \tau}\,\psi$$
   - 第 $t$ 个候选族的 $p$-value 满足 $p_t \le \alpha_t$ 时记 $R_t = 1$（通过），财富更新为 $W_t = W_{t-1} - \alpha_t + R_t \psi$。
3. **精确有理数正交增量门（`BigRational` Gram–Schmidt）**：
   - 为彻底消除浮点矩阵求逆在高度共线策略上的数值病态，将现役基准策略组收益序列量化为定点精确有理数 `num_rational::BigRational`，执行精确 Gram–Schmidt 正交投影分解候选收益 $r_{\text{cand}} = r_{\parallel} + r_{\perp}$：
   - 若最大危机期相关系数 $\rho_{\text{crisis}} > \rho_{\max}$（默认 `0.75`）且正交残差增量夏普 $\Delta\text{SR}_{\perp} < \delta_{\min}$（默认 `0.15`），裁决为 `REDUNDANT_WITH_INCUMBENT`；
   - 三门全过裁决为 `SURVIVOR`；否则为 `REJECTED`。

### 3.3 零泄露公开验证包（`qdp verify bundle.json`）

导出 `ProofBundle` 仅包含哈希链头尾摘要、Merkle/链式路径、`ReadReceiptV2` 签名集（`holdout_rows_exposed == 0`）、$N_{\text{eff}}$、`LORD++` 轨迹与最终三态裁决，**不包含任何策略源码、信号序列或资金绝对盈亏金额**，供外部独立验证“该实盘策略晋级前确实经历了完整防过拟合计量”。

## 4. 前向因果漂移看门狗（`forward_watchdog`）

每日对在线模拟/实盘窗口执行四阶望远镜守恒分解（记实盘净收益为 $R_{\text{live}}$，冻结基准包在事后权威封存 Bar 上的离线回测收益为 $R_{L0}$）：
- $R_{\text{obs\_bt}}$：冻结策略在“决策时刻实际观测 Bar”上的离线理论收益；
- $R_{\text{live\_wt\_theo}}$：实盘实际发出的目标权重在“决策观测 Bar + 理论成本模型 + 理论资金费”下的收益；
- $R_{\text{real\_fill\_theo\_carry}}$：实盘真实成交均价与手续费 + 理论资金费/生息下的收益；

定义四维归因分量：
$$\begin{aligned}
L_4 \text{（数据修订漂移）} &= R_{\text{obs\_bt}} - R_{L0} \\
L_1 \text{（信号逻辑漂移）} &= R_{\text{live\_wt\_theo}} - R_{\text{obs\_bt}} \quad\text{（硬红线：}|L_1| == 0\text{）} \\
L_2 \text{（执行滑点漂移）} &= R_{\text{real\_fill\_theo\_carry}} - R_{\text{live\_wt\_theo}} \\
L_3 \text{（资金费与生息漂移）} &= R_{\text{live}} - R_{\text{real\_fill\_theo\_carry}}
\end{aligned}$$
恒等守恒校验：$| (R_{\text{live}} - R_{L0}) - (L_1 + L_2 + L_3 + L_4) | \le 10^{-8}$；并对残差滑点序列维护随时有效检验鞅 `EValueDriftMonitor`（$E_t = \prod_{s=1}^t \exp(\lambda X_s - \lambda^2 \sigma^2 / 2)$，$E_t \ge 1/\alpha$ 触发成本模型失准告警）。

## 5. `crates/qdp-bt` 七项跨资产回测会计原语

回测内核同时提供单策略确定性事件循环与多参数 `rayon` 并行批处理，内置以下 7 项精确会计原语：
1. **线性合约与现货双模式盈亏**：$\text{PnL}_t = q_{t-1} \cdot \text{contract\_size} \cdot (P_t - P_{t-1})$；
2. **离散时点资金费结算**：仅在合约声明的 `1/2/4/8h` 整点结算时刻按 **`MarkPrice`** 名义持仓扣补 $F_t = -q_t \cdot \text{contract\_size} \cdot P_{\text{mark}, t} \cdot r_{\text{funding}, t}$；
3. **双轨价格防穿刺保护**：撮合成交按 `Trade/BBO + 滑点模型`，而盘中强平判定与服务端保护止损触发严格绑定 **`MarkPrice` 高低轨**（防止插针假强平）；
4. **分层维持保证金与爆仓引擎**：按 `margin_tiers_json` 阶梯计算维持保证金率，权益跌破维持保证金立即触发强平与破产费扣减；
5. **生息抵押品计息与折算率（Haircut）**：支持生息稳定币按日计提利息并按场所抵押折算率计入可用保证金；
6. **多袖口净额轧差成交**：同账户多子策略先在内存完成有符号目标仓位轧差，仅对净敞口差额收付双边点差与 Maker/Taker 手续费；
7. **现金流免疫份额净值法（Unit NAV）**：外部充提资金按当期 $\text{nav\_per\_share}_t$ 折算份额申赎，所有夏普、最大回撤与 `-25% / -35%` 熔断线一律在 `unit_nav` 序列上计算。
