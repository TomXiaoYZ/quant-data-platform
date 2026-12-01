---
type: spec
owner: quant-data-platform
author: antigravity/de-lab
updated: 2026-12-01
sources: [../adr/0001-pure-rust-single-binary-architecture.md]
confidence: verified
review_by: 2027-03-01
---
# 四态同构交易生命周期、漂移归因与零信任执行安全

本文面向策略开发者与实盘基础设施工程师，定义 QDP 如何让同一份策略代码零重写跨越回测、双轨模拟盘与物理隔离实盘，并从密码学与网络拓扑上彻底封死控制面入侵风险。

![四态同构交易生命周期与零信任边界](../assets/qdp-isomorphic-lifecycle.svg)

## 一、纯净策略契约与下沉至运行时的八项执行保障

策略作者只需实现无副作用的 `Strategy` Trait，接收构造期硬截断至 `decision_time` 的只读上下文 `DecisionCtx`，输出多袖口目标权重 `TargetPortfolio`：

```rust
pub trait Strategy: Send + Sync {
    type State: Serialize + DeserializeOwned + Clone + Send;
    fn spec(&self) -> StrategySpec;
    fn init_state(&self) -> Self::State;
    fn on_bar(&self, state: &mut Self::State, ctx: &dyn DecisionCtx) -> TargetPortfolio;
}
```

所有在真实交易中最易引发事故的工程细节均由 `qdp-bt`（离线/本地仿真）与 `qdp-exec`（模拟网关/实盘）统一承接：
1. **跨标的映射与内存有符号轧差**：自动查询 `instrument_mappings` 完成研究标的至执行合约的比价折算，将同一账户下多条子策略袖口的目标头寸在内存有符号轧差为单笔净额指令；
2. **防追价调仓时间窗锁**：严格限制仅在收盘确认后的有效执行窗口内发单，窗口外冻结目标敞口；
3. **合约微结构预检与碎单跳过**：按 `instrument_master_scd2` 校验最小步长、最小名义额与点差上限，不足最小下单单位自动记为 `SUB_LOT_SKIPPED`；
4. **持久意图日志（Durable Intent WAL）**：远端发单前先 `fsync` 落盘唯一幂等 `client_order_id` 意图，杜绝超时重试造成双倍开仓；
5. **两步安全翻仓与服务端 `MarkPrice` 止损回读**：多空反手拆解为先平后开；成交后立即挂载交易所服务端标记价保护止损并回读核实，未确认保护前暂停一切新开仓；
6. **现金流免疫份额净值（Unit NAV）与本地分级熔断**：自动识别充提划转按当期份额净值申赎；回撤触及 `-25%` 自动减半杠杆并启动影子净值修复跟踪，触及 `-35%` 在实盘机本地立即触发硬平仓停机（零远程依赖）；
7. **闲置保证金生息管理**：在维持保证金安全缓冲内自动调度闲置资金换入合规生息抵押品，低水位自动赎回补水；
8. **旁路非阻塞告警**：交易与对账落盘完成后以短超时旁路发送通知，绝不阻塞主执行循环。

## 二、四态运行时矩阵与每日 `L1..L4` 因果漂移看门狗

| 阶段 | 运行宿主 | 撮合与风控后端 | 在前向对账（`forward_watchdog`）中的权威角色 |
|---|---|---|---|
| **1. `Backtest`** | `qdp serve` / CLI | `qdp-bt`（含永续资金费、分档强平、多币种抵押品折扣与生息原语） | 产出冻结基准曲线（`L0`）与待签发 `PromotionPackage` |
| **2. `Paper-Sim`** | `qdp runner` | 消费实时封存流与盘口，本地并发运行 10–50 个候选策略的 `ShadowForwardLedger` | 低成本放大真实样本外（OOS）验证通量；权威检验 **`L1` 信号零漂移**与 **`L4` 数据修订影响** |
| **3. `Paper-Venue`** | `qdp runner` | 对接交易所官方模拟网关（Sandbox / Demo API） | 实盘前必经门禁（Gate 1）：提前暴露真实分页、异步成交索引与止损挂单边界，提供 **`L2/L3` 准基准** |
| **4. `Live`** | **独立隔离主机 `qdp-exec`** | 自带独立行情源 + 交易所实盘 API + 本地 Unit NAV 熔断 | **`L1..L4` 终极权威真值**，持续校准下一版本化成本模型参数 |

每日定时对账作业将实盘/模拟盘净值相对冻结包离线重放的偏差严格拆解为四项守恒分量（残差 `<= 1e-8`）：**`L1` 信号漂移**（硬红线必须为 `0`）、**`L2` 成交滑点漂移**、**`L3` 资金费与生息漂移**、**`L4` 源头数据修订漂移**，并配随时有效 `EValueDriftMonitor` 序贯检验。

## 三、零信任物理隔离与密码学控制协议

假设运行着 SQL IDE 与 AI MCP 接口的控制面被完全攻破，安全架构通过四条硬边界保证实盘资金安全：

1. **控制面零交易密钥**：交易所 API 密钥（强制开启“仅交易、禁提现”权限并绑定固定出口 IP 白名单）仅存于独立实盘机专属云密钥库中。
2. **实盘机零入站网络端口**：`qdp-exec` 不监听任何远程指令端口，仅单向写出脱敏只读遥测快照，并定期主动轮询对象存储受控信箱前缀。
3. **增风险动作双重门禁（`PromotionPackage`）**：新策略上线包必须携带所有者**离线 Ed25519 私钥签名**（私钥存于本地硬件密钥或系统钥匙串，不驻留任何云服务器），且验签通过后还须通过实盘机本地 **Gate 2 双锁**方可激活下单。
4. **降风险紧急熔断（WebAuthn `KillOrder`）**：前端点击紧急停止时，由浏览器直接调起本地安全芯片（Touch ID 或 YubiKey）通过 **WebAuthn 通行密钥**对包含严格单调递增 `nonce` 与 `<= 10 分钟` 有效期的 `KillOrder`（仅限 `HALT_NEW` 或 `FLATTEN` 降风险动作）进行硬件签名；实盘机使用预置公钥独立验签，即使控制面服务器被篡改也无法伪造任何熔断或开仓指令。

## 四、开源公共底座与私有 Alpha 的编译期反转隔离

公共仓库 `quant-data-platform` 仅包含 100% Apache-2.0 通用基础设施、标准 `Indicator` / `Strategy` / `VenueAdapter` Trait、公开经典指标实现与纯合成市场数据生成器。用户将专有状态机指标与核心策略存放在完全独立的私有 Git 仓库中，通过 `Cargo.toml` 单向依赖公开仓库版本标签，在编译期静态注册产出私有执行镜像——彻底消除动态链接库（`dylib`）ABI 不稳定风险、运行时插件注入攻击面以及源码误推泄露隐患。
