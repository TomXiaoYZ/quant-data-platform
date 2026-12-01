---
type: spec
owner: quant-data-platform
author: antigravity/de-lab
updated: 2026-12-01
sources: [./2026-12-01-m0-core-and-iceberg-committer.md, ../architecture/ingestion-etl-and-quality.md]
confidence: verified
review_by: 2027-03-01
---
# M1 技术规格书：`qdp-runner` 7×24 权威封存流引擎、`DATA_DEGRADED` 状态机与冷热压实协议

本文面向实时流采集与运行保障实现者，定义 `crates/qdp-runner` 多场所异步流采集契约、`sealed_upto` 单调封存水位线算法、`DATA_DEGRADED` 硬决策门状态转移表、本地 Arrow IPC 热段与 `stream_bronze.*` 小时追加/日压实协议。

## 1. 异步流采集器契约（`StreamCollector` Trait）

```rust
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct StreamKey {
    pub venue: String,         // "BYBIT" | "OKX" | "SYNTH"
    pub symbol: String,        // 场所合约代码，须已在 instrument_master_scd2 登记且 license != unknown
    pub interval: IntervalCode,// M1 | H1 | H4 | D1 | Funding
}

#[async_trait]
pub trait StreamCollector: Send + Sync {
    fn venue_id(&self) -> &'static str;
    fn license(&self) -> LicenseDecl;

    /// 运行 7x24 WebSocket 多路复用订阅；必须通过 watch 通道在 5s 内热感知增删订阅而不中断其余连接
    async fn run_ws_stream(
        &self,
        subscriptions: tokio::sync::watch::Receiver<BTreeSet<StreamKey>>,
        event_tx: tokio::sync::mpsc::Sender<RawStreamEvent>,
        cancel: tokio_util::sync::CancellationToken,
    ) -> Result<(), CollectorError>;

    /// 收盘后权威校核与断线缺口有界回填（内置指数退避与场所限流令牌桶）
    async fn fetch_authoritative_bars(
        &self,
        key: &StreamKey,
        start_open_us: TimestampUs,
        end_open_us: TimestampUs,
    ) -> Result<Vec<ClosedBar>, CollectorError>;

    async fn fetch_funding_events(
        &self,
        symbol: &str,
        start_us: TimestampUs,
        end_us: TimestampUs,
    ) -> Result<Vec<FundingEvent>, CollectorError>;
}
```

- **盘中与收盘双轨分流**：WebSocket 推送的 `MarkPrice`、`BBO`（1–5s 心跳）与未收盘 `confirm = false` K 线封装为 `PartialBar`，仅用于实时风险看板与模拟盘保护止损监控，**物理禁止触发指标 `State` 推进**。

## 2. 权威封存水位线（`sealed_upto`）与状态转移表

每个 `StreamKey` 独立维护状态机并同步至 `stream_watermarks` 表：

| 当前状态 | 触发事件 | 目标状态 | 核心动作与水位线不变式 |
|---|---|---|---|
| `INIT` | 加载本地最新 IPC 热段与 `stream_watermarks` | `BACKFILLING` / `HEALTHY` | 若 `now >= last_sealed + 2 * period` 转 `BACKFILLING` 追平缺口，否则进 `HEALTHY` |
| `HEALTHY` | 收盘时刻 $+ \delta$（默认 `30..60s`）到达，REST 校核连续无缺口 | `HEALTHY` | 若 WS 缓存与 REST 值不一致则累加 `ws_mismatch_count_24h` 并**以 REST 为准**；追加 IPC 热段 + `fsync`，单调推进 `sealed_upto = bar.close_time` |
| `HEALTHY` | 检测到序号缺口、WS 断连或 REST 校核超时 | `BACKFILLING` | **`sealed_upto` 原地冻结**；后台启动指数退避（`2s → 5s → 15s → 60s`）REST 拉取 `[sealed_upto + 1, now]`；后续新到 WS Bar 暂存内存有界环形缓冲 |
| `BACKFILLING` | 在调仓截止前补齐全部缺失连续 Bar | `HEALTHY` | 按严格时间升序逐根写入 IPC 热段、推进 `sealed_upto`，并逐根回放 `Indicator::update()`（产出与无断流逐位一致） |
| `BACKFILLING` | 到达策略调仓点且重试预算耗尽仍存在未封存成员 | `DATA_DEGRADED` | 触发硬决策门：**策略决策层强制输出 `DecisionMode::HoldDegraded`（禁止任何新开仓或调仓）**，已有持仓的服务端 `MarkPrice` 止损维持有效，发出告警 |
| `DATA_DEGRADED` | 远端恢复且连续缺失区间全部经 REST 补齐核验 | `HEALTHY` | 清零 `open_gap_count`，恢复后续正常周期调仓 |
| 任意运行态 | 操作员调用 `POST /pause` | `PAUSED` | 仅停止研究录制流（物理隔离实盘机自带独立行情源，不受控制面暂停影响） |

### 2.1 截面屏障（Cross-Sectional Seal Barrier）

对依赖多标的或截面宇宙 $U$ 的指标与策略，调仓时刻 $T_{\text{dec}}$ 的放行条件为全称断言：
$$\forall s \in U(T_{\text{dec}}): \quad \text{sealed\_upto}(s) \ge T_{\text{dec}}$$
任一成分标的未满足该不等式，整个截面步进挂起等待补洞，超时则整体进入 `HoldDegraded`。

### 2.2 源头事后修订重放（`bar_revisions`）

定时复核发现交易所修订已封存历史 Bar（`new_sha256 != old_sha256`）时：
1. 禁止原位静默覆盖，先将新旧 OHLCV 与哈希写入 `bar_revisions`（`replay_status = 'PENDING'`）；
2. 作废该标的 `open_time` 之后的内存/磁盘指标检查点，从早于 `open_time` 的最近有效检查点毫秒级顺序重放 `Indicator::update()` 并更新 `replay_status = 'REPLAYED'`；
3. 历史已发生交易不作追溯修改，差异自动归入当日 `forward_watchdog` 的 **`L4` 数据修订漂移**。

## 3. 本地 Arrow IPC 热段与冷湖压实协议

### 3.1 单写者 Arrow IPC 热段（零外部消息队列）

- 路径规范：`$QDP_DATA_DIR/hot_ipc/{venue}/{interval}/{YYYY-MM-DD}-{HH}.arrow`；
- 每次封存一根或一批连续 `ClosedBar`，以 Arrow IPC File/Stream RecordBatch 追加写入并调用 OS `fsync()`，崩溃重启时截断尾部未完成帧即可毫秒恢复，避免双写 SQLite WAL。

### 3.2 小时级入湖与每日 `00:30 UTC` 单文件压实

1. **整点 `+2m` 追加提交**：`qdp-runner` 将上一整点已封口的热段转换为排序 ZSTD Parquet，调用 `qdp-lake` 的 `CommitOp::FastAppend` 独占提交至 `stream_bronze.*`，随后安全清理已入湖超过 48 小时的本地热段文件。
2. **每日 `00:30 UTC` 压实（Compaction）**：`qdp-runner` 扫描前一日 UTC 分区的 24 个小时级小 Parquet 文件，按 `(symbol, open_time)` 归并去重重写为 **1 个标准排序 Parquet 文件**，以 `CommitOp::OverwritePartitions` 原子替换（单表全年仅新增 `365` 个数据文件，零元数据膨胀）。
3. **冷热无缝联合视图**：`qdp-query` 为 `stream_bronze.*` 自动注册联合 `TableProvider`，将 Iceberg 已提交快照与 `open_time > last_iceberg_commit_ts` 的本地已封存 IPC 热段透明拼接并按主键去重。

## 4. 流管理控制面 API 契约（`/api/v1/streams`）

| 路由 | 方法 | 请求载荷 / 参数 | 响应契约与幂等要求 |
|---|---|---|---|
| `/api/v1/streams` | `GET` | `?venue=BYBIT&state=DATA_DEGRADED` | 返回 `stream_watermarks` 快照及距最新周期收盘延迟毫秒数 |
| `/api/v1/streams/subscriptions` | `PUT` | `{"streams":[{"venue":"BYBIT","symbol":"BTCUSDT","intervals":["1m","4h"]}]}` | 强校验标的已在 `instrument_master_scd2` 注册且许可非 `unknown`；5s 内热生效 |
| `/api/v1/streams/{venue}/{symbol}/backfill` | `POST` | `{"interval":"4h","start_utc":"...","end_utc":"..."}` | 单次窗口上限 30 天；返回异步补洞任务 ID |
| `/api/v1/streams/{venue}/{symbol}/pause` | `POST` | `{"action":"pause" \| "resume"}` | 幂等切换录制状态并写入审计日志 |
| `/api/v1/streams/events` | `GET` | `Accept: text/event-stream` | SSE 实时推送 `SealAdvanced`、`GapDetected`、`DegradedTriggered`、`CompactionDone` |
