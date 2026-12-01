---
type: spec
owner: quant-data-platform
author: antigravity/de-lab
updated: 2026-12-01
sources: [./2026-12-01-m0-core-and-iceberg-committer.md, ../architecture/trading-lifecycle-and-zero-trust.md]
confidence: verified
review_by: 2027-03-01
---
# M3 技术规格书：金融日历 DAG 调度、纯血批 ETL 神谕不变量、Typestate 质量门与零信任实盘

本文面向批处理数据工程与实盘执行系统实现者，定义 `qdp-scheduler` 日历调度器、`qdp-connectors` 与 `qdp-etl` 零回归业务不变量（含流式状态跃迁 RLE 与复权护栏）、`qdp-quality` 编译期 Typestate 质量门及 `qdp-exec` 零信任密码学执行协议。

## 1. 金融日历感知 DAG 调度器（`crates/qdp-scheduler`）

### 1.1 分区状态矩阵与日历计划 DDL（`migrations/0002_scheduler.sql`）

```sql
CREATE TABLE scheduler_partitions (
    job_id              TEXT        NOT NULL,
    partition_key       TEXT        NOT NULL,
    status              TEXT        NOT NULL CHECK (status IN ('PENDING','RUNNING','SUCCEEDED','FAILED','SKIPPED','CANCELLED')),
    attempt             SMALLINT    NOT NULL DEFAULT 0,
    max_attempts        SMALLINT    NOT NULL DEFAULT 3,
    next_retry_at       TIMESTAMPTZ,
    checkpoint_json     JSONB       NOT NULL DEFAULT '{}'::jsonb,
    output_snapshot_id  BIGINT,
    quality_verdict     TEXT        CHECK (quality_verdict IS NULL OR quality_verdict IN ('passed','warning','failed')),
    rows_written        BIGINT,
    error_redacted      TEXT,
    started_at          TIMESTAMPTZ,
    finished_at         TIMESTAMPTZ,
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (job_id, partition_key)
);

CREATE TABLE scheduler_schedules (
    schedule_id         TEXT PRIMARY KEY,
    job_id              TEXT        NOT NULL,
    calendar_kind       TEXT        NOT NULL CHECK (calendar_kind IN ('XNYS_CLOSE','XNYS_WEEKLY','XNYS_MONTHLY','CRYPTO_4H','CRYPTO_DAILY','CRON_UTC')),
    offset_minutes      INTEGER     NOT NULL DEFAULT 20,
    cron_expr           TEXT,
    enabled             BOOLEAN     NOT NULL DEFAULT TRUE,
    last_fired_key      TEXT,
    next_fire_at        TIMESTAMPTZ
);
```

- **拓扑级联与断点重试**：同表域默认 `concurrency = 1` 消除 CAS 竞争；上游分区 `SUCCEEDED` 自动激活下游同分区 `PENDING`；阻断级质量门失败将 `quality_verdict` 置 `failed` 并冻结下游推进；瞬时网络错误按 `30s → 2m → 10m` 退避并从 `checkpoint_json` 续传未完成批次。

## 2. 纯血批连接器与 ETL 必守不变量（`qdp-connectors` & `qdp-etl`）

### 2.1 股票行情、SCD2 主数据与 18 类公司行动复权护栏

1. **接入隔离与完整分页可见性**：
   - 交易所白名单采用强类型枚举 `{NYSE, NASDAQ, ARCA, AMEX, BATS, TXSE}`；过滤上市/退市区间时保留日期未知与 `inactive` 标的防止幸存者偏差；
   - HTTP `400` 仅当响应体明确匹配“无效证券代码”且不匹配“请求参数错误”时，才经递归二分定位单只无效代码写入文件锁保护的当日隔离状态，其余 HTTP 异常一律原样抛出；单个批次全部分页拉齐后方可落盘暴露。
2. **SCD2 别名连续性与流式逐分区构建**：
   - 处理改名、改代码与带新代码的拆股时，仅当 `effective_date <= partition_date` 且原供应商 ID 已不在活跃列表时承接别名；关闭旧版本时设 `effective_to = new_effective_from - 1 day`；采用 `IndexMap` 保持确定性顺序，逐分区流式写出（严禁整表全量物化入内存）。
3. **公司行动严苛护栏与复权精度对齐**：
   - 所有日期字段必须通过严格 `YYYY-MM-DD` 格式化往返一致性校验，且 `1970-01-01 <= ex_date <= partition_date + 730d`；异常日期拆分为“当日有 Bar（阻断）”与“当日无 Bar（告警）”；
   - 同代码重组（`reorganization`）在全部分页收齐后校验新旧比率等于同日配套拆股比率（容差 `1e-9`）；现金分红校验 `0 <= cash_sum < prev_close / split_ratio`；
   - 前向复权因子按 `(instrument_id, ex_date)` 聚合拆股乘积 $s$ 与现金和 $c$，保持标准双精度对数累加 `exp(sum(ln(s * P / (P - c * s))))` 运算顺序，再经 `qdp_cast_decimal_half_up` 落入 `Decimal128(24,12)`（`adj_factor`）与 `Decimal128(18,6)`（OHLC / `close_adj`）；`ret_1d` 与 `adv_20` 遇窗口内任何停牌缺口强制置 `NULL`。

### 2.2 监管披露流式接入与双序无损 RLE 压缩算法

1. **采集日与研究分区解耦**：`collection_day` 取当前纽约自然日；按美国联邦假日索引增量判定需重抓的 10 位补零 `CIK`，缓存命中时保留原始 `received_at`、`request_key` 与原始响应字节（严禁重新序列化破坏 `content_sha256`），最终按 `CIK` 升序串行写出。
2. **`companyfacts` 流式种子解析**：通过自定义 `serde::de::DeserializeSeed` 仅下钻目标财务科目并使用 `IgnoredAny` 跳过其余树节点，单任务常驻内存 `< 256 MiB`；实时采集行 `available_at` 强制取 `max(filed_at, ingested_at)`。
3. **无损状态跃迁 RLE 压缩器（`sec_rle.rs`）**：
   - 对元组 `(ws, mode, endpoint, partition_date, received_utc, request_key, content_sha256)` 分别在 `(ws, endpoint, mode)` 与 `(ws, endpoint)` 两个分组粒度求三类关键行的并集：① **接收序转折点 `r_s`**；② **分区序转折点 `p_s`**；③ **同段可见性秩严格更优代表行 `ex`**（保障任意 `observed_before` 截断与乱序回补 `D1 → D3 → D2` 100% 精确还原）；
   - **乱序回补前驱补物化**：向稀疏历史区间插入新分区 `D2` 前，先将 `D2` 之前的状态补物化至紧邻的下一个稀疏分区 `D3`，保证回填顺序无关性；
   - **原子提交与失败回滚**：压实前先打永久快照标签 `pre-rle-compact-<date>`，单事务提交文件替换与 `quant.rle.sparse.<ws>.<date>="true"` 表属性，事后重算 `r_s/p_s` 序列 SHA-256 不变量哈希；若不变量不等，立即调用 `RollbackMainToSnapshot` 原子回滚。

## 3. 编译期 Typestate 质量阻断门（`crates/qdp-quality`）

```rust
pub struct Blocking;
pub struct Warning;
pub trait Severity { const LEVEL: &'static str; }

pub struct Staged;
pub struct Committable;

pub struct PartitionWrite<T: TableSpec, State> {
    pub files: Vec<DataFileMeta>,
    _marker: std::marker::PhantomData<(T, State)>,
}

impl<T: TableSpec> QualityGate<T> {
    /// 唯一能将 Staged 升级为 Committable 的入口；任一 Blocking 规则失败即返回 Err 并阻止提交
    pub fn enforce(
        &self,
        staged: PartitionWrite<T, Staged>,
        ctx: &QualityCheckCtx,
    ) -> Result<(PartitionWrite<T, Committable>, Vec<RuleVerdict<Warning>>), GateBlockedError>;
}
```

- **核心阻断规则集**：主键唯一性、交易日历对齐（`BarTable` 专属 Trait 约束）、可核实活跃标的覆盖率、相邻交易日孤立缺口上限 `max(5, ceil(0.001 * rows))`、`available_at >= session_close`、OHLCV 正定与上下影线合法性、复权因子独立重算偏差 `<= 5e-13`（半 ULP）、有行情日异常行动日期阻断。

## 4. `crates/qdp-exec` 执行内核与零信任密码学协议

### 4.1 运行时八大执行保障

`qdp-exec` 统一封装：① 跨标的映射与多袖口有符号内存轧差；② 收盘后调仓时间窗锁（如 `<= 45m`）；③ 最小步长/名义额预检与 `SUB_LOT_SKIPPED` 碎单过滤；④ 远端发单前本地 `fsync` 持久意图日志（WAL）；⑤ 多空反手先平后开两步状态机 + 服务端 `MarkPrice` 保护止损挂载与回读核实（未核实置 `UNPROTECTED` 冻结新开仓）；⑥ 本地现金流免疫 **Unit NAV** 熔断（`-25% HALF` 减半 + 影子净值修复追踪；`-35% HARD_KILL` 本地自动清仓停机）；⑦ 闲置保证金自动生息高低水位换汇；⑧ 事后 `3s` 超时零重试旁路告警通知。

### 4.2 零入站端口信箱验签协议

实盘进程监听 **0 个入站 TCP/UDP 端口**，仅单向轮询受控对象存储信箱：
1. **增风险 `PromotionPackage`（离线 Ed25519 + 本地 Gate 2 双锁）**：校验离线根公钥对规范化载荷（含策略代码哈希、镜像摘要、指标哈希列表、`SURVIVOR` 裁决哈希、留出集零读取证明与杠杆回撤硬边界）的 Ed25519 签名；验签通过后仍须匹配本地编译标志 `LIVE_BUILD=true` 与维护窗口手动置位的本地双锁文件方可激活。
2. **单向降风险 `KillOrder`（WebAuthn 硬件通行密钥 5 步核验）**：
   - ① `nonce > last_executed_nonce`（持久化单调防重放）；
   - ② `now <= expires_at` 且 `expires_at - issued_at <= 600s`；
   - ③ `action` 仅限枚举 `{HALT_NEW, FLATTEN}`（协议层不存在任何恢复或开仓指令）；
   - ④ 使用本地预置硬件凭证公钥验证 `authenticatorData`（强制 `UserVerified (UV) == 1`、`rpIdHash` 匹配）与 `clientDataJSON.challenge == SHA256(canonical_kill_payload)` 签名；
   - ⑤ 立即执行止新或市价/保护限价平仓，并向遥测前缀写回 `ACKED_BY_EXEC` 回执。
