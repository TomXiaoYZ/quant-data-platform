---
type: spec
owner: quant-data-platform
author: antigravity/de-lab
updated: 2026-12-01
sources: [./2026-12-01-m0-core-and-iceberg-committer.md, ../architecture/lakehouse-and-unity-catalog.md]
confidence: verified
review_by: 2027-03-01
---
# M0 技术规格书（二）：Quant Unity Catalog 完整 DDL 与 `qdp-query` DataFusion 引擎

本文面向元数据治理与分析查询层实现者，规定 Quant Unity Catalog 全部治理表（PostgreSQL 16 与 SQLite 双方言兼容）的精确 DDL，以及 `crates/qdp-query` 纯 Rust Apache DataFusion 查询引擎的内存保护、只读门禁、快照绑定与数值舍入链契约。

## 1. 双数据库兼容约定（PostgreSQL 16 & Embedded SQLite）

生产环境运行 `postgres:16-alpine`，零 Docker 演示模式（`qdp demo`）运行内嵌 SQLite（WAL 模式）。`sqlx` 迁移脚本遵守以下统一类型映射：

| 逻辑类型 | PostgreSQL 16 类型 | SQLite 兼容类型 | Rust `sqlx` 绑定类型 |
|---|---|---|---|
| 全局标识 / 时间戳 | `UUID` / `TIMESTAMPTZ` | `TEXT`（小写 UUID / RFC3339 UTC 微秒） | `String` / `TimestampUs` |
| 自增序号 | `BIGSERIAL PRIMARY KEY` | `INTEGER PRIMARY KEY AUTOINCREMENT` | `i64` |
| 结构化元数据 | `JSONB` | `TEXT`（合法紧凑 JSON） | `sqlx::types::Json<T>` |
| 精确价格 / 比率 | `NUMERIC(24,10)` | `TEXT`（定点十进制串） | `rust_decimal::Decimal` |

## 2. Quant Unity Catalog 完整表结构 DDL（`migrations/0001_unity_catalog.sql`）

除标准 Iceberg JDBC 目录表 `iceberg_tables(catalog_name, table_namespace, table_name, metadata_location, previous_metadata_location, iceberg_type)` 与 `iceberg_namespace_properties` 外，统一创建以下 11 张核心治理表（以 PostgreSQL 方言为准）：

```sql
-- 1. 时态标的主数据（SCD Type 2，统一覆盖股票/ETF/现货/线性永续/宏观利率）
CREATE TABLE instrument_master_scd2 (
    version_id            BIGSERIAL PRIMARY KEY,
    workspace_id          UUID           NOT NULL,
    instrument_id         BIGINT         NOT NULL,
    venue                 TEXT           NOT NULL,
    asset_class           TEXT           NOT NULL CHECK (asset_class IN ('equity','etf','spot','linear_perp','macro_rate')),
    symbol                TEXT           NOT NULL,
    base_asset            TEXT,
    quote_asset           TEXT           NOT NULL DEFAULT 'USD',
    settle_asset          TEXT           NOT NULL DEFAULT 'USD',
    calendar_id           TEXT           NOT NULL,
    contract_size         NUMERIC(24,10) NOT NULL DEFAULT 1,
    tick_size             NUMERIC(24,10) NOT NULL DEFAULT 0.01,
    qty_step              NUMERIC(24,10) NOT NULL DEFAULT 1,
    min_order_qty         NUMERIC(24,10) NOT NULL DEFAULT 1,
    min_notional_usd      NUMERIC(24,6)  NOT NULL DEFAULT 0,
    max_leverage          NUMERIC(10,4)  NOT NULL DEFAULT 1.0,
    funding_interval_h    SMALLINT       CHECK (funding_interval_h IS NULL OR funding_interval_h IN (1, 2, 4, 8)),
    copy_trading_eligible BOOLEAN,
    margin_tiers_json     JSONB          NOT NULL DEFAULT '[]'::jsonb,
    fee_tiers_json        JSONB          NOT NULL DEFAULT '[]'::jsonb,
    status                TEXT           NOT NULL CHECK (status IN ('active','halted','delisted','settling')),
    license_class         TEXT           NOT NULL DEFAULT 'unknown'
                          CHECK (license_class IN ('synthetic_public','public_redistributable','internal_research_only','personal_non_redistributable','unknown')),
    listed_at             TIMESTAMPTZ,
    delisted_at           TIMESTAMPTZ,
    effective_from        TIMESTAMPTZ    NOT NULL,
    effective_to          TIMESTAMPTZ,
    available_at          TIMESTAMPTZ    NOT NULL,
    source_batch          TEXT           NOT NULL,
    created_at            TIMESTAMPTZ    NOT NULL DEFAULT NOW(),
    UNIQUE (workspace_id, instrument_id, effective_from)
);
CREATE INDEX idx_inst_scd2_lookup ON instrument_master_scd2 (workspace_id, venue, symbol, available_at DESC);

-- 2. 研究标的至执行标的折算映射表（如 ETF 代理信号映射至永续合约）
CREATE TABLE instrument_mappings (
    mapping_id            BIGSERIAL PRIMARY KEY,
    workspace_id          UUID           NOT NULL,
    research_inst_id      BIGINT         NOT NULL,
    exec_inst_id          BIGINT         NOT NULL,
    conversion_mode       TEXT           NOT NULL CHECK (conversion_mode IN ('direct_1to1','notional_ratio','live_price_ratio','fixed_multiplier')),
    fixed_multiplier      NUMERIC(24,10),
    price_ratio_basis     TEXT,
    effective_from        TIMESTAMPTZ    NOT NULL,
    effective_to          TIMESTAMPTZ,
    available_at          TIMESTAMPTZ    NOT NULL,
    UNIQUE (workspace_id, research_inst_id, exec_inst_id, effective_from)
);

-- 3. BYOD 连接器注册与许可门禁表（严禁存储明文密钥，仅存 Secret 引用名）
CREATE TABLE connector_registry (
    connector_id          TEXT PRIMARY KEY,
    workspace_id          UUID        NOT NULL,
    kind                  TEXT        NOT NULL CHECK (kind IN ('batch','stream','hybrid')),
    plugin_entrypoint     TEXT        NOT NULL,
    license_class         TEXT        NOT NULL,
    terms_url             TEXT,
    admin_approval_sha256 CHAR(64),
    export_allowed        BOOLEAN     NOT NULL DEFAULT FALSE,
    config_json           JSONB       NOT NULL DEFAULT '{}'::jsonb,
    enabled               BOOLEAN     NOT NULL DEFAULT TRUE,
    updated_at            TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- 4. 湖表唯一写者与法定 PIT 时间列注册表
CREATE TABLE catalog_table_owners (
    table_fqn             TEXT PRIMARY KEY,
    table_owner           TEXT        NOT NULL CHECK (table_owner IN ('qdp-runner','qdp-worker')),
    pit_time_col          TEXT        NOT NULL DEFAULT 'available_at',
    license_class         TEXT        NOT NULL DEFAULT 'unknown',
    updated_at            TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- 5. 7x24 流权威封存水位线与健康监控表
CREATE TABLE stream_watermarks (
    venue                 TEXT        NOT NULL,
    symbol                TEXT        NOT NULL,
    interval_code         TEXT        NOT NULL,
    sealed_upto           TIMESTAMPTZ,
    last_ws_msg_at        TIMESTAMPTZ,
    last_rest_check_at    TIMESTAMPTZ,
    health_state          TEXT        NOT NULL DEFAULT 'INIT' CHECK (health_state IN ('INIT','HEALTHY','BACKFILLING','DATA_DEGRADED','PAUSED','ERROR')),
    open_gap_count        INTEGER     NOT NULL DEFAULT 0,
    ws_mismatch_count_24h INTEGER     NOT NULL DEFAULT 0,
    reconnect_count_24h   INTEGER     NOT NULL DEFAULT 0,
    last_error_redacted   TEXT,
    updated_at            TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (venue, symbol, interval_code)
);

-- 6. 交易所事后 K 线修订审计表（驱动指标检查点重放与 L4 漂移归因）
CREATE TABLE bar_revisions (
    revision_id           BIGSERIAL PRIMARY KEY,
    venue                 TEXT        NOT NULL,
    symbol                TEXT        NOT NULL,
    interval_code         TEXT        NOT NULL,
    open_time             TIMESTAMPTZ NOT NULL,
    old_content_sha256    CHAR(64)    NOT NULL,
    new_content_sha256    CHAR(64)    NOT NULL,
    old_ohlcv_json        JSONB       NOT NULL,
    new_ohlcv_json        JSONB       NOT NULL,
    detected_at           TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    replay_status         TEXT        NOT NULL DEFAULT 'PENDING' CHECK (replay_status IN ('PENDING','REPLAYED','IGNORED')),
    replayed_at           TIMESTAMPTZ
);

-- 7. 双层因果指标规格与 3 轴审计注册表
CREATE TABLE indicator_specs (
    spec_hash             CHAR(64) PRIMARY KEY,
    workspace_id          UUID        NOT NULL,
    indicator_id          TEXT        NOT NULL,
    version               INTEGER     NOT NULL,
    tier                  TEXT        NOT NULL CHECK (tier IN ('L1_DSL','L2_RUST_UDF')),
    lifecycle_state       TEXT        NOT NULL CHECK (lifecycle_state IN ('draft','registered','promoted','deprecated')),
    nl_session_id         UUID,
    nl_prompt_raw         TEXT,
    dsl_source            TEXT,
    ast_json              JSONB,
    udf_crate_ref         TEXT,
    input_schema_json     JSONB       NOT NULL,
    output_schema_json    JSONB       NOT NULL,
    warmup_bars           INTEGER     NOT NULL CHECK (warmup_bars >= 0),
    causal_audit_json     JSONB       NOT NULL,
    target_table          TEXT,
    created_at            TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (workspace_id, indicator_id, version)
);

-- 8. 端到端有向血缘边表
CREATE TABLE lineage_edges (
    edge_id               BIGSERIAL PRIMARY KEY,
    workspace_id          UUID        NOT NULL,
    src_kind              TEXT        NOT NULL CHECK (src_kind IN ('connector','table','column','snapshot','indicator','receipt','trial','promotion','account')),
    src_id                TEXT        NOT NULL,
    dst_kind              TEXT        NOT NULL CHECK (dst_kind IN ('connector','table','column','snapshot','indicator','receipt','trial','promotion','account')),
    dst_id                TEXT        NOT NULL,
    relation              TEXT        NOT NULL,
    run_id                TEXT,
    metadata_json         JSONB       NOT NULL DEFAULT '{}'::jsonb,
    created_at            TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (workspace_id, src_kind, src_id, dst_kind, dst_id, relation)
);
CREATE INDEX idx_lineage_dst ON lineage_edges (workspace_id, dst_kind, dst_id);

-- 9. 哈希链试验账本查询加速索引表（权威真相源为 append-only 哈希链文件）
CREATE TABLE trial_ledger_index (
    entry_sha256          CHAR(64) PRIMARY KEY,
    workspace_id          UUID             NOT NULL,
    family_id             TEXT             NOT NULL,
    seq                   BIGINT           NOT NULL,
    kind                  TEXT             NOT NULL,
    candidate_id          TEXT,
    verdict               TEXT             CHECK (verdict IS NULL OR verdict IN ('SURVIVOR','REDUNDANT_WITH_INCUMBENT','REJECTED')),
    n_eff                 DOUBLE PRECISION,
    lord_alpha_t          DOUBLE PRECISION,
    lord_wealth_after     DOUBLE PRECISION,
    receipt_digests_json  JSONB            NOT NULL DEFAULT '[]'::jsonb,
    recorded_at           TIMESTAMPTZ      NOT NULL
);

-- 10. 冻结策略晋级包与状态机表
CREATE TABLE promotion_packages (
    package_sha256        CHAR(64) PRIMARY KEY,
    workspace_id          UUID        NOT NULL,
    package_id            TEXT        NOT NULL UNIQUE,
    strategy_id           TEXT        NOT NULL,
    strategy_code_sha256  CHAR(64)    NOT NULL,
    config_sha256         CHAR(64)    NOT NULL,
    indicator_hashes_json JSONB       NOT NULL,
    trial_verdict_sha256  CHAR(64)    NOT NULL REFERENCES trial_ledger_index(entry_sha256),
    lifecycle_stage       TEXT        NOT NULL CHECK (lifecycle_stage IN ('frozen','paper_sim','paper_venue','gate2_pending','live','halted','retired')),
    offline_ed25519_sig   TEXT,
    package_payload_json  JSONB       NOT NULL,
    created_at            TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at            TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- 11. 单向降风险 KillOrder 审计表（严格单调 nonce 防重放）
CREATE TABLE kill_orders_log (
    nonce                 BIGINT PRIMARY KEY,
    workspace_id          UUID        NOT NULL,
    target_scope          TEXT        NOT NULL,
    action                TEXT        NOT NULL CHECK (action IN ('HALT_NEW','FLATTEN')),
    signer_method         TEXT        NOT NULL CHECK (signer_method IN ('webauthn_passkey','offline_cli_ed25519')),
    credential_id         TEXT        NOT NULL,
    signature_b64         TEXT        NOT NULL,
    issued_at             TIMESTAMPTZ NOT NULL,
    expires_at            TIMESTAMPTZ NOT NULL,
    ack_status            TEXT        NOT NULL DEFAULT 'PUBLISHED' CHECK (ack_status IN ('PUBLISHED','ACKED_BY_EXEC','EXPIRED','REJECTED')),
    ack_at                TIMESTAMPTZ
);
```

## 3. `crates/qdp-query` 纯 Rust DataFusion 查询引擎规范

### 3.1 有界内存池、磁盘溢写与超时取消

```rust
pub struct QueryEngineConfig {
    pub memory_limit_bytes: usize,       // 默认 1_342_177_280 (1.25 GiB)
    pub spill_dir: PathBuf,              // 默认 /tmp/qdp-spill（容量上限受控）
    pub query_timeout: Duration,         // 交互式默认 60s
    pub max_result_rows: usize,          // IDE 分页上限 10_000 行
}
```

- 每个 `RuntimeEnv` 显式绑定 `FairSpillPool::new(cfg.memory_limit_bytes)` 与 `DiskManagerConfig::new_specified(vec![cfg.spill_dir])`；大表连接与窗口排序在内存触顶时自动落盘溢写，严禁触发宿主机 OOM。
- 查询流通过 `tokio::time::timeout` 与用户主动取消 `CancellationToken` 双路包裹 `SendableRecordBatchStream`，取消响应延迟 `< 50 ms`。

### 3.2 AST 级只读门禁（`sql_guard`）与快照绑定视图

1. **AST 门禁**：使用 `datafusion::sql::parser::DFParser` 解析 SQL，仅放行单条 `Statement::Query`（`SELECT` / `WITH ... SELECT`）与 `EXPLAIN`；任何 `INSERT`、`COPY`、`CREATE`、`DROP`、`ALTER`、`SET` 或多语句拼接一律返回 `QueryError::ReadOnlyViolation`。
2. **快照锁定执行**：查询器不注册可变全局表，而是为每次查询构造轻量 `SessionContext`，按请求指定的 `snapshot_id`（或 `tag_name`）解析精确 Parquet 清单注册只读 `TableProvider`；若查询涉及受保护研究表，强制先由 `GuardedMarketReader` 核验留出期边界并签发 `ReadReceipt v2`。

### 3.3 金融时态算子与数值舍入链对齐契约

1. **ASOF 时点关联模式**：除息日前最近收盘价与开盘前最新披露股本统一使用标准窗口 `ROW_NUMBER() OVER (PARTITION BY key ORDER BY pit_ts DESC) = 1`（预过滤 `pit_ts <= cutoff`）；当单次扫描超千万行时可切换内置按 `(key, pit_ts)` 有序归并的 `AsofSortMergeExec` 物理算子。
2. **十进制舍入链对齐 UDF（`qdp_cast_decimal_half_up`）**：
   - `arrow-rs` 默认 `Float64 -> Decimal128` 采用 `(v * 10^scale).round()`，在二进制浮点无法精确表示的 `0.5 ULP` 边界与标准十进制 `HALF_UP` 会出现末位 1 ULP 分叉；`rust_decimal` 默认采用银行家舍入（`MidpointNearestEven`）。
   - `qdp-query` 提供标量 UDF `qdp_cast_decimal_half_up(f64_col, precision, scale)`：先用 `ryu` 提取 IEEE-754 最短十进制往返串，再在十进制字符域执行严格 `MidpointAwayFromZero`（`HALF_UP`）舍入转为 `i128`，确保 Gold 层复权价跨引擎重算逐位零分叉。
