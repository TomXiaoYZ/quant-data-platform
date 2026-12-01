-- Quant Unity Catalog 0001 (PostgreSQL 16)：标准 Iceberg JDBC 目录表 + 11 张核心治理表。
-- 权威依据：docs/specs/2026-12-01-m0-unity-catalog-and-datafusion.md 第 2 节；SQLite 等价脚本见 migrations/sqlite/。

CREATE TABLE iceberg_tables (
    catalog_name               VARCHAR(255)  NOT NULL,
    table_namespace            VARCHAR(255)  NOT NULL,
    table_name                 VARCHAR(255)  NOT NULL,
    metadata_location          VARCHAR(1000),
    previous_metadata_location VARCHAR(1000),
    iceberg_type               VARCHAR(5),
    PRIMARY KEY (catalog_name, table_namespace, table_name)
);

CREATE TABLE iceberg_namespace_properties (
    catalog_name               VARCHAR(255)  NOT NULL,
    namespace                  VARCHAR(255)  NOT NULL,
    property_key               VARCHAR(255)  NOT NULL,
    property_value             VARCHAR(1000),
    PRIMARY KEY (catalog_name, namespace, property_key)
);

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
-- 每个标的、每个 (venue, symbol) 同一时刻至多一条活跃版本，兜住首次并发写入的竞态
CREATE UNIQUE INDEX uq_inst_scd2_active_id ON instrument_master_scd2 (workspace_id, instrument_id) WHERE effective_to IS NULL;
CREATE UNIQUE INDEX uq_inst_scd2_active_symbol ON instrument_master_scd2 (workspace_id, venue, symbol) WHERE effective_to IS NULL;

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
