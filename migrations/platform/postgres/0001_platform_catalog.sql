-- QDP 平台目录 0001（PostgreSQL 16）：Iceberg JDBC 目录表 + 大数据底座治理表，零外键指向 migrations/quant_apps。
-- 权威依据：docs/adr/0002-big-data-lakehouse-first-architecture.md D1/D3/D4；SQLite 等价脚本见 migrations/platform/sqlite/。
-- 由 qdp-catalog 的轻量迁移执行器以 `_qdp_platform_migrations` 独立记账。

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

-- 2. BYOD 连接器注册与许可门禁表（严禁存储明文密钥，仅存 Secret 引用名）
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

-- 3. 可扩展写入身份表：取代 owner 列的硬编码 CHECK；`external` 身份只能被授予 wap/ext/* 分支
CREATE TABLE writer_identities (
    writer_id             TEXT PRIMARY KEY,
    kind                  TEXT        NOT NULL CHECK (kind IN ('internal','external')),
    created_at            TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
INSERT INTO writer_identities (writer_id, kind) VALUES
    ('qdp-runner', 'internal'), ('qdp-worker', 'internal'), ('qdp-ingest', 'internal'),
    ('qdp-etl', 'internal'), ('qdp-maintainer', 'internal');

-- 4. 湖表唯一写者、三级访问分级与法定 PIT 时间列注册表
CREATE TABLE catalog_table_owners (
    table_fqn             TEXT PRIMARY KEY,
    table_owner           TEXT        NOT NULL REFERENCES writer_identities(writer_id),
    access_class          TEXT        NOT NULL DEFAULT 'metered' CHECK (access_class IN ('open','metered','protected')),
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

-- 7. 1 分钟对象存储 WAL 段索引（免 LIST 放大）；`committed_snapshot_id` 为空即尚未合并入湖的流尾
CREATE TABLE stream_wal_segments (
    table_fqn             TEXT        NOT NULL,
    shard                 INTEGER     NOT NULL,
    seq                   BIGINT      NOT NULL CHECK (seq >= 0),
    object_path           TEXT        NOT NULL UNIQUE,
    row_count             BIGINT      NOT NULL CHECK (row_count >= 0),
    byte_size             BIGINT      NOT NULL CHECK (byte_size >= 0),
    content_sha256        CHAR(64)    NOT NULL,
    committed_snapshot_id BIGINT,
    created_at            TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (table_fqn, shard, seq)
);
CREATE INDEX idx_wal_pending ON stream_wal_segments (table_fqn, seq) WHERE committed_snapshot_id IS NULL;

-- 8. 端到端有向血缘边表；`valid_*_snapshot` 标注边在哪段 Iceberg 快照区间内成立
CREATE TABLE lineage_edges (
    edge_id               BIGSERIAL PRIMARY KEY,
    workspace_id          UUID        NOT NULL,
    src_kind              TEXT        NOT NULL CHECK (src_kind IN ('connector','table','column','snapshot','indicator','receipt','trial','promotion','account')),
    src_id                TEXT        NOT NULL,
    dst_kind              TEXT        NOT NULL CHECK (dst_kind IN ('connector','table','column','snapshot','indicator','receipt','trial','promotion','account')),
    dst_id                TEXT        NOT NULL,
    relation              TEXT        NOT NULL,
    run_id                TEXT,
    valid_from_snapshot   BIGINT,
    valid_to_snapshot     BIGINT      CHECK (valid_to_snapshot IS NULL OR valid_from_snapshot IS NULL OR valid_to_snapshot >= valid_from_snapshot),
    metadata_json         JSONB       NOT NULL DEFAULT '{}'::jsonb,
    created_at            TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (workspace_id, src_kind, src_id, dst_kind, dst_id, relation)
);
CREATE INDEX idx_lineage_dst ON lineage_edges (workspace_id, dst_kind, dst_id);

-- 9. 湖表提交事件（TableCommitMetrics 的持久化形态，供新鲜度与审计查询）
CREATE TABLE table_commit_events (
    event_id              BIGSERIAL PRIMARY KEY,
    table_fqn             TEXT        NOT NULL,
    snapshot_id           BIGINT      NOT NULL,
    parent_snapshot_id    BIGINT,
    operation             TEXT        NOT NULL CHECK (operation IN ('append','overwrite','replace','delete')),
    writer_id             TEXT        NOT NULL REFERENCES writer_identities(writer_id),
    metadata_location     TEXT        NOT NULL,
    added_rows            BIGINT      NOT NULL DEFAULT 0,
    added_files           BIGINT      NOT NULL DEFAULT 0,
    added_bytes           BIGINT      NOT NULL DEFAULT 0,
    cas_attempts          INTEGER     NOT NULL DEFAULT 1,
    committed_at          TIMESTAMPTZ NOT NULL,
    UNIQUE (table_fqn, snapshot_id)
);
CREATE INDEX idx_commit_events_time ON table_commit_events (table_fqn, committed_at);

-- 10. 唯一 append-only 哈希链访问/试验账本：每条 entry_sha256 覆盖 prev_sha256，UPDATE/DELETE 由触发器拒绝
CREATE TABLE access_trial_ledger (
    entry_sha256          CHAR(64) PRIMARY KEY,
    prev_sha256           CHAR(64)    UNIQUE REFERENCES access_trial_ledger(entry_sha256),
    workspace_id          UUID        NOT NULL,
    family_id             TEXT        NOT NULL,
    seq                   BIGINT      NOT NULL CHECK (seq >= 1),
    kind                  TEXT        NOT NULL CHECK (kind IN ('read_receipt','evaluation','verdict')),
    candidate_id          TEXT,
    verdict               TEXT        CHECK (verdict IS NULL OR verdict IN ('SURVIVOR','REDUNDANT_WITH_INCUMBENT','REJECTED')),
    payload_json          JSONB       NOT NULL DEFAULT '{}'::jsonb,
    receipt_digests_json  JSONB       NOT NULL DEFAULT '[]'::jsonb,
    recorded_at           TIMESTAMPTZ NOT NULL,
    UNIQUE (workspace_id, family_id, seq),
    -- 每族链首（seq = 1）无前驱，其余条目必须挂前驱，数据库层杜绝断链重置
    CHECK ((seq = 1 AND prev_sha256 IS NULL) OR (seq > 1 AND prev_sha256 IS NOT NULL))
);
CREATE FUNCTION access_trial_ledger_append_only() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'access_trial_ledger is append-only';
END $$;
CREATE TRIGGER trg_access_trial_ledger_append_only BEFORE UPDATE OR DELETE ON access_trial_ledger
    FOR EACH ROW EXECUTE FUNCTION access_trial_ledger_append_only();

-- 11. 日历感知调度与分区并行租约（lease_until 过期即可被其他 worker 原子接管）
CREATE TABLE scheduler_schedules (
    schedule_id           TEXT PRIMARY KEY,
    dag_id                TEXT        NOT NULL,
    cron_expr             TEXT        NOT NULL,
    calendar_id           TEXT        NOT NULL,
    enabled               BOOLEAN     NOT NULL DEFAULT TRUE,
    next_fire_at          TIMESTAMPTZ,
    updated_at            TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE TABLE scheduler_partitions (
    schedule_id           TEXT        NOT NULL REFERENCES scheduler_schedules(schedule_id),
    partition_key         TEXT        NOT NULL,
    state                 TEXT        NOT NULL DEFAULT 'PENDING' CHECK (state IN ('PENDING','LEASED','SUCCEEDED','FAILED')),
    attempt               INTEGER     NOT NULL DEFAULT 0,
    lease_owner           TEXT,
    lease_until           TIMESTAMPTZ,
    heartbeat_at          TIMESTAMPTZ,
    updated_at            TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (schedule_id, partition_key)
);
CREATE INDEX idx_sched_part_lease ON scheduler_partitions (state, lease_until);
