-- QDP 量化应用 0001（Embedded SQLite）：研究→执行映射、指标规格、晋级包与 KillOrder 审计。
-- 只允许应用表外键指向平台表（access_trial_ledger），平台迁移不得反向引用；由 qdp-control 以
-- `_qdp_quant_apps_migrations` 独立记账，须在 migrations/platform 之后执行。

-- 1. 研究标的至执行标的折算映射表（如 ETF 代理信号映射至永续合约）
CREATE TABLE instrument_mappings (
    mapping_id            INTEGER PRIMARY KEY AUTOINCREMENT,
    workspace_id          TEXT           NOT NULL,
    research_inst_id      BIGINT         NOT NULL,
    exec_inst_id          BIGINT         NOT NULL,
    conversion_mode       TEXT           NOT NULL CHECK (conversion_mode IN ('direct_1to1','notional_ratio','live_price_ratio','fixed_multiplier')),
    fixed_multiplier      TEXT,
    price_ratio_basis     TEXT,
    effective_from        TEXT           NOT NULL,
    effective_to          TEXT,
    available_at          TEXT           NOT NULL,
    UNIQUE (workspace_id, research_inst_id, exec_inst_id, effective_from)
);

-- 2. 双层因果指标规格与 3 轴审计注册表
CREATE TABLE indicator_specs (
    spec_hash             CHAR(64) PRIMARY KEY,
    workspace_id          TEXT        NOT NULL,
    indicator_id          TEXT        NOT NULL,
    version               INTEGER     NOT NULL,
    tier                  TEXT        NOT NULL CHECK (tier IN ('L1_DSL','L2_RUST_UDF')),
    lifecycle_state       TEXT        NOT NULL CHECK (lifecycle_state IN ('draft','registered','promoted','deprecated')),
    nl_session_id         TEXT,
    nl_prompt_raw         TEXT,
    dsl_source            TEXT,
    ast_json              TEXT,
    udf_crate_ref         TEXT,
    input_schema_json     TEXT        NOT NULL,
    output_schema_json    TEXT        NOT NULL,
    warmup_bars           INTEGER     NOT NULL CHECK (warmup_bars >= 0),
    causal_audit_json     TEXT        NOT NULL,
    target_table          TEXT,
    created_at            TEXT        NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%f', 'now') || '000Z'),
    UNIQUE (workspace_id, indicator_id, version)
);

-- 3. 冻结策略晋级包与状态机表
CREATE TABLE promotion_packages (
    package_sha256        CHAR(64) PRIMARY KEY,
    workspace_id          TEXT        NOT NULL,
    package_id            TEXT        NOT NULL UNIQUE,
    strategy_id           TEXT        NOT NULL,
    strategy_code_sha256  CHAR(64)    NOT NULL,
    config_sha256         CHAR(64)    NOT NULL,
    indicator_hashes_json TEXT        NOT NULL,
    trial_verdict_sha256  CHAR(64)    NOT NULL REFERENCES access_trial_ledger(entry_sha256),
    lifecycle_stage       TEXT        NOT NULL CHECK (lifecycle_stage IN ('frozen','paper_sim','paper_venue','gate2_pending','live','halted','retired')),
    offline_ed25519_sig   TEXT,
    package_payload_json  TEXT        NOT NULL,
    created_at            TEXT        NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%f', 'now') || '000Z'),
    updated_at            TEXT        NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%f', 'now') || '000Z')
);

-- 4. 单向降风险 KillOrder 审计表（严格单调 nonce 防重放）
CREATE TABLE kill_orders_log (
    nonce                 BIGINT PRIMARY KEY,
    workspace_id          TEXT        NOT NULL,
    target_scope          TEXT        NOT NULL,
    action                TEXT        NOT NULL CHECK (action IN ('HALT_NEW','FLATTEN')),
    signer_method         TEXT        NOT NULL CHECK (signer_method IN ('webauthn_passkey','offline_cli_ed25519')),
    credential_id         TEXT        NOT NULL,
    signature_b64         TEXT        NOT NULL,
    issued_at             TEXT        NOT NULL,
    expires_at            TEXT        NOT NULL,
    ack_status            TEXT        NOT NULL DEFAULT 'PUBLISHED' CHECK (ack_status IN ('PUBLISHED','ACKED_BY_EXEC','EXPIRED','REJECTED')),
    ack_at                TEXT
);
