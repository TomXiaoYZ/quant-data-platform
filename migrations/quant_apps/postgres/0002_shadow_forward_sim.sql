-- QDP 量化应用 0002（PostgreSQL 16）：影子前向哈希链账本与 Paper-Venue Gate 1 审计运行表。
-- 严格遵守双后端对齐与 append-only 防篡改语义；由 `_qdp_quant_apps_migrations` 记账。

-- 1. 影子前向赛马场不可篡改哈希链账本（prev_hash -> entry_sha256，禁止 UPDATE/DELETE）
CREATE TABLE shadow_forward_ledger (
    entry_sha256        CHAR(64)         PRIMARY KEY,
    prev_hash           CHAR(64)         UNIQUE REFERENCES shadow_forward_ledger(entry_sha256),
    workspace_id        UUID             NOT NULL,
    arena_id            TEXT             NOT NULL,
    candidate_id        TEXT             NOT NULL,
    event_kind          TEXT             NOT NULL DEFAULT 'daily_snapshot',
    idempotency_key     TEXT             NOT NULL,
    strategy_spec_hash  CHAR(64)         NOT NULL,
    seq                 BIGINT           NOT NULL CHECK (seq >= 1),
    trading_day         TEXT             NOT NULL,
    decision_time       TIMESTAMPTZ      NOT NULL,
    target_sha256       CHAR(64)         NOT NULL,
    unit_nav            DOUBLE PRECISION NOT NULL,
    total_equity        DOUBLE PRECISION NOT NULL,
    attribution_status  TEXT             NOT NULL DEFAULT 'unbound' CHECK (attribution_status IN ('bound', 'unbound')),
    l1_drift            DOUBLE PRECISION,
    l2_drift            DOUBLE PRECISION,
    l3_drift            DOUBLE PRECISION,
    l4_drift            DOUBLE PRECISION,
    payload_json        JSONB            NOT NULL DEFAULT '{}'::jsonb,
    recorded_at         TIMESTAMPTZ      NOT NULL,
    UNIQUE (workspace_id, arena_id, candidate_id, seq),
    UNIQUE (workspace_id, arena_id, candidate_id, event_kind, idempotency_key),
    CHECK ((seq = 1 AND prev_hash IS NULL) OR (seq > 1 AND prev_hash IS NOT NULL)),
    CHECK (
        (attribution_status = 'bound' AND l1_drift IS NOT NULL AND l2_drift IS NOT NULL AND l3_drift IS NOT NULL AND l4_drift IS NOT NULL)
        OR (attribution_status = 'unbound' AND l1_drift IS NULL AND l2_drift IS NULL AND l3_drift IS NULL AND l4_drift IS NULL)
    )
);
CREATE INDEX idx_shadow_ledger_chain
    ON shadow_forward_ledger (workspace_id, arena_id, candidate_id, seq);

CREATE FUNCTION shadow_forward_ledger_append_only() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'shadow_forward_ledger is append-only';
END $$;
CREATE TRIGGER trg_shadow_forward_ledger_append_only BEFORE UPDATE OR DELETE ON shadow_forward_ledger
    FOR EACH ROW EXECUTE FUNCTION shadow_forward_ledger_append_only();

-- 2. Paper-Venue 沙盒演练与 Gate 1 准出审计运行记录表
CREATE TABLE paper_venue_audit_runs (
    run_id                       TEXT             PRIMARY KEY,
    workspace_id                 UUID             NOT NULL,
    candidate_id                 TEXT             NOT NULL,
    strategy_spec_hash           CHAR(64)         NOT NULL,
    venue_name                   TEXT             NOT NULL,
    sandbox_endpoint             TEXT             NOT NULL,
    started_at                   TIMESTAMPTZ      NOT NULL,
    ended_at                     TIMESTAMPTZ      NOT NULL,
    elapsed_days                 DOUBLE PRECISION NOT NULL CHECK (elapsed_days >= 0),
    rebalance_count              INTEGER          NOT NULL CHECK (rebalance_count >= 0),
    max_abs_l1_drift             DOUBLE PRECISION NOT NULL CHECK (max_abs_l1_drift >= 0),
    stop_orders_expected         INTEGER          NOT NULL CHECK (stop_orders_expected >= 0),
    stop_orders_confirmed        INTEGER          NOT NULL CHECK (stop_orders_confirmed >= 0),
    stop_readback_rate           DOUBLE PRECISION NOT NULL CHECK (stop_readback_rate >= 0 AND stop_readback_rate <= 1),
    reconciliation_discrepancies INTEGER          NOT NULL CHECK (reconciliation_discrepancies >= 0),
    gate1_passed                 BOOLEAN          NOT NULL,
    failure_reasons_json         JSONB            NOT NULL DEFAULT '[]'::jsonb,
    audit_report_json            JSONB            NOT NULL DEFAULT '{}'::jsonb,
    recorded_at                  TIMESTAMPTZ      NOT NULL
);
CREATE INDEX idx_paper_venue_audit_lookup
    ON paper_venue_audit_runs (workspace_id, candidate_id, recorded_at DESC);
