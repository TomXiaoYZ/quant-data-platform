-- [M1-2] 流尾 WAL 段索引扩展：`seq` 为表内单调连续段序号（登记事务内取 MAX+1），幂等键防重放，
-- `status` 只经 ACTIVE -> COMPACTED 前推，双时态上下界供统计剪枝，`compacted_at_us` 计 GC 安全窗口。
ALTER TABLE stream_wal_segments ADD COLUMN idempotency_key TEXT;
ALTER TABLE stream_wal_segments ADD COLUMN status TEXT NOT NULL DEFAULT 'ACTIVE' CHECK (status IN ('ACTIVE','COMPACTED'));
ALTER TABLE stream_wal_segments ADD COLUMN min_event_time_us BIGINT;
ALTER TABLE stream_wal_segments ADD COLUMN max_event_time_us BIGINT;
ALTER TABLE stream_wal_segments ADD COLUMN min_available_at_us BIGINT;
ALTER TABLE stream_wal_segments ADD COLUMN max_available_at_us BIGINT;
ALTER TABLE stream_wal_segments ADD COLUMN compacted_at_us BIGINT;
CREATE UNIQUE INDEX uq_wal_table_seq ON stream_wal_segments (table_fqn, seq);
CREATE UNIQUE INDEX uq_wal_idempotency ON stream_wal_segments (table_fqn, idempotency_key);
