-- 002_fence_token.sql: Add monotonic fencing token per delivery claim to prevent stale-worker writes

ALTER TABLE deliveries
    ADD COLUMN IF NOT EXISTS fence_token BIGINT NOT NULL DEFAULT 0;
