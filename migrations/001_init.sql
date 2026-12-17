-- 001_init.sql: Initial schema for Webhook Delivery Service

CREATE TABLE IF NOT EXISTS customers (
    id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    api_key_hash TEXT NOT NULL UNIQUE,
    api_key_prefix TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS endpoints (
    id TEXT PRIMARY KEY,
    customer_id TEXT NOT NULL REFERENCES customers(id) ON DELETE CASCADE,
    url TEXT NOT NULL,
    description TEXT NOT NULL DEFAULT '',
    secret TEXT NOT NULL,
    event_types TEXT[] NOT NULL DEFAULT '{}',
    is_active BOOLEAN NOT NULL DEFAULT TRUE,
    max_retries INT NOT NULL DEFAULT 5,
    timeout_ms INT NOT NULL DEFAULT 5000,
    next_seq BIGINT NOT NULL DEFAULT 0,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_endpoints_customer_active
    ON endpoints (customer_id, is_active);

CREATE TABLE IF NOT EXISTS events (
    id TEXT PRIMARY KEY,
    customer_id TEXT NOT NULL REFERENCES customers(id) ON DELETE CASCADE,
    event_type TEXT NOT NULL,
    payload JSONB NOT NULL,
    idempotency_key TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_events_customer_idempotency
    ON events (customer_id, idempotency_key)
    WHERE idempotency_key IS NOT NULL;

CREATE INDEX IF NOT EXISTS idx_events_customer_created
    ON events (customer_id, created_at DESC);

CREATE INDEX IF NOT EXISTS idx_events_created_desc
    ON events (created_at DESC);

CREATE TABLE IF NOT EXISTS deliveries (
    id TEXT PRIMARY KEY,
    event_id TEXT NOT NULL REFERENCES events(id) ON DELETE CASCADE,
    customer_id TEXT NOT NULL REFERENCES customers(id) ON DELETE CASCADE,
    endpoint_id TEXT NOT NULL REFERENCES endpoints(id) ON DELETE CASCADE,
    sequence_num BIGINT NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('pending', 'in_flight', 'retrying', 'succeeded', 'dlq')),
    attempt_count INT NOT NULL DEFAULT 0,
    max_retries INT NOT NULL DEFAULT 5,
    next_attempt_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    locked_by TEXT,
    lease_expires_at TIMESTAMPTZ,
    last_error TEXT NOT NULL DEFAULT '',
    last_status_code INT,
    completed_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (endpoint_id, sequence_num)
);

-- Fast head-of-line lookup per endpoint for strict ordered delivery
CREATE INDEX IF NOT EXISTS idx_deliveries_hol
    ON deliveries (endpoint_id, sequence_num ASC)
    WHERE status IN ('pending', 'in_flight', 'retrying');

-- Fast outbox/retry sweeper lookup
CREATE INDEX IF NOT EXISTS idx_deliveries_sweeper
    ON deliveries (next_attempt_at ASC)
    WHERE status IN ('pending', 'retrying');

-- Fast crash-recovery lookup for expired worker leases
CREATE INDEX IF NOT EXISTS idx_deliveries_expired_lease
    ON deliveries (lease_expires_at ASC)
    WHERE status = 'in_flight';

CREATE INDEX IF NOT EXISTS idx_deliveries_customer_status
    ON deliveries (customer_id, status);

CREATE INDEX IF NOT EXISTS idx_deliveries_event_id
    ON deliveries (event_id);

CREATE INDEX IF NOT EXISTS idx_deliveries_status_updated
    ON deliveries (status, updated_at DESC);

CREATE TABLE IF NOT EXISTS delivery_attempts (
    id TEXT PRIMARY KEY,
    delivery_id TEXT NOT NULL REFERENCES deliveries(id) ON DELETE CASCADE,
    event_id TEXT NOT NULL,
    customer_id TEXT NOT NULL,
    endpoint_id TEXT NOT NULL,
    attempt_number INT NOT NULL,
    worker_id TEXT NOT NULL,
    http_status INT,
    request_headers JSONB NOT NULL DEFAULT '{}',
    response_body TEXT NOT NULL DEFAULT '',
    error_message TEXT NOT NULL DEFAULT '',
    duration_ms BIGINT NOT NULL,
    outcome TEXT NOT NULL CHECK (outcome IN ('succeeded', 'retryable_failure', 'permanent_failure', 'worker_interrupted')),
    started_at TIMESTAMPTZ NOT NULL,
    finished_at TIMESTAMPTZ NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_attempts_delivery_id
    ON delivery_attempts (delivery_id, attempt_number ASC);

CREATE INDEX IF NOT EXISTS idx_attempts_finished_at
    ON delivery_attempts (finished_at DESC);
