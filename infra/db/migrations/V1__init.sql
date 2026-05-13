DROP TABLE IF EXISTS tasks_placeholder CASCADE;

CREATE TABLE tasks (
    id BIGSERIAL PRIMARY KEY,

    status VARCHAR(20) NOT NULL DEFAULT 'QUEUED',
    task_type VARCHAR(100) NOT NULL,
    payload JSONB NULL,
    result JSONB NULL,

    attempts INTEGER NOT NULL DEFAULT 0,
    max_retries INTEGER NOT NULL DEFAULT 5,

    scheduled_time TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    dispatched_at TIMESTAMPTZ,

    lease_owner VARCHAR(255),
    lease_expires_at TIMESTAMPTZ,
    heartbeat_at TIMESTAMPTZ,

    last_error TEXT,
    dead_reason VARCHAR(25),

    idempotency_key VARCHAR(255) UNIQUE,
    correlation_id VARCHAR(255),

    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    started_at TIMESTAMPTZ,
    finished_at TIMESTAMPTZ,

    CONSTRAINT valid_status CHECK (status IN ('QUEUED', 'RUNNING', 'RETRYING', 'SUCCEEDED', 'DEAD'))
);

-- Indexes for scheduler and reaper queries
CREATE INDEX idx_tasks_status_scheduled ON tasks (status, scheduled_time);
CREATE INDEX idx_tasks_status_lease_expires ON tasks (status, lease_expires_at);
CREATE INDEX idx_tasks_status_dispatched ON tasks (status, dispatched_at);
CREATE INDEX idx_tasks_status_attempts ON tasks (status, attempts);

CREATE INDEX idx_tasks_correlation_id ON tasks (correlation_id);

CREATE OR REPLACE FUNCTION update_updated_at_column()
RETURNS TRIGGER AS $$
BEGIN
    NEW.updated_at = NOW();
    RETURN NEW;
END;
$$ language 'plpgsql';

CREATE TRIGGER update_tasks_updated_at
    BEFORE UPDATE ON tasks
    FOR EACH ROW
    EXECUTE FUNCTION update_updated_at_column();
