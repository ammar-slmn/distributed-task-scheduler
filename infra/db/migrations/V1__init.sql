-- Phase 1: Authoritative tasks table schema
-- Locked fields per INVARIANTS.md

-- Drop existing placeholder if it exists (for clean migration path)
DROP TABLE IF EXISTS tasks_placeholder CASCADE;

-- Main tasks table
CREATE TABLE tasks (
    -- Identity
    id BIGSERIAL PRIMARY KEY,
    
    -- Core task fields
    status VARCHAR(20) NOT NULL DEFAULT 'QUEUED',
    task_type VARCHAR(100) NOT NULL,
    payload JSONB NULL,
    result JSONB NULL,
    
    -- Retry tracking
    attempts INTEGER NOT NULL DEFAULT 0,
    max_retries INTEGER NOT NULL DEFAULT 5,
    
    -- Scheduling
    scheduled_time TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    dispatched_at TIMESTAMPTZ,
    
    -- Lease fields (for HYBRID_LEASED mode)
    lease_owner VARCHAR(255),
    lease_expires_at TIMESTAMPTZ,
    heartbeat_at TIMESTAMPTZ,
    
    -- Error tracking
    last_error TEXT,
    dead_reason VARCHAR(25),
    
    -- Idempotency and correlation
    idempotency_key VARCHAR(255) UNIQUE,
    correlation_id VARCHAR(255),
    
    -- Timestamps
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    started_at TIMESTAMPTZ,
    finished_at TIMESTAMPTZ,
    
    -- Status constraint
    CONSTRAINT valid_status CHECK (status IN ('QUEUED', 'RUNNING', 'RETRYING', 'SUCCEEDED', 'DEAD'))
);

-- Indexes for scheduler and reaper queries
CREATE INDEX idx_tasks_status_scheduled ON tasks (status, scheduled_time);
CREATE INDEX idx_tasks_status_lease_expires ON tasks (status, lease_expires_at);
CREATE INDEX idx_tasks_status_dispatched ON tasks (status, dispatched_at);
CREATE INDEX idx_tasks_status_attempts ON tasks (status, attempts);

-- Index for correlation lookups
CREATE INDEX idx_tasks_correlation_id ON tasks (correlation_id);

-- Function to auto-update updated_at
CREATE OR REPLACE FUNCTION update_updated_at_column()
RETURNS TRIGGER AS $$
BEGIN
    NEW.updated_at = NOW();
    RETURN NEW;
END;
$$ language 'plpgsql';

-- Trigger to maintain updated_at on every row update
CREATE TRIGGER update_tasks_updated_at
    BEFORE UPDATE ON tasks
    FOR EACH ROW
    EXECUTE FUNCTION update_updated_at_column();
