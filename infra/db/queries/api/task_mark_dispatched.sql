UPDATE tasks
SET dispatched_at = NOW()
WHERE id = :id
  AND status IN ('QUEUED', 'RETRYING')
  AND dispatched_at IS NULL
RETURNING
    id,
    status,
    task_type,
    payload,
    result,
    attempts,
    max_retries,
    requested_scheduled_time,
    scheduled_time,
    dispatched_at,
    lease_owner,
    lease_expires_at,
    heartbeat_at,
    last_error,
    dead_reason,
    idempotency_key,
    correlation_id,
    created_at,
    updated_at,
    started_at,
    finished_at;
