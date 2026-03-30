WITH target AS (
    SELECT
        t.id,
        t.status,
        t.task_type,
        t.payload,
        t.result,
        t.attempts,
        t.max_retries,
        t.requested_scheduled_time,
        t.scheduled_time,
        t.dispatched_at,
        t.lease_owner,
        t.lease_expires_at,
        t.heartbeat_at,
        t.last_error,
        t.dead_reason,
        t.idempotency_key,
        t.correlation_id,
        t.created_at,
        t.updated_at,
        t.started_at,
        t.finished_at
    FROM tasks t
    WHERE t.id = :id
    FOR UPDATE
),
decision_clock AS (
    SELECT clock_timestamp() AS decision_ts
    FROM target
),
updated AS (
    UPDATE tasks t
    SET status = 'DEAD',
        dead_reason = 'CANCELLED',
        finished_at = c.decision_ts,
        lease_owner = NULL,
        lease_expires_at = NULL,
        heartbeat_at = NULL
    FROM target x
    CROSS JOIN decision_clock c
    WHERE t.id = x.id
      AND (
          x.status IN ('QUEUED', 'RETRYING')
          OR (
              x.status = 'RUNNING'
              AND (x.lease_expires_at IS NULL OR x.lease_expires_at <= c.decision_ts)
          )
      )
    RETURNING
        t.id,
        t.status,
        t.task_type,
        t.payload,
        t.result,
        t.attempts,
        t.max_retries,
        t.requested_scheduled_time,
        t.scheduled_time,
        t.dispatched_at,
        t.lease_owner,
        t.lease_expires_at,
        t.heartbeat_at,
        t.last_error,
        t.dead_reason,
        t.idempotency_key,
        t.correlation_id,
        t.created_at,
        t.updated_at,
        t.started_at,
        t.finished_at
)
SELECT
    'CANCELLED_NOW' AS cancel_outcome,
    u.id,
    u.status,
    u.task_type,
    u.payload,
    u.result,
    u.attempts,
    u.max_retries,
    u.requested_scheduled_time,
    u.scheduled_time,
    u.dispatched_at,
    u.lease_owner,
    u.lease_expires_at,
    u.heartbeat_at,
    u.last_error,
    u.dead_reason,
    u.idempotency_key,
    u.correlation_id,
    u.created_at,
    u.updated_at,
    u.started_at,
    u.finished_at
FROM updated u
UNION ALL
SELECT
    CASE
        WHEN x.status = 'RUNNING' AND x.lease_expires_at > c.decision_ts THEN 'ACTIVE_RUNNING'
        WHEN x.status = 'DEAD' AND x.dead_reason = 'CANCELLED' THEN 'ALREADY_CANCELLED'
        ELSE 'UNCHANGED_TERMINAL'
    END AS cancel_outcome,
    x.id,
    x.status,
    x.task_type,
    x.payload,
    x.result,
    x.attempts,
    x.max_retries,
    x.requested_scheduled_time,
    x.scheduled_time,
    x.dispatched_at,
    x.lease_owner,
    x.lease_expires_at,
    x.heartbeat_at,
    x.last_error,
    x.dead_reason,
    x.idempotency_key,
    x.correlation_id,
    x.created_at,
    x.updated_at,
    x.started_at,
    x.finished_at
FROM target x
CROSS JOIN decision_clock c
WHERE NOT EXISTS (SELECT 1 FROM updated);
