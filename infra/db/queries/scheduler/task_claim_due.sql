WITH claim_clock AS (
    SELECT clock_timestamp() AS claim_ts
),
candidate AS (
    SELECT t.id
    FROM tasks t
    CROSS JOIN claim_clock c
    WHERE t.status IN ('QUEUED', 'RETRYING')
      AND t.scheduled_time <= c.claim_ts
      AND t.dispatched_at IS NULL
    ORDER BY t.scheduled_time ASC, t.id ASC
    FOR UPDATE SKIP LOCKED
    LIMIT :claim_batch_size
),
claimed AS (
    UPDATE tasks t
    SET dispatched_at = c.claim_ts
    FROM candidate d
    CROSS JOIN claim_clock c
    WHERE t.id = d.id
      AND t.status IN ('QUEUED', 'RETRYING')
      AND t.scheduled_time <= c.claim_ts
      AND t.dispatched_at IS NULL
    RETURNING t.id, t.status, t.task_type, t.scheduled_time, t.dispatched_at, t.dead_reason, t.correlation_id
)
SELECT id, status, task_type, scheduled_time, dispatched_at, dead_reason, correlation_id
FROM claimed
ORDER BY scheduled_time ASC, id ASC;
