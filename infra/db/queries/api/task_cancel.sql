WITH target AS (
    SELECT t.*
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
        dispatched_at = CASE
            WHEN x.status IN ('QUEUED', 'RETRYING') THEN NULL
            ELSE t.dispatched_at
        END,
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
    RETURNING t.*
)
SELECT
    'CANCELLED_NOW' AS cancel_outcome,
    u.*
FROM updated u
UNION ALL
SELECT
    CASE
        WHEN x.status = 'RUNNING' AND x.lease_expires_at > c.decision_ts THEN 'ACTIVE_RUNNING'
        WHEN x.status = 'DEAD' AND x.dead_reason = 'CANCELLED' THEN 'ALREADY_CANCELLED'
        ELSE 'UNCHANGED_TERMINAL'
    END AS cancel_outcome,
    x.*
FROM target x
CROSS JOIN decision_clock c
WHERE NOT EXISTS (SELECT 1 FROM updated);
