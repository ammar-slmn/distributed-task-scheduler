INSERT INTO tasks (
    status,
    task_type,
    payload,
    attempts,
    max_retries,
    requested_scheduled_time,
    scheduled_time,
    idempotency_key,
    correlation_id
) VALUES (
    'QUEUED',
    :task_type,
    CAST(:payload AS jsonb),
    0,
    :max_retries,
    CAST(:requested_scheduled_time AS timestamptz),
    COALESCE(CAST(:requested_scheduled_time AS timestamptz), NOW()),
    :idempotency_key,
    :correlation_id
)
RETURNING *;
