UPDATE tasks
SET status = 'RETRYING',
    scheduled_time = NOW() + (:backoff_ms * INTERVAL '1 millisecond'),
    lease_owner = NULL,
    lease_expires_at = NULL,
    heartbeat_at = NULL,
    finished_at = NULL,
    dead_reason = NULL,
    last_error = :last_error,
    dispatched_at = NULL
WHERE id = :id
  AND status = 'RUNNING'
  AND lease_expires_at <= NOW()
  AND attempts < max_retries
RETURNING id,
          status,
          task_type,
          attempts,
          max_retries,
          scheduled_time,
          lease_owner,
          lease_expires_at,
          heartbeat_at,
          last_error,
          dead_reason,
           correlation_id,
           dead_side_effects_pending_at,
           created_at,
           finished_at,
           (scheduled_time <= NOW()) AS due_now;
