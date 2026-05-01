UPDATE tasks
SET status = 'DEAD',
    dead_reason = 'MAX_RETRIES_EXHAUSTED_NO_ACTIVE_LEASE',
    last_error = :last_error,
    finished_at = NOW(),
    lease_owner = NULL,
    lease_expires_at = NULL,
    heartbeat_at = NULL,
    dispatched_at = NULL,
    dead_side_effects_pending_at = NOW()
WHERE id = :id
  AND status IN ('QUEUED', 'RETRYING')
  AND attempts >= max_retries
  AND (lease_owner IS NULL OR lease_expires_at IS NULL OR lease_expires_at <= NOW())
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
