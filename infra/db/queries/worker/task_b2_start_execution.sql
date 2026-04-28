UPDATE tasks
SET status = 'RUNNING',
    attempts = attempts + 1,
    lease_owner = NULL,
    lease_expires_at = NULL,
    heartbeat_at = NULL,
    started_at = NOW(),
    finished_at = NULL,
    dispatched_at = NULL
WHERE id = :id
  AND status IN ('QUEUED', 'RETRYING')
  AND scheduled_time <= NOW()
  AND attempts < max_retries
RETURNING *,
          (scheduled_time <= NOW()) AS due_now,
          (lease_owner IS NOT NULL AND lease_expires_at IS NOT NULL AND lease_expires_at > NOW()) AS lease_active;
