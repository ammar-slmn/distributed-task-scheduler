UPDATE tasks
SET status = 'RUNNING',
    attempts = attempts + 1,
    lease_owner = :lease_owner,
    lease_expires_at = NOW() + (:lease_duration_seconds * INTERVAL '1 second'),
    heartbeat_at = NOW(),
    started_at = NOW(),
    finished_at = NULL,
    dispatched_at = NULL
WHERE id = :id
  AND status IN ('QUEUED', 'RETRYING')
  AND scheduled_time <= NOW()
  AND attempts < max_retries
  AND (lease_expires_at IS NULL OR lease_expires_at <= NOW())
RETURNING *,
          (scheduled_time <= NOW()) AS due_now,
          (lease_owner IS NOT NULL AND lease_expires_at IS NOT NULL AND lease_expires_at > NOW()) AS lease_active;
