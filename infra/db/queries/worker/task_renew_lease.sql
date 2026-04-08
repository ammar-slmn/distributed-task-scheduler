UPDATE tasks
SET lease_expires_at = NOW() + (:lease_duration_seconds * INTERVAL '1 second'),
    heartbeat_at = NOW()
WHERE id = :id
  AND status = 'RUNNING'
  AND lease_owner = :lease_owner
  AND lease_expires_at > NOW()
RETURNING *,
          (scheduled_time <= NOW()) AS due_now,
          (lease_owner IS NOT NULL AND lease_expires_at IS NOT NULL AND lease_expires_at > NOW()) AS lease_active;
