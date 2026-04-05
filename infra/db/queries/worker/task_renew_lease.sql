UPDATE tasks
SET lease_expires_at = NOW() + (:lease_duration_seconds * INTERVAL '1 second'),
    heartbeat_at = NOW()
WHERE id = :id
  AND status = 'RUNNING'
  AND lease_owner = :lease_owner
  AND lease_expires_at > NOW()
RETURNING *;
