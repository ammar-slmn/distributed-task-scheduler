UPDATE tasks
SET status = 'RETRYING',
    scheduled_time = :scheduled_time,
    last_error = :last_error,
    dead_reason = NULL,
    finished_at = NULL,
    lease_owner = NULL,
    lease_expires_at = NULL,
    heartbeat_at = NULL,
    dispatched_at = NULL
WHERE id = :id
  AND status = 'RUNNING'
  AND lease_owner = :lease_owner
  AND lease_expires_at > NOW()
RETURNING *;
