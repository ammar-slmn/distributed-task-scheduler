UPDATE tasks
SET dispatched_at = NOW()
WHERE id = :id
  AND status IN ('QUEUED', 'RETRYING')
  AND dispatched_at IS NULL
RETURNING *;
