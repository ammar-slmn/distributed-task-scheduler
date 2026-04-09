UPDATE tasks
SET dispatched_at = NOW()
WHERE id = :id
  AND status IN ('QUEUED', 'RETRYING')
  AND attempts < max_retries
  AND scheduled_time <= NOW()
  AND dispatched_at IS NOT NULL
  AND dispatched_at <= :cutoff
RETURNING id,
          task_type,
          correlation_id,
          dispatched_at;
