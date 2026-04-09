SELECT t.id,
       t.task_type,
       t.correlation_id,
       t.dispatched_at
FROM tasks t
WHERE t.status IN ('QUEUED', 'RETRYING')
  AND t.attempts < t.max_retries
  AND t.scheduled_time <= NOW()
  AND t.dispatched_at IS NOT NULL
  AND t.dispatched_at <= :cutoff
ORDER BY t.dispatched_at ASC, t.id ASC
LIMIT :batch_size;
