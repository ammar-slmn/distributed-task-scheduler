SELECT t.id,
       t.status,
       t.task_type,
       t.attempts,
       t.max_retries,
       t.scheduled_time,
       t.lease_owner,
       t.lease_expires_at,
       t.heartbeat_at,
       t.last_error,
       t.dead_reason,
       t.correlation_id,
       t.dead_side_effects_pending_at,
       t.created_at,
       t.finished_at,
       (t.scheduled_time <= NOW()) AS due_now
FROM tasks t
WHERE t.status IN ('QUEUED', 'RETRYING')
  AND t.attempts >= t.max_retries
  AND (t.lease_owner IS NULL OR t.lease_expires_at IS NULL OR t.lease_expires_at <= NOW())
ORDER BY t.updated_at ASC, t.id ASC
LIMIT :batch_size;
