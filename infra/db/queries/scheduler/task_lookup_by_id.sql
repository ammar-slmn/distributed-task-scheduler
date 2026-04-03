SELECT id, status, task_type, scheduled_time, dispatched_at, dead_reason, correlation_id
FROM tasks
WHERE id = :id;
