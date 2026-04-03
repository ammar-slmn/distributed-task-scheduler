SELECT id, status, task_type, scheduled_time, dispatched_at, correlation_id
FROM tasks
WHERE id = :id;
