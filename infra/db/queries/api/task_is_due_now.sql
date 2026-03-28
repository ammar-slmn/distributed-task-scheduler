SELECT scheduled_time <= NOW() AS due_now
FROM tasks
WHERE id = :id;
