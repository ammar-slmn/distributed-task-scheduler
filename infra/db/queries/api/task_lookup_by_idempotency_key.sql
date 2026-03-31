SELECT *
FROM tasks
WHERE idempotency_key = :idempotency_key;
