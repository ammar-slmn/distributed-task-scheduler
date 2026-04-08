SELECT t.*, 
       (t.scheduled_time <= NOW()) AS due_now,
       (t.lease_owner IS NOT NULL AND t.lease_expires_at IS NOT NULL AND t.lease_expires_at > NOW()) AS lease_active
FROM tasks t
WHERE t.id = :id;
