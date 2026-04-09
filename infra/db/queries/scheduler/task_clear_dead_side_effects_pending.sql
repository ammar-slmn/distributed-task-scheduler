UPDATE tasks
SET dead_side_effects_pending_at = NULL
WHERE id = :id
  AND status = 'DEAD'
  AND dead_reason = :dead_reason
  AND dead_side_effects_pending_at IS NOT NULL;
