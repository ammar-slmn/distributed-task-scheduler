-- Preserve original API request scheduling intent separately from execution due time.
-- Historical rows are intentionally not backfilled because this repository is still in
-- local MVP development and exact request intent cannot be reconstructed reliably.
-- Apply this migration on a clean database for strict replay semantics.

ALTER TABLE tasks
    ADD COLUMN requested_scheduled_time TIMESTAMPTZ;
