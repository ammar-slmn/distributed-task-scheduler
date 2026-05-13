-- Preserve original API request scheduling intent separately from execution due time.
-- Existing rows remain NULL because request intent cannot be reconstructed reliably.

ALTER TABLE tasks
    ADD COLUMN requested_scheduled_time TIMESTAMPTZ;
