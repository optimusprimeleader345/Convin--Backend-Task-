-- The events table only had a non-unique index on event_id, so nothing
-- stopped two concurrent deliveries of the same event from both being
-- inserted (see ingest.Service.Ingest -- the old check-then-insert race).
-- A unique constraint lets us dedup atomically with INSERT ... ON CONFLICT
-- instead of a separate SELECT-then-INSERT.
ALTER TABLE events ADD CONSTRAINT events_event_id_key UNIQUE (event_id);

-- Redundant now: the UNIQUE constraint above creates its own index.
DROP INDEX IF EXISTS idx_events_event_id;
