-- ============================================================
-- Migration 001: create events table (Urðr — the event store)
-- ============================================================
-- The events table is the append-only backbone of the Wyrd
-- event store. Every state transition in the system (task
-- created, started, completed, failed) is written here as an
-- immutable row. Current state is derived by replaying events,
-- never stored directly.
--
-- Applied automatically by the migration runner (src/db/migrate.ts) on
-- orchestrator start, or: pnpm --filter @wyrd/orchestrator migrate
-- (Header corrected after merge; comment-only edits do not change the
-- runner's checksum, so an already-migrated database is unaffected.)
-- ============================================================

-- Use a transaction so the migration is atomic
BEGIN;

-- ── events ──────────────────────────────────────────────────────────────────

CREATE TABLE IF NOT EXISTS events (
  -- Surrogate key — monotonically increasing within Postgres
  id            BIGSERIAL     PRIMARY KEY,

  -- Logical event identity
  event_type    TEXT          NOT NULL,   -- e.g. "TaskCreatedEvent"
  workflow_id   TEXT          NOT NULL,
  task_id       TEXT          NOT NULL,

  -- Full event payload as JSONB — lets us evolve the schema without
  -- adding columns; the Zod schemas in packages/event-schemas are the
  -- canonical contract for the shape of this blob.
  payload       JSONB         NOT NULL,

  -- When the event was recorded in the store (server clock)
  -- Compare to payload->>'occurredAt' (worker/client clock) for drift analysis.
  recorded_at   TIMESTAMPTZ   NOT NULL DEFAULT now()
);

-- ── Indexes ──────────────────────────────────────────────────────────────────

-- Most read patterns replay all events for a given workflow
CREATE INDEX IF NOT EXISTS events_workflow_id_idx
  ON events (workflow_id, id ASC);

-- Secondary: look up all events for a specific task
CREATE INDEX IF NOT EXISTS events_task_id_idx
  ON events (task_id, id ASC);

-- Quick count / filter by event type (e.g. all TaskFailedEvent rows)
CREATE INDEX IF NOT EXISTS events_event_type_idx
  ON events (event_type);

-- ── Comment ───────────────────────────────────────────────────────────────────

COMMENT ON TABLE events IS
  'Urðr — immutable append-only event store. '
  'All workflow and task state changes are written here. '
  'Never UPDATE or DELETE rows from this table.';

COMMIT;
