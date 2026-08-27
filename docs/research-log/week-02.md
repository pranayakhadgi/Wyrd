# Week 02 — 2026-08-24 through 2026-08-30

## Planned
- Complete Phase 1: Urðr event store wired end-to-end
- `POST /workflows` — DAG submission, critical-path analysis, event persistence
- DB migration: `events` table
- Fix undeclared deps in orchestrator (`pg`, `zod`, `@types/pg`)

## Done
- `packages/event-schemas` — Zod-validated event types live and tested (carried from week 01)
- `apps/orchestrator/src/db/client.ts` — singleton `pg.Pool` with `query<T>()` and `closePool()`
- `apps/orchestrator/src/db/migrations/001_create_events_table.sql` — append-only Urðr store
- `apps/orchestrator/src/dag/critical-path.ts` — O(V+E) topological DP (ADR-0005 implemented)
- `apps/orchestrator/src/dag/__tests__/critical-path.test.ts` — 12 unit tests, all passing
- `apps/orchestrator/src/routes/workflows.ts` — `POST /workflows` wired to Zod + critical path + Postgres
- Declared `pg ^8.12.0`, `zod ^3.23.8`, `@types/pg ^8.11.6` in orchestrator `package.json`

## In progress
- Phase 2 kickoff: NATS publish after event persistence in `POST /workflows`
- `GET /workflows/:id` — event replay endpoint

## Blockers / questions
- Need to run `001_create_events_table.sql` against the local Postgres before `POST /workflows` works end-to-end
- Should `estimatedDurationMs` be required? Currently optional + defaults to 0, making critical-path output meaningless for unestimated workflows. Options:
  1. Make it required (breaking for callers)
  2. Keep optional but return a `warning` field in the response when any task is missing it
  3. Add a separate `PUT /workflows/:id/estimates` endpoint later
  → Leaning toward option 2 — non-breaking and informative
