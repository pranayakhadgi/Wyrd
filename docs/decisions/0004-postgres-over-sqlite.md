# ADR-0004: Postgres over SQLite

**Project:** Wyrd  
**Date:** 2026-08-19  
**Status:** Accepted. Amended 2026-11-13 (migration tooling; see the Amendment section at the end)

---

## Context

Wyrd's Urðr layer (the event store) needs a durable, queryable database. Given that the system is a research prototype that runs locally via Docker Compose, a lightweight embedded option like SQLite was a natural first consideration.

| Criterion | PostgreSQL 16 | SQLite |
|-----------|--------------|--------|
| Concurrent writers | Full MVCC — many writers safely | WAL mode supports one writer; serialised |
| Local dev setup | `docker compose up postgres` | Zero-dependency embedded file |
| JSONB / indexing | Native JSONB type + GIN index | JSON stored as text; limited indexing |
| LISTEN/NOTIFY | Yes — future use for live push | No |
| Extensions | `pgcrypto`, `uuid-ossp`, etc. | Limited |
| Migration tooling | `node-postgres` + `pg-migrate` / Drizzle | `better-sqlite3` |

The decisive factor is concurrent writes. Wyrd's worker pool (Verðandi) emits result events in parallel. Under sustained load, SQLite's single-writer WAL limit would serialise all worker result writes, creating a throughput bottleneck at the exact layer the research is measuring (worker concurrency).

## Decision

Use **PostgreSQL 16-alpine** as the sole persistent store for Wyrd. The connection string is configurable via `DATABASE_URL` in `.env`. In local dev, Postgres runs as a Docker Compose service with credentials `wyrd`/`wyrd_dev`/`wyrd` (user/password/db). Migrations will be managed by Drizzle ORM (Phase 1).

## Consequences

**Gains:**
- Concurrent writes from the full worker pool without serialisation
- JSONB event payload storage with GIN indexes for fast payload queries
- LISTEN/NOTIFY available for future live-push of workflow state to the visualizer
- Production-representative setup from day one of development

**Trade-offs accepted:**
- Requires Docker in dev (no zero-dependency embedded option)
- Slightly heavier local setup; mitigated by `pnpm infra:up` one-liner
- Postgres in Docker adds ~300ms to cold-start time in CI — acceptable given 15 min timeout

---

## Amendment (2026-11-13): hand-written migration runner instead of Drizzle

**Status:** Proposed (draft by Verðandi / reliability; needs the student's sign-off)

The Decision above says migrations "will be managed by Drizzle ORM (Phase 1)".
They are managed instead by a small runner in
`apps/orchestrator/src/db/migrate.ts`. The Postgres decision itself is unchanged.

**Why not Drizzle:**
- The schema is one append-only `events` table (ADR-0002), and its migrations are
  already plain SQL. Drizzle's value is generating SQL from a TypeScript schema
  and a typed query builder, and the orchestrator uses neither: queries are
  hand-written `pg` calls.
- Adopting Drizzle's migration format would mean rewriting or re-registering
  `001_create_events_table.sql`. The project rule is that a merged migration is
  never edited.
- It would add a dependency and a second schema language for one table, in the
  week the demo needs the setup to be boring.

**What the runner guarantees** (pinned by `src/__tests__/migrate.test.ts`, and
verified against a live Postgres 16):
- Files named `NNN_snake_case.sql` are applied in numeric order. Each one is
  recorded in `schema_migrations(version, name, checksum, applied_at)`.
- It runs automatically on orchestrator start (`MIGRATE_ON_START=false` opts out)
  and via `pnpm db:migrate`. The orchestrator refuses to start if migration fails.
- A session advisory lock serialises concurrent runners.
- A plain file runs in one transaction together with its ledger row. A file with
  its own `BEGIN/COMMIT` (only 001) runs as written and must be idempotent.
- The runner stops, naming the file, if an applied file was edited (checksum
  mismatch; comment-only edits are ignored), an applied file is missing, two files
  share a number, or a new file is numbered below one already applied.

**Trade-offs accepted:** we maintain about 150 lines ourselves. There are no down
migrations and no schema diffing. Neither is wanted for an append-only log.
Reversible: the `schema_migrations` ledger is the only state the runner owns, so
switching to Drizzle or node-pg-migrate later means importing that table.
