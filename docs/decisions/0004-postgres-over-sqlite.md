# ADR-0004: Postgres over SQLite

**Project:** Wyrd  
**Date:** 2026-08-19  
**Status:** Accepted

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
