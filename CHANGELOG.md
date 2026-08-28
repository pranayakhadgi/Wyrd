# Changelog

All notable changes to **Wyrd** are documented here.

---

## [0.3.2] — 2026-08-27

### Docs
- Updated CHANGELOG to reflect latest patch

---

## [0.3.1] — 2026-08-26

### Fixed
- Declared missing production deps in `@wyrd/orchestrator`:
  `pg ^8.12.0`, `zod ^3.23.8` (both imported by new Phase 1 code but absent from package.json)
- Declared missing dev dep: `@types/pg ^8.11.6`
- Bumped `@wyrd/orchestrator` version to `0.2.0` to reflect Phase 1 additions

### Docs
- Added `docs/research-log/week-02.md` — week 02 log with in-progress items and open questions

---

## [0.3.0] — 2026-08-25

### Features
- `POST /workflows` — submit a DAG for execution; validates the task graph, runs critical-path analysis, and persists a `TaskCreatedEvent` per task to the Urðr event store
- `apps/orchestrator/src/dag/critical-path.ts` — O(V+E) longest-path DP over a topological sort; returns `{ path, totalDurationMs, earliestStart }` (implements ADR-0005)
- `apps/orchestrator/src/db/client.ts` — singleton `pg.Pool` wrapper with `query<T>()` and `closePool()` helpers

### Database
- `apps/orchestrator/src/db/migrations/001_create_events_table.sql` — Urðr event store table with JSONB payload column and three indexes (`workflow_id`, `task_id`, `event_type`)

### Tests
- 12 unit tests for `computeCriticalPath`: empty graph, single node, linear chain, diamond (equal/unequal branches), parallel chains, EST values, missing durations, wide fan-in, cycle detection, self-loop, unknown dependency

---

## [0.2.0] — 2026-08-24

### Refactor
- Renamed project from `skein` → `wyrd` across all package names, environment variables, CI workflow, and README

### Documentation
- Added `docs/architecture/norns-model.md` — full Norns-themed architecture breakdown (Urðr / Verðandi / Skuld)
- Filled in all six ADRs (0001–0006) with rationale, decision tables, and trade-off analysis

### Features
- `GET /healthz/db` — PostgreSQL readiness probe; returns `{ status, services: { db } }`
- `GET /healthz/nats` — NATS JetStream readiness probe; returns `{ status, services: { nats } }`
- Scaffolded `apps/worker-node` — TypeScript NATS consumer subscribing to `wyrd.tasks`
- Scaffolded `apps/worker-go` — Go NATS consumer subscribing to `wyrd.tasks`
- Added `packages/event-schemas` — Zod-validated event types (`TaskCreatedEvent`, `TaskStartedEvent`, `TaskCompletedEvent`, `TaskFailedEvent`) with discriminated union and `parseWyrdEvent` helper

### Infrastructure
- Updated `infra/docker-compose.yml` — renamed Postgres credentials to `wyrd`, confirmed NATS JetStream (`-js`) enabled, commented out Prometheus/Grafana with Phase 3 notes

---

## [0.1.0] — 2026-08-19

### Features
- Initial monorepo scaffold (`apps/`, `packages/`, `infra/`, `docs/`)
- Orchestrator Express app with `GET /healthz` endpoint and Vitest test
- Docker Compose stack: Postgres 16, NATS 2.10, Prometheus, Grafana
- GitHub Actions CI pipeline (lint / typecheck / test / build)
- ADR template and stubs (0000–0006)
