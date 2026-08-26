# Week 01 — 2026-08-17 through 2026-08-23

## Planned
- Phase 1 setup: repo scaffold, toolchain, CI, ADRs 0001–0006

## Done
- Monorepo scaffold: `apps/`, `packages/`, `infra/`, `docs/` with Turborepo + pnpm
- TypeScript + ESLint + Prettier config across all packages
- GitHub Actions CI pipeline (lint / typecheck / test / build)
- Docker Compose stack: Postgres 16, NATS 2.10 JetStream (`-js` flag), Prometheus/Grafana stubs
- `GET /healthz`, `GET /healthz/db`, `GET /healthz/nats` on the orchestrator
- All six ADRs (0001–0006) written with rationale, decision tables, and trade-off analysis:
  - 0001: NATS JetStream over Kafka
  - 0002: Event sourcing over snapshotting
  - 0003: Polyglot workers (TS + Go)
  - 0004: Postgres over SQLite
  - 0005: DAG longest-path for critical path
  - 0006: Terraform + AWS for infra
- `packages/event-schemas` — Zod schemas for `TaskCreated/Started/Completed/FailedEvent` + `parseWyrdEvent` helper
- `apps/worker-node` scaffold — TS NATS consumer on `wyrd.tasks`
- `apps/worker-go` scaffold — Go NATS consumer on `wyrd.tasks`
- Renamed project from `skein` → `wyrd` (v0.2.0)

## Week 02 carry-over (2026-08-25)
- `apps/orchestrator/src/db/client.ts` — pg Pool singleton
- `apps/orchestrator/src/db/migrations/001_create_events_table.sql` — Urðr event store schema
- `apps/orchestrator/src/dag/critical-path.ts` — topological DP (ADR-0005 implementation)
- `apps/orchestrator/src/routes/workflows.ts` — `POST /workflows` with Zod validation + event persistence
- 12 critical-path unit tests

## Blockers / questions
- Need to decide: should `estimatedDurationMs` be required on task submission, or remain optional with a warning?
  Current: optional, defaults to 0. The critical path is meaningless with all-zero durations.
- NATS JetStream stream creation (`WYRD` stream) needs to be done on orchestrator startup —
  add an `initNats()` call in `index.ts` before the server starts listening.

