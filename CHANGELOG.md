# Changelog

All notable changes to **Wyrd** are documented here.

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
