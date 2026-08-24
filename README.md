# wyrd

**Wyrd** (Old English: *fate*, *becoming*) is a research-grade distributed DAG execution engine. The name reflects the system's core nature: event-sourced, temporal, and deterministic — each workflow's outcome is woven from the thread of its events.

The system is modelled on the three Norns of Norse mythology who sit at the Well of Urðr and weave fate:

| Norn | Role in Wyrd |
|------|-------------|
| **Urðr** ("what has become") | PostgreSQL event store — the immutable record of everything that has happened |
| **Verðandi** ("what is becoming") | Worker nodes (TypeScript + Go) — actively executing tasks right now |
| **Skuld** ("what shall become") | Scheduler (node-cron + NATS JetStream) — dispatching future work |

You describe a job as a directed acyclic graph of tasks; wyrd schedules them across a pool of polyglot workers (TypeScript + Go), tracks event-sourced state through NATS JetStream, and surfaces live critical-path analysis in a React visualizer — all backed by Postgres and observable through Prometheus + Grafana. Every design decision is recorded as an ADR.

---

## Architecture

> _See `docs/architecture/norns-model.md` for the full Norns-themed component breakdown._

```
[ Client / CLI ]
      │  REST + WebSocket
      ▼
[ Orchestrator (TS/Express) ]  ──── Postgres / Urðr (event store + state)
      │
      │  NATS JetStream  (wyrd.tasks subject)
      ├──────────────────────► [ worker-node (TS) / Verðandi ]
      └──────────────────────► [ worker-go  (Go) / Verðandi ]
                                        │
                              results back via NATS
      │
      ▼
[ Visualizer (React) ]  ◄─── WebSocket push from Orchestrator
```

---

## Quickstart

### Prerequisites

- Node.js ≥ 22
- pnpm ≥ 11 (`npm i -g pnpm`)
- Go ≥ 1.22
- Docker Desktop (for Postgres + NATS)

### 1. Clone & install

```bash
git clone https://github.com/pranayakhadgi/wyrd.git
cd wyrd
pnpm install
```

### 2. Environment

```bash
cp .env.example .env
# Edit .env if you need non-default credentials
```

### 3. Start infrastructure

```bash
pnpm infra:up
# Brings up Postgres (5432) and NATS JetStream (4222/8222)
# Prometheus and Grafana are available but commented out — see infra/docker-compose.yml
```

### 4. Verify infra is healthy

```bash
docker compose -f infra/docker-compose.yml ps
# Both postgres and nats should show "healthy"
```

### 5. Run tests

```bash
pnpm test
```

### 6. Start the orchestrator in dev mode

```bash
pnpm --filter @wyrd/orchestrator dev
# GET http://localhost:3000/healthz       → { "status": "ok" }
# GET http://localhost:3000/healthz/db    → { "status": "ok", "services": { "db": "up" } }
# GET http://localhost:3000/healthz/nats  → { "status": "ok", "services": { "nats": "up" } }
```

### 7. Tear down infra

```bash
pnpm infra:down
```

---

## Monorepo layout

```
apps/
  orchestrator/   Central scheduling + REST/WS API (TypeScript)  — Skuld
  worker-node/    TypeScript NATS consumer worker                 — Verðandi
  worker-go/      Go NATS consumer worker                         — Verðandi
  visualizer/     React DAG visualizer
packages/
  shared-types/   Shared TS type definitions
  event-schemas/  Versioned NATS event schemas (Zod)              — Urðr contract
infra/
  docker-compose.yml
  terraform/      AWS infrastructure (Phase 3)
  prometheus/
  grafana/
docs/
  architecture/   norns-model.md and system design docs
  decisions/      Architecture Decision Records (ADRs)
  devlog/         Informal build log
  research-log/   Weekly research updates
```

---

## ADRs

See [`docs/decisions/`](docs/decisions/) — start with [ADR-0000 template](docs/decisions/0000-template.md).

## License

Private research project.
