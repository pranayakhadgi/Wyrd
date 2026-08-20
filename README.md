# skein

**skein** is a research-grade distributed DAG execution engine. You describe a job as a directed acyclic graph of tasks; skein schedules them across a pool of polyglot workers (TypeScript + Go), tracks event-sourced state through NATS JetStream, and surfaces live critical-path analysis back to you in a React visualizer — all backed by Postgres and observable through Prometheus + Grafana. The goal is to explore how critical-path scheduling, event sourcing, and polyglot worker pools interact at small-to-medium scale, with every design decision recorded as an ADR.

---

## Architecture

> _Diagram coming soon — see `docs/decisions/` for the reasoning behind each component choice._

```
[ Client / CLI ]
      │  REST + WebSocket
      ▼
[ Orchestrator (TS/Express) ]  ──── Postgres (event store + state)
      │
      │  NATS JetStream
      ├──────────────────────► [ worker-node (TS) ]
      └──────────────────────► [ worker-go  (Go)  ]
                                        │
                              results back via NATS
      │
      ▼
[ Visualizer (React) ]  ◄─── WebSocket push from Orchestrator
```

---

## Quickstart

### Prerequisites

- Node.js ≥ 20
- pnpm ≥ 9 (`npm i -g pnpm`)
- Go ≥ 1.22
- Docker Desktop (for Postgres + NATS)

### 1. Clone & install

```bash
git clone https://github.com/pranayakhadgi/skein.git
cd skein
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
# Brings up Postgres (5432), NATS (4222/8222), Prometheus (9090), Grafana (3001)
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
pnpm --filter orchestrator dev
# GET http://localhost:3000/healthz → { status: "ok" }
```

### 7. Tear down infra

```bash
pnpm infra:down
```

---

## Monorepo layout

```
apps/
  orchestrator/   Central scheduling + REST/WS API (TypeScript)
  worker-node/    TypeScript worker agent
  worker-go/      Go worker agent
  visualizer/     React DAG visualizer
packages/
  shared-types/   Shared TS type definitions
  event-schemas/  Versioned NATS event schemas (Zod)
infra/
  docker-compose.yml
  terraform/      AWS infrastructure (future)
  prometheus/
  grafana/
docs/
  decisions/      Architecture Decision Records (ADRs)
  devlog/         Informal build log
  research-log/   Weekly research updates for professor review
```

---

## ADRs

See [`docs/decisions/`](docs/decisions/) — start with [ADR-0000 template](docs/decisions/0000-template.md).

## License

Private research project.
