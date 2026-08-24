# The Norns Model — Wyrd Architecture

> _At the Well of Urðr, beneath Yggdrasil, three Norns weave the fate of all things. Wyrd takes its name from the Old English word for fate — and its architecture from the three weavers._

---

## Overview

Wyrd is an event-sourced distributed DAG execution engine. Its three core layers map directly onto the three Norns:

```
┌─────────────────────────────────────────────────────────────────┐
│                        SKULD  (shall become)                    │
│           Orchestrator · node-cron · NATS JetStream dispatcher  │
│         Schedules future work; dispatches to wyrd.tasks         │
└────────────────────────────┬────────────────────────────────────┘
                             │  NATS JetStream (wyrd.tasks)
          ┌──────────────────┴──────────────────┐
          ▼                                     ▼
┌──────────────────────┐             ┌──────────────────────┐
│  VERÐANDI (becoming) │             │  VERÐANDI (becoming) │
│   worker-node (TS)   │             │   worker-go   (Go)   │
│  Executes tasks now  │             │  Executes tasks now  │
└──────────┬───────────┘             └──────────┬───────────┘
           │  results via NATS                  │
           └──────────────────┬─────────────────┘
                              ▼
┌─────────────────────────────────────────────────────────────────┐
│                       URÐR   (has become)                       │
│                  PostgreSQL event store                         │
│      Immutable append-only log of every task lifecycle event    │
└─────────────────────────────────────────────────────────────────┘
```

---

## Urðr — What Has Become

**Component:** PostgreSQL (event store + read models)  
**Package contract:** `packages/event-schemas` (Zod-validated event types)

Urðr is the immutable record of everything that has already happened in the system. Every state transition is written as an event — never as a mutation. The current state of any workflow or task is derived by replaying the event log, never stored directly.

### Event types (see `packages/event-schemas/src/index.ts`)

| Event | Meaning |
|-------|---------|
| `TaskCreatedEvent` | A task was registered in the DAG |
| `TaskStartedEvent` | A worker claimed and began executing a task |
| `TaskCompletedEvent` | A worker finished a task successfully |
| `TaskFailedEvent` | A worker reported a terminal failure |

### Why append-only?

- Full audit trail for research reproducibility
- Time-travel debugging: replay events to any point in history
- Decoupled read models: projections can be rebuilt without touching source events
- See [ADR-0002](../decisions/0002-event-sourcing-over-snapshotting.md) for the full rationale

---

## Verðandi — What Is Becoming

**Components:** `apps/worker-node` (TypeScript), `apps/worker-go` (Go)

Verðandi represents the present moment of execution. Workers are stateless consumers: they subscribe to the `wyrd.tasks` NATS subject, execute a task, and emit a result event back through NATS. The orchestrator picks up the result event and writes it to Urðr (PostgreSQL).

### Worker contract

Both workers implement the same behavioral interface over NATS:

1. Subscribe to `wyrd.tasks`
2. Receive a `TaskCreatedEvent` payload (JSON)
3. Execute the task
4. Publish a `TaskCompletedEvent` or `TaskFailedEvent` to `wyrd.results`

### Why two languages?

TypeScript workers handle I/O-bound tasks (API calls, file operations). Go workers handle CPU-bound tasks (data transformation, compression). Running both is the research hypothesis: polyglot worker pools can optimize makespan on mixed workloads. See [ADR-0003](../decisions/0003-polyglot-workers-ts-and-go.md).

---

## Skuld — What Shall Become

**Component:** `apps/orchestrator` (TypeScript/Express + node-cron + NATS publisher)

Skuld is the scheduler — the component responsible for deciding what happens next. Given a DAG of tasks with dependency edges, Skuld:

1. Computes the critical path using longest-path (topological DP) — see [ADR-0005](../decisions/0005-dag-longest-path-for-critical-path.md)
2. Identifies tasks whose dependencies are all satisfied (ready tasks)
3. Publishes ready tasks to `wyrd.tasks` via NATS JetStream
4. Listens for result events and updates the DAG state
5. Runs periodic reconciliation via node-cron to catch stalled tasks

### Health endpoints

The orchestrator exposes three health endpoints for observability:

| Endpoint | Checks | Response |
|----------|--------|----------|
| `GET /healthz` | Process liveness | `{ "status": "ok" }` |
| `GET /healthz/db` | PostgreSQL connectivity | `{ "status": "ok", "services": { "db": "up" } }` |
| `GET /healthz/nats` | NATS JetStream connectivity | `{ "status": "ok", "services": { "nats": "up" } }` |

---

## NATS JetStream — The Loom

NATS JetStream is the message fabric connecting all three Norns. It provides:

- **At-least-once delivery** for task dispatch (Skuld → Verðandi)
- **Persistent streams** so in-flight tasks survive orchestrator restarts
- **Key-Value store** (future) for distributed task state cache
- **Single binary** with no external coordination — trivial local dev

See [ADR-0001](../decisions/0001-event-bus-nats-over-kafka.md) for the full NATS vs. Kafka evaluation.

---

## Data flow: full lifecycle of one task

```
1.  Client submits DAG via POST /workflows
2.  Orchestrator (Skuld) persists a TaskCreatedEvent → PostgreSQL (Urðr)
3.  Skuld identifies task as ready; publishes to wyrd.tasks via NATS
4.  worker-node or worker-go (Verðandi) consumes the message
5.  Worker executes; publishes TaskCompletedEvent to wyrd.results
6.  Orchestrator consumes wyrd.results; writes event → PostgreSQL (Urðr)
7.  Skuld re-evaluates DAG; unlocks any newly-ready downstream tasks
8.  Visualizer receives live updates via WebSocket push from Orchestrator
```

---

## Phase roadmap

| Phase | Norns layer | Status |
|-------|-------------|--------|
| 0 — Scaffold | All | ✅ Done |
| 1 — Core event loop | Urðr + Skuld | 🔄 In progress |
| 2 — Polyglot workers | Verðandi | 🔄 In progress |
| 3 — Observability | All | 📋 Planned (Prometheus + Grafana) |
| 4 — Cloud deploy | All | 📋 Planned (Terraform + AWS) |
