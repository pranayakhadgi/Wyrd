# ADR-0003: Polyglot Workers — TypeScript and Go

**Project:** Wyrd  
**Date:** 2026-08-19  
**Status:** Accepted

---

## Context

The Verðandi layer of Wyrd (the "what is becoming" worker pool) needs to execute heterogeneous tasks. The research hypothesis is:

> _A mixed worker pool — I/O-bound tasks on TypeScript workers, CPU-bound tasks on Go workers — achieves lower makespan on mixed DAGs than a homogeneous pool of either language alone._

Testing this hypothesis requires both a TypeScript worker and a Go worker that share a common task contract over NATS, allowing the orchestrator to route tasks to the appropriate worker type.

Languages considered: TypeScript (Node.js), Go, Python, Rust.

TypeScript was chosen as the I/O worker because:
- Shares the monorepo toolchain (pnpm, Turbo, Vitest)
- Event-loop model is naturally suited to I/O-bound workloads
- Shares `packages/event-schemas` types directly

Go was chosen as the CPU worker because:
- Goroutine concurrency model suits parallel CPU-bound tasks
- Single binary, minimal runtime, fast startup
- Official `nats.go` client is well-maintained
- Statically typed — enforces the NATS message contract at compile time

## Decision

Maintain **two worker implementations** in the monorepo:

| Worker | Path | Language | Task type | NATS subject |
|--------|------|----------|-----------|--------------|
| worker-node | `apps/worker-node` | TypeScript (Node.js) | I/O-bound | `wyrd.tasks` |
| worker-go | `apps/worker-go` | Go 1.22+ | CPU-bound | `wyrd.tasks` |

Both subscribe to `wyrd.tasks`, decode the task payload (JSON matching `TaskCreatedEvent`), execute, and publish to `wyrd.results`. The task payload includes a `workerHint` field (`"node"` | `"go"` | `"any"`) that the orchestrator uses for routing.

## Consequences

**Gains:**
- Enables the polyglot performance research comparison
- Go worker provides a natural performance baseline for CPU-bound tasks
- Shared NATS contract enforced via Zod (TS) and JSON struct tags (Go)

**Trade-offs accepted:**
- Two separate build pipelines (pnpm/tsc for TS, `go build` for Go) — managed by Turbo
- Schema evolution must be kept in sync across two type systems
- CI matrix must test both workers; adds ~2 min to pipeline
- Operational complexity: two runtimes in the Docker Compose stack (future Phase 2)
