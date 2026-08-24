# ADR-0002: Event Sourcing over Snapshotting

**Project:** Wyrd  
**Date:** 2026-08-19  
**Status:** Accepted

---

## Context

Wyrd's orchestrator (Skuld) must track the lifecycle state of every task in a running DAG — created, started, completed, or failed. Several state-management strategies were considered:

| Strategy | Description |
|----------|-------------|
| **Plain CRUD** | Mutable rows in Postgres; UPDATE in place |
| **Snapshots** | Periodic full state dump; restore from latest snapshot |
| **Event sourcing** | Append-only event log; current state derived by replay |
| **Hybrid** | Event log + periodic snapshot for fast startup |

Wyrd is a research engine whose primary output is the event stream itself: the sequence and timing of task lifecycle events *is* the data we want to analyse for critical-path research. Mutable state would discard this information on every write.

## Decision

Use **full event sourcing** against PostgreSQL (the Urðr layer — "what has become"). Every state transition is written as an immutable event row:

```
events(id, stream_id, type, payload JSONB, created_at TIMESTAMPTZ)
```

Current task state is a projection derived by replaying the event log for a given `stream_id`. Event schemas are versioned and validated in `packages/event-schemas` using Zod.

Snapshotting is explicitly deferred to Phase 3 if replay latency becomes a bottleneck at scale.

## Consequences

**Gains:**
- Full audit trail — every state transition is queryable
- Time-travel debugging: replay to any point in history for research reproducibility
- Decoupled read models: projections can be rebuilt without touching source events
- The event log is the primary research artefact (makespan analysis, critical path trace)

**Trade-offs accepted:**
- Read models (current DAG state) require a projection step — adds query complexity
- Storage grows unboundedly with event history (acceptable at research scale; compaction is Phase 3)
- Replay latency increases with event volume — mitigated by stream partitioning per workflow ID
