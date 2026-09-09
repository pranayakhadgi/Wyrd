# ADR-0007: Reference Implementation Before Distribution

**Project:** Wyrd
**Date:** 2026-09-08
**Status:** Accepted

---

## Context

Phase 1 produced a skeleton that works: DAG validation, critical-path analysis, an
append-only event store, NATS publishing, and two workers in two languages. What it
did not produce is a working *engine* — dependencies are not enforced at dispatch,
nothing is published back to `wyrd.results`, and the orchestrator holds no state
between requests.

Reviewing why, the gap turned out to be structural rather than incidental. The system
has events, a log, and a command side, but **no projection** — no function that folds
the event log into "the current state of workflow X". Every missing feature is a
symptom of that one absence:

| Missing feature | Why it is blocked |
|---|---|
| Dependency gating | Needs to ask "which tasks have satisfied dependencies?" — a question about state |
| `GET /workflows/:id` | Needs to replay events into a view |
| Results loop | Needs somewhere for a result to *land* and change something |
| Scheduling research | Needs execution history to measure |

So the next unit of work is not "add gating". It is: give the orchestrator a memory,
and make it a loop rather than a request handler.

That raises a second problem. Building that loop directly in `apps/orchestrator`
means learning event sourcing, dispatch scheduling, message-broker semantics,
delivery guarantees, and connection lifecycle management simultaneously, with a
Docker Compose stack in the way of every iteration. The concepts are individually
small; encountered together they are not.

## Decision

Build **Wyrd Zero** (`apps/wyrd-zero`) first: a dependency-free, single-file,
synchronous reference implementation of the engine's core loop.

- an array of events → stands in for Postgres
- a virtual clock, advanced by jumping to the next completion → stands in for real time
- a simulated dispatch round → stands in for NATS and the worker pool
- `replay` + `runnable` → the projection and the dispatch frontier

No network, no database, no containers, no async. Roughly 150 lines, fully
deterministic, with a test suite that specifies the expected execution log for a
chain, a diamond, a fan-out, an independent set, a cycle, and a dangling dependency.

The distributed implementation then proceeds as planned (task payloads →
`wyrd.results` → replay/read path → dependency gating → durable delivery), but each
of those stages becomes a *transport* problem against a scheduling model that is
already understood and already tested.

## Consequences

**Gains:**

- **A test oracle.** Real Wyrd is correct only if it produces the same execution
  order as Wyrd Zero for the same graph. That turns "does the distributed engine
  work?" from a judgement call into an assertion — the same differential-testing
  technique used to validate distributed systems against a simple sequential model.
- **One new concept at a time.** The scheduling loop is learned without infrastructure
  noise; the infrastructure is then added to a loop that already works.
- **A faster iteration loop.** `pnpm --filter @wyrd/wyrd-zero test` runs in
  milliseconds with nothing running in the background.
- **Executable documentation.** Wyrd Zero is the shortest honest answer to "what does
  this project actually do?"

**Trade-offs accepted:**

- Two implementations of the same scheduling logic now exist and can drift. Mitigated
  by treating Wyrd Zero as the specification: when they disagree, Wyrd Zero is right
  until an ADR says otherwise.
- The virtual clock assumes an unbounded worker pool — every runnable task starts
  immediately. Real Wyrd has finite workers, so their logs will diverge once pool
  limits matter. Adding a concurrency limit to Wyrd Zero is deferred until that
  becomes the question being asked.
- Wyrd Zero models neither failure nor retry. `TaskFailedEvent` and the failure
  semantics from Stage 6 will need it extended, or will need to be reasoned about
  in the distributed implementation directly.
- It is not shipped, deployed, or user-facing, and adds a package to the workspace
  that does nothing in production. This is accepted deliberately: the project is a
  research and learning exercise, and comprehension of the code is an explicit goal
  alongside the code existing.

## Alternatives considered

**Add dependency gating directly to the orchestrator.** Rejected — this is the highest
value change but it cannot come first. Gating requires knowing when a task finished,
and nothing currently reports that. It is blocked on the results loop regardless.

**Write the projection in the orchestrator and skip the reference implementation.**
Rejected on iteration cost and concept load, not on capability. The orchestrator
version needs Docker Compose healthy, a migration applied by hand, and a NATS
connection before a single line of scheduling logic can be exercised.

**Materialise a `task_state` projection table immediately.** Deferred. Pure replay on
every event is `O(events)` per event, which is irrelevant at research scale, and it
keeps the event-sourced derivation explicit rather than hiding it behind a table that
looks like ordinary mutable state. Materialisation is a well-understood optimisation
to apply when replay measurably hurts.
