# ADR-0008: Tasks Carry an Opaque `{ kind, input }` Spec

**Project:** Wyrd
**Date:** 2026-09-09
**Status:** Accepted

---

## Context

A `TaskCreatedEvent` described a task's name, dependencies, estimated duration,
and preferred worker — everything except what to actually run. Both workers
consumed messages, validated them against the shared schema, logged them, and
stopped, because there was nothing in the message to execute.

That blocked more than the workers. Every downstream stage needs tasks that take
real, observable time:

- **The results loop** needs something whose completion is worth reporting.
- **Dependency gating** needs a task that can be observed finishing.
- **The scheduling research** — does a mixed TypeScript/Go pool beat either
  alone? — needs workloads with genuinely different profiles. Comparing two
  runtimes on tasks that do nothing measures nothing.

So the question is how a task should describe its work, in a way that both a
TypeScript worker and a Go worker can honour from the same JSON.

Options considered:

| Option | Verdict |
|---|---|
| A closed enum of task types in the schema | Rejected — every new task type becomes a schema change plus a release of both workers |
| Arbitrary shell command / code in the payload | Rejected — remote code execution as a design feature, and unrunnable in a sandbox |
| Full per-kind validation in `@wyrd/event-schemas` | Rejected — the wire contract would have to know every task type in the system |
| Opaque `{ kind, input }`, validated by the handler | **Accepted** |

## Decision

Add `spec: { kind: string, input?: unknown }` to `TaskCreatedEvent`.

`kind` names a handler; `input` is whatever that handler needs. The shared schema
validates that `kind` is a non-empty string and stops there — `input` is
explicitly typed `unknown` and validated by the handler that consumes it. Each
worker keeps its own registry and refuses a `kind` it does not recognise.

Both workers register the same four toy kinds, deliberately mirrored so the same
task is executable by either:

| kind | Work | Why |
|---|---|---|
| `noop` | nothing | Exercises DAG topology without caring about the work |
| `echo` | returns its input | Proves a result travelled back at all |
| `sleep` | waits `input.ms` | I/O-bound — worker-node's hypothesised specialty |
| `hash` | SHA-256 of `input.text`, `input.rounds` times | CPU-bound — worker-go's |

Three rules that fall out of this and are load-bearing:

1. **`spec` is optional in the schema, defaulted at the API.** The event store is
   append-only, so `TaskCreatedEvent` rows written before this field existed are
   replayed forever and must never fail validation. `POST /workflows` defaults it
   to `{ kind: "noop" }` instead, so callers who only care about topology can
   still submit a graph.
2. **An unknown or missing `kind` is a failure, not a no-op.** Reporting success
   for work nobody performed would put a lie in the event log, and once
   dependency gating lands, that lie would unblock downstream tasks whose inputs
   were never produced.
3. **`hash` re-hashes the hex digest of the previous round**, not the raw bytes.
   Arbitrary, but it has to be identical in both languages or the two workers
   silently disagree for `rounds > 1`. Asserted on both sides.

## Consequences

**Gains:**

- New task types are a handler registration in one worker, not a schema change
  and a coordinated release.
- Tasks now take real, measurable time, which unblocks the results loop,
  dependency gating, and the scheduling comparison.
- The polyglot contract is tested rather than asserted: `hash` with `rounds > 1`
  produces the same digest in both workers, and both suites check it.
- `input` staying `unknown` keeps `@wyrd/event-schemas` ignorant of task types,
  which is what lets a third worker in a third language join without touching it.

**Trade-offs accepted:**

- **`input` is unvalidated at the boundary.** A malformed input is caught by the
  handler at execution time, not by the schema at submission time, so the caller
  finds out late. Per-kind schemas registered alongside handlers would fix this;
  deferred until the set of kinds is real rather than illustrative.
- **The registries can drift.** Nothing structurally forces worker-node and
  worker-go to implement the same kinds, or to agree on semantics. The `hash`
  equivalence test is the only guard, and it is a convention rather than a
  mechanism. A shared conformance suite run against both workers is the honest
  fix and is not built.
- **`workerHint` is still advisory and still ignored.** Both workers subscribe to
  the same subject with no queue group, so every worker receives every task and
  both will execute it. This was already true; giving tasks real work makes it
  visible, and it needs fixing when the results loop lands or the same task will
  be reported complete twice.
- **No timeout or cancellation.** A handler that hangs hangs its worker;
  worker-node awaits one task at a time, so a hung `sleep` stalls it entirely.
  Failure semantics are a later stage.
