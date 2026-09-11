# ADR-0009: Task Routing by Subject, Deduplication by Queue Group

**Project:** Wyrd
**Date:** 2026-09-10
**Status:** Accepted

---

## Context

The orchestrator published every task to a single subject, `wyrd.tasks`, and both
workers subscribed to it with a plain `nc.Subscribe`. Core NATS delivers a
subject to **every** interested subscriber, so every worker received every task.

That was invisible for as long as workers only logged what they received —
two log lines instead of one, and nobody was counting. ADR-0008 gave tasks a
`spec` and made them do real work, at which point the same bug meant **the same
task was executed once per running worker**. Start a TypeScript worker and a Go
worker and a `hash` task runs twice; start three replicas and it runs three
times. For a `sleep` that is wasted wall time; for anything with a side effect
it is a correctness failure.

The second, related problem: `workerHint` was decorative. It was validated,
persisted, and shipped over the wire, and then nothing read it. The polyglot
scheduling question — does routing I/O-bound work to TypeScript and CPU-bound
work to Go beat either pool alone? — cannot even be asked while every task goes
everywhere.

Options considered:

| Option | Verdict |
|---|---|
| One subject, all workers in one queue group | Fixes duplication; leaves `workerHint` unread and tasks land on an arbitrary runtime |
| Subject per pool, plain subscribe | Honours `workerHint`; replicas of a pool still duplicate every task |
| Orchestrator tracks live workers and addresses one directly | Rejected — turns the broker into a directory and the orchestrator into a load balancer, and needs presence tracking and failure detection nobody has built |
| JetStream durable consumers with explicit ack | Deferred — the right eventual answer, but a much larger change (see below) |
| **Subject per pool + queue group per pool** | **Accepted** |

## Decision

Route on the way out, deduplicate on the way in.

**Subjects** — the orchestrator publishes each task to the subject for its hint:

```
workerHint "node" → wyrd.tasks.node
workerHint "go"   → wyrd.tasks.go
workerHint "any"  → wyrd.tasks.any
```

**Subscriptions** — each worker subscribes to its own pool's subject plus the
shared `any` subject, and both subscriptions join a queue group:

| Subject | Queue group | Subscribers |
|---|---|---|
| `wyrd.tasks.node` | `wyrd.workers.node` | worker-node replicas |
| `wyrd.tasks.go` | `wyrd.workers.go` | worker-go replicas |
| `wyrd.tasks.any` | `wyrd.workers.any` | **both** runtimes |

NATS delivers a queue-group message to exactly one member, so a pool's replicas
share load instead of duplicating it.

`any` is the case worth dwelling on: both runtimes join the *same* group, so
exactly one worker **across both languages** takes the task. That is what "first
available" has to mean for it to be true, and it is why the group name is not
per-runtime.

The subject and queue-group strings live in `@wyrd/event-schemas`
(`src/subjects.ts`) because they are the same kind of artefact as the event
shapes — a language-neutral contract all three services must agree on exactly.
`apps/worker-go/cmd/worker/subjects.go` mirrors them by hand, and both test
suites pin the literals, because a drift here fails *silently*: a worker on a
subject nobody publishes to sits idle, and a worker in the wrong group goes back
to double-executing.

## Consequences

**Gains:**

- Each task is executed exactly once per delivery, and scaling a pool now adds
  throughput rather than duplicate work.
- `workerHint` does something. The scheduling comparison the project exists to
  run is now expressible: pin `sleep` to `node`, pin `hash` to `go`, measure.
- Pools scale independently — three Go workers and one TypeScript worker is a
  valid deployment, which is what the eventual ECS service definitions need.
- Drift between the TypeScript and Go transport constants is a test failure
  rather than a silent misroute.

**Trade-offs accepted:**

- **Delivery is still at-most-once.** A queue group picks one member and hands
  the message over with no ack; if that worker dies mid-task the task is simply
  gone. This is strictly *worse* for availability than the accidental
  duplication it replaces, where a second worker happened to also be running the
  task. Duplication is not a redundancy strategy, so that is the right trade —
  but it means the durability gap is now load-bearing rather than theoretical,
  and it is the argument for bringing JetStream forward. Deferred deliberately,
  not overlooked (ADR-0001, and the delivery note in the README).
- **No routing feedback.** Publishing to `wyrd.tasks.go` with no Go worker
  running drops the task on the floor, silently. There is no queue depth, no
  unroutable-subject alarm, and no way for the orchestrator to know a pool is
  empty. JetStream streams would retain the message until a consumer appeared;
  core NATS will not.
- **`workerHint` is a hard pin, not a preference.** A task marked `go` waits for
  a Go worker forever rather than falling back to an idle TypeScript one. Truer
  to the name than the previous behaviour, and wrong for a hint — a real
  scheduler would degrade to `any` after a timeout, which needs the results loop
  and a timeout mechanism first.
- **worker-node's concurrency changed from 1 to 2** as a side effect: it now
  awaits one task at a time *per subscription*, and it has two. Not a tuned
  choice, and pool sizing is a later measurable decision.
- **Two hand-maintained copies of the transport contract.** Tests catch drift;
  nothing prevents it. Code generation from a single source would, and is not
  worth it at three constants.
