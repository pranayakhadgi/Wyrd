# ADR-0011: JetStream Streams, Durable Consumers and Idempotency Keys

**Project:** Wyrd
**Date:** 2026-11-13
**Status:** Proposed (draft, Verðandi / reliability). Not implemented.

---

## Context

All transport is core NATS (ADR-0009): at-most-once. Three consequences matter for
the first-launch demo and the research question:

1. A result published while the orchestrator is down is lost, so the workflow hangs
   forever after the restart. That is the exact moment the demo exists to show.
2. A task published to a pool with no worker running is dropped silently, with no
   queue depth anyone can see.
3. A worker that dies mid-task loses the task; nothing redelivers it.

ADR-0001 already chose JetStream with one `WYRD` stream on `WorkQueuePolicy`. That
sketch does not fit `wyrd.results`: a work-queue stream allows one consumer per
subject. The benchmark harness needs a second, independent reader of results so it
can count duplicates (Correctness criterion). Tasks and results also need different
retention. This ADR refines ADR-0001; it does not reverse it.

## Decision

Two file-backed streams, explicit-ack pull consumers, and an idempotency key
`workflowId:taskId:attempt` enforced at the receiver (Helland, "Life beyond
Distributed Transactions": dedupe where the effect lands).

### Streams (created idempotently by the orchestrator on start, `ensureStreams()`)

| Stream | Subjects | Retention | Storage | Limits | Duplicate window |
|---|---|---|---|---|---|
| `WYRD_TASKS` | `wyrd.tasks.>` | WorkQueue (a message is deleted once acked) | file | max_age 24h, discard old | 2 min |
| `WYRD_RESULTS` | `wyrd.results` | Limits (kept, so several consumers can read) | file | max_age 7d | 2 min |

Subjects are unchanged, so `subjects.ts` / `subjects.go` keep their strings. Only the
transport changes.

### Consumers (all durable, pull, `AckPolicy: explicit`)

| Durable name | Stream | Filter | Bound by | Replaces |
|---|---|---|---|---|
| `workers-node` | WYRD_TASKS | `wyrd.tasks.node` | every worker-node replica | queue group `wyrd.workers.node` |
| `workers-go` | WYRD_TASKS | `wyrd.tasks.go` | every worker-go replica | queue group `wyrd.workers.go` |
| `workers-any` | WYRD_TASKS | `wyrd.tasks.any` | replicas of **both** runtimes | queue group `wyrd.workers.any` |
| `orchestrator-results` | WYRD_RESULTS | `wyrd.results` | the orchestrator | nothing (no consumer exists today) |
| `bench-tap` (later) | WYRD_RESULTS | `wyrd.results` | benchmark harness | n/a |

Replicas that pull from one durable share its messages, just as a queue group does.
So ADR-0009's "exactly one worker per delivery, `any` spans both languages" carries
over unchanged. The filters do not overlap, which a WorkQueue stream requires.

Worker consumer settings: `AckWait 30s`. A worker running a longer task sends
`msg.working()` every 10s. `MaxDeliver 5`, `BackOff [1s, 5s, 15s, 30s]`.
`MaxAckPending` = per-replica concurrency × replicas. Concurrency is set with
`WORKER_CONCURRENCY`, and today's effective value of 2 is kept as the default.
After MaxDeliver the server raises a max-deliveries advisory. The orchestrator
listens for it and writes a `TaskFailedEvent` ("exceeded max deliveries"), so the
node turns red and does not hang.

Orchestrator consumer: `AckWait 30s`, `MaxDeliver -1` (results must never be dropped),
`BackOff [1s, 5s, 15s]`, `DeliverPolicy all`. A result is **acked only after its
Postgres transaction commits**. If the consumer handler fails, the message is nak'd
with a delay.

### Idempotency, in three layers

| Layer | Mechanism | Catches |
|---|---|---|
| Publish | `Nats-Msg-Id`: tasks `workflowId.taskId.attempt`, results `workflowId.taskId.attempt.<type>` | The orchestrator republishing the frontier after a restart, and a worker retrying a publish whose ack it lost, within the 2-min window |
| Worker (dedup record) | JetStream KV bucket `wyrd_task_results`, key `workflowId.taskId.attempt`, value = the outcome event, TTL 24h. Before executing, the worker checks it. On a hit it re-publishes the stored outcome and acks, without re-executing. On a miss it executes, then does `kv.create` (first writer wins), then publishes, then acks | Redelivery after a worker crashed *after* finishing, and duplicates outside the publish window |
| Event store (authoritative) | Migration `002`: a nullable `idempotency_key TEXT` column on `events`, plus a unique partial index `WHERE idempotency_key IS NOT NULL`. Results are appended with `INSERT … ON CONFLICT DO NOTHING`. Old rows keep NULL, so the table stays append-only and replay is untouched | Everything else. **At most one visible outcome per key, whatever the transport did** |

The result key is `workflowId:taskId:attempt:<eventType>`, so Started and Completed for
one attempt do not collide. `attempt` is a new **optional** field on
Started/Completed/Failed. It defaults to 1, which keeps the ADR-0008 replay rule. It
goes up only on an explicit orchestrator retry after `TaskFailedEvent`, never on a
JetStream redelivery. A redelivery is the *same* attempt: that is what makes it a
duplicate rather than a retry. The redelivery count (`msg.info.redeliveryCount`) goes
into the worker log and a counter, so duplicates are **reported** (Correctness
criterion), not just absorbed.

A worker that crashes *mid*-task leaves no KV record, so the redelivery runs the task
again. That is correct for the toy handlers (pure or idempotent). Side-effecting
handlers would need their own idempotency, which is out of scope and named here so
nobody assumes otherwise.

### Crash / restart path (the demo)

1. The orchestrator is killed. Workers keep running; results pile up in `WYRD_RESULTS`,
   and `orchestrator-results.num_pending` grows (visible in `/healthz/nats`).
2. On restart the orchestrator runs migrations, then `ensureStreams()`, then the
   projection replays from Postgres (Urðr, Agent 2).
3. The `orchestrator-results` consumer resumes from its ack floor. Each pending result
   is appended once (`ON CONFLICT`), folded into the projection, then acked.
4. Gating republishes the runnable frontier with the same msg-ids. Already-dispatched
   tasks are deduped by the server or by the worker KV.

### Visibility (operator UX)

`/healthz/nats` reports, per consumer, `num_pending` and `num_ack_pending`, and
reports `degraded` if a stream is missing. A task stuck on a pool with no worker
then shows up as a non-zero `workers-go.num_pending` instead of vanishing.

## Consequences

**Gains:** results survive orchestrator downtime, which is the demo's central claim.
An empty pool becomes a visible queue rather than a silent drop. There is exactly one
visible outcome per key in the log, enforced by Postgres and not by hope. Duplicates
are counted for the Correctness criterion. Subjects and queue-group semantics are
preserved.

**Trade-offs accepted:**
- More moving parts: two streams, four consumers, one KV bucket, the advisory listener.
  Mitigated by `ensureStreams()` being idempotent and run on every start, so the
  operator never provisions anything by hand.
- The NATS container needs a persistent store (`-sd /data` plus a compose volume).
  Without one, `docker compose restart nats` loses streams. Change this together
  with the implementation.
- The worker KV record and the Postgres unique index overlap. The index is the
  guarantee; the KV only saves re-execution. The KV can be dropped if it costs too
  much.
- `attempt` is a schema addition (optional field, TS + Go together, per the
  wyrd-event-schemas skill).
- The 2-minute duplicate window is a tuning guess. Longer windows cost server memory.

## Rejected

- **Single `WYRD` stream on WorkQueue (ADR-0001 as written):** no second results
  reader, so duplicates could not be counted.
- **Interest retention for results:** a consumer created late (the bench tap) would
  miss history.
- **Push consumers with deliver groups:** they work, but pull is the current
  recommendation for both client libraries and gives explicit flow control
  (`MaxAckPending`).
- **Workers write results to Postgres directly:** that couples Go to the schema and
  bypasses the single writer.
