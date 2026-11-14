# ADR-0012: No TaskDispatchedEvent — Dispatch Is Derived, Recovery Republishes the Frontier

**Date:** 2026-11-13
**Status:** Proposed

Relates to: ADR-0002 (event sourcing), ADR-0007 (Wyrd Zero), ADR-0008 (replay rule for old events),
ADR-0010 (demo scope), ADR-0011 (JetStream, idempotency keys).

---

## Context

With dependency gating, "created" and "sent to a worker" stop being the same moment. The engine owner
proposed a new `TaskDispatchedEvent {workflowId, taskId, occurredAt, subject}`, written before each
publish, so that replay after a crash can tell "never sent" apart from "sent, no result yet".

The question that matters is what the restarted orchestrator *does* in each case. With
`WYRD_TASKS` as a durable work-queue stream and the three idempotency layers of ADR-0011
(publish `Nats-Msg-Id`, worker KV record, unique `events.idempotency_key`), the answer is the same in
both cases: publish the task again and let deduplication absorb the copy.

The event also introduces a trap. The orchestrator writes `TaskDispatchedEvent`, then publishes. If it is
killed between the two, the log says "dispatched" for a message that never reached NATS. A recovery
routine that trusts the log will wait for a result that never comes, and the workflow hangs. On the
demo, the kill is deliberately timed to land mid-dispatch, so this window is the one most likely to be
hit, and the symptom (a node that stays "dispatched" forever) is a silent failure.

So the event is either trusted (and can hang the demo) or not trusted (and then recovery republishes
anyway, and the event changes nothing about behaviour).

## Decision

**Do not add `TaskDispatchedEvent` in Phase 1. "Dispatched" is an in-memory annotation, not a fact in
the log. On every start the orchestrator republishes every task that is runnable and has no
`TaskStartedEvent`, `TaskCompletedEvent` or `TaskFailedEvent`, using the deterministic
`Nats-Msg-Id = workflowId.taskId.attempt`.**

Rules:

1. The projection (pure fold of the `events` table) knows four task states: `pending` (deps not done),
   `ready` (deps done, no result event), `running` (Started seen), `done` / `failed` (terminal, D-5 of
   the engine log: a late Started cannot move a terminal task back).
2. The engine keeps an in-memory `Set<taskKey>` of tasks published by *this process*, so a task is not
   republished on every later completion during normal running. The set starts empty after a restart;
   that emptiness is what makes recovery republish the frontier. It is never persisted.
3. Recovery and normal gating use the same code path: `dispatchReady(workflowId)` publishes every
   `ready` task not in the set. There is no separate recovery branch to test.
4. `attempt` is `1` until retries exist. It is computed by one helper (`idempotencyKey()`), not put on
   the wire in Phase 1; adding the optional field waits until a retry policy needs it (same
   reversibility argument as this ADR).
5. The viewer and `GET /workflows/:id` show `ready` as "waiting for a worker". Combined with
   `num_pending` per consumer in `/healthz/nats` (ADR-0011), an empty pool is visible, which was the
   observability argument for the event.

UX trade-off check (skill: `SKILL_ux_tradeoff_critic.md`):
- Friction: event option adds one event type, a Go-side constant, a migration-free but permanent new row
  type, and a second recovery branch. Derived option adds one in-memory set.
- Failure visibility: event option can show a node "dispatched" forever after an ill-timed crash
  (silent hang). Derived option shows "ready / waiting for worker" plus a queue depth.
- Correctness cost: neither weakens a guarantee; one visible outcome is enforced by the unique index in
  both. Derived option produces more duplicate *deliveries* after long outages (> 2 min dedupe window);
  these are absorbed by the worker KV and the index, and counted for the Correctness criterion.
- Reversibility: adding an event type later is additive and cheap; removing one after rows exist is
  impossible (append-only, replayed forever). Choose the reversible side.
- Demo risk: derived option has one recovery path, identical to normal gating, exercised by every run.

## Consequences

**Gains:**
- Recovery cannot hang on a lie in the log; it is the normal dispatch path run once at boot.
- No event-schema change in the crunch weeks; old and new logs replay identically.
- Engine and transport owners share a smaller contract (`TaskPublisher.publishTask` only).

**Trade-offs accepted:**
- The log does not record when a task was handed to NATS, so queue wait (dispatch → Started) cannot be
  measured from Postgres. Ready time (last dependency's `TaskCompletedEvent`) → Started is measured
  instead; it includes orchestrator reaction time, which is honest for the observability question.
- After an outage longer than the `Nats-Msg-Id` window, a task waiting in `WYRD_TASKS` can be queued
  twice. The worker KV record prevents re-execution; if a worker crashes between executing and writing
  the KV, a second execution is possible and is visible as a duplicate (never as two outcomes).
- Revisit after M10 if the paper needs queue-wait latency. If so, add `TaskDispatchedEvent` as a
  **record-only** event that recovery never reads to decide what to publish.
