/**
 * The outbound half of the loop — building and publishing task outcomes.
 *
 * Workers are the only writers of TaskStartedEvent, TaskCompletedEvent and
 * TaskFailedEvent. Each one is a fact about work this process performed, so the
 * builders below are the only place those events are constructed: a second
 * hand-rolled object literal somewhere in the consume loop is exactly how a
 * field drifts out of the contract.
 *
 * Nothing consumes `wyrd.results` yet. Publishing into a subject with no
 * subscriber is a no-op under core NATS, which is fine — the orchestrator's
 * subscription, the projection that folds these back into workflow state, and
 * the dependency gating that reads it are the next stage. This side has to
 * exist first regardless, because a projection cannot be written against events
 * nobody emits.
 *
 * Every event is validated against the shared schema *before* it goes on the
 * wire. The worker already refuses malformed inbound messages; refusing to
 * publish a malformed outbound one keeps the contract enforced at both ends,
 * and turns a schema drift into a loud local failure rather than a parse error
 * in a different process.
 */
import type { NatsConnection } from "nats";
import { StringCodec } from "nats";
import {
  RESULTS_SUBJECT,
  TaskCompletedEventSchema,
  TaskFailedEventSchema,
  TaskStartedEventSchema,
  type TaskCompletedEvent,
  type TaskFailedEvent,
  type TaskStartedEvent,
} from "@wyrd/event-schemas";

/** Identity of the event's author, carried on every result event. */
export interface WorkerIdentity {
  /** Which process — unique per replica, e.g. "worker-node-4821" */
  workerId: string;
  /** Which runtime — the pool this process belongs to */
  workerType: "node" | "go";
}

/** The task a result refers to. */
export interface TaskRef {
  workflowId: string;
  taskId: string;
}

/**
 * Wall-clock time of the event, ISO-8601 with a `Z` suffix.
 *
 * This is the timestamp the worker observed, not the one the orchestrator
 * receives — the two differ by network latency, and when durable delivery
 * arrives they will differ by a great deal more on a redelivery. The event
 * records when the work happened; the log records when it was heard about.
 */
function now(): string {
  return new Date().toISOString();
}

// ── Builders ─────────────────────────────────────────────────────────────────

/** Emitted when this worker claims a task, before the handler runs. */
export function taskStarted(
  ref: TaskRef,
  identity: WorkerIdentity
): TaskStartedEvent {
  return TaskStartedEventSchema.parse({
    type: "TaskStartedEvent",
    occurredAt: now(),
    workflowId: ref.workflowId,
    taskId: ref.taskId,
    workerId: identity.workerId,
    workerType: identity.workerType,
  });
}

/**
 * Emitted when a handler returned normally.
 *
 * `durationMs` measures the handler alone, not the time the message spent
 * queued — it is a claim about how long the work took, and Phase 3 compares
 * those numbers across pools. It is floored at zero because a handler that
 * finishes inside the clock's resolution must not report a negative duration
 * the schema would reject.
 */
export function taskCompleted(
  ref: TaskRef,
  identity: WorkerIdentity,
  durationMs: number,
  result: unknown
): TaskCompletedEvent {
  return TaskCompletedEventSchema.parse({
    type: "TaskCompletedEvent",
    occurredAt: now(),
    workflowId: ref.workflowId,
    taskId: ref.taskId,
    workerId: identity.workerId,
    durationMs: Math.max(0, Math.round(durationMs)),
    result,
  });
}

/**
 * Emitted when a task cannot be completed: the handler threw, or the task was
 * unexecutable in the first place.
 *
 * `retryCount` is 0 for now and will stay 0 until retries exist. It is carried
 * anyway so the consumer reads the field rather than inferring its absence.
 */
export function taskFailed(
  ref: TaskRef,
  identity: WorkerIdentity,
  errorMessage: string,
  retryCount = 0
): TaskFailedEvent {
  return TaskFailedEventSchema.parse({
    type: "TaskFailedEvent",
    occurredAt: now(),
    workflowId: ref.workflowId,
    taskId: ref.taskId,
    workerId: identity.workerId,
    errorMessage,
    retryCount,
  });
}

// ── Publishing ───────────────────────────────────────────────────────────────

/**
 * Publishes one result event. Never throws.
 *
 * A failed publish must not take down the subscription loop: the task itself
 * already ran, and losing the report of it is a smaller problem than refusing
 * every task that follows. It is still a real loss — under core NATS the event
 * is simply gone — which is one more thing durable delivery has to fix.
 */
export type PublishResult = (
  event: TaskStartedEvent | TaskCompletedEvent | TaskFailedEvent
) => void;

/** The minimum of NatsConnection this module needs, so tests can supply a fake. */
export type ResultsTransport = Pick<NatsConnection, "publish">;

export function createResultPublisher(nc: ResultsTransport): PublishResult {
  const sc = StringCodec();

  return (event) => {
    try {
      nc.publish(RESULTS_SUBJECT, sc.encode(JSON.stringify(event)));
    } catch (err) {
      const message = err instanceof Error ? err.message : String(err);
      console.error(
        `[worker-node] failed to publish ${event.type} for ` +
          `${event.workflowId}/${event.taskId} — ${message}`
      );
    }
  };
}
