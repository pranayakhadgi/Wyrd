/**
 * The outbound half of the loop — building and publishing task outcomes.
 *
 * Workers are the only writers of TaskStartedEvent, TaskCompletedEvent and
 * TaskFailedEvent. Each one is a fact about work this process performed, so the
 * builders below are the only place those events are constructed: a second
 * hand-rolled object literal somewhere in the consume loop is exactly how a
 * field drifts out of the contract.
 *
 * Results are published to the WYRD_RESULTS JetStream stream (ADR-0011), which
 * the orchestrator provisions on start and reads through a durable consumer,
 * so a result published while the orchestrator is down waits in the stream.
 *
 * Every event is validated against the shared schema *before* it goes on the
 * wire. The worker already refuses malformed inbound messages; refusing to
 * publish a malformed outbound one keeps the contract enforced at both ends,
 * and turns a schema drift into a loud local failure rather than a parse error
 * in a different process.
 */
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
  identity: WorkerIdentity,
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
  result: unknown,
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
  retryCount = 0,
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
 * Publishes one result event to the WYRD_RESULTS JetStream stream and waits
 * for the server's ack (ADR-0011). Resolves once the event is stored, or
 * after the last retry has failed. Never rejects.
 *
 * Why an acked JetStream publish rather than core NATS: a core publish is
 * "sent", not "stored". If the orchestrator is down, the result is simply
 * gone and the workflow hangs after the restart. A PubAck means the stream
 * holds the event, and the orchestrator's durable consumer will read it
 * whenever it comes back.
 *
 * Each event carries `Nats-Msg-Id` = `workflowId.taskId.attempt.type`, so a
 * retry whose first attempt actually landed (the ack was lost) is dropped by
 * the server inside the stream's duplicate window instead of stored twice.
 * attempt is 1 until orchestrator-driven retries exist.
 *
 * Still never throws: the task already ran, and refusing every task after it
 * would be a larger loss than this one report. A final failure is logged
 * loudly, naming the event.
 */
export type PublishResult = (
  event: TaskStartedEvent | TaskCompletedEvent | TaskFailedEvent,
) => Promise<void>;

/** The slice of JetStreamClient this module needs, so tests can supply a fake. */
export interface ResultsTransport {
  publish(
    subject: string,
    payload: Uint8Array,
    options: { msgID: string },
  ): Promise<{ duplicate: boolean; seq: number }>;
}

export interface PublisherOptions {
  /** Delays between attempts; attempts = delays + 1. */
  retryDelaysMs?: readonly number[];
  sleep?: (ms: number) => Promise<void>;
}

/** Retries cover a broker restart or the orchestrator not having created the stream yet. */
export const DEFAULT_RETRY_DELAYS_MS = [250, 500, 1_000, 2_000, 4_000] as const;

export function resultMsgId(
  event: TaskStartedEvent | TaskCompletedEvent | TaskFailedEvent,
  attempt = 1,
): string {
  return `${event.workflowId}.${event.taskId}.${attempt}.${event.type}`;
}

export function createResultPublisher(
  js: ResultsTransport,
  options: PublisherOptions = {},
): PublishResult {
  const sc = StringCodec();
  const delays = options.retryDelaysMs ?? DEFAULT_RETRY_DELAYS_MS;
  const sleep =
    options.sleep ??
    ((ms: number) => new Promise<void>((r) => setTimeout(r, ms)));

  return async (event) => {
    const label = `${event.type} for ${event.workflowId}/${event.taskId}`;
    const payload = sc.encode(JSON.stringify(event));
    const msgID = resultMsgId(event);

    for (let attempt = 0; ; attempt++) {
      try {
        const ack = await js.publish(RESULTS_SUBJECT, payload, { msgID });
        if (ack.duplicate) {
          console.warn(
            `[worker-node] ${label} was already stored (duplicate ${msgID})`,
          );
        }
        return;
      } catch (err) {
        const message = err instanceof Error ? err.message : String(err);
        const delay = delays[attempt];
        if (delay === undefined) {
          console.error(
            `[worker-node] failed to publish ${label} after ${attempt + 1} attempts — ` +
              `${message}. Is the orchestrator up (it creates the WYRD_RESULTS stream)?`,
          );
          return;
        }
        console.warn(
          `[worker-node] publish of ${label} failed (${message}); retrying in ${delay}ms`,
        );
        await sleep(delay);
      }
    }
  };
}
