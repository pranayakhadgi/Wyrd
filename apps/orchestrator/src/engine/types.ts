/**
 * The engine <-> transport contract, copied verbatim from
 * team/architect/INTERFACE.md §2 (binding for Phase 1). Urðr owns this file;
 * change it only with a note to Skuld and Verðandi.
 */
import type {
  TaskCreatedEvent, TaskStartedEvent, TaskCompletedEvent, TaskFailedEvent, WyrdEvent,
} from "@wyrd/event-schemas";
import type { PoolClient } from "pg";

export type ResultEvent = TaskStartedEvent | TaskCompletedEvent | TaskFailedEvent;

/** Delivery metadata from the JetStream results consumer. */
export interface ResultMeta {
  /** `${workflowId}:${taskId}:${attempt}:${event.type}` from idempotencyKey(); unique in events.idempotency_key */
  idempotencyKey: string;
  /** JetStream delivery count (1 = first delivery). >1 is counted as a redelivery for the Correctness criterion. */
  deliveryCount: number;
  /** JetStream stream sequence of the message, for logs only. */
  streamSeq: number;
}

/** Implemented by Urðr (engine). Called by Verðandi's results consumer. */
export interface ResultSink {
  /**
   * Called once per delivered message on wyrd.results, after Zod parsing (parseWyrdEvent).
   * Resolves only after the event is durably in Postgres (or found to be a duplicate) and folded
   * into the projection, and after newly ready tasks have been handed to TaskPublisher.
   *   "applied"   – row inserted, projection changed
   *   "duplicate" – idempotency key already present; nothing changed (counted, not an error)
   * Verðandi acks the JetStream message ONLY after this resolves. On rejection it naks with delay.
   * Must be safe to call twice with the same event (idempotent).
   */
  onResult(event: ResultEvent, meta: ResultMeta): Promise<"applied" | "duplicate">;
}

/** Implemented by Verðandi (transport). Called by Urðr's dispatchReady(). */
export interface TaskPublisher {
  /**
   * Publish to taskSubject(event.workerHint) on the WYRD_TASKS stream with
   * header Nats-Msg-Id = `${workflowId}.${taskId}.${attempt}`.
   * Resolves on JetStream PubAck (including a PubAck flagged `duplicate`); rejects if no ack within timeout.
   */
  publishTask(event: TaskCreatedEvent, attempt: number): Promise<void>;
}

/** Implemented by Verðandi in src/db/events.ts. The only code that INSERTs into `events`. */
export interface EventAppender {
  /** INSERT … ON CONFLICT (idempotency_key) DO NOTHING. A null key is always inserted (TaskCreatedEvent). */
  append(client: PoolClient, event: WyrdEvent, idempotencyKey: string | null): Promise<"inserted" | "duplicate">;
}

/** Single source of key formatting (Urðr owns; Verðandi imports). attempt = 1 in Phase 1. */
export function idempotencyKey(e: Pick<WyrdEvent, "workflowId" | "taskId" | "type">, attempt = 1): string {
  return `${e.workflowId}:${e.taskId}:${attempt}:${e.type}`;
}
