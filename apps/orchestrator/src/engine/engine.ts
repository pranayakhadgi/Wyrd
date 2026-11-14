/**
 * The engine: Wyrd Zero's loop, with the virtual clock replaced by
 * "a result arrived on wyrd.results" (ADR-0007), wired to the contract in
 * team/architect/INTERFACE.md.
 *
 *   in-memory projection   ← one WorkflowState per workflow, folded from Urðr
 *   dispatchReady()        ← the ONLY dispatch path: after POST, after each
 *                            applied result, and once per workflow at boot
 *   published set          ← keys this process has published; never
 *                            persisted, empty on boot, so recovery republishes
 *                            the frontier and JetStream's Nats-Msg-Id plus
 *                            the idempotency key absorb the duplicates (ADR-0012)
 *
 * Postgres is the source of truth: a result changes memory only after its row
 * has committed, and NATS only after that.
 *
 * All I/O is injected, so the scheduling logic is tested with fakes.
 */
import type { PoolClient } from "pg";
import type { TaskCreatedEvent, WyrdEvent } from "@wyrd/event-schemas";
import { apply, emptyState, type TaskState, type WorkflowState } from "./projection.js";
import { runnable } from "./gating.js";
import type { EventAppender, ResultEvent, ResultMeta, ResultSink, TaskPublisher } from "./types.js";

/** Phase 1 has no retry policy, so every publish is attempt 1 (INTERFACE.md §1). */
const ATTEMPT = 1;

export interface EngineDeps {
  appender: EventAppender;
  publisher: TaskPublisher;
  /** Run `fn` in one Postgres transaction: COMMIT on resolve, ROLLBACK on reject. */
  withTransaction<T>(fn: (client: PoolClient) => Promise<T>): Promise<T>;
  /** Every stored event, in events.id order. Used once, by start(). */
  loadAllEvents(): Promise<WyrdEvent[]>;
  warn?(message: string): void;
}

export interface EngineStats {
  /** Result rows inserted and folded. */
  applied: number;
  /** Results whose idempotency key was already stored (not applied again). */
  duplicates: number;
  /** Deliveries with deliveryCount > 1, whether or not they were duplicates. */
  redeliveries: number;
}

export interface Engine extends ResultSink {
  /** Replay the whole store into memory, then dispatchReady every non-terminal workflow. */
  start(): Promise<void>;
  /** Fold events that are already committed (the POST path) into memory. */
  ingest(events: readonly WyrdEvent[]): void;
  /** Publish every ready task of the workflow that this process has not published yet. */
  dispatchReady(workflowId: string): Promise<void>;
  getState(workflowId: string): WorkflowState | undefined;
  stats(): EngineStats;
}

export function createEngine(deps: EngineDeps): Engine {
  const warn = deps.warn ?? ((m: string) => console.warn(`[engine] ${m}`));
  const workflows = new Map<string, WorkflowState>();
  const published = new Set<string>();
  const counters: EngineStats = { applied: 0, duplicates: 0, redeliveries: 0 };
  /** Running count of events folded per workflow, used only to label anomalies. */
  const seen = new Map<string, number>();

  function fold(event: WyrdEvent): void {
    let state = workflows.get(event.workflowId);
    if (!state) {
      state = emptyState(event.workflowId);
      workflows.set(event.workflowId, state);
    }
    const index = seen.get(event.workflowId) ?? 0;
    seen.set(event.workflowId, index + 1);
    apply(state, event, index);
  }

  async function dispatchReady(workflowId: string): Promise<void> {
    const state = workflows.get(workflowId);
    if (!state) return;
    for (const task of runnable(state)) {
      const key = `${workflowId}.${task.id}.${ATTEMPT}`;
      if (published.has(key)) continue;
      // Claim the key before awaiting, so two results landing together
      // cannot both publish the same task from this process.
      published.add(key);
      try {
        await deps.publisher.publishTask(toCreatedEvent(workflowId, task), ATTEMPT);
      } catch (err) {
        published.delete(key); // stays ready; the next dispatchReady retries it
        warn(`publish failed for ${workflowId}/${task.id}, will retry: ${String(err)}`);
      }
    }
  }

  return {
    async start() {
      for (const event of await deps.loadAllEvents()) fold(event);
      // Every workflow, not only "non-terminal" ones: a workflow whose status
      // is "failed" can still have ready tasks on an independent branch, and the
      // live path (onResult) keeps dispatching those. Recovery must do the same
      // thing as the live path, so a workflow with nothing ready is just a no-op.
      for (const workflowId of workflows.keys()) {
        await dispatchReady(workflowId);
      }
    },

    ingest(events) {
      for (const event of events) fold(event);
    },

    dispatchReady,

    async onResult(event: ResultEvent, meta: ResultMeta) {
      if (meta.deliveryCount > 1) counters.redeliveries++;
      const outcome = await deps.withTransaction((client) =>
        deps.appender.append(client, event, meta.idempotencyKey)
      );
      if (outcome === "duplicate") {
        counters.duplicates++;
        return "duplicate";
      }
      counters.applied++;
      fold(event);
      await dispatchReady(event.workflowId);
      return "applied";
    },

    getState: (workflowId) => workflows.get(workflowId),
    stats: () => ({ ...counters }),
  };
}

/** Rebuild the TaskCreatedEvent a worker expects from the projected task. */
function toCreatedEvent(workflowId: string, task: TaskState): TaskCreatedEvent {
  const event: TaskCreatedEvent = {
    type: "TaskCreatedEvent",
    occurredAt: task.createdAt,
    workflowId,
    taskId: task.id,
    name: task.name,
    dependsOn: task.dependsOn,
    workerHint: task.workerHint,
  };
  if (task.estimatedDurationMs !== undefined) event.estimatedDurationMs = task.estimatedDurationMs;
  if (task.spec !== undefined) event.spec = task.spec;
  return event;
}
