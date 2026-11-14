/**
 * The projection: fold one workflow's event log into its current state.
 *
 * This is Wyrd Zero's `replay` (apps/wyrd-zero, ADR-0007) moved onto the real
 * event types; the frontier (Wyrd Zero's `runnable`) is in gating.ts. Its semantics match Wyrd Zero's wherever Wyrd Zero
 * has an opinion, and the differential test (__tests__/differential.test.ts)
 * holds the two together. It adds three things the distributed log needs:
 *
 *   1. The task list comes from TaskCreatedEvent, not from a separate argument.
 *   2. A "failed" status. Wyrd Zero does not model failure.
 *      And a "ready" status (INTERFACE.md §1, ADR-0012): pending with every
 *      dependency done and no result yet. Wyrd Zero calls the same tasks
 *      "pending and runnable"; storing it lets dispatch, the GET response and
 *      the viewer all read one field instead of re-deriving it.
 *   3. Tolerance for at-least-once delivery. "done" and "failed" are terminal,
 *      so a redelivered or late event cannot reopen a finished task. Wyrd Zero
 *      lets the last event win, which is the same thing on every log it can
 *      produce, because it never produces duplicates.
 *
 * Anything the fold refuses to apply is recorded in `anomalies`, never
 * dropped silently: duplicates are exactly what the correctness criterion has
 * to count.
 *
 * Pure: no I/O, no clock, and the input is never mutated.
 */
import type { TaskSpec, WyrdEvent } from "@wyrd/event-schemas";

export type TaskStatus = "pending" | "ready" | "running" | "done" | "failed";
export type WorkflowStatus = "pending" | "running" | "completed" | "failed";

export interface TaskState {
  id: string;
  name: string;
  dependsOn: string[];
  workerHint: "node" | "go" | "any";
  estimatedDurationMs?: number;
  spec?: TaskSpec;
  status: TaskStatus;
  /** occurredAt of the TaskCreatedEvent, so the event can be rebuilt for (re)publishing. */
  createdAt: string;
  /** Worker that last started, completed or failed this task. */
  workerId?: string;
  /** Actual duration reported by the worker on completion. */
  durationMs?: number;
  errorMessage?: string;
  startedAt?: string;
  finishedAt?: string;
}

/** An event the fold saw but did not apply, and why. */
export interface Anomaly {
  /** Position of the event in the input log. */
  index: number;
  type: WyrdEvent["type"];
  taskId: string;
  reason: string;
}

export interface WorkflowState {
  /** Taken from the first event; null for an empty log. */
  workflowId: string | null;
  /** Every created task, in creation order (which is submission order). */
  tasks: Map<string, TaskState>;
  anomalies: Anomaly[];
}

const isTerminal = (s: TaskStatus): boolean => s === "done" || s === "failed";

/** An empty state, for a fold that starts from nothing. */
export function emptyState(workflowId: string | null = null): WorkflowState {
  return { workflowId, tasks: new Map(), anomalies: [] };
}

/**
 * Fold the whole log into a fresh state. Wyrd Zero: `replay`.
 * Pure: builds its own state and never touches the input.
 */
export function project(events: readonly WyrdEvent[]): WorkflowState {
  const state = emptyState(events[0]?.workflowId ?? null);
  events.forEach((event, index) => apply(state, event, index));
  return state;
}

/**
 * Apply one event to `state` IN PLACE. This is the incremental step the engine
 * uses for a live result. `index` is only used to label anomalies.
 * Returns true if the event changed the state, false if it was recorded as an
 * anomaly instead.
 */
export function apply(state: WorkflowState, event: WyrdEvent, index: number): boolean {
  const reject = (reason: string): false => {
    state.anomalies.push({ index, type: event.type, taskId: event.taskId, reason });
    return false;
  };

  if (state.workflowId === null) state.workflowId = event.workflowId;
  if (event.workflowId !== state.workflowId) {
    return reject(`belongs to workflow "${event.workflowId}"`);
  }

  if (event.type === "TaskCreatedEvent") {
    if (state.tasks.has(event.taskId)) return reject("duplicate TaskCreatedEvent");
    const task: TaskState = {
      id: event.taskId,
      name: event.name,
      dependsOn: [...event.dependsOn],
      workerHint: event.workerHint,
      status: "pending",
      createdAt: event.occurredAt,
    };
    if (event.estimatedDurationMs !== undefined) task.estimatedDurationMs = event.estimatedDurationMs;
    if (event.spec !== undefined) task.spec = event.spec;
    state.tasks.set(task.id, task);
  } else {
    const task = state.tasks.get(event.taskId);
    if (!task) return reject("result for unknown task (no TaskCreatedEvent)");
    if (isTerminal(task.status)) return reject(`task already ${task.status}`);

    task.workerId = event.workerId;
    switch (event.type) {
      case "TaskStartedEvent":
        task.status = "running";
        task.startedAt = event.occurredAt;
        break;
      case "TaskCompletedEvent":
        task.status = "done";
        task.durationMs = event.durationMs;
        task.finishedAt = event.occurredAt;
        break;
      case "TaskFailedEvent":
        task.status = "failed";
        task.errorMessage = event.errorMessage;
        task.finishedAt = event.occurredAt;
        break;
    }
  }

  promoteReady(state);
  return true;
}

/**
 * pending → ready for every task whose dependencies are now all done.
 * Recomputed over all tasks after every event. That is O(tasks) per event,
 * which is the obvious-and-correct choice at research scale (ADR-0007). A
 * ready task never goes back to pending, because done is terminal.
 */
function promoteReady(state: WorkflowState): void {
  for (const task of state.tasks.values()) {
    if (task.status !== "pending") continue;
    if (task.dependsOn.every((dep) => state.tasks.get(dep)?.status === "done")) {
      task.status = "ready";
    }
  }
}

/** One word for the whole workflow. Any failure wins: the run cannot complete. */
export function workflowStatus(state: WorkflowState): WorkflowStatus {
  const all = [...state.tasks.values()];
  if (all.some((t) => t.status === "failed")) return "failed";
  if (all.length > 0 && all.every((t) => t.status === "done")) return "completed";
  if (all.some((t) => t.status !== "pending" && t.status !== "ready")) return "running";
  return "pending";
}
