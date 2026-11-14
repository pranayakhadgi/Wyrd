/**
 * The projection: fold one workflow's event log into its current state.
 *
 * This is Wyrd Zero's `replay` + `runnable` (apps/wyrd-zero, ADR-0007) moved
 * onto the real event types. Its semantics match Wyrd Zero's wherever Wyrd Zero
 * has an opinion, and the differential test (__tests__/differential.test.ts)
 * holds the two together. It adds three things the distributed log needs:
 *
 *   1. The task list comes from TaskCreatedEvent, not from a separate argument.
 *   2. A "failed" status. Wyrd Zero does not model failure.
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

export type TaskStatus = "pending" | "running" | "done" | "failed";
export type WorkflowStatus = "pending" | "running" | "completed" | "failed";

export interface TaskState {
  id: string;
  name: string;
  dependsOn: string[];
  workerHint: "node" | "go" | "any";
  estimatedDurationMs?: number;
  spec?: TaskSpec;
  status: TaskStatus;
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

/** Fold the log into state. Wyrd Zero: `replay`. */
export function project(events: readonly WyrdEvent[]): WorkflowState {
  const state: WorkflowState = {
    workflowId: events[0]?.workflowId ?? null,
    tasks: new Map(),
    anomalies: [],
  };

  events.forEach((event, index) => {
    const reject = (reason: string): void => {
      state.anomalies.push({ index, type: event.type, taskId: event.taskId, reason });
    };

    if (event.workflowId !== state.workflowId) {
      reject(`belongs to workflow "${event.workflowId}"`);
      return;
    }

    if (event.type === "TaskCreatedEvent") {
      if (state.tasks.has(event.taskId)) {
        reject("duplicate TaskCreatedEvent");
        return;
      }
      const task: TaskState = {
        id: event.taskId,
        name: event.name,
        dependsOn: [...event.dependsOn],
        workerHint: event.workerHint,
        status: "pending",
      };
      if (event.estimatedDurationMs !== undefined) task.estimatedDurationMs = event.estimatedDurationMs;
      if (event.spec !== undefined) task.spec = event.spec;
      state.tasks.set(task.id, task);
      return;
    }

    const task = state.tasks.get(event.taskId);
    if (!task) {
      reject("result for unknown task (no TaskCreatedEvent)");
      return;
    }
    if (isTerminal(task.status)) {
      reject(`task already ${task.status}`);
      return;
    }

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
  });

  return state;
}

/**
 * The dispatch frontier: pending tasks whose dependencies are all done, in
 * creation order. Wyrd Zero: `runnable`. A task downstream of a failure is
 * never runnable, because a failed dependency is not done.
 */
export function runnable(state: WorkflowState): TaskState[] {
  const ready: TaskState[] = [];
  for (const task of state.tasks.values()) {
    if (task.status !== "pending") continue;
    if (task.dependsOn.every((dep) => state.tasks.get(dep)?.status === "done")) {
      ready.push(task);
    }
  }
  return ready;
}

/** One word for the whole workflow. Any failure wins: the run cannot complete. */
export function workflowStatus(state: WorkflowState): WorkflowStatus {
  const all = [...state.tasks.values()];
  if (all.some((t) => t.status === "failed")) return "failed";
  if (all.length > 0 && all.every((t) => t.status === "done")) return "completed";
  if (all.some((t) => t.status !== "pending")) return "running";
  return "pending";
}

/** Direct dependencies that are not done yet. */
export function waitingOn(state: WorkflowState, task: TaskState): string[] {
  return task.dependsOn.filter((dep) => state.tasks.get(dep)?.status !== "done");
}

/**
 * Failed tasks upstream of `task` (direct or transitive). If this is
 * non-empty, the task will never run without a retry. This answers the
 * developer's "why is this stuck?" in one field.
 */
export function blockedBy(state: WorkflowState, task: TaskState): string[] {
  const failed: string[] = [];
  const seen = new Set<string>();
  const stack = [...task.dependsOn];
  while (stack.length > 0) {
    const id = stack.pop() as string;
    if (seen.has(id)) continue;
    seen.add(id);
    const dep = state.tasks.get(id);
    if (!dep) continue;
    if (dep.status === "failed") failed.push(id);
    else stack.push(...dep.dependsOn);
  }
  return failed.sort();
}
