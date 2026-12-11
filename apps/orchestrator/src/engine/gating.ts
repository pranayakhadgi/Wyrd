/**
 * Dependency gating: which tasks may be dispatched, and why the others wait.
 * Wyrd Zero's `runnable`, reading the "ready" status the projection maintains.
 * Pure.
 */
import type { TaskState, WorkflowState } from "./projection.js";

/**
 * The dispatch frontier: ready tasks (pending, all dependencies done, no
 * result yet), in creation order. Wyrd Zero: `runnable`. A task downstream of
 * a failure is never ready, because a failed dependency is not done.
 */
export function runnable(state: WorkflowState): TaskState[] {
  return [...state.tasks.values()].filter((task) => task.status === "ready");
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
