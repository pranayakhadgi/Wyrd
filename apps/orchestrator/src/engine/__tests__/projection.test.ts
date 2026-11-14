/**
 * The projection: fold one workflow's event log into its current state.
 *
 * Shares Wyrd Zero's semantics (pending → running → done, dispatch frontier in
 * creation order; "ready" is Wyrd Zero's "pending and runnable") and adds what the distributed log needs and Wyrd Zero does
 * not model: TaskCreatedEvent as the source of the task list, a "failed"
 * status, and tolerance for at-least-once delivery — done/failed are terminal,
 * and anything the fold ignores is reported as an anomaly instead of dropped
 * silently.
 */
import { describe, it, expect } from "vitest";
import type { WyrdEvent } from "@wyrd/event-schemas";
import { apply, emptyState, project, workflowStatus } from "../projection.js";
import { runnable } from "../gating.js";

const WF = "11111111-1111-4111-8111-111111111111";
const T0 = "2026-11-13T12:00:00.000Z";

function created(taskId: string, dependsOn: string[] = [], estimatedDurationMs = 100): WyrdEvent {
  return {
    type: "TaskCreatedEvent",
    occurredAt: T0,
    workflowId: WF,
    taskId,
    name: taskId,
    dependsOn,
    workerHint: "any",
    estimatedDurationMs,
    spec: { kind: "noop" },
  };
}
const started = (taskId: string, workerId = "w1"): WyrdEvent => ({
  type: "TaskStartedEvent",
  occurredAt: T0,
  workflowId: WF,
  taskId,
  workerId,
  workerType: "node",
});
const completed = (taskId: string, durationMs = 5, workerId = "w1"): WyrdEvent => ({
  type: "TaskCompletedEvent",
  occurredAt: T0,
  workflowId: WF,
  taskId,
  workerId,
  durationMs,
});
const failed = (taskId: string): WyrdEvent => ({
  type: "TaskFailedEvent",
  occurredAt: T0,
  workflowId: WF,
  taskId,
  workerId: "w1",
  errorMessage: "boom",
  retryCount: 0,
});

const diamond = [
  created("fetch"),
  created("transform-a", ["fetch"]),
  created("transform-b", ["fetch"]),
  created("load", ["transform-a", "transform-b"]),
];

const statuses = (events: WyrdEvent[]): Record<string, string> =>
  Object.fromEntries([...project(events).tasks.values()].map((t) => [t.id, t.status]));
const runnableIds = (events: WyrdEvent[]): string[] =>
  runnable(project(events)).map((t) => t.id);

describe("project", () => {
  it("returns an empty state for an empty log", () => {
    const state = project([]);
    expect(state.workflowId).toBeNull();
    expect(state.tasks.size).toBe(0);
    expect(state.anomalies).toEqual([]);
  });

  it("creates every task in creation order with its definition; roots are ready, the rest pending", () => {
    const state = project(diamond);
    expect(statuses(diamond)).toEqual({ fetch: "ready", "transform-a": "pending", "transform-b": "pending", load: "pending" });
    expect(state.workflowId).toBe(WF);
    expect([...state.tasks.keys()]).toEqual(["fetch", "transform-a", "transform-b", "load"]);
    expect(state.tasks.get("load")).toMatchObject({
      status: "pending",
      dependsOn: ["transform-a", "transform-b"],
      estimatedDurationMs: 100,
      workerHint: "any",
    });
  });

  it("promotes children to ready only when every dependency is done", () => {
    expect(statuses([...diamond, completed("fetch")])).toMatchObject({ "transform-a": "ready", "transform-b": "ready", load: "pending" });
    expect(statuses([...diamond, completed("fetch"), completed("transform-a")])["load"]).toBe("pending");
  });

  it("moves a task ready → running → done and records who ran it", () => {
    expect(statuses([...diamond, started("fetch")])["fetch"]).toBe("running");
    const state = project([...diamond, started("fetch", "w7"), completed("fetch", 42, "w7")]);
    expect(state.tasks.get("fetch")).toMatchObject({ status: "done", workerId: "w7", durationMs: 42 });
  });

  it("marks a task failed and keeps the error message", () => {
    const state = project([...diamond, started("fetch"), failed("fetch")]);
    expect(state.tasks.get("fetch")).toMatchObject({ status: "failed", errorMessage: "boom" });
  });

  it("accepts a completion whose start was never seen", () => {
    expect(statuses([...diamond, completed("fetch")])["fetch"]).toBe("done");
  });

  it("treats done as terminal — a late or redelivered start does not reopen it", () => {
    const state = project([...diamond, started("fetch"), completed("fetch"), started("fetch")]);
    expect(state.tasks.get("fetch")?.status).toBe("done");
    expect(state.anomalies).toHaveLength(1);
    expect(state.anomalies[0]).toMatchObject({ index: 6, taskId: "fetch", type: "TaskStartedEvent" });
  });

  it("counts a duplicate completion as an anomaly instead of applying it twice", () => {
    const state = project([...diamond, completed("fetch", 1), completed("fetch", 2)]);
    expect(state.tasks.get("fetch")?.durationMs).toBe(1);
    expect(state.anomalies).toHaveLength(1);
  });

  it("treats failed as terminal too", () => {
    const state = project([...diamond, failed("fetch"), completed("fetch")]);
    expect(state.tasks.get("fetch")?.status).toBe("failed");
    expect(state.anomalies).toHaveLength(1);
  });

  it("reports, and ignores, results for a task that was never created", () => {
    const state = project([...diamond, completed("ghost")]);
    expect(state.tasks.has("ghost")).toBe(false);
    expect(state.anomalies[0]).toMatchObject({ taskId: "ghost", reason: expect.stringContaining("unknown task") });
  });

  it("reports, and ignores, a second TaskCreatedEvent for the same task", () => {
    const state = project([...diamond, created("fetch", ["load"])]);
    expect(state.tasks.get("fetch")?.dependsOn).toEqual([]);
    expect(state.anomalies).toHaveLength(1);
  });

  it("reports, and ignores, events belonging to another workflow", () => {
    const other = { ...completed("fetch"), workflowId: "someone-else" };
    const state = project([...diamond, other]);
    expect(state.tasks.get("fetch")?.status).toBe("ready");
    expect(state.anomalies[0]?.reason).toContain("workflow");
  });

  it("is pure — same log, same state, and the input is not mutated", () => {
    const log = [...diamond, started("fetch")];
    const copy = structuredClone(log);
    expect(project(log)).toEqual(project(log));
    expect(log).toEqual(copy);
  });
});

describe("apply (incremental)", () => {
  it("folding one event at a time gives the same state as project()", () => {
    const log = [...diamond, started("fetch"), completed("fetch"), started("transform-a"), completed("ghost")];
    const state = emptyState();
    log.forEach((e, i) => apply(state, e, i));
    expect(state).toEqual(project(log));
  });

  it("returns false, and records an anomaly, for an event it refuses", () => {
    const state = project(diamond);
    expect(apply(state, completed("fetch"), 4)).toBe(true);
    expect(apply(state, completed("fetch"), 5)).toBe(false);
    expect(state.anomalies).toHaveLength(1);
  });
});

describe("runnable", () => {
  it("returns only the roots at the start", () => {
    expect(runnableIds(diamond)).toEqual(["fetch"]);
  });

  it("releases both branches, in creation order, once the shared dependency is done", () => {
    expect(runnableIds([...diamond, started("fetch"), completed("fetch")])).toEqual([
      "transform-a",
      "transform-b",
    ]);
  });

  it("holds the join until ALL dependencies are done", () => {
    const log = [...diamond, completed("fetch"), started("transform-a"), started("transform-b"), completed("transform-a")];
    expect(runnableIds(log)).toEqual([]);
    expect(runnableIds([...log, completed("transform-b")])).toEqual(["load"]);
  });

  it("never releases a task downstream of a failure", () => {
    const log = [...diamond, completed("fetch"), completed("transform-a"), failed("transform-b")];
    expect(runnableIds(log)).toEqual([]);
  });
});

describe("workflowStatus", () => {
  it("is pending before anything starts, even though roots are ready", () => {
    expect(workflowStatus(project(diamond))).toBe("pending");
  });
  it("is running once any task has started", () => {
    expect(workflowStatus(project([...diamond, started("fetch")]))).toBe("running");
  });
  it("is completed when every task is done", () => {
    const all = diamond.map((e) => completed(e.taskId));
    expect(workflowStatus(project([...diamond, ...all]))).toBe("completed");
  });
  it("is failed as soon as any task failed", () => {
    expect(workflowStatus(project([...diamond, failed("fetch")]))).toBe("failed");
  });
});
