/**
 * GET /workflows/:id — the read path. The event store is mocked; the route is
 * exercised end to end through express, the projection and the critical path.
 */
import { describe, it, expect, vi, beforeEach } from "vitest";
import request from "supertest";
import type { WyrdEvent } from "@wyrd/event-schemas";

vi.mock("../../projection/event-store.js", () => ({ loadWorkflowEvents: vi.fn() }));

import { loadWorkflowEvents } from "../../projection/event-store.js";
import { app } from "../../app.js";

const mockLoad = vi.mocked(loadWorkflowEvents);
const WF = "44444444-4444-4444-8444-444444444444";
const T0 = "2026-11-13T12:00:00.000Z";

const created = (taskId: string, dependsOn: string[], estimatedDurationMs: number): WyrdEvent => ({
  type: "TaskCreatedEvent", occurredAt: T0, workflowId: WF, taskId, name: `task ${taskId}`,
  dependsOn, workerHint: "any", estimatedDurationMs, spec: { kind: "noop" },
});
const diamond: WyrdEvent[] = [
  created("fetch", [], 300),
  created("transform-a", ["fetch"], 300),
  created("transform-b", ["fetch"], 600),
  created("load", ["transform-a", "transform-b"], 100),
];
const ev = (type: "TaskStartedEvent" | "TaskCompletedEvent" | "TaskFailedEvent", taskId: string): WyrdEvent => {
  const base = { occurredAt: T0, workflowId: WF, taskId, workerId: "w1" };
  if (type === "TaskStartedEvent") return { ...base, type, workerType: "go" };
  if (type === "TaskCompletedEvent") return { ...base, type, durationMs: 7 };
  return { ...base, type, errorMessage: "boom", retryCount: 0 };
};

beforeEach(() => vi.clearAllMocks());

describe("GET /workflows/:id", () => {
  it("returns 400 for an id that is not a UUID, without touching the store", async () => {
    const res = await request(app).get("/workflows/not-a-uuid");
    expect(res.status).toBe(400);
    expect(res.body.error).toMatch(/workflow id/i);
    expect(mockLoad).not.toHaveBeenCalled();
  });

  it("returns 404 for a workflow with no events", async () => {
    mockLoad.mockResolvedValue({ events: [], invalid: [] });
    const res = await request(app).get(`/workflows/${WF}`);
    expect(res.status).toBe(404);
    expect(mockLoad).toHaveBeenCalledWith(WF);
  });

  it("returns per-task status, the frontier and the critical path", async () => {
    mockLoad.mockResolvedValue({
      events: [...diamond, ev("TaskStartedEvent", "fetch"), ev("TaskCompletedEvent", "fetch"), ev("TaskStartedEvent", "transform-a")],
      invalid: [],
    });
    const res = await request(app).get(`/workflows/${WF}`);

    expect(res.status).toBe(200);
    expect(res.body).toMatchObject({
      workflowId: WF,
      status: "running",
      taskCount: 4,
      counts: { pending: 2, running: 1, done: 1, failed: 0 },
      criticalPath: { path: ["fetch", "transform-b", "load"], totalDurationMs: 1000 },
      runnable: ["transform-b"],
      anomalies: [],
      invalidEvents: [],
    });
    expect(res.body.tasks.map((t: { id: string; status: string }) => [t.id, t.status])).toEqual([
      ["fetch", "done"],
      ["transform-a", "running"],
      ["transform-b", "pending"],
      ["load", "pending"],
    ]);
    expect(res.body.tasks[0]).toMatchObject({ name: "task fetch", workerId: "w1", durationMs: 7 });
    expect(res.body.tasks[3]).toMatchObject({ waitingOn: ["transform-a", "transform-b"], blockedBy: [] });
  });

  it("says which failure is blocking a downstream task", async () => {
    mockLoad.mockResolvedValue({
      events: [...diamond, ev("TaskCompletedEvent", "fetch"), ev("TaskFailedEvent", "transform-b")],
      invalid: [],
    });
    const res = await request(app).get(`/workflows/${WF}`);
    expect(res.body.status).toBe("failed");
    const load = res.body.tasks.find((t: { id: string }) => t.id === "load");
    expect(load).toMatchObject({ status: "pending", blockedBy: ["transform-b"] });
    expect(res.body.tasks.find((t: { id: string }) => t.id === "transform-b")).toMatchObject({ errorMessage: "boom" });
  });

  it("surfaces unreadable rows and fold anomalies instead of hiding them", async () => {
    mockLoad.mockResolvedValue({
      events: [...diamond, ev("TaskCompletedEvent", "ghost")],
      invalid: [{ rowId: "9", reason: "bad payload" }],
    });
    const res = await request(app).get(`/workflows/${WF}`);
    expect(res.status).toBe(200);
    expect(res.body.invalidEvents).toEqual([{ rowId: "9", reason: "bad payload" }]);
    expect(res.body.anomalies).toHaveLength(1);
  });

  it("returns 500 when the event store cannot be read", async () => {
    mockLoad.mockRejectedValue(new Error("ECONNREFUSED"));
    const res = await request(app).get(`/workflows/${WF}`);
    expect(res.status).toBe(500);
    expect(res.body.error).toMatch(/event store/i);
  });
});
