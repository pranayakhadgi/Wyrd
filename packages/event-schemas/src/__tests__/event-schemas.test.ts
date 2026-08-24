import { describe, it, expect } from "vitest";
import {
  TaskCreatedEventSchema,
  TaskStartedEventSchema,
  TaskCompletedEventSchema,
  TaskFailedEventSchema,
  WyrdEventSchema,
  parseWyrdEvent,
} from "../index.js";

const base = {
  occurredAt: "2026-08-23T19:00:00.000Z",
  workflowId: "wf-001",
  taskId: "task-001",
};

describe("TaskCreatedEventSchema", () => {
  it("parses a valid TaskCreatedEvent", () => {
    const raw = {
      ...base,
      type: "TaskCreatedEvent",
      name: "fetch-data",
      dependsOn: [],
      workerHint: "node",
      estimatedDurationMs: 200,
    };
    const result = TaskCreatedEventSchema.safeParse(raw);
    expect(result.success).toBe(true);
  });

  it("applies default workerHint='any' when omitted", () => {
    const raw = { ...base, type: "TaskCreatedEvent", name: "process" };
    const result = TaskCreatedEventSchema.safeParse(raw);
    expect(result.success).toBe(true);
    if (result.success) {
      expect(result.data.workerHint).toBe("any");
    }
  });

  it("rejects unknown workerHint values", () => {
    const raw = { ...base, type: "TaskCreatedEvent", name: "x", workerHint: "python" };
    const result = TaskCreatedEventSchema.safeParse(raw);
    expect(result.success).toBe(false);
  });
});

describe("TaskStartedEventSchema", () => {
  it("parses a valid TaskStartedEvent", () => {
    const raw = {
      ...base,
      type: "TaskStartedEvent",
      workerId: "worker-go-1",
      workerType: "go",
    };
    const result = TaskStartedEventSchema.safeParse(raw);
    expect(result.success).toBe(true);
  });
});

describe("TaskCompletedEventSchema", () => {
  it("parses a valid TaskCompletedEvent", () => {
    const raw = {
      ...base,
      type: "TaskCompletedEvent",
      workerId: "worker-node-1",
      durationMs: 142,
      result: { rows: 99 },
    };
    const result = TaskCompletedEventSchema.safeParse(raw);
    expect(result.success).toBe(true);
  });

  it("rejects negative durationMs", () => {
    const raw = {
      ...base,
      type: "TaskCompletedEvent",
      workerId: "worker-node-1",
      durationMs: -1,
    };
    const result = TaskCompletedEventSchema.safeParse(raw);
    expect(result.success).toBe(false);
  });
});

describe("TaskFailedEventSchema", () => {
  it("parses a valid TaskFailedEvent", () => {
    const raw = {
      ...base,
      type: "TaskFailedEvent",
      workerId: "worker-go-2",
      errorMessage: "connection refused",
      retryCount: 3,
    };
    const result = TaskFailedEventSchema.safeParse(raw);
    expect(result.success).toBe(true);
  });

  it("applies default retryCount=0 when omitted", () => {
    const raw = {
      ...base,
      type: "TaskFailedEvent",
      workerId: "worker-go-2",
      errorMessage: "timeout",
    };
    const result = TaskFailedEventSchema.safeParse(raw);
    expect(result.success).toBe(true);
    if (result.success) {
      expect(result.data.retryCount).toBe(0);
    }
  });
});

describe("WyrdEventSchema discriminated union", () => {
  it("parses each event type correctly", () => {
    const events = [
      { ...base, type: "TaskCreatedEvent", name: "x" },
      { ...base, type: "TaskStartedEvent", workerId: "w1", workerType: "node" },
      { ...base, type: "TaskCompletedEvent", workerId: "w1", durationMs: 10 },
      { ...base, type: "TaskFailedEvent", workerId: "w1", errorMessage: "err" },
    ];
    for (const event of events) {
      const result = WyrdEventSchema.safeParse(event);
      expect(result.success, `failed for type ${event.type}`).toBe(true);
    }
  });

  it("rejects an unknown event type", () => {
    const raw = { ...base, type: "TaskDeletedEvent" };
    const result = WyrdEventSchema.safeParse(raw);
    expect(result.success).toBe(false);
  });
});

describe("parseWyrdEvent helper", () => {
  it("returns success=true for a valid JSON event string", () => {
    const payload = JSON.stringify({
      ...base,
      type: "TaskCreatedEvent",
      name: "compile",
    });
    const result = parseWyrdEvent(payload);
    expect(result.success).toBe(true);
  });

  it("returns success=false for invalid JSON", () => {
    const result = parseWyrdEvent("not-json{{");
    expect(result.success).toBe(false);
  });

  it("returns success=false for valid JSON with wrong shape", () => {
    const result = parseWyrdEvent(JSON.stringify({ foo: "bar" }));
    expect(result.success).toBe(false);
  });
});
