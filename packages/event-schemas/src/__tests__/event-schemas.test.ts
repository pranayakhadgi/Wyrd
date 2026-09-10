import { describe, it, expect } from "vitest";
import {
  TaskCreatedEventSchema,
  TaskSpecSchema,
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

describe("TaskSpecSchema", () => {
  it("parses a spec with a kind and an input", () => {
    const result = TaskSpecSchema.safeParse({
      kind: "sleep",
      input: { ms: 500 },
    });
    expect(result.success).toBe(true);
  });

  it("allows input to be omitted — not every handler takes arguments", () => {
    expect(TaskSpecSchema.safeParse({ kind: "noop" }).success).toBe(true);
  });

  it("does not constrain the shape of input — handlers own that", () => {
    for (const input of [42, "text", [1, 2], null, { deep: { nested: true } }]) {
      expect(TaskSpecSchema.safeParse({ kind: "echo", input }).success).toBe(
        true
      );
    }
  });

  it("rejects a missing or empty kind", () => {
    expect(TaskSpecSchema.safeParse({}).success).toBe(false);
    expect(TaskSpecSchema.safeParse({ kind: "" }).success).toBe(false);
  });
});

describe("TaskCreatedEvent spec field", () => {
  it("accepts a task carrying a spec", () => {
    const result = TaskCreatedEventSchema.safeParse({
      ...base,
      type: "TaskCreatedEvent",
      name: "hash it",
      spec: { kind: "hash", input: { text: "hello" } },
    });
    expect(result.success).toBe(true);
    if (result.success) {
      expect(result.data.spec?.kind).toBe("hash");
    }
  });

  it("still parses an event written before spec existed", () => {
    // The event store is append-only: old TaskCreatedEvent rows are replayed
    // forever, so a missing spec must never fail validation.
    const result = TaskCreatedEventSchema.safeParse({
      ...base,
      type: "TaskCreatedEvent",
      name: "legacy",
    });
    expect(result.success).toBe(true);
    if (result.success) {
      expect(result.data.spec).toBeUndefined();
    }
  });

  it("rejects a malformed spec rather than dropping it", () => {
    const result = TaskCreatedEventSchema.safeParse({
      ...base,
      type: "TaskCreatedEvent",
      name: "broken",
      spec: { input: { ms: 1 } },
    });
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
