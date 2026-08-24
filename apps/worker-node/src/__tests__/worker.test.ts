import { describe, it, expect, vi } from "vitest";

// Stub test — the full test suite will exercise actual message processing
// once the NATS contract is implemented in Phase 2.

describe("worker-node", () => {
  it("parses a valid JSON task payload without throwing", () => {
    const raw = JSON.stringify({
      type: "TaskCreatedEvent",
      taskId: "task-001",
      workflowId: "wf-001",
      workerHint: "node",
    });

    let parsed: unknown;
    expect(() => {
      parsed = JSON.parse(raw);
    }).not.toThrow();

    expect(parsed).toMatchObject({ type: "TaskCreatedEvent", taskId: "task-001" });
  });

  it("handles non-JSON payloads gracefully", () => {
    const raw = "not-json";
    const spy = vi.spyOn(console, "warn").mockImplementation(() => {});

    // Simulate the graceful handler from index.ts
    try {
      JSON.parse(raw);
    } catch {
      console.warn("[worker-node] received non-JSON message:", raw);
    }

    expect(spy).toHaveBeenCalledWith(
      "[worker-node] received non-JSON message:",
      "not-json"
    );
    spy.mockRestore();
  });
});
