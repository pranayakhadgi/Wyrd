import { describe, it, expect } from "vitest";
import { sseFrame, eventsAfter, type ViewerEvent } from "../protocol.js";

const log: ViewerEvent[] = [
  { seq: 1, type: "workflow", workflowId: "w", tasks: [{ id: "a", dependsOn: [] }] },
  { seq: 2, type: "started", taskId: "a", worker: "ts-1", simAt: 0 },
  { seq: 3, type: "completed", taskId: "a", worker: "ts-1", simAt: 10 },
];

describe("protocol", () => {
  it("frames carry seq as the SSE id so the browser can resume", () => {
    const f = sseFrame(log[1]!);
    expect(f.startsWith("id: 2\nevent: wyrd\ndata: ")).toBe(true);
    expect(f.endsWith("\n\n")).toBe(true);
    expect(JSON.parse(f.split("data: ")[1]!).seq).toBe(2);
  });
  it("resumes after Last-Event-ID, and sends everything without one", () => {
    expect(eventsAfter(log, undefined).map((e) => e.seq)).toEqual([1, 2, 3]);
    expect(eventsAfter(log, "2").map((e) => e.seq)).toEqual([3]);
    expect(eventsAfter(log, "3")).toEqual([]);
  });
});
