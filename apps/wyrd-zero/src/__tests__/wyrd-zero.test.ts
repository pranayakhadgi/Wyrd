/**
 * The specification for Wyrd Zero.
 *
 * These tests are written to be filled in top to bottom — `replay` first,
 * then `runnable`, then `validate`, then `run`. Work one failing test at a
 * time and do not move on until it is green.
 *
 *   pnpm --filter @wyrd/wyrd-zero test
 *   pnpm --filter @wyrd/wyrd-zero test -- --watch
 */
import { describe, it, expect } from "vitest";
import {
  replay,
  runnable,
  validate,
  run,
  CyclicDagError,
  UnknownDependencyError,
  type Task,
  type WyrdEvent,
} from "../wyrd-zero.js";
import {
  chain,
  diamond,
  fanOut,
  independent,
  cyclic,
  danglingDep,
} from "../fixtures.js";

// ── Helpers ──────────────────────────────────────────────────────────────────

const ids = (tasks: Task[]): string[] => tasks.map((t) => t.id);

/** The simulated time at which `taskId` emitted `type`, or undefined. */
function timeOf(
  events: WyrdEvent[],
  type: WyrdEvent["type"],
  taskId: string
): number | undefined {
  return events.find((e) => e.type === type && e.taskId === taskId)?.at;
}

// ── 1. replay ────────────────────────────────────────────────────────────────

describe("replay", () => {
  it("reports every task as pending when the log is empty", () => {
    const state = replay(chain, []);
    expect(state.get("A")).toBe("pending");
    expect(state.get("B")).toBe("pending");
    expect(state.get("C")).toBe("pending");
  });

  it("includes an entry for every task, even ones with no events", () => {
    const state = replay(chain, [{ type: "started", taskId: "A", at: 0 }]);
    expect(state.size).toBe(3);
  });

  it("marks a task running once it has started", () => {
    const state = replay(chain, [{ type: "started", taskId: "A", at: 0 }]);
    expect(state.get("A")).toBe("running");
  });

  it("marks a task done once it has completed", () => {
    const state = replay(chain, [
      { type: "started", taskId: "A", at: 0 },
      { type: "completed", taskId: "A", at: 100 },
    ]);
    expect(state.get("A")).toBe("done");
  });

  it("applies events in order — the last one for a task wins", () => {
    const state = replay(chain, [
      { type: "started", taskId: "A", at: 0 },
      { type: "completed", taskId: "A", at: 100 },
      { type: "started", taskId: "B", at: 100 },
    ]);
    expect(state.get("A")).toBe("done");
    expect(state.get("B")).toBe("running");
    expect(state.get("C")).toBe("pending");
  });

  it("is pure — calling it twice on the same log gives the same result", () => {
    const events: WyrdEvent[] = [{ type: "started", taskId: "A", at: 0 }];
    expect(replay(chain, events)).toEqual(replay(chain, events));
  });
});

// ── 2. runnable ──────────────────────────────────────────────────────────────

describe("runnable", () => {
  it("returns only the roots when nothing has happened yet", () => {
    const state = replay(diamond, []);
    expect(ids(runnable(diamond, state))).toEqual(["fetch"]);
  });

  it("returns every task when the graph has no edges", () => {
    const state = replay(independent, []);
    expect(ids(runnable(independent, state))).toEqual(["p", "q", "r"]);
  });

  it("does not return a task that is already running", () => {
    const state = replay(diamond, [
      { type: "started", taskId: "fetch", at: 0 },
    ]);
    expect(runnable(diamond, state)).toEqual([]);
  });

  it("unlocks both children once their shared dependency is done", () => {
    const state = replay(diamond, [
      { type: "started", taskId: "fetch", at: 0 },
      { type: "completed", taskId: "fetch", at: 300 },
    ]);
    expect(ids(runnable(diamond, state))).toEqual([
      "transform-a",
      "transform-b",
    ]);
  });

  it("holds a join back until ALL of its dependencies are done", () => {
    // transform-a finished, transform-b has not — "load" must not be runnable
    const state = replay(diamond, [
      { type: "started", taskId: "fetch", at: 0 },
      { type: "completed", taskId: "fetch", at: 300 },
      { type: "started", taskId: "transform-a", at: 300 },
      { type: "started", taskId: "transform-b", at: 300 },
      { type: "completed", taskId: "transform-a", at: 600 },
    ]);
    expect(ids(runnable(diamond, state))).toEqual([]);
  });

  it("releases the join once the last dependency lands", () => {
    const state = replay(diamond, [
      { type: "started", taskId: "fetch", at: 0 },
      { type: "completed", taskId: "fetch", at: 300 },
      { type: "started", taskId: "transform-a", at: 300 },
      { type: "started", taskId: "transform-b", at: 300 },
      { type: "completed", taskId: "transform-a", at: 600 },
      { type: "completed", taskId: "transform-b", at: 900 },
    ]);
    expect(ids(runnable(diamond, state))).toEqual(["load"]);
  });

  it("returns nothing once every task is done", () => {
    const state = new Map(diamond.map((t) => [t.id, "done" as const]));
    expect(runnable(diamond, state)).toEqual([]);
  });
});

// ── 3. validate ──────────────────────────────────────────────────────────────

describe("validate", () => {
  it("accepts every well-formed fixture", () => {
    expect(() => validate(chain)).not.toThrow();
    expect(() => validate(diamond)).not.toThrow();
    expect(() => validate(fanOut)).not.toThrow();
    expect(() => validate(independent)).not.toThrow();
  });

  it("accepts an empty graph", () => {
    expect(() => validate([])).not.toThrow();
  });

  it("rejects a dependency on a task that does not exist", () => {
    expect(() => validate(danglingDep)).toThrow(UnknownDependencyError);
  });

  it("rejects a two-node cycle", () => {
    expect(() => validate(cyclic)).toThrow(CyclicDagError);
  });

  it("rejects a task that depends on itself", () => {
    expect(() =>
      validate([{ id: "A", dependsOn: ["A"], durationMs: 100 }])
    ).toThrow(CyclicDagError);
  });

  it("rejects a cycle buried downstream of a valid root", () => {
    expect(() =>
      validate([
        { id: "root", dependsOn: [], durationMs: 100 },
        { id: "A", dependsOn: ["root", "C"], durationMs: 100 },
        { id: "B", dependsOn: ["A"], durationMs: 100 },
        { id: "C", dependsOn: ["B"], durationMs: 100 },
      ])
    ).toThrow(CyclicDagError);
  });
});

// ── 4. run ───────────────────────────────────────────────────────────────────

describe("run", () => {
  it("handles an empty graph", () => {
    const result = run([]);
    expect(result.events).toEqual([]);
    expect(result.totalDurationMs).toBe(0);
  });

  it("runs a single task", () => {
    const result = run([{ id: "solo", dependsOn: [], durationMs: 250 }]);
    expect(result.events).toEqual([
      { type: "started", taskId: "solo", at: 0 },
      { type: "completed", taskId: "solo", at: 250 },
    ]);
    expect(result.totalDurationMs).toBe(250);
  });

  it("runs a chain strictly in order", () => {
    const result = run(chain);
    expect(result.events).toEqual([
      { type: "started", taskId: "A", at: 0 },
      { type: "completed", taskId: "A", at: 100 },
      { type: "started", taskId: "B", at: 100 },
      { type: "completed", taskId: "B", at: 300 },
      { type: "started", taskId: "C", at: 300 },
      { type: "completed", taskId: "C", at: 600 },
    ]);
    expect(result.totalDurationMs).toBe(600);
  });

  it("starts independent tasks at the same instant", () => {
    const result = run(independent);
    expect(timeOf(result.events, "started", "p")).toBe(0);
    expect(timeOf(result.events, "started", "q")).toBe(0);
    expect(timeOf(result.events, "started", "r")).toBe(0);
    // 300, not 600 — they overlap rather than queueing
    expect(result.totalDurationMs).toBe(300);
  });

  it("executes the diamond with the expected log", () => {
    const result = run(diamond);
    expect(result.events).toEqual([
      { type: "started", taskId: "fetch", at: 0 },
      { type: "completed", taskId: "fetch", at: 300 },
      { type: "started", taskId: "transform-a", at: 300 },
      { type: "started", taskId: "transform-b", at: 300 },
      { type: "completed", taskId: "transform-a", at: 600 },
      { type: "completed", taskId: "transform-b", at: 900 },
      { type: "started", taskId: "load", at: 900 },
      { type: "completed", taskId: "load", at: 1000 },
    ]);
  });

  it("makes the join wait for the SLOWER branch", () => {
    const result = run(diamond);
    // 300 + max(300, 600) + 100 = 1000. Sequential would be 1300.
    expect(result.totalDurationMs).toBe(1000);
    expect(timeOf(result.events, "started", "load")).toBe(900);
  });

  it("fans out to all children at once", () => {
    const result = run(fanOut);
    for (const id of ["x", "y", "z"]) {
      expect(timeOf(result.events, "started", id)).toBe(100);
    }
    expect(result.totalDurationMs).toBe(600);
  });

  it("emits exactly one started and one completed per task", () => {
    const result = run(diamond);
    for (const task of diamond) {
      const own = result.events.filter((e) => e.taskId === task.id);
      expect(own.map((e) => e.type)).toEqual(["started", "completed"]);
    }
  });

  it("never starts a task before all of its dependencies completed", () => {
    for (const graph of [chain, diamond, fanOut, independent]) {
      const result = run(graph);
      for (const task of graph) {
        const startedAt = timeOf(result.events, "started", task.id);
        expect(startedAt).toBeDefined();
        for (const depId of task.dependsOn) {
          const depDoneAt = timeOf(result.events, "completed", depId);
          expect(depDoneAt).toBeDefined();
          expect(startedAt as number).toBeGreaterThanOrEqual(
            depDoneAt as number
          );
        }
      }
    }
  });

  it("produces a log that replays back to all-done", () => {
    const result = run(diamond);
    const state = replay(diamond, result.events);
    for (const task of diamond) {
      expect(state.get(task.id)).toBe("done");
    }
  });

  it("refuses to execute an invalid graph", () => {
    expect(() => run(cyclic)).toThrow(CyclicDagError);
    expect(() => run(danglingDep)).toThrow(UnknownDependencyError);
  });

  it("is deterministic — same graph, same log, every time", () => {
    expect(run(diamond)).toEqual(run(diamond));
  });
});
