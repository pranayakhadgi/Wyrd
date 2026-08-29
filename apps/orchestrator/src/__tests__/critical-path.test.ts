import { describe, it, expect } from "vitest";
import {
  computeCriticalPath,
  CyclicDagError,
  UnknownDependencyError,
  type DagNode,
} from "../dag/critical-path.js";

// ── Helpers ──────────────────────────────────────────────────────────────────

function node(
  id: string,
  estimatedDurationMs: number,
  dependsOn: string[] = []
): DagNode {
  return { id, estimatedDurationMs, dependsOn };
}

// ── Tests ─────────────────────────────────────────────────────────────────────

describe("computeCriticalPath", () => {
  it("returns empty result for an empty graph", () => {
    const result = computeCriticalPath([]);
    expect(result.path).toEqual([]);
    expect(result.totalDurationMs).toBe(0);
  });

  it("handles a single node", () => {
    const result = computeCriticalPath([node("A", 5000)]);
    expect(result.path).toEqual(["A"]);
    expect(result.totalDurationMs).toBe(5000);
  });

  it("handles a linear chain", () => {
    // A(1s) → B(2s) → C(3s)  →  total 6s
    const result = computeCriticalPath([
      node("A", 1000),
      node("B", 2000, ["A"]),
      node("C", 3000, ["B"]),
    ]);
    expect(result.path).toEqual(["A", "B", "C"]);
    expect(result.totalDurationMs).toBe(6000);
  });

  it("does not depend on input node order", () => {
    const result = computeCriticalPath([
      node("C", 3000, ["B"]),
      node("A", 1000),
      node("B", 2000, ["A"]),
    ]);
    expect(result.path).toEqual(["A", "B", "C"]);
    expect(result.totalDurationMs).toBe(6000);
  });

  it("picks the longer branch as the critical path", () => {
    //       A(3s)
    //      /     \
    //   B(2s)   C(5s)   ← C is the critical branch
    //      \     /
    //       D(1s)
    // Critical path: A → C → D = 9s
    // Other path:    A → B → D = 6s
    const result = computeCriticalPath([
      node("A", 3000),
      node("B", 2000, ["A"]),
      node("C", 5000, ["A"]),
      node("D", 1000, ["B", "C"]),
    ]);
    expect(result.path).toEqual(["A", "C", "D"]);
    expect(result.totalDurationMs).toBe(9000);
  });

  it("handles a diamond DAG where both branches are equal length", () => {
    //   A(2s) → B(3s) → D(1s)
    //         → C(3s) /
    // Both paths are 6s; either B or C is a valid critical path — just check total
    const result = computeCriticalPath([
      node("A", 2000),
      node("B", 3000, ["A"]),
      node("C", 3000, ["A"]),
      node("D", 1000, ["B", "C"]),
    ]);
    expect(result.totalDurationMs).toBe(6000);
    expect(result.path).toContain("A");
    expect(result.path).toContain("D");
  });

  it("handles parallel independent chains — picks the longest", () => {
    // Chain 1: X(4s) → Y(2s) = 6s
    // Chain 2: P(1s) → Q(10s) = 11s  ← this is the critical path
    const result = computeCriticalPath([
      node("X", 4000),
      node("Y", 2000, ["X"]),
      node("P", 1000),
      node("Q", 10000, ["P"]),
    ]);
    expect(result.path).toEqual(["P", "Q"]);
    expect(result.totalDurationMs).toBe(11000);
  });

  it("correctly computes earliestStart times", () => {
    // A(2s) → B(3s) → C(1s)
    // EST: A=0, B=2000, C=5000
    const result = computeCriticalPath([
      node("A", 2000),
      node("B", 3000, ["A"]),
      node("C", 1000, ["B"]),
    ]);
    expect(result.earliestStart.get("A")).toBe(0);
    expect(result.earliestStart.get("B")).toBe(2000);
    expect(result.earliestStart.get("C")).toBe(5000);
  });

  it("treats missing estimatedDurationMs as 0", () => {
    const result = computeCriticalPath([
      { id: "A", dependsOn: [] },
      { id: "B", dependsOn: ["A"] },
    ]);
    expect(result.totalDurationMs).toBe(0);
    expect(result.path).toEqual(["A", "B"]);
  });

  it("handles a wide fan-out fan-in (multiple deps on the sink)", () => {
    // Source feeds 3 parallel tasks, all feeding into a sink
    //       A(1s) → B(5s) → E(1s)
    //             → C(3s) /
    //             → D(7s) /   ← D is the bottleneck
    // Critical path: A → D → E = 9s
    const result = computeCriticalPath([
      node("A", 1000),
      node("B", 5000, ["A"]),
      node("C", 3000, ["A"]),
      node("D", 7000, ["A"]),
      node("E", 1000, ["B", "C", "D"]),
    ]);
    expect(result.path).toEqual(["A", "D", "E"]);
    expect(result.totalDurationMs).toBe(9000);
  });

  // ── Error cases ─────────────────────────────────────────────────────────────

  it("throws CyclicDagError on a cycle", () => {
    expect(() =>
      computeCriticalPath([
        node("A", 1000, ["C"]),
        node("B", 1000, ["A"]),
        node("C", 1000, ["B"]),
      ])
    ).toThrow(CyclicDagError);
  });

  it("throws CyclicDagError on a self-loop", () => {
    expect(() => computeCriticalPath([node("A", 1000, ["A"])])).toThrow(
      CyclicDagError
    );
  });

  it("throws UnknownDependencyError when a dependsOn ID is not in the graph", () => {
    expect(() =>
      computeCriticalPath([node("A", 1000, ["ghost"])])
    ).toThrow(UnknownDependencyError);
  });
});
