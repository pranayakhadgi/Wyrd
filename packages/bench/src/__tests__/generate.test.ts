import { describe, it, expect } from "vitest";
import { computeCriticalPath } from "@wyrd/orchestrator/dist/dag/critical-path.js";
import { generateLayeredDag } from "../generate.js";
import { median, percentile } from "../stats.js";

describe("generateLayeredDag", () => {
  const opts = { n: 100, depth: 10, maxFanIn: 3, seed: 486 };

  it("is deterministic for the same seed", () => {
    expect(JSON.stringify(generateLayeredDag(opts))).toBe(
      JSON.stringify(generateLayeredDag(opts)),
    );
  });

  it("changes with the seed", () => {
    expect(JSON.stringify(generateLayeredDag(opts))).not.toBe(
      JSON.stringify(generateLayeredDag({ ...opts, seed: 487 })),
    );
  });

  it("has n unique tasks, every layer non-empty, fan-in within bounds", () => {
    const dag = generateLayeredDag(opts);
    expect(dag.tasks).toHaveLength(100);
    expect(new Set(dag.tasks.map((t) => t.id)).size).toBe(100);
    expect(dag.layers).toHaveLength(10);
    expect(dag.layers.every((c) => c >= 1)).toBe(true);
    for (const t of dag.tasks) expect(t.dependsOn.length).toBeLessThanOrEqual(3);
    expect(dag.edges).toBe(dag.tasks.reduce((s, t) => s + t.dependsOn.length, 0));
  });

  it("is accepted by the orchestrator's computeCriticalPath (acyclic, no dangling deps)", () => {
    for (const n of [10, 50, 100, 300, 1000]) {
      const depth = Math.ceil(Math.sqrt(n));
      const dag = generateLayeredDag({ n, depth, maxFanIn: 3, seed: n });
      const res = computeCriticalPath(dag.tasks);
      // Layered construction: the longest path in hops is exactly depth - 1,
      // and the weighted critical path can never have more hops than that.
      expect(res.path.length).toBeLessThanOrEqual(depth);
      expect(res.path.length).toBeGreaterThanOrEqual(1);
      // consecutive path entries must be real edges
      const byId = new Map(dag.tasks.map((t) => [t.id, t]));
      for (let i = 1; i < res.path.length; i++) {
        expect(byId.get(res.path[i]!)!.dependsOn).toContain(res.path[i - 1]);
      }
    }
  });

  it("rejects invalid options", () => {
    expect(() => generateLayeredDag({ ...opts, depth: 0 })).toThrow();
    expect(() => generateLayeredDag({ ...opts, depth: 101 })).toThrow();
    expect(() => generateLayeredDag({ ...opts, maxFanIn: 0 })).toThrow();
  });
});

describe("stats", () => {
  it("median and nearest-rank p95", () => {
    const xs = Array.from({ length: 20 }, (_, i) => i + 1);
    expect(median(xs)).toBe(10.5);
    expect(percentile(xs, 95)).toBe(19);
    expect(percentile(xs, 100)).toBe(20);
  });
});
