import { describe, it, expect } from "vitest";
import { run, type Task } from "@wyrd/wyrd-zero/dist/wyrd-zero.js";
import { generateLayeredDag } from "../generate.js";
import {
  ZeroBackend,
  DistributedBackend,
  NotImplementedError,
  crashAtFraction,
  resumeFromLog,
  toCsvRow,
  csvHeader,
  EXPERIMENT_COLUMNS,
  type Workload,
} from "../harness/index.js";

const workload = (n: number, seed = 1): Workload => {
  const depth = Math.ceil(Math.sqrt(n));
  const d = generateLayeredDag({ n, depth, maxFanIn: 3, seed });
  return { n, depth, maxFanIn: 3, seed, tasks: d.tasks, edges: d.edges };
};

describe("resumeFromLog", () => {
  it("with nothing in flight at the end, reproduces Wyrd Zero's run() exactly", () => {
    const tasks: Task[] = workload(50).tasks.map((t) => ({
      id: t.id, dependsOn: t.dependsOn, durationMs: t.estimatedDurationMs,
    }));
    const ref = run(tasks);
    const resumed = resumeFromLog(tasks, [], 0);
    expect(resumed.events).toEqual(ref.events);
    expect(resumed.makespanMs).toBe(ref.totalDurationMs);
    expect(resumed.redispatched).toBe(0);
  });
});

describe("ZeroBackend", () => {
  const backend = new ZeroBackend();

  it("uncrashed trial completes with no duplicates and null for unmeasurable criteria", async () => {
    const r = await backend.runTrial({ workload: workload(30), trial: 0 });
    expect(r.completed).toBe(true);
    expect(r.crashed).toBe(false);
    expect(r.duplicatesVisible).toBe(0);
    expect(r.latencyP95Ms).toBeNull();
    expect(r.workerShare).toBeNull();
  });

  it.each([0.25, 0.5, 0.75])("crash at %s: exact rebuild, completes, no visible duplicates", async (f) => {
    const r = await backend.runTrial({ workload: workload(100, 7), trial: 0, crashAt: crashAtFraction(f) });
    expect(r.crashed).toBe(true);
    expect(r.exactRebuild).toBe(true);
    expect(r.completed).toBe(true);
    expect(r.duplicatesVisible).toBe(0);
    expect(r.makespanMs).toBeGreaterThanOrEqual(r.referenceMakespanMs!);
  });
});

describe("DistributedBackend", () => {
  it("is a typed stub that fails loudly", async () => {
    const b = new DistributedBackend({
      orchestratorUrl: "http://localhost:3000", eventsUrl: "http://localhost:3000/events",
      killCommand: "", restartCommand: "", workers: [],
    });
    await expect(b.runTrial({ workload: workload(10), trial: 0 })).rejects.toBeInstanceOf(NotImplementedError);
  });
});

describe("CSV", () => {
  it("rows have exactly as many cells as the header; null metrics are empty", async () => {
    const spec = { workload: workload(10), trial: 3 };
    const row = toCsvRow(spec, await new ZeroBackend().runTrial(spec));
    expect(csvHeader().split(",")).toHaveLength(EXPERIMENT_COLUMNS.length);
    // notes contain a comma and are quoted; strip the quoted field before counting
    const cells = row.replace(/"[^"]*"/g, "Q").split(",");
    expect(cells).toHaveLength(EXPERIMENT_COLUMNS.length);
    expect(cells[EXPERIMENT_COLUMNS.indexOf("latency_p95_ms")]).toBe("");
  });
});
