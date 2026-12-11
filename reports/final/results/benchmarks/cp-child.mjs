// child: node --expose-gc cp-child.mjs <version> <shape> <n> <warmup> <reps>
// Emits one JSON line per event. The parent enforces the per-call 60 s cap by killing this process.
import { performance } from "node:perf_hooks";
import { createHash } from "node:crypto";
import { generateLayeredDag } from "./gen/generate.js";
const [version, shape, nS, wS, rS] = process.argv.slice(2);
const n = +nS, warmup = +wS, reps = +rS;
const depth = shape === "sqrt" ? Math.max(3, Math.ceil(Math.sqrt(n))) : 10;
const maxFanIn = 3, seed = 486 + n;
const { computeCriticalPath } = await import(`./impl/critical-path-${version}.mjs`);
const out = (o) => process.stdout.write(JSON.stringify(o) + "\n");
const g0 = performance.now();
const dag = generateLayeredDag({ n, depth, maxFanIn, seed });
const genMs = performance.now() - g0;
const hash = createHash("sha256").update(JSON.stringify(dag.tasks)).digest("hex").slice(0, 16);
out({ ev: "graph", version, shape, n, V: dag.tasks.length, E: dag.edges, depth, maxFanIn, seed, genMs, graphHash: hash, maxLayerWidth: Math.max(...dag.layers) });
let last;
for (let i = 0; i < warmup + reps; i++) {
  globalThis.gc?.();
  const t0 = performance.now();
  last = computeCriticalPath(dag.tasks);
  const ms = performance.now() - t0;
  out({ ev: i < warmup ? "warmup" : "run", i, ms, totalDurationMs: last.totalDurationMs, pathLen: last.path.length });
}
out({ ev: "done" });
