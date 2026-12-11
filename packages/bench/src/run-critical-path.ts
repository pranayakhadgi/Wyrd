/**
 * Feasibility benchmark: how long does the orchestrator's real
 * computeCriticalPath take on seeded synthetic layered DAGs?
 *
 * Usage (from repo root, after `pnpm build`):
 *   pnpm --filter @wyrd/bench bench:critical-path -- \
 *     --out ../../bench-results/critical_path.csv --seed 486 --trials 50
 *
 * Measures ONLY the in-process DAG analysis (validation + Kahn topo sort +
 * longest-path DP). No Postgres, no NATS, no workers, no rendering.
 */
import { writeFileSync, mkdirSync } from "node:fs";
import { dirname, resolve } from "node:path";
import { cpus, totalmem, platform, release, arch } from "node:os";
import { performance } from "node:perf_hooks";
import { computeCriticalPath } from "@wyrd/orchestrator/dist/dag/critical-path.js";
import { generateLayeredDag } from "./generate.js";
import { median, percentile } from "./stats.js";

function arg(name: string, fallback: string): string {
  const i = process.argv.indexOf(`--${name}`);
  return i >= 0 && process.argv[i + 1] !== undefined ? process.argv[i + 1]! : fallback;
}

const seed = Number(arg("seed", "486"));
const trials = Number(arg("trials", "50"));
const warmup = Number(arg("warmup", "10"));
const maxFanIn = Number(arg("max-fan-in", "3"));
const sizes = arg("sizes", "10,50,100,300,1000").split(",").map(Number);
const out = resolve(arg("out", "bench-results/feasibility_critical_path.csv"));

/** Depth grows with sqrt(n): 10->4, 50->8, 100->10, 300->18, 1000->32. */
const depthFor = (n: number) => Math.max(3, Math.ceil(Math.sqrt(n)));

const rows: string[] = [
  "n,edges,median_ms,p95_ms,max_ms,depth,max_fan_in,trials,warmup,seed,critical_path_hops,critical_path_ms",
];
for (const n of sizes) {
  const depth = depthFor(n);
  const dag = generateLayeredDag({ n, depth, maxFanIn, seed: seed + n });
  for (let i = 0; i < warmup; i++) computeCriticalPath(dag.tasks);
  const samples: number[] = [];
  let last = computeCriticalPath(dag.tasks);
  for (let i = 0; i < trials; i++) {
    const t0 = performance.now();
    last = computeCriticalPath(dag.tasks);
    samples.push(performance.now() - t0);
  }
  const f = (x: number) => x.toFixed(4);
  rows.push(
    [
      n, dag.edges, f(median(samples)), f(percentile(samples, 95)), f(Math.max(...samples)),
      depth, maxFanIn, trials, warmup, seed + n, last.path.length - 1, last.totalDurationMs,
    ].join(","),
  );
  console.log(rows[rows.length - 1]);
}

mkdirSync(dirname(out), { recursive: true });
writeFileSync(out, rows.join("\n") + "\n");
console.log(
  JSON.stringify({
    wrote: out,
    node: process.version,
    platform: `${platform()} ${release()} ${arch()}`,
    cpu: cpus()[0]?.model,
    cpus: cpus().length,
    memGiB: +(totalmem() / 2 ** 30).toFixed(1),
    date: new Date().toISOString(),
  }),
);
