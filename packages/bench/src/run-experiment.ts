/**
 * Experiment harness CLI. Writes one CSV row per trial (schema: harness/csv.ts).
 *
 *   pnpm --filter @wyrd/bench experiment -- --backend zero --out results.csv \
 *     --sizes 10,50,100 --trials 30 --seed 486 --crash none,0.25,0.5,0.75
 */
import { writeFileSync, mkdirSync } from "node:fs";
import { dirname, resolve } from "node:path";
import { generateLayeredDag } from "./generate.js";
import { csvHeader, toCsvRow } from "./harness/csv.js";
import { ZeroBackend } from "./harness/zero-backend.js";
import { crashAtFraction, type Backend, type Workload } from "./harness/types.js";

function arg(name: string, fallback: string): string {
  const i = process.argv.indexOf(`--${name}`);
  return i >= 0 && process.argv[i + 1] !== undefined ? process.argv[i + 1]! : fallback;
}

const backendName = arg("backend", "zero");
const seed = Number(arg("seed", "486"));
const trials = Number(arg("trials", "30"));
const maxFanIn = Number(arg("max-fan-in", "3"));
const sizes = arg("sizes", "10,50,100").split(",").map(Number);
const crashes = arg("crash", "none,0.25,0.5,0.75").split(",");
const out = resolve(arg("out", "bench-results/experiment.csv"));

if (backendName !== "zero") {
  console.error(`backend "${backendName}" is not available yet (only "zero")`);
  process.exit(2);
}
const backend: Backend = new ZeroBackend();

const rows = [csvHeader()];
let failures = 0;
for (const n of sizes) {
  for (let trial = 0; trial < trials; trial++) {
    const depth = Math.max(3, Math.ceil(Math.sqrt(n)));
    const s = seed + n * 1000 + trial; // a different DAG each trial, reproducible
    const dag = generateLayeredDag({ n, depth, maxFanIn, seed: s });
    const workload: Workload = { n, depth, maxFanIn, seed: s, tasks: dag.tasks, edges: dag.edges };
    for (const c of crashes) {
      const spec =
        c === "none"
          ? { workload, trial }
          : { workload, trial, crashAt: crashAtFraction(Number(c)), crashLabel: `frac=${c}` };
      const r = await backend.runTrial(spec);
      if (!r.completed || r.exactRebuild === false || (r.duplicatesVisible ?? 0) > 0) failures++;
      rows.push(toCsvRow(spec, r));
    }
  }
}
mkdirSync(dirname(out), { recursive: true });
writeFileSync(out, rows.join("\n") + "\n");
console.log(JSON.stringify({ wrote: out, rows: rows.length - 1, failures, node: process.version }));
if (failures > 0) process.exit(1);
