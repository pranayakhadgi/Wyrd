// In-process handler-level benchmark of worker-node's `execute(kind,input)`.
// Output: one JSON line per config. Usage: node bench-node.mjs
import { performance } from "node:perf_hooks";
import { execute } from "./handlers-5b34497.mjs";
const CONFIGS = JSON.parse(process.env.CONFIGS ?? "null") ?? (await import("./configs.mjs")).CONFIGS;
const TRIALS = 5;
const q = (a, p) => { const s = [...a].sort((x, y) => x - y); return s[Math.min(s.length - 1, Math.ceil(p * s.length) - 1)]; };
async function trial(c) {
  const lat = new Array(c.n); let next = 0;
  const loop = async () => { for (;;) { const i = next++; if (i >= c.n) return; const t = performance.now(); await execute(c.kind, c.input); lat[i] = performance.now() - t; } };
  const t0 = performance.now();
  await Promise.all(Array.from({ length: c.conc }, loop));
  return { wallMs: performance.now() - t0, lat };
}
for (const c of CONFIGS) {
  for (let i = 0; i < c.warm; i++) await execute(c.kind, c.input);
  const thr = [], all = [];
  for (let t = 0; t < TRIALS; t++) { const r = await trial(c); thr.push(c.n / (r.wallMs / 1000)); all.push(...r.lat); }
  thr.sort((a, b) => a - b);
  console.log(JSON.stringify({ lang: "ts", name: c.name, kind: c.kind, conc: c.conc, n: c.n, trials: TRIALS,
    lat_median_ms: q(all, .5), lat_p95_ms: q(all, .95), lat_min_ms: Math.min(...all), lat_max_ms: Math.max(...all),
    thr_median_per_s: thr[2], thr_min_per_s: thr[0], thr_max_per_s: thr[TRIALS - 1] }));
}
