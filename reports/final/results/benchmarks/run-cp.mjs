// driver: runs each (version, shape, n) in a fresh child process; kills it if no output line for CAP_MS.
import { spawn } from "node:child_process";
import { writeFileSync, appendFileSync } from "node:fs";
const dir = new URL(".", import.meta.url).pathname;
const CAP_MS = 60_000;
const versions = ["615d92c", "4721035", "5b34497"];
const shapes = ["sqrt", "wide"];
const sizes = [100, 1000, 10000, 100000];
const raw = dir + "cp-raw.jsonl", csv = dir + "cp-runs.csv";
// RESUME mode: ONLY="wide:10000,wide:100000" appends only those (shape:n) cells to existing raw/csv.
const only = process.env.ONLY ? new Set(process.env.ONLY.split(",")) : null;
if (!only) { writeFileSync(raw, ""); writeFileSync(csv, "version,shape,n,V,E,depth,rep,ms,status\n"); }
for (const shape of shapes) for (const n of sizes) for (const version of versions) {
  if (only && !only.has(`${shape}:${n}`)) continue;
  const reps = n >= 100000 ? 7 : 15, warm = n >= 100000 ? 2 : n >= 10000 ? 3 : 5;
  await new Promise((res) => {
    const p = spawn("node", ["--expose-gc", dir + "cp-child.mjs", version, shape, n, warm, reps], { cwd: dir });
    let buf = "", g = null, timer, nRuns = 0, timedOut = false;
    const arm = () => { clearTimeout(timer); timer = setTimeout(() => { timedOut = true; p.kill("SIGKILL"); }, CAP_MS); };
    arm();
    p.stdout.on("data", (d) => {
      buf += d; let k;
      while ((k = buf.indexOf("\n")) >= 0) {
        const line = buf.slice(0, k); buf = buf.slice(k + 1); arm();
        appendFileSync(raw, line + "\n");
        const o = JSON.parse(line);
        if (o.ev === "graph") g = o;
        if (o.ev === "run") { nRuns++; appendFileSync(csv, [version, shape, n, g.V, g.E, g.depth, o.i, o.ms.toFixed(4), "ok"].join(",") + "\n"); }
      }
    });
    p.stderr.on("data", (d) => process.stderr.write(d));
    p.on("close", () => {
      clearTimeout(timer);
      if (timedOut) {
        const msg = { ev: "timeout", version, shape, n, capMs: CAP_MS, completedRunsBeforeTimeout: nRuns };
        appendFileSync(raw, JSON.stringify(msg) + "\n");
        appendFileSync(csv, [version, shape, n, g?.V ?? "", g?.E ?? "", g?.depth ?? "", "", "", `timeout>${CAP_MS / 1000}s(completed_runs=${nRuns})`].join(",") + "\n");
        console.log("TIMEOUT", version, shape, n, "after", nRuns, "measured runs");
      } else console.log("done", version, shape, n);
      res();
    });
  });
}
