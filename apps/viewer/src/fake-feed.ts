/**
 * Fake event feed for the viewer. Generates a seeded DAG, executes it with
 * Wyrd Zero (virtual clock), then plays the resulting event log over SSE in
 * real time. The log is appended to feed-log.jsonl; if this process is killed
 * and restarted, it reloads the file and continues where it stopped, and a
 * reconnecting browser receives only what it missed (Last-Event-ID).
 *
 * Worker names are SIMULATED (round-robin labels); Wyrd Zero has no workers.
 *
 *   node dist/fake-feed.js --n 30 --seed 486 --speed 1 --port 5173 [--fresh]
 */
import { createServer, type ServerResponse } from "node:http";
import { readFileSync, appendFileSync, existsSync, writeFileSync, rmSync } from "node:fs";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import { performance } from "node:perf_hooks";
import { generateLayeredDag, median, percentile } from "@wyrd/bench/dist/index.js";
import { run } from "@wyrd/wyrd-zero/dist/wyrd-zero.js";
import { sseFrame, eventsAfter, type ViewerEvent } from "./protocol.js";

function arg(name: string, fallback: string): string {
  const i = process.argv.indexOf(`--${name}`);
  return i >= 0 && process.argv[i + 1] !== undefined ? process.argv[i + 1]! : fallback;
}
const here = dirname(fileURLToPath(import.meta.url));
const n = Number(arg("n", "30"));
const seed = Number(arg("seed", "486"));
const speed = Number(arg("speed", "1")); // sim ms per real ms
const port = Number(arg("port", "5173"));
const startDelayMs = Number(arg("start-delay", "1500"));
const logPath = join(here, "..", "feed-log.jsonl");
const latencyPath = join(here, "..", "latency.csv");
if (process.argv.includes("--fresh")) {
  rmSync(logPath, { force: true });
  rmSync(latencyPath, { force: true });
}

// Build the full deterministic script of events.
const depth = Math.max(3, Math.ceil(Math.sqrt(n)));
const dag = generateLayeredDag({ n, depth, maxFanIn: 3, seed });
const zero = run(dag.tasks.map((t) => ({ id: t.id, dependsOn: t.dependsOn, durationMs: t.estimatedDurationMs })));
const workers = ["ts-1", "ts-2", "go-1"];
const assigned = new Map<string, string>();
let rr = 0;
const script: ViewerEvent[] = [
  { seq: 1, type: "workflow", workflowId: `synthetic-n${n}-s${seed}`, tasks: dag.tasks.map((t) => ({ id: t.id, dependsOn: t.dependsOn })) },
];
for (const e of zero.events) {
  if (!assigned.has(e.taskId)) assigned.set(e.taskId, workers[rr++ % workers.length]!);
  script.push({ seq: script.length + 1, type: e.type, taskId: e.taskId, worker: assigned.get(e.taskId)!, simAt: e.at });
}
script.push({ seq: script.length + 1, type: "finished", makespanMs: zero.totalDurationMs });

// Durable log: reload what a previous process already emitted.
const log: ViewerEvent[] = existsSync(logPath)
  ? readFileSync(logPath, "utf8").split("\n").filter(Boolean).map((l) => JSON.parse(l) as ViewerEvent)
  : [];
if (log.length > 0) console.log(`[feed] restarted: reloaded ${log.length} events from ${logPath}`);

const clients = new Set<ServerResponse>();
const emittedAt = new Map<number, number>(); // seq -> server performance.now() at the latest send
const catchUp = new Set<number>(); // seqs last sent as Last-Event-ID catch-up, not live
const rtts: { seq: number; type: string; rtt: number }[] = []; // live sends only
if (!existsSync(latencyPath)) writeFileSync(latencyPath, "seq,type,rtt_ms,path\n");

function emit(ev: ViewerEvent) {
  log.push(ev);
  appendFileSync(logPath, JSON.stringify(ev) + "\n");
  emittedAt.set(ev.seq, performance.now());
  catchUp.delete(ev.seq);
  for (const c of clients) c.write(sseFrame(ev));
}

const html = readFileSync(join(here, "..", "public", "index.html"));
const server = createServer((req, res) => {
  const url = new URL(req.url ?? "/", "http://x");
  if (url.pathname === "/events") {
    res.writeHead(200, { "content-type": "text/event-stream", "cache-control": "no-cache", connection: "keep-alive" });
    res.write("retry: 1000\n\n");
    const last = req.headers["last-event-id"];
    for (const ev of eventsAfter(log, Array.isArray(last) ? last[0] : last)) {
      // Time from THIS send, so catch-up does not count as render latency;
      // it is logged separately (path=catchup) as the reconnect blind window.
      emittedAt.set(ev.seq, performance.now());
      catchUp.add(ev.seq);
      res.write(sseFrame(ev));
    }
    clients.add(res);
    req.on("close", () => clients.delete(res));
    return;
  }
  if (url.pathname === "/ack" && req.method === "POST") {
    let body = "";
    req.on("data", (c) => (body += c));
    req.on("end", () => {
      const { seq } = JSON.parse(body) as { seq: number };
      const t = emittedAt.get(seq);
      const rtt = t === undefined ? null : performance.now() - t;
      if (rtt !== null) {
        const type = log.find((e) => e.seq === seq)?.type ?? "?";
        const path = catchUp.has(seq) ? "catchup" : "live";
        if (path === "live") rtts.push({ seq, type, rtt });
        appendFileSync(latencyPath, `${seq},${type},${rtt.toFixed(3)},${path}\n`);
      }
      const xs = rtts.map((r) => r.rtt);
      res.writeHead(200, { "content-type": "application/json" });
      res.end(JSON.stringify(xs.length
        ? { seq, rttMs: rtt, count: xs.length, medianMs: median(xs), p95Ms: percentile(xs, 95), maxMs: Math.max(...xs) }
        : { seq, rttMs: rtt, count: 0 }));
    });
    return;
  }
  if (url.pathname === "/" || url.pathname === "/index.html") {
    res.writeHead(200, { "content-type": "text/html; charset=utf-8" });
    res.end(html);
    return;
  }
  res.writeHead(404).end();
});

server.listen(port, () => {
  console.log(`[feed] viewer at http://localhost:${port}/  (${n} tasks, seed ${seed}, ${script.length} events, makespan ${zero.totalDurationMs} sim ms)`);
  // Continue from the first event not yet in the durable log.
  const next = log.length;
  const baseSim = next > 1 ? ((script[next - 1] as { simAt?: number }).simAt ?? 0) : 0;
  const t0 = Date.now() + (next === 0 ? startDelayMs : 500);
  for (let i = next; i < script.length; i++) {
    const ev = script[i]!;
    const simAt = "simAt" in ev ? ev.simAt : ev.type === "finished" ? zero.totalDurationMs : baseSim;
    setTimeout(() => emit(ev), Math.max(0, t0 - Date.now() + (simAt - baseSim) / speed));
  }
});
