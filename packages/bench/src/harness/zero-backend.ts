import { performance } from "node:perf_hooks";
import {
  replay,
  runnable,
  run,
  type Task,
  type WyrdEvent,
  type Status,
} from "@wyrd/wyrd-zero/dist/wyrd-zero.js";
import type { Backend, TrialResult, TrialSpec } from "./types.js";

const toZeroTasks = (spec: TrialSpec): Task[] =>
  spec.workload.tasks.map((t) => ({
    id: t.id,
    dependsOn: t.dependsOn,
    durationMs: t.estimatedDurationMs,
  }));

/**
 * Continue a crashed workflow from its persisted log, using Wyrd Zero's own
 * replay() and runnable(). Tasks that were running at the crash are
 * re-dispatched (at-least-once): their first execution is treated as lost
 * with the orchestrator. The loop below mirrors Wyrd Zero's run().
 */
export function resumeFromLog(
  tasks: Task[],
  persisted: WyrdEvent[],
  crashAt: number,
): { events: WyrdEvent[]; makespanMs: number; redispatched: number } {
  const events = [...persisted];
  const inFlight = new Map<string, number>();
  let now = crashAt;
  const state = replay(tasks, events);
  let redispatched = 0;
  for (const task of tasks) {
    if (state.get(task.id) === "running") {
      events.push({ type: "started", taskId: task.id, at: now });
      inFlight.set(task.id, now + task.durationMs);
      redispatched++;
    }
  }
  for (;;) {
    for (const task of runnable(tasks, replay(tasks, events))) {
      events.push({ type: "started", taskId: task.id, at: now });
      inFlight.set(task.id, now + task.durationMs);
    }
    if (inFlight.size === 0) break;
    now = Math.min(...inFlight.values());
    for (const task of tasks) {
      if (inFlight.get(task.id) === now) {
        events.push({ type: "completed", taskId: task.id, at: now });
        inFlight.delete(task.id);
      }
    }
  }
  return { events, makespanMs: now, redispatched };
}

/** Independent incremental fold, kept deliberately separate from replay(). */
function liveStateAfter(tasks: Task[], log: WyrdEvent[]): Map<string, Status> {
  const s = new Map<string, Status>(tasks.map((t) => [t.id, "pending"]));
  for (const e of log) {
    const cur = s.get(e.taskId);
    if (e.type === "started" && cur === "pending") s.set(e.taskId, "running");
    else if (e.type === "completed") s.set(e.taskId, "done");
  }
  return s;
}

const sameState = (a: Map<string, Status>, b: Map<string, Status>) =>
  a.size === b.size && [...a].every(([k, v]) => b.get(k) === v);

/**
 * Runs trials against Wyrd Zero: the in-memory, virtual-clock reference
 * engine. Real end-to-end on the engine logic; NOT on Postgres, NATS,
 * workers or a browser, so observability and scalability are null.
 */
export class ZeroBackend implements Backend {
  readonly name = "zero";

  async runTrial(spec: TrialSpec): Promise<TrialResult> {
    const tasks = toZeroTasks(spec);
    const t0 = performance.now();
    const reference = run(tasks);
    const expected = reference.events.length;

    let crashIdx: number | null = null;
    if (spec.crashAt) {
      for (let i = 0; i < expected; i++) {
        if (spec.crashAt({ eventIndex: i, expectedEvents: expected, at: reference.events[i]!.at })) {
          crashIdx = i;
          break;
        }
      }
    }

    const base = {
      backend: this.name,
      referenceMakespanMs: reference.totalDurationMs,
      latencyMedianMs: null,
      latencyP95Ms: null,
      latencyMaxMs: null,
      workerShare: null,
      workerShareMaxDevPct: null,
    };

    if (crashIdx === null) {
      return {
        ...base,
        completed: true,
        events: expected,
        makespanMs: reference.totalDurationMs,
        wallMs: performance.now() - t0,
        crashed: false,
        crashEventIndex: null,
        exactRebuild: null,
        recoveryMs: null,
        duplicatesDelivered: 0,
        duplicatesVisible: 0,
        notes: "zero: in-memory engine, no workers/render",
      };
    }

    const persisted = reference.events.slice(0, crashIdx + 1);
    const preCrash = liveStateAfter(tasks, persisted);
    const r0 = performance.now();
    const rebuilt = replay(tasks, persisted);
    const recoveryMs = performance.now() - r0;
    const resumed = resumeFromLog(tasks, persisted, persisted[persisted.length - 1]!.at);

    const completions = new Map<string, number>();
    for (const e of resumed.events)
      if (e.type === "completed") completions.set(e.taskId, (completions.get(e.taskId) ?? 0) + 1);
    const duplicatesVisible = [...completions.values()].filter((c) => c > 1).length;
    const allDone = tasks.every((t) => completions.get(t.id) === 1);

    return {
      ...base,
      completed: allDone,
      events: resumed.events.length,
      makespanMs: resumed.makespanMs,
      wallMs: performance.now() - t0,
      crashed: true,
      crashEventIndex: crashIdx,
      exactRebuild: sameState(rebuilt, preCrash),
      recoveryMs,
      duplicatesDelivered: resumed.redispatched,
      duplicatesVisible,
      notes: "zero: replay of in-memory log; in-flight tasks re-dispatched",
    };
  }
}
