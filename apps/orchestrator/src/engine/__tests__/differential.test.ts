/**
 * Differential test: the orchestrator's projection against Wyrd Zero, the
 * reference implementation (ADR-0007). When they disagree, Wyrd Zero is right.
 *
 * Three checks per fixture:
 *   1. Every prefix of Wyrd Zero's execution log projects to the same status
 *      per task and the same dispatch frontier as Wyrd Zero's replay/runnable.
 *   2. Driving the orchestrator's project + runnable through Wyrd Zero's
 *      virtual-clock loop reproduces Wyrd Zero's log exactly.
 *   3. The critical path GET /workflows/:id reports equals Wyrd Zero's makespan
 *      (they must agree, because Wyrd Zero assumes an unbounded worker pool).
 *
 * This compares the pure fold only. The distributed engine, where real
 * workers finish in any order, will be compared by dispatch sets, not by exact
 * log (team/engine/DECISIONS.md D-7).
 */
import { describe, it, expect } from "vitest";
import type { WyrdEvent } from "@wyrd/event-schemas";
import * as zero from "@wyrd/wyrd-zero";
import { chain, diamond, fanOut, independent } from "@wyrd/wyrd-zero/fixtures";
import { project } from "../projection.js";
import { runnable } from "../gating.js";
import { computeCriticalPath } from "../../dag/critical-path.js";

const WF = "22222222-2222-4222-8222-222222222222";
/** Map Wyrd Zero's virtual milliseconds onto a real timestamp. */
const at = (ms: number): string => new Date(Date.UTC(2026, 10, 13) + ms).toISOString();

function createdEvents(tasks: zero.Task[]): WyrdEvent[] {
  return tasks.map((t) => ({
    type: "TaskCreatedEvent",
    occurredAt: at(0),
    workflowId: WF,
    taskId: t.id,
    name: t.id,
    dependsOn: t.dependsOn,
    workerHint: "any",
    estimatedDurationMs: t.durationMs,
    spec: { kind: "noop" },
  }));
}

function translate(e: zero.WyrdEvent, tasks: zero.Task[]): WyrdEvent {
  if (e.type === "started") {
    return { type: "TaskStartedEvent", occurredAt: at(e.at), workflowId: WF, taskId: e.taskId, workerId: "sim", workerType: "node" };
  }
  const durationMs = tasks.find((t) => t.id === e.taskId)?.durationMs ?? 0;
  return { type: "TaskCompletedEvent", occurredAt: at(e.at), workflowId: WF, taskId: e.taskId, workerId: "sim", durationMs };
}

/** Wyrd Zero's run() loop, with the orchestrator's projection doing the thinking. */
function runWithProjection(tasks: zero.Task[]): zero.WyrdEvent[] {
  const log: WyrdEvent[] = createdEvents(tasks);
  const out: zero.WyrdEvent[] = [];
  const inFlight = new Map<string, number>();
  let now = 0;
  for (;;) {
    for (const task of runnable(project(log))) {
      out.push({ type: "started", taskId: task.id, at: now });
      log.push(translate({ type: "started", taskId: task.id, at: now }, tasks));
      inFlight.set(task.id, now + (task.estimatedDurationMs ?? 0));
    }
    if (inFlight.size === 0) return out;
    now = Math.min(...inFlight.values());
    for (const task of tasks) {
      if (inFlight.get(task.id) === now) {
        out.push({ type: "completed", taskId: task.id, at: now });
        log.push(translate({ type: "completed", taskId: task.id, at: now }, tasks));
        inFlight.delete(task.id);
      }
    }
  }
}

const fixtures: Record<string, zero.Task[]> = { chain, diamond, fanOut, independent };

describe.each(Object.entries(fixtures))("projection agrees with Wyrd Zero — %s", (_name, tasks) => {
  const reference = zero.run(tasks);

  it("matches status and frontier after every event of the reference log", () => {
    for (let k = 0; k <= reference.events.length; k++) {
      const prefix = reference.events.slice(0, k);
      const ours = project([...createdEvents(tasks), ...prefix.map((e) => translate(e, tasks))]);

      const theirs = zero.replay(tasks, prefix);
      // Wyrd Zero has no "ready": it is its "pending" that runnable() returns.
      const ourStatus = new Map(
        [...ours.tasks.values()].map((t) => [t.id, t.status === "ready" ? "pending" : t.status])
      );
      expect(ourStatus, `statuses after ${k} events`).toEqual(theirs);
      expect(runnable(ours).map((t) => t.id), `frontier after ${k} events`).toEqual(
        zero.runnable(tasks, theirs).map((t) => t.id)
      );
      expect(ours.anomalies).toEqual([]);
    }
  });

  it("reproduces the reference execution log exactly on a virtual clock", () => {
    expect(runWithProjection(tasks)).toEqual(reference.events);
  });

  it("reports a critical path equal to the reference makespan", () => {
    const cp = computeCriticalPath(tasks.map((t) => ({ id: t.id, dependsOn: t.dependsOn, estimatedDurationMs: t.durationMs })));
    expect(cp.totalDurationMs).toBe(reference.totalDurationMs);
  });
});
