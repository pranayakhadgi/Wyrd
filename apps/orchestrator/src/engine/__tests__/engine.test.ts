/**
 * The engine: dependency gating at dispatch, the result path, and recovery.
 * Contract: team/architect/INTERFACE.md (ResultSink, TaskPublisher,
 * EventAppender, one dispatchReady path, in-memory published set).
 *
 * Every dependency is a fake, so this runs with no Postgres and no NATS.
 */
import { describe, it, expect, beforeEach } from "vitest";
import type { PoolClient } from "pg";
import type { TaskCreatedEvent, WyrdEvent } from "@wyrd/event-schemas";
import * as zero from "@wyrd/wyrd-zero";
import { chain, diamond as zeroDiamond, fanOut, independent } from "@wyrd/wyrd-zero/fixtures";
import { createEngine, type Engine } from "../engine.js";
import { idempotencyKey, type EventAppender, type ResultEvent, type TaskPublisher } from "../types.js";

const WF = "55555555-5555-4555-8555-555555555555";
const T0 = "2026-11-13T12:00:00.000Z";

const created = (taskId: string, dependsOn: string[] = [], workflowId = WF): TaskCreatedEvent => ({
  type: "TaskCreatedEvent", occurredAt: T0, workflowId, taskId, name: taskId,
  dependsOn, workerHint: "any", estimatedDurationMs: 100, spec: { kind: "noop" },
});
const result = (type: ResultEvent["type"], taskId: string, workflowId = WF): ResultEvent => {
  const base = { occurredAt: T0, workflowId, taskId, workerId: "w1" };
  if (type === "TaskStartedEvent") return { ...base, type, workerType: "node" };
  if (type === "TaskCompletedEvent") return { ...base, type, durationMs: 1 };
  return { ...base, type, errorMessage: "boom", retryCount: 0 };
};
const meta = (e: ResultEvent, deliveryCount = 1) => ({ idempotencyKey: idempotencyKey(e), deliveryCount, streamSeq: 1 });

const diamond = [
  created("fetch"),
  created("transform-a", ["fetch"]),
  created("transform-b", ["fetch"]),
  created("load", ["transform-a", "transform-b"]),
];

// ── Fakes ────────────────────────────────────────────────────────────────────

class FakeStore implements EventAppender {
  rows: WyrdEvent[] = [];
  keys = new Set<string>();
  failNext = false;
  async append(_client: PoolClient, event: WyrdEvent, key: string | null): Promise<"inserted" | "duplicate"> {
    if (this.failNext) { this.failNext = false; throw new Error("ECONNREFUSED"); }
    if (key !== null && this.keys.has(key)) return "duplicate";
    if (key !== null) this.keys.add(key);
    this.rows.push(event);
    return "inserted";
  }
}

class FakePublisher implements TaskPublisher {
  published: string[] = [];
  failFor = new Set<string>();
  onPublish: (e: TaskCreatedEvent) => void = () => {};
  async publishTask(event: TaskCreatedEvent, attempt: number): Promise<void> {
    if (this.failFor.has(event.taskId)) throw new Error("no PubAck");
    expect(attempt).toBe(1);
    this.published.push(event.taskId);
    this.onPublish(event);
  }
}

let store: FakeStore;
let publisher: FakePublisher;
let warnings: string[];
let engine: Engine;

function makeEngine(): Engine {
  return createEngine({
    appender: store,
    publisher,
    withTransaction: (fn) => fn({} as PoolClient),
    loadAllEvents: async () => [...store.rows],
    warn: (msg) => warnings.push(msg),
  });
}

/** The POST path: rows committed, then the engine told about them. */
async function submit(events: TaskCreatedEvent[]): Promise<void> {
  for (const e of events) await store.append({} as PoolClient, e, null);
  engine.ingest(events);
  await engine.dispatchReady(events[0]?.workflowId ?? WF);
}

beforeEach(() => {
  store = new FakeStore();
  publisher = new FakePublisher();
  warnings = [];
  engine = makeEngine();
});

// ── Gating ───────────────────────────────────────────────────────────────────

describe("dispatchReady — dependency gating", () => {
  it("publishes only the roots of a new workflow", async () => {
    await submit(diamond);
    expect(publisher.published).toEqual(["fetch"]);
  });

  it("releases children only after their dependency completes, in creation order", async () => {
    await submit(diamond);
    await engine.onResult(result("TaskStartedEvent", "fetch"), meta(result("TaskStartedEvent", "fetch")));
    expect(publisher.published).toEqual(["fetch"]);

    const done = result("TaskCompletedEvent", "fetch");
    await engine.onResult(done, meta(done));
    expect(publisher.published).toEqual(["fetch", "transform-a", "transform-b"]);
  });

  it("holds the join until the LAST dependency completes", async () => {
    await submit(diamond);
    for (const id of ["fetch", "transform-a"]) {
      const e = result("TaskCompletedEvent", id);
      await engine.onResult(e, meta(e));
    }
    expect(publisher.published).not.toContain("load");
    const last = result("TaskCompletedEvent", "transform-b");
    await engine.onResult(last, meta(last));
    expect(publisher.published.at(-1)).toBe("load");
  });

  it("never publishes the same task twice from one process", async () => {
    await submit(diamond);
    await engine.dispatchReady(WF);
    await engine.dispatchReady(WF);
    expect(publisher.published).toEqual(["fetch"]);
  });

  it("does not release anything downstream of a failure", async () => {
    await submit(diamond);
    const f = result("TaskFailedEvent", "fetch");
    await engine.onResult(f, meta(f));
    expect(publisher.published).toEqual(["fetch"]);
    expect(engine.getState(WF)?.tasks.get("fetch")?.status).toBe("failed");
  });
});

// ── Result path ──────────────────────────────────────────────────────────────

describe("onResult", () => {
  it("returns 'applied' after the row is stored and the state folded", async () => {
    await submit(diamond);
    const e = result("TaskCompletedEvent", "fetch");
    await expect(engine.onResult(e, meta(e))).resolves.toBe("applied");
    expect(store.rows.at(-1)).toEqual(e);
    expect(engine.getState(WF)?.tasks.get("fetch")?.status).toBe("done");
  });

  it("returns 'duplicate' for a key already stored, changes nothing, and counts it", async () => {
    await submit(diamond);
    const e = result("TaskCompletedEvent", "fetch");
    await engine.onResult(e, meta(e));
    const before = publisher.published.length;
    await expect(engine.onResult(e, meta(e, 2))).resolves.toBe("duplicate");
    expect(publisher.published.length).toBe(before);
    expect(engine.stats()).toMatchObject({ applied: 1, duplicates: 1, redeliveries: 1 });
  });

  it("rejects when the store write fails, so the consumer naks — and nothing moves", async () => {
    await submit(diamond);
    store.failNext = true;
    const e = result("TaskCompletedEvent", "fetch");
    await expect(engine.onResult(e, meta(e))).rejects.toThrow("ECONNREFUSED");
    expect(engine.getState(WF)?.tasks.get("fetch")?.status).toBe("ready");
    expect(publisher.published).toEqual(["fetch"]);
  });

  it("still resolves 'applied' when a publish fails after commit, and retries on the next dispatch", async () => {
    await submit(diamond);
    publisher.failFor.add("transform-b");
    const e = result("TaskCompletedEvent", "fetch");
    await expect(engine.onResult(e, meta(e))).resolves.toBe("applied");
    expect(publisher.published).toEqual(["fetch", "transform-a"]);
    expect(warnings.join("\n")).toContain("transform-b");

    publisher.failFor.clear();
    await engine.dispatchReady(WF);
    expect(publisher.published).toEqual(["fetch", "transform-a", "transform-b"]);
  });

  it("stores a result for a workflow it has never seen and reports it as an anomaly", async () => {
    const e = result("TaskCompletedEvent", "ghost", "66666666-6666-4666-8666-666666666666");
    await expect(engine.onResult(e, meta(e))).resolves.toBe("applied");
    expect(engine.getState(e.workflowId)?.anomalies).toHaveLength(1);
  });
});

// ── Recovery ─────────────────────────────────────────────────────────────────

describe("start — replay and republish the frontier", () => {
  it("rebuilds state from the log and republishes ready tasks; running and finished ones stay put", async () => {
    await submit(diamond);
    for (const e of [result("TaskCompletedEvent", "fetch"), result("TaskStartedEvent", "transform-a")]) {
      await engine.onResult(e, meta(e));
    }
    // crash: a new process with an empty published set, same store
    publisher = new FakePublisher();
    engine = makeEngine();
    await engine.start();

    expect(engine.getState(WF)?.tasks.get("fetch")?.status).toBe("done");
    expect(engine.getState(WF)?.tasks.get("transform-a")?.status).toBe("running");
    expect(publisher.published).toEqual(["transform-b"]);
  });

  it("does not dispatch anything for a completed workflow", async () => {
    await submit([created("solo")]);
    const e = result("TaskCompletedEvent", "solo");
    await engine.onResult(e, meta(e));
    publisher = new FakePublisher();
    engine = makeEngine();
    await engine.start();
    expect(publisher.published).toEqual([]);
  });

  it("keeps running an independent branch of a failed workflow after restart, like the live path does", async () => {
    await submit([created("bad"), created("after-bad", ["bad"]), created("good"), created("after-good", ["good"])]);
    const f = result("TaskFailedEvent", "bad");
    await engine.onResult(f, meta(f));
    expect(publisher.published).toEqual(["bad", "good"]);

    publisher = new FakePublisher();
    engine = makeEngine();
    await engine.start();
    expect(publisher.published).toEqual(["good"]);
  });

  it("recovers several workflows independently", async () => {
    const other = "77777777-7777-4777-8777-777777777777";
    await submit(diamond);
    await submit([created("x", [], other), created("y", ["x"], other)]);
    const e = result("TaskCompletedEvent", "x", other);
    await engine.onResult(e, meta(e));

    publisher = new FakePublisher();
    engine = makeEngine();
    await engine.start();
    expect(publisher.published.sort()).toEqual(["fetch", "y"]);
  });
});

// ── Differential: the engine's dispatch order vs Wyrd Zero ───────────────────

describe.each(Object.entries({ chain, diamond: zeroDiamond, fanOut, independent }))(
  "engine dispatch agrees with Wyrd Zero — %s",
  (_name, tasks) => {
    it("publishes each task at the instant Wyrd Zero starts it, in the same order", async () => {
      const wf = "88888888-8888-4888-8888-888888888888";
      let now = 0;
      const inFlight = new Map<string, number>();
      const dispatched: { taskId: string; at: number }[] = [];
      publisher.onPublish = (e) => {
        dispatched.push({ taskId: e.taskId, at: now });
        inFlight.set(e.taskId, now + (tasks.find((t) => t.id === e.taskId)?.durationMs ?? 0));
      };

      await submit(tasks.map((t) => created(t.id, t.dependsOn, wf)));
      while (inFlight.size > 0) {
        now = Math.min(...inFlight.values());
        for (const t of tasks) {
          if (inFlight.get(t.id) !== now) continue;
          inFlight.delete(t.id);
          const e = result("TaskCompletedEvent", t.id, wf);
          await engine.onResult(e, meta(e));
        }
      }

      const expected = zero.run(tasks).events
        .filter((e) => e.type === "started")
        .map((e) => ({ taskId: e.taskId, at: e.at }));
      expect(dispatched).toEqual(expected);
    });
  }
);
