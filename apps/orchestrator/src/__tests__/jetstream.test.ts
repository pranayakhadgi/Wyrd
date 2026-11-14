/**
 * The results consumer's whole job is the ack rule: ack only after onResult
 * resolves, redeliver when it throws, never retry a message that can never
 * parse. Provisioning's job is to be safe on every start. Both are driven
 * through fakes here; no NATS server is needed.
 */
import { describe, it, expect, vi } from "vitest";
import {
  ensureConsumer,
  ensureStream,
  ensureStreams,
  handleResultMessage,
  idempotencyKey,
  nakDelayMs,
  runResultsLoop,
  RESULTS_CONSUMER_CONFIG,
  RESULTS_DURABLE,
  RESULTS_STREAM,
  RESULTS_STREAM_CONFIG,
  type OnResult,
  type ProvisioningApi,
  type ResultMessage,
} from "../nats/jetstream.js";
import { AckPolicy, RetentionPolicy } from "nats";

const silent = { log: vi.fn(), warn: vi.fn(), error: vi.fn() };

const completed = {
  type: "TaskCompletedEvent",
  occurredAt: "2026-11-13T12:00:00.000Z",
  workflowId: "wf-1",
  taskId: "load",
  workerId: "worker-node-1",
  durationMs: 12,
  result: "ok",
};

function fakeMsg(payload: unknown, redeliveryCount = 1, streamSequence = 7) {
  const calls: string[] = [];
  const msg: ResultMessage & {
    calls: string[];
    nakDelay?: number | undefined;
  } = {
    calls,
    info: { redeliveryCount, streamSequence },
    string: () =>
      typeof payload === "string" ? payload : JSON.stringify(payload),
    ack: () => void calls.push("ack"),
    nak: (ms?: number) => {
      calls.push("nak");
      msg.nakDelay = ms;
    },
    term: () => void calls.push("term"),
  };
  return msg;
}

const notFound = () =>
  Object.assign(new Error("stream not found"), { code: "404" });

function fakeJsm(
  existing: { streams?: Record<string, string[]>; consumers?: string[] } = {},
) {
  const streams = new Map(Object.entries(existing.streams ?? {}));
  const consumers = new Set(existing.consumers ?? []);
  const calls: string[] = [];
  const jsm: ProvisioningApi & { calls: string[] } = {
    calls,
    streams: {
      info: async (name) => {
        calls.push(`streams.info ${name}`);
        const subjects = streams.get(name);
        if (!subjects) throw notFound();
        return { config: { name, subjects } };
      },
      add: async (cfg) => {
        calls.push(`streams.add ${cfg.name}`);
        streams.set(cfg.name ?? "", cfg.subjects ?? []);
        return {};
      },
      update: async (name, cfg) => {
        calls.push(`streams.update ${name} ${JSON.stringify(cfg.subjects)}`);
        streams.set(name, cfg.subjects ?? []);
        return {};
      },
    },
    consumers: {
      info: async (stream, durable) => {
        calls.push(`consumers.info ${stream}/${durable}`);
        if (!consumers.has(`${stream}/${durable}`))
          throw new Error("consumer not found");
        return {};
      },
      add: async (stream, cfg) => {
        calls.push(`consumers.add ${stream}/${cfg.durable_name}`);
        consumers.add(`${stream}/${cfg.durable_name}`);
        return {};
      },
    },
  };
  return jsm;
}

describe("stream and consumer configuration", () => {
  it("keeps results (limits retention) so a second reader can count duplicates", () => {
    expect(RESULTS_STREAM_CONFIG.retention).toBe(RetentionPolicy.Limits);
    expect(RESULTS_STREAM_CONFIG.subjects).toEqual(["wyrd.results"]);
  });

  it("acks explicitly and never gives up on a result", () => {
    expect(RESULTS_CONSUMER_CONFIG.ack_policy).toBe(AckPolicy.Explicit);
    expect(RESULTS_CONSUMER_CONFIG.max_deliver).toBe(-1);
    expect(RESULTS_CONSUMER_CONFIG.durable_name).toBe(RESULTS_DURABLE);
  });
});

describe("ensureStream / ensureConsumer / ensureStreams", () => {
  it("creates the stream and durable consumer on a fresh server", async () => {
    const jsm = fakeJsm();
    await ensureStreams(jsm, silent);
    expect(jsm.calls).toContain(`streams.add ${RESULTS_STREAM}`);
    expect(jsm.calls).toContain(
      `consumers.add ${RESULTS_STREAM}/${RESULTS_DURABLE}`,
    );
  });

  it("is a no-op on the second start (idempotent)", async () => {
    const jsm = fakeJsm();
    await ensureStreams(jsm, silent);
    jsm.calls.length = 0;
    await ensureStreams(jsm, silent);
    expect(
      jsm.calls.some((c) => c.includes(".add") || c.includes(".update")),
    ).toBe(false);
  });

  it("never recreates an existing consumer, so its ack position survives restarts", async () => {
    const jsm = fakeJsm({
      consumers: [`${RESULTS_STREAM}/${RESULTS_DURABLE}`],
    });
    await expect(
      ensureConsumer(jsm, RESULTS_STREAM, RESULTS_CONSUMER_CONFIG, silent),
    ).resolves.toBe("unchanged");
  });

  it("repairs drifted subjects on an existing stream", async () => {
    const jsm = fakeJsm({
      streams: { [RESULTS_STREAM]: ["wyrd.results.old"] },
    });
    await expect(
      ensureStream(jsm, RESULTS_STREAM_CONFIG, silent),
    ).resolves.toBe("updated");
    expect(jsm.calls).toContain(
      `streams.update ${RESULTS_STREAM} ["wyrd.results"]`,
    );
  });

  it("treats losing a creation race to another replica as success", async () => {
    const jsm = fakeJsm();
    jsm.streams.add = async () => {
      throw new Error(
        "stream name already in use with a different configuration",
      );
    };
    await expect(
      ensureStream(jsm, RESULTS_STREAM_CONFIG, silent),
    ).resolves.toBe("unchanged");
  });

  it("surfaces errors that are not 'not found' (e.g. JetStream disabled)", async () => {
    const jsm = fakeJsm();
    jsm.streams.info = async () => {
      throw new Error("jetstream not enabled");
    };
    await expect(
      ensureStream(jsm, RESULTS_STREAM_CONFIG, silent),
    ).rejects.toThrow("jetstream not enabled");
  });
});

describe("handleResultMessage", () => {
  it("acks only after onResult resolves", async () => {
    const order: string[] = [];
    const msg = fakeMsg(completed);
    msg.ack = () => void order.push("ack");
    let release!: () => void;
    const onResult: OnResult = () =>
      new Promise<"applied" | "duplicate">((r) => {
        order.push("onResult started");
        release = () => {
          order.push("onResult resolved");
          r("applied");
        };
      });

    const pending = handleResultMessage(msg, onResult, silent);
    await Promise.resolve();
    expect(order).toEqual(["onResult started"]);
    release();
    await expect(pending).resolves.toBe("acked");
    expect(order).toEqual(["onResult started", "onResult resolved", "ack"]);
  });

  it("passes the parsed event and an idempotency key to onResult", async () => {
    const onResult = vi.fn<OnResult>().mockResolvedValue("applied");
    await handleResultMessage(fakeMsg(completed, 1, 42), onResult, silent);
    expect(onResult).toHaveBeenCalledWith(
      expect.objectContaining({ type: "TaskCompletedEvent", taskId: "load" }),
      {
        idempotencyKey: "wf-1:load:1:TaskCompletedEvent",
        deliveryCount: 1,
        streamSeq: 42,
      },
    );
  });

  it("naks with backoff (no ack) when onResult throws, so the result is redelivered", async () => {
    const msg = fakeMsg(completed, 2);
    const outcome = await handleResultMessage(
      msg,
      async () => {
        throw new Error("postgres down");
      },
      silent,
    );
    expect(outcome).toBe("nakked");
    expect(msg.calls).toEqual(["nak"]);
    expect(msg.nakDelay).toBe(nakDelayMs(2));
  });

  it("terminates a payload that can never parse, without calling onResult", async () => {
    const onResult = vi.fn<OnResult>();
    const msg = fakeMsg("{not json");
    await expect(handleResultMessage(msg, onResult, silent)).resolves.toBe(
      "terminated",
    );
    expect(msg.calls).toEqual(["term"]);
    expect(onResult).not.toHaveBeenCalled();
  });

  it("terminates a TaskCreatedEvent published to the results subject", async () => {
    const msg = fakeMsg({
      type: "TaskCreatedEvent",
      occurredAt: completed.occurredAt,
      workflowId: "wf-1",
      taskId: "t",
      name: "t",
    });
    await expect(
      handleResultMessage(msg, vi.fn<OnResult>(), silent),
    ).resolves.toBe("terminated");
  });

  it("reports redeliveries as duplicates in the log", async () => {
    const warn = vi.fn();
    await handleResultMessage(
      fakeMsg(completed, 3),
      vi.fn<OnResult>().mockResolvedValue("applied"),
      {
        ...silent,
        warn,
      },
    );
    expect(warn).toHaveBeenCalledWith(
      expect.stringContaining(
        "redelivery #3 of wf-1:load:1:TaskCompletedEvent",
      ),
    );
  });
});

describe("runResultsLoop", () => {
  it("processes in stream order and keeps going past a failure", async () => {
    const seen: number[] = [];
    async function* messages() {
      yield fakeMsg(completed, 1, 1);
      yield fakeMsg({ ...completed, taskId: "boom" }, 1, 2);
      yield fakeMsg("garbage", 1, 3);
      yield fakeMsg({ ...completed, taskId: "last" }, 1, 4);
    }
    const counts = await runResultsLoop(
      messages(),
      async (e, meta) => {
        seen.push(meta.streamSeq);
        if (e.taskId === "boom") throw new Error("x");
        return e.taskId === "last" ? "duplicate" : "applied";
      },
      silent,
    );
    expect(seen).toEqual([1, 2, 4]);
    expect(counts).toEqual({
      acked: 1,
      duplicate: 1,
      nakked: 1,
      terminated: 1,
    });
  });
});

describe("helpers", () => {
  it("idempotencyKey distinguishes event types of the same attempt", () => {
    const base = { ...completed } as Parameters<typeof idempotencyKey>[0];
    const started = {
      ...base,
      type: "TaskStartedEvent",
      workerType: "node",
    } as Parameters<typeof idempotencyKey>[0];
    expect(idempotencyKey(base)).not.toBe(idempotencyKey(started));
  });

  it("nakDelayMs backs off and caps", () => {
    expect([1, 2, 3, 50].map(nakDelayMs)).toEqual([
      1_000, 5_000, 15_000, 15_000,
    ]);
  });
});
