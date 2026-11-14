/**
 * These tests assert the wire contract, not the builders' internals.
 *
 * The meaningful question about a result event is not "does it have the fields
 * we wrote into it" — it is "will the process on the other end of NATS accept
 * it". So every builder here is checked by serialising it exactly as the
 * publisher does and feeding it back through `parseWyrdEvent`, the same
 * function the consumer uses. A field renamed in @wyrd/event-schemas fails
 * these tests rather than failing silently in a different process.
 */
import { describe, it, expect, vi } from "vitest";
import { parseWyrdEvent, RESULTS_SUBJECT } from "@wyrd/event-schemas";
import {
  createResultPublisher,
  taskCompleted,
  taskFailed,
  taskStarted,
  type ResultsTransport,
  type WorkerIdentity,
} from "../results.js";

const REF = { workflowId: "wf-001", taskId: "task-001" };
const IDENTITY: WorkerIdentity = {
  workerId: "worker-node-1",
  workerType: "node",
};

/** Round-trip an event through the wire format the publisher actually uses. */
function overTheWire(event: unknown) {
  return parseWyrdEvent(JSON.stringify(event));
}

describe("result event builders", () => {
  it("builds a TaskStartedEvent the consumer accepts", () => {
    const parsed = overTheWire(taskStarted(REF, IDENTITY));

    expect(parsed.success).toBe(true);
    if (!parsed.success) return;
    expect(parsed.event).toMatchObject({
      type: "TaskStartedEvent",
      workflowId: "wf-001",
      taskId: "task-001",
      workerId: "worker-node-1",
      workerType: "node",
    });
  });

  it("builds a TaskCompletedEvent carrying the handler's result", () => {
    const parsed = overTheWire(
      taskCompleted(REF, IDENTITY, 1500, { digest: "abc123" }),
    );

    expect(parsed.success).toBe(true);
    if (!parsed.success) return;
    expect(parsed.event).toMatchObject({
      type: "TaskCompletedEvent",
      durationMs: 1500,
      result: { digest: "abc123" },
    });
  });

  it("builds a TaskFailedEvent with retryCount defaulted to zero", () => {
    const parsed = overTheWire(taskFailed(REF, IDENTITY, "handler exploded"));

    expect(parsed.success).toBe(true);
    if (!parsed.success) return;
    expect(parsed.event).toMatchObject({
      type: "TaskFailedEvent",
      errorMessage: "handler exploded",
      retryCount: 0,
    });
  });

  it("stamps occurredAt as an ISO-8601 instant in UTC", () => {
    const { occurredAt } = taskStarted(REF, IDENTITY);

    expect(occurredAt).toMatch(/Z$/);
    expect(Number.isNaN(Date.parse(occurredAt))).toBe(false);
  });

  // The schema rejects a negative or fractional duration. A handler that
  // finishes inside the clock's resolution must not be able to produce one.
  it("never reports a duration the schema would reject", () => {
    expect(taskCompleted(REF, IDENTITY, -1, null).durationMs).toBe(0);
    expect(taskCompleted(REF, IDENTITY, 12.7, null).durationMs).toBe(13);
  });

  // `result` is optional in the schema, and plenty of handlers return nothing
  // worth reporting. Completion must still be publishable.
  it("completes without a result payload", () => {
    expect(
      overTheWire(taskCompleted(REF, IDENTITY, 5, undefined)).success,
    ).toBe(true);
  });
});

describe("createResultPublisher", () => {
  const noSleep = { sleep: async () => {} };

  /** A JetStream fake: records publishes, optionally failing the first N. */
  function fakeJs(failFirst = 0, duplicate = false) {
    const sent: { subject: string; payload: string; msgID: string }[] = [];
    let calls = 0;
    const transport: ResultsTransport = {
      publish: async (subject, payload, { msgID }) => {
        calls++;
        if (calls <= failFirst) throw new Error("503 no responders");
        sent.push({
          subject,
          payload: new TextDecoder().decode(payload),
          msgID,
        });
        return { duplicate, seq: sent.length };
      },
    };
    return { transport, sent, calls: () => calls };
  }

  it("publishes every result to the results subject, decodable at the far end", async () => {
    const { transport, sent } = fakeJs();
    const publish = createResultPublisher(transport, noSleep);
    await publish(taskStarted(REF, IDENTITY));
    await publish(taskCompleted(REF, IDENTITY, 42, "ok"));

    expect(sent.map((m) => m.subject)).toEqual([
      RESULTS_SUBJECT,
      RESULTS_SUBJECT,
    ]);
    const decoded = sent.map((m) => parseWyrdEvent(m.payload));
    expect(decoded.every((d) => d.success)).toBe(true);
  });

  it("sets Nats-Msg-Id to workflowId.taskId.attempt.type so the server drops duplicates", async () => {
    const { transport, sent } = fakeJs();
    const publish = createResultPublisher(transport, noSleep);
    await publish(taskStarted(REF, IDENTITY));
    await publish(taskCompleted(REF, IDENTITY, 1, null));
    expect(sent.map((m) => m.msgID)).toEqual([
      "wf-001.task-001.1.TaskStartedEvent",
      "wf-001.task-001.1.TaskCompletedEvent",
    ]);
  });

  it("waits for the ack: resolves only after the publish settles", async () => {
    let settle!: () => void;
    const transport: ResultsTransport = {
      publish: () =>
        new Promise((r) => {
          settle = () => r({ duplicate: false, seq: 1 });
        }),
    };
    let done = false;
    const p = createResultPublisher(
      transport,
      noSleep,
    )(taskStarted(REF, IDENTITY)).then(() => {
      done = true;
    });
    await Promise.resolve();
    expect(done).toBe(false);
    settle();
    await p;
    expect(done).toBe(true);
  });

  it("retries a failed publish (e.g. stream not created yet) and then succeeds", async () => {
    const warn = vi.spyOn(console, "warn").mockImplementation(() => {});
    const { transport, sent, calls } = fakeJs(2);
    const sleeps: number[] = [];
    const publish = createResultPublisher(transport, {
      retryDelaysMs: [10, 20, 30],
      sleep: async (ms) => void sleeps.push(ms),
    });
    await publish(taskCompleted(REF, IDENTITY, 5, "ok"));
    expect(calls()).toBe(3);
    expect(sleeps).toEqual([10, 20]);
    expect(sent).toHaveLength(1);
    warn.mockRestore();
  });

  // The task already ran by the time we publish. Losing the report is bad;
  // killing the subscription loop and losing every task after it is worse.
  it("never rejects, and logs the loss loudly after the last retry", async () => {
    const warn = vi.spyOn(console, "warn").mockImplementation(() => {});
    const spy = vi.spyOn(console, "error").mockImplementation(() => {});
    const { transport, calls } = fakeJs(100);
    const publish = createResultPublisher(transport, {
      retryDelaysMs: [1, 1],
      sleep: async () => {},
    });

    await expect(
      publish(taskFailed(REF, IDENTITY, "whatever")),
    ).resolves.toBeUndefined();
    expect(calls()).toBe(3);
    expect(spy).toHaveBeenCalledWith(
      expect.stringContaining(
        "failed to publish TaskFailedEvent for wf-001/task-001 after 3 attempts",
      ),
    );
    spy.mockRestore();
    warn.mockRestore();
  });

  it("reports a server-side duplicate instead of hiding it", async () => {
    const warn = vi.spyOn(console, "warn").mockImplementation(() => {});
    const { transport } = fakeJs(0, true);
    await createResultPublisher(transport, noSleep)(taskStarted(REF, IDENTITY));
    expect(warn).toHaveBeenCalledWith(
      expect.stringContaining("already stored"),
    );
    warn.mockRestore();
  });
});
