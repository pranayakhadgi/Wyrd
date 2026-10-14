/**
 * The NATS client is a singleton, and these tests are mostly about the ways a
 * singleton stops being one.
 *
 * `getConnection` caches the in-flight *promise*, not the resolved connection.
 * That distinction is the whole test file: awaiting the dial before storing it
 * leaves a window in which a second caller still sees "not connected" and dials
 * again — a plausible shape under load, since `/healthz/nats` polling runs
 * concurrently with `POST /workflows` publishing. Every socket but the last
 * would then be orphaned: never drained, invisible to `closeConnection`, and
 * holding a slot on the broker.
 *
 * The broker itself is faked. What is being verified is this module's
 * bookkeeping — how many times it dials, what it does with a rejected dial, and
 * whether it tears the connection down rather than dropping it.
 */
import { describe, it, expect, vi, beforeEach } from "vitest";

const h = vi.hoisted(() => {
  const state: {
    connectCalls: number;
    connectOptions: Record<string, unknown>[];
    connection: unknown;
    nextConnectError: Error | null;
  } = {
    connectCalls: 0,
    connectOptions: [],
    connection: null,
    nextConnectError: null,
  };
  return { state };
});

vi.mock("nats", () => ({
  connect: (options: Record<string, unknown>) => {
    h.state.connectCalls += 1;
    h.state.connectOptions.push(options);
    if (h.state.nextConnectError) {
      const err = h.state.nextConnectError;
      h.state.nextConnectError = null;
      return Promise.reject(err);
    }
    return Promise.resolve(h.state.connection);
  },
  StringCodec: () => ({
    encode: (s: string) => new TextEncoder().encode(s),
    decode: (d: Uint8Array) => new TextDecoder().decode(d),
  }),
}));

/** A stand-in for NatsConnection with just the surface this module touches. */
function fakeConnection({ closed = false }: { closed?: boolean } = {}) {
  return {
    publish: vi.fn(),
    flush: vi.fn(() => Promise.resolve()),
    drain: vi.fn(() => Promise.resolve()),
    isClosed: vi.fn(() => closed),
  };
}

/**
 * The connection cache lives in module scope, so each test needs its own copy
 * of the module — otherwise the first test to connect leaves every later one
 * already connected.
 */
async function loadClient() {
  vi.resetModules();
  return import("../nats/client.js");
}

beforeEach(() => {
  h.state.connectCalls = 0;
  h.state.connectOptions = [];
  h.state.connection = fakeConnection();
  h.state.nextConnectError = null;
});

describe("the shared connection", () => {
  it("dials once however many callers race for it", async () => {
    const { publish, ping } = await loadClient();

    // Three callers, none of them awaited before the others start — the shape
    // that a resolved-connection cache gets wrong.
    await Promise.all([
      publish("wyrd.tasks.any", { a: 1 }),
      ping(),
      publish("wyrd.tasks.go", { b: 2 }),
    ]);

    expect(h.state.connectCalls).toBe(1);
  });

  it("dials once across sequential calls too", async () => {
    const { publish } = await loadClient();

    await publish("wyrd.tasks.any", { a: 1 });
    await publish("wyrd.tasks.any", { b: 2 });

    expect(h.state.connectCalls).toBe(1);
  });

  it("bounds the dial, so a readiness probe cannot hang on it", async () => {
    const { ping } = await loadClient();

    await ping();

    expect(h.state.connectOptions).toHaveLength(1);
    expect(h.state.connectOptions[0]?.["timeout"]).toBe(3_000);
    expect(h.state.connectOptions[0]?.["servers"]).toBe("nats://localhost:4222");
  });

  it("redials after a failed dial instead of caching the rejection", async () => {
    const { publish } = await loadClient();
    h.state.nextConnectError = new Error("ECONNREFUSED");

    await expect(publish("wyrd.tasks.any", {})).rejects.toThrow("ECONNREFUSED");

    // A cached rejected promise would make every later publish fail forever,
    // even once the broker came back.
    await expect(publish("wyrd.tasks.any", {})).resolves.toBeUndefined();
    expect(h.state.connectCalls).toBe(2);
  });
});

describe("publish", () => {
  it("sends the payload as JSON on the requested subject", async () => {
    const conn = fakeConnection();
    h.state.connection = conn;
    const { publish } = await loadClient();

    await publish("wyrd.tasks.go", { type: "TaskCreatedEvent", taskId: "t1" });

    expect(conn.publish).toHaveBeenCalledTimes(1);
    const [subject, data] = conn.publish.mock.calls[0] ?? [];
    expect(subject).toBe("wyrd.tasks.go");
    expect(JSON.parse(new TextDecoder().decode(data as Uint8Array))).toEqual({
      type: "TaskCreatedEvent",
      taskId: "t1",
    });
  });
});

describe("ping", () => {
  it("flushes the shared connection rather than opening its own", async () => {
    const conn = fakeConnection();
    h.state.connection = conn;
    const { ping } = await loadClient();

    await ping();

    expect(conn.flush).toHaveBeenCalledTimes(1);
    expect(h.state.connectCalls).toBe(1);
  });

  // A closed handle can never recover, so keeping it cached would pin the probe
  // to "down" for the life of the process even after NATS came back.
  it("drops a closed connection so the next call redials", async () => {
    h.state.connection = fakeConnection({ closed: true });
    const { ping } = await loadClient();

    await expect(ping()).rejects.toThrow("closed");

    h.state.connection = fakeConnection();
    await expect(ping()).resolves.toBeUndefined();
    expect(h.state.connectCalls).toBe(2);
  });
});

describe("closeConnection", () => {
  it("drains, so already-published dispatches reach the broker", async () => {
    const conn = fakeConnection();
    h.state.connection = conn;
    const { publish, closeConnection } = await loadClient();

    await publish("wyrd.tasks.any", {});
    await closeConnection();

    expect(conn.drain).toHaveBeenCalledTimes(1);
  });

  it("does nothing when no connection was ever opened", async () => {
    const { closeConnection } = await loadClient();

    await expect(closeConnection()).resolves.toBeUndefined();
    expect(h.state.connectCalls).toBe(0);
  });

  it("does not drain a connection that is already closed", async () => {
    const conn = fakeConnection({ closed: true });
    h.state.connection = conn;
    const { publish, closeConnection } = await loadClient();

    await publish("wyrd.tasks.any", {});
    await closeConnection();

    expect(conn.drain).not.toHaveBeenCalled();
  });

  it("releases the cache, so a later publish reconnects", async () => {
    const { publish, closeConnection } = await loadClient();

    await publish("wyrd.tasks.any", {});
    await closeConnection();
    await publish("wyrd.tasks.any", {});

    expect(h.state.connectCalls).toBe(2);
  });
});
