/**
 * What matters about a shutdown is the order and the guarantees, not that it
 * logged something.
 *
 * Each test below corresponds to a way the old entry point was wrong: it never
 * stopped the server, never closed the clients it had opened, and had no
 * deadline, so a client that hung meant the process sat there until the
 * supervisor SIGKILLed it. The sequence is exercised through injected fakes
 * because signals are not portable — on Windows SIGTERM terminates a process
 * outright rather than reaching a handler, so driving the real entry point
 * would make this suite pass only on Linux.
 */
import { describe, it, expect, vi, beforeEach, afterEach } from "vitest";
import {
  createShutdownHandler,
  DEFAULT_SHUTDOWN_TIMEOUT_MS,
  type Closer,
  type GracefulServer,
} from "../lifecycle.js";

const silent = { log: vi.fn(), error: vi.fn() };

/** A server whose close() can be made to succeed, fail, or never settle. */
function fakeServer({
  closeError = null,
  hang = false,
}: { closeError?: Error | null; hang?: boolean } = {}) {
  const calls: string[] = [];
  const server: GracefulServer = {
    close(callback?: (err?: Error) => void) {
      calls.push("close");
      if (hang) return;
      // Asynchronous, like the real thing: close() waits for in-flight
      // requests, it does not complete inside the call.
      setTimeout(() => callback?.(closeError ?? undefined), 0);
    },
    closeIdleConnections() {
      calls.push("closeIdleConnections");
    },
  };
  return { server, calls };
}

/** A named closer that records into a shared order log. */
function recordingCloser(
  name: string,
  order: string[],
  error?: Error
): Closer {
  return {
    name,
    close: async () => {
      order.push(name);
      if (error) throw error;
    },
  };
}

beforeEach(() => {
  silent.log.mockClear();
  silent.error.mockClear();
});

afterEach(() => {
  vi.useRealTimers();
});

describe("createShutdownHandler", () => {
  it("stops the server before closing any client", async () => {
    const order: string[] = [];
    const { server } = fakeServer();
    const exit = vi.fn();

    const shutdown = createShutdownHandler({
      server: {
        close(cb?: (err?: Error) => void) {
          order.push("server");
          setTimeout(() => cb?.(undefined), 0);
        },
        closeIdleConnections: server.closeIdleConnections,
      },
      closers: [
        recordingCloser("nats", order),
        recordingCloser("postgres", order),
      ],
      exit,
      logger: silent,
    });

    await shutdown("SIGTERM");

    // Clients must not close underneath a request that is still running: a
    // POST /workflows mid-loop still has events to publish.
    expect(order).toEqual(["server", "nats", "postgres"]);
    expect(exit).toHaveBeenCalledWith(0);
  });

  it("releases idle keep-alive sockets so close() is not held open by them", async () => {
    const { server, calls } = fakeServer();
    const shutdown = createShutdownHandler({
      server,
      closers: [],
      exit: vi.fn(),
      logger: silent,
    });

    await shutdown("SIGTERM");

    expect(calls).toEqual(["close", "closeIdleConnections"]);
  });

  it("ignores a second signal instead of closing a client twice", async () => {
    const order: string[] = [];
    const { server } = fakeServer();
    const exit = vi.fn();

    const shutdown = createShutdownHandler({
      server,
      closers: [recordingCloser("postgres", order)],
      exit,
      logger: silent,
    });

    // pg's Pool.end() throws if called twice, so a re-entrant shutdown would
    // turn a clean exit into a failed one.
    await Promise.all([shutdown("SIGTERM"), shutdown("SIGINT")]);

    expect(order).toEqual(["postgres"]);
    expect(exit).toHaveBeenCalledTimes(1);
    expect(exit).toHaveBeenCalledWith(0);
  });

  it("exits non-zero when a client fails to close, naming the client", async () => {
    const order: string[] = [];
    const { server } = fakeServer();
    const exit = vi.fn();

    const shutdown = createShutdownHandler({
      server,
      closers: [recordingCloser("nats", order, new Error("drain timed out"))],
      exit,
      logger: silent,
    });

    await shutdown("SIGTERM");

    expect(exit).toHaveBeenCalledWith(1);
    const [, err] = silent.error.mock.calls[0] ?? [];
    expect((err as Error).message).toBe("failed to close nats");
    expect(((err as Error).cause as Error).message).toBe("drain timed out");
  });

  it("stops at the first failing client rather than pressing on", async () => {
    const order: string[] = [];
    const { server } = fakeServer();

    const shutdown = createShutdownHandler({
      server,
      closers: [
        recordingCloser("nats", order, new Error("drain timed out")),
        recordingCloser("postgres", order),
      ],
      exit: vi.fn(),
      logger: silent,
    });

    await shutdown("SIGTERM");

    expect(order).toEqual(["nats"]);
  });

  it("exits non-zero when the server itself fails to close", async () => {
    const { server } = fakeServer({ closeError: new Error("not running") });
    const exit = vi.fn();

    const shutdown = createShutdownHandler({
      server,
      closers: [],
      exit,
      logger: silent,
    });

    await shutdown("SIGTERM");

    expect(exit).toHaveBeenCalledWith(1);
  });

  // The point of the deadline: a client that never settles must not be able to
  // keep the process alive until the supervisor SIGKILLs it.
  it("exits anyway when the sequence overruns its deadline", async () => {
    vi.useFakeTimers();
    const { server } = fakeServer({ hang: true });
    const exit = vi.fn();

    const shutdown = createShutdownHandler({
      server,
      closers: [],
      timeoutMs: 5_000,
      exit,
      logger: silent,
    });

    void shutdown("SIGTERM");
    await vi.advanceTimersByTimeAsync(4_999);
    expect(exit).not.toHaveBeenCalled();

    await vi.advanceTimersByTimeAsync(1);
    expect(exit).toHaveBeenCalledWith(1);
  });

  it("defaults the deadline to 10s, inside a docker stop's grace period", () => {
    expect(DEFAULT_SHUTDOWN_TIMEOUT_MS).toBe(10_000);
    expect(DEFAULT_SHUTDOWN_TIMEOUT_MS).toBeLessThan(30_000);
  });
});
