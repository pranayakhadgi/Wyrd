/**
 * The worker's shutdown has one job — drain before the socket closes — and
 * three ways to get it wrong: not draining at all, draining twice, and exiting
 * before the drain finishes.
 *
 * A real signal is not usable here: on Windows SIGTERM terminates the process
 * rather than reaching a handler, so the handler is driven directly and the
 * registration is checked separately.
 */
import { describe, it, expect, vi, beforeEach } from "vitest";
import { drainOnShutdown, type DrainableConnection } from "../shutdown.js";

const silent = { log: vi.fn(), error: vi.fn() };

beforeEach(() => {
  silent.log.mockClear();
  silent.error.mockClear();
});

describe("drainOnShutdown", () => {
  it("drains the connection when a signal arrives", async () => {
    const drain = vi.fn(() => Promise.resolve());
    const nc: DrainableConnection = { drain };

    const handle = drainOnShutdown(nc, {
      exit: vi.fn(),
      logger: silent,
      register: () => {},
    });
    await handle("SIGTERM");

    expect(drain).toHaveBeenCalledTimes(1);
  });

  it("drains once when a second signal arrives", async () => {
    const drain = vi.fn(() => Promise.resolve());
    const exit = vi.fn();

    const handle = drainOnShutdown(
      { drain },
      { exit, logger: silent, register: () => {} }
    );

    // A second drain() rejects, so without the guard a Ctrl-C followed by a
    // SIGTERM would report a failed shutdown on a worker that shut down fine.
    await Promise.all([handle("SIGINT"), handle("SIGTERM")]);

    expect(drain).toHaveBeenCalledTimes(1);
    expect(exit).not.toHaveBeenCalled();
  });

  // main() owns the exit: it is still waiting on nc.closed(). Exiting here
  // would cut the drain short and lose the flush it exists to perform.
  it("does not exit on a successful drain", async () => {
    const exit = vi.fn();

    const handle = drainOnShutdown(
      { drain: () => Promise.resolve() },
      { exit, logger: silent, register: () => {} }
    );
    await handle("SIGTERM");

    expect(exit).not.toHaveBeenCalled();
  });

  it("exits non-zero when the drain fails", async () => {
    const exit = vi.fn();

    const handle = drainOnShutdown(
      { drain: () => Promise.reject(new Error("broker gone")) },
      { exit, logger: silent, register: () => {} }
    );
    await handle("SIGTERM");

    expect(exit).toHaveBeenCalledWith(1);
    expect(silent.error).toHaveBeenCalledWith(
      "[worker-node] drain failed:",
      expect.any(Error)
    );
  });

  it("registers a handler for both SIGINT and SIGTERM", () => {
    const registered: string[] = [];

    drainOnShutdown(
      { drain: () => Promise.resolve() },
      {
        exit: vi.fn(),
        logger: silent,
        register: (signal) => registered.push(signal),
      }
    );

    expect(registered).toEqual(["SIGINT", "SIGTERM"]);
  });

  it("drains through a registered handler, not just a direct call", async () => {
    const drain = vi.fn(() => Promise.resolve());
    const handlers = new Map<string, () => void>();

    drainOnShutdown(
      { drain },
      {
        exit: vi.fn(),
        logger: silent,
        register: (signal, handler) => handlers.set(signal, handler),
      }
    );

    handlers.get("SIGTERM")?.();
    await vi.waitFor(() => expect(drain).toHaveBeenCalledTimes(1));
  });
});
