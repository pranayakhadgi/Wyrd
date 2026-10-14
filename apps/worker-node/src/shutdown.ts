/**
 * Draining the worker on SIGINT / SIGTERM.
 *
 * `drain` is what makes the exit graceful rather than abrupt: it unsubscribes,
 * lets messages already handed to this worker run to completion, flushes
 * everything this process has published — the result events included — and only
 * then closes the socket. Exiting without it drops the terminal event for
 * whatever task was in flight, and under core NATS a dropped result is simply
 * gone: once dependency gating exists, the orchestrator would wait forever on a
 * task that had actually succeeded.
 *
 * Draining also ends the `for await` loops in index.ts, so `main` continues
 * past its `Promise.all` on its own and this module does not need to know the
 * subscriptions exist. That is also why the success path does not exit — `main`
 * owns the exit, and calling it from here would cut the drain short.
 *
 * worker-go has drained on signal since it was written; this is the TypeScript
 * worker catching up. It lives in its own module rather than in index.ts
 * because index.ts runs `main()` on import, so anything defined there can only
 * be tested by starting a worker and signalling it — and on Windows a signal
 * terminates the process instead of reaching a handler.
 */

/** The slice of NatsConnection this module needs. */
export interface DrainableConnection {
  drain(): Promise<void>;
}

export interface DrainOptions {
  /** Injectable for tests; defaults to process.exit. */
  exit?: (code: number) => void;
  logger?: Pick<Console, "log" | "error">;
  /**
   * Where the handlers are registered. Defaults to `process.once`, so a second
   * Ctrl-C falls through to Node's default handling and kills a worker stuck
   * draining rather than ignoring the operator.
   */
  register?: (signal: NodeJS.Signals, handler: () => void) => void;
}

/**
 * Registers SIGINT/SIGTERM handlers that drain `nc`, and returns the handler so
 * it can be driven directly in tests.
 */
export function drainOnShutdown(
  nc: DrainableConnection,
  options: DrainOptions = {}
): (signal: string) => Promise<void> {
  const exit = options.exit ?? ((code: number) => process.exit(code));
  const log = options.logger ?? console;
  const register =
    options.register ??
    ((signal: NodeJS.Signals, handler: () => void) => {
      process.once(signal, handler);
    });

  let draining = false;

  const handle = async (signal: string): Promise<void> => {
    // Draining twice rejects, which would turn a clean shutdown into exit 1.
    if (draining) return;
    draining = true;

    log.log(`[worker-node] ${signal} received — draining…`);

    try {
      await nc.drain();
    } catch (err) {
      log.error("[worker-node] drain failed:", err);
      exit(1);
    }
  };

  register("SIGINT", () => void handle("SIGINT"));
  register("SIGTERM", () => void handle("SIGTERM"));

  return handle;
}
