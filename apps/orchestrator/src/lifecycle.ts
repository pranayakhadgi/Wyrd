/**
 * Process lifecycle — ordered, bounded shutdown.
 *
 * Kept out of index.ts so the sequence is testable. The entry point can only be
 * exercised by starting a process and signalling it, and signals are not
 * portable: on Windows SIGTERM terminates unconditionally rather than reaching
 * a handler, so an entry-point-only implementation is untestable on half the
 * machines this repo is developed on. The wiring stays in index.ts; the part
 * with the ordering, the deadline and the exit codes lives here.
 *
 * What the order is for:
 *
 *   1. the server stops accepting connections and in-flight requests finish —
 *      a request inside POST /workflows has already written TaskCreatedEvents
 *      to Urðr and may not have published them all yet, so cutting it off
 *      mid-loop persists a workflow that was only partly dispatched
 *   2. then the clients close, in the order given — NATS before Postgres, so
 *      draining flushes the dispatches those last requests published
 *
 * Every path exits. A shutdown that merely stops doing things leaves the
 * supervisor to SIGKILL the process, which is the ungraceful exit this exists
 * to replace.
 */

/** The slice of http.Server this module needs. */
export interface GracefulServer {
  close(callback?: (err?: Error) => void): unknown;
  closeIdleConnections(): void;
}

/** A client to shut down, named so the logs say what failed. */
export interface Closer {
  name: string;
  close: () => Promise<void>;
}

export interface ShutdownOptions {
  server: GracefulServer;
  /** Closed after the server, in this order. */
  closers: Closer[];
  /** Hard deadline for the whole sequence. */
  timeoutMs?: number;
  /** Injectable for tests; defaults to process.exit. */
  exit?: (code: number) => void;
  logger?: Pick<Console, "log" | "error">;
}

/**
 * Default hard deadline.
 *
 * Comfortably inside the 30s a `docker stop` or an ECS task-stop allows before
 * SIGKILL: a graceful shutdown that overruns that gets killed partway through
 * whatever it was doing, which is the abrupt exit arrived at the slow way.
 */
export const DEFAULT_SHUTDOWN_TIMEOUT_MS = 10_000;

/** Resolves once the server has stopped and in-flight requests have finished. */
function closeServer(server: GracefulServer): Promise<void> {
  return new Promise<void>((resolve, reject) => {
    server.close((err) => {
      if (err) reject(err);
      else resolve();
    });

    // close() refuses new connections but then waits for existing keep-alive
    // sockets to go idle on their own, which pollers and browsers will not do
    // promptly. Sockets already idle can go now; ones mid-request are left be.
    server.closeIdleConnections();
  });
}

/**
 * Builds the signal handler. Re-entrant calls are ignored: closing the pg Pool
 * twice throws, and the deadline already guarantees the process goes away.
 */
export function createShutdownHandler(
  options: ShutdownOptions
): (signal: string) => Promise<void> {
  const { server, closers } = options;
  const timeoutMs = options.timeoutMs ?? DEFAULT_SHUTDOWN_TIMEOUT_MS;
  const exit = options.exit ?? ((code: number) => process.exit(code));
  const log = options.logger ?? console;

  let shuttingDown = false;

  return async (signal: string): Promise<void> => {
    if (shuttingDown) return;
    shuttingDown = true;

    log.log(`[orchestrator] ${signal} received — shutting down…`);

    // Nothing below may hang the process. A drain that never settles — a
    // half-open socket to a broker that stopped answering — would otherwise sit
    // here until the supervisor loses patience.
    const deadline = setTimeout(() => {
      log.error(
        `[orchestrator] shutdown exceeded ${timeoutMs}ms — exiting anyway`
      );
      exit(1);
    }, timeoutMs);
    // Unref'd so a shutdown that finishes early is not held open for the
    // remainder of its own watchdog.
    deadline.unref();

    try {
      await closeServer(server);

      for (const { name, close } of closers) {
        try {
          await close();
        } catch (err) {
          throw new Error(`failed to close ${name}`, { cause: err });
        }
        log.log(`[orchestrator] ${name} closed`);
      }

      clearTimeout(deadline);
      log.log("[orchestrator] shutdown complete");
      exit(0);
    } catch (err) {
      clearTimeout(deadline);
      log.error("[orchestrator] shutdown failed:", err);
      exit(1);
    }
  };
}
