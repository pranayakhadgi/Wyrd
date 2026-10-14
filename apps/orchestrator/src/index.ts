/**
 * Skuld — orchestrator entry point.
 *
 * Starts the HTTP server and hands the process lifecycle to lifecycle.ts. The
 * clients closed below are singletons created lazily on first use (db/client.ts
 * and nats/client.ts), and both have always exported a closer documented as
 * "call this in your SIGTERM / SIGINT handler" — this is where that finally
 * happens.
 *
 * Until it did, `pnpm infra:down` or a Ctrl-C killed the process outright:
 * published-but-unflushed task dispatches were lost, Postgres was left holding
 * connections it still believed were live, and a request mid-flight could be
 * cut off between persisting its events and dispatching them. worker-go has
 * drained on signal since it was written, which made the TypeScript side the
 * only part of the system that exited abruptly.
 */
import { app } from "./app.js";
import { closePool } from "./db/client.js";
import { closeConnection } from "./nats/client.js";
import { createShutdownHandler } from "./lifecycle.js";

const PORT = Number(process.env["ORCHESTRATOR_PORT"] ?? 3000);

const server = app.listen(PORT, () => {
  console.log(`orchestrator listening on http://localhost:${PORT}`);
});

// NATS before Postgres: draining flushes whatever the last requests published,
// and under core NATS an unflushed publish is a task that silently never
// reaches a worker. Nothing on the Postgres path depends on NATS having closed.
const shutdown = createShutdownHandler({
  server,
  closers: [
    { name: "nats", close: closeConnection },
    { name: "postgres", close: closePool },
  ],
});

process.on("SIGTERM", () => void shutdown("SIGTERM"));
process.on("SIGINT", () => void shutdown("SIGINT"));
