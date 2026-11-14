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
import { closeConnection, getJetStream } from "./nats/client.js";
import { createShutdownHandler } from "./lifecycle.js";
import { connectWithRetry, runMigrations } from "./db/run-migrations.js";
import { asProvisioningApi, ensureStreams } from "./nats/jetstream.js";

const PORT = Number(process.env["ORCHESTRATOR_PORT"] ?? 3000);

// Schema first, then traffic. An orchestrator that starts listening against a
// database without the events table answers every POST /workflows with a 500;
// one that refuses to start says why, once, at the top of its log. Opt out with
// MIGRATE_ON_START=false (then run `pnpm --filter @wyrd/orchestrator migrate`).
if (process.env["MIGRATE_ON_START"] !== "false") {
  try {
    await runMigrations();
  } catch (err) {
    console.error("[orchestrator] migrations failed — not starting:", err);
    process.exit(1);
  }
}

// JetStream next (ADR-0011): WYRD_RESULTS must exist before workers publish
// results, or their acked publishes fail. Same fail-closed rule as migrations.
// Results published while no consumer runs are kept in the stream, not lost.
try {
  await connectWithRetry(
    async () => ensureStreams(asProvisioningApi((await getJetStream()).jsm)),
    15,
    1_000,
    console,
    "NATS JetStream",
  );
} catch (err) {
  console.error(
    "[orchestrator] JetStream provisioning failed — not starting:",
    err,
  );
  process.exit(1);
}
// The durable results consumer starts once the projection supplies onResult
// (Urðr). Wire it here, after replay and before listen:
//   const results = await startResultsConsumer((await getJetStream()).js, onResult);
// and add { name: "results", close: results.stop } first in `closers` below.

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
