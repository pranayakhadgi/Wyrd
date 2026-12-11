/**
 * Wires the pure runner in migrate.ts to a real Postgres session.
 *
 * Used by both entry points — the orchestrator on start (index.ts) and the
 * standalone `pnpm --filter @wyrd/orchestrator migrate` (migrate-cli.ts) — so
 * there is exactly one way the schema gets applied.
 *
 * Connecting is retried because under `docker compose up` the orchestrator and
 * Postgres start together, and "connection refused" for the first second or two
 * is normal, not an error worth crashing on. After the retries it is an error,
 * and the caller exits non-zero rather than serving 500s.
 */
import pg from "pg";
import {
  defaultMigrationsDir,
  loadMigrations,
  migrate,
  type MigrateResult,
} from "./migrate.js";

export interface RunMigrationsOptions {
  connectionString?: string;
  dir?: string;
  attempts?: number;
  delayMs?: number;
  logger?: Pick<Console, "log" | "error">;
}

export async function connectWithRetry(
  connect: () => Promise<void>,
  attempts: number,
  delayMs: number,
  logger: Pick<Console, "error">,
  label = "Postgres",
): Promise<void> {
  for (let attempt = 1; ; attempt++) {
    try {
      await connect();
      return;
    } catch (err) {
      if (attempt >= attempts) throw err;
      const reason = err instanceof Error ? err.message : String(err);
      logger.error(
        `[startup] ${label} not reachable (attempt ${attempt}/${attempts}): ${reason}`,
      );
      await new Promise((r) => setTimeout(r, delayMs));
    }
  }
}

export async function runMigrations(
  options: RunMigrationsOptions = {},
): Promise<MigrateResult> {
  const log = options.logger ?? console;
  const connectionString =
    options.connectionString ?? process.env["DATABASE_URL"];
  if (!connectionString) {
    throw new Error(
      "DATABASE_URL is not set. Add it to your .env file (see .env.example).",
    );
  }
  const dir = options.dir ?? defaultMigrationsDir();
  const migrations = await loadMigrations(dir);

  let client = new pg.Client({ connectionString });
  await connectWithRetry(
    async () => {
      try {
        await client.connect();
      } catch (err) {
        // A pg.Client cannot be reconnected after a failed connect().
        client = new pg.Client({ connectionString });
        throw err;
      }
    },
    options.attempts ?? 15,
    options.delayMs ?? 1_000,
    log,
  );

  try {
    return await migrate({ client, migrations, logger: log });
  } finally {
    await client.end();
  }
}
