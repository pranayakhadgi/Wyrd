/**
 * Urðr — PostgreSQL client
 *
 * Exports a singleton pg Pool configured from DATABASE_URL.
 * All queries in the orchestrator should go through this pool.
 *
 * Usage:
 *   import { pool, query } from "./db/client.js";
 *   const { rows } = await query("SELECT * FROM events WHERE workflow_id = $1", [id]);
 */
import pg from "pg";

const { Pool } = pg;

// ── Singleton pool ──────────────────────────────────────────────────────────

let _pool: pg.Pool | null = null;

/**
 * Returns the shared Pool instance, creating it on first call.
 * Call `closePool()` during graceful shutdown.
 */
export function getPool(): pg.Pool {
  if (!_pool) {
    const connectionString = process.env["DATABASE_URL"];
    if (!connectionString) {
      throw new Error(
        "DATABASE_URL is not set. Add it to your .env file (see .env.example)."
      );
    }
    _pool = new Pool({
      connectionString,
      // Conservative defaults for a research workload — tune in Phase 3
      max: 10,
      idleTimeoutMillis: 30_000,
      connectionTimeoutMillis: 5_000,
    });

    // Surface pool-level errors so they don't silently swallow problems
    _pool.on("error", (err) => {
      console.error("[db] unexpected idle client error:", err);
    });
  }
  return _pool;
}

/**
 * Convenience wrapper — runs a parameterised query against the shared pool.
 *
 * @example
 * const { rows } = await query<{ id: string }>(
 *   "SELECT id FROM events WHERE workflow_id = $1",
 *   [workflowId]
 * );
 */
export async function query<T extends pg.QueryResultRow = pg.QueryResultRow>(
  sql: string,
  params?: unknown[]
): Promise<pg.QueryResult<T>> {
  return getPool().query<T>(sql, params);
}

/**
 * Close the pool — call this in your SIGTERM / SIGINT handler.
 */
export async function closePool(): Promise<void> {
  if (_pool) {
    await _pool.end();
    _pool = null;
  }
}
