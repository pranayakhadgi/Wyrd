/**
 * Urðr health check — verifies PostgreSQL connectivity.
 * Returns "up" if the database is reachable, "down" otherwise.
 * Never throws — always returns a status string.
 *
 * The query goes through the shared pool rather than a connection of its own.
 * That is both cheaper and a different question: a fresh `pg.Client` per probe
 * pays a TCP handshake and an auth round trip on every poll, and it answers
 * "is Postgres up for somebody?" — whereas readiness means "can *this* process
 * reach Postgres right now", which is exactly what the pool the request path
 * uses can answer. A pool that is exhausted or holding dead connections is a
 * genuinely unready orchestrator, and the old probe reported it as healthy.
 */
import { query } from "../db/client.js";

export async function checkDb(): Promise<"up" | "down"> {
  try {
    // getPool() throws when DATABASE_URL is unset, which is correctly "down" —
    // an orchestrator with no configured database is not ready to serve.
    await query("SELECT 1");
    return "up";
  } catch {
    return "down";
  }
}
