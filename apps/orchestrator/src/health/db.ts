/**
 * Urðr health check — verifies PostgreSQL connectivity.
 * Returns "up" if the database is reachable, "down" otherwise.
 * Never throws — always returns a status string.
 */
export async function checkDb(): Promise<"up" | "down"> {
  const url = process.env["DATABASE_URL"];
  if (!url) return "down";

  try {
    // Dynamically import pg to avoid requiring it at startup when not configured.
    // pg is listed as an optional peer dep; if absent the check just returns "down".
    const { default: pg } = await import("pg").catch(() => ({ default: null }));
    if (!pg) return "down";

    const client = new pg.Client({ connectionString: url });
    await client.connect();
    await client.query("SELECT 1");
    await client.end();
    return "up";
  } catch {
    return "down";
  }
}
