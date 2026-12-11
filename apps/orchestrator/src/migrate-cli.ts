/**
 * `pnpm --filter @wyrd/orchestrator migrate` — apply pending migrations and
 * exit. The orchestrator also does this on start (see index.ts); this entry
 * point is for CI, for checking a database without starting the server, and
 * for `MIGRATE_ON_START=false` setups.
 */
import { runMigrations } from "./db/run-migrations.js";

try {
  await runMigrations();
  process.exit(0);
} catch (err) {
  console.error("[migrate] failed:", err);
  process.exit(1);
}
