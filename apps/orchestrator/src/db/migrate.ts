/**
 * Urðr — migration runner.
 *
 * Applies the numbered SQL files in apps/orchestrator/migrations/ in order and
 * records each one in a `schema_migrations` table, so `docker compose up` and
 * `pnpm --filter @wyrd/orchestrator dev` no longer need a hand-run psql step
 * before POST /workflows stops returning 500.
 *
 * Deliberately a small hand-written runner rather than Drizzle (ADR-0004 named
 * Drizzle for "Phase 1"): the schema is one append-only table, the migrations
 * are already plain SQL, and an ORM's migration format would mean rewriting
 * 001 — which the wyrd-migrations skill forbids — and add a dependency plus a
 * second schema language for one table. Swapping later is cheap: the
 * `schema_migrations` ledger is the only state this module owns.
 *
 * Guarantees, each pinned by a test in __tests__/migrate.test.ts:
 *
 *   - Loud, not silent. A malformed filename, a duplicate number, an applied
 *     migration that has since been edited (checksum mismatch), an applied
 *     migration that has vanished from disk, or a new file numbered *below* one
 *     already applied all stop the run with an error that names the file. Each
 *     of those is a database whose schema no longer matches the code, and the
 *     worst outcome here is an orchestrator that starts anyway.
 *   - One runner at a time. A session-level advisory lock serialises
 *     concurrent runners (two orchestrator replicas starting together).
 *   - Atomic per file. A file without its own transaction control runs inside
 *     BEGIN … COMMIT together with its ledger row, so it is applied and
 *     recorded, or neither. A file that manages its own transaction (001 does:
 *     it has BEGIN/COMMIT, and merged migrations are never edited) runs as
 *     written and is recorded immediately after; such files must be idempotent
 *     (`IF NOT EXISTS`), which 001 is, so a crash between the two re-runs it
 *     harmlessly.
 *
 * Checksums ignore full-line `--` comments and trailing whitespace, so fixing a
 * header comment (001's points at the wrong path) is not a schema change.
 */
import { createHash } from "node:crypto";
import { readdir, readFile } from "node:fs/promises";
import { dirname, join, resolve } from "node:path";
import { fileURLToPath } from "node:url";

/** The slice of pg.Client / pg.PoolClient the runner needs. */
export interface MigrationClient {
  query(
    sql: string,
    params?: unknown[],
  ): Promise<{ rows: Record<string, unknown>[] }>;
}

export interface Migration {
  version: number;
  name: string;
  filename: string;
  sql: string;
  checksum: string;
}

export interface AppliedMigration {
  version: number;
  name: string;
  checksum: string;
}

export interface MigrateOptions {
  client: MigrationClient;
  migrations: Migration[];
  logger?: Pick<Console, "log">;
}

export interface MigrateResult {
  applied: string[];
  alreadyApplied: number;
}

/** `NNN_snake_case.sql`, the convention in the wyrd-migrations skill. */
const FILENAME = /^(\d{3})_([a-z0-9_]+)\.sql$/;

/**
 * Arbitrary constant key for pg_advisory_lock — "wyrd" in ASCII. Any runner
 * using the same key waits for the one holding it.
 */
export const MIGRATION_LOCK_KEY = 0x77797264;

export class MigrationError extends Error {
  override name = "MigrationError";
}

/** Default location: apps/orchestrator/migrations, from src/db or dist/db alike. */
export function defaultMigrationsDir(): string {
  const override = process.env["MIGRATIONS_DIR"];
  if (override) return resolve(override);
  const here = dirname(fileURLToPath(import.meta.url));
  return resolve(here, "..", "..", "migrations");
}

export function checksum(sql: string): string {
  const normalised = sql
    .split(/\r?\n/)
    .filter((line) => !/^\s*--/.test(line))
    .map((line) => line.trimEnd())
    .join("\n")
    .trim();
  return createHash("sha256").update(normalised).digest("hex");
}

/** Parses one file into a Migration; throws on a name that breaks convention. */
export function parseMigration(filename: string, sql: string): Migration {
  const match = FILENAME.exec(filename);
  if (!match || match[1] === undefined || match[2] === undefined) {
    throw new MigrationError(
      `migration file "${filename}" does not match NNN_snake_case.sql`,
    );
  }
  return {
    version: Number(match[1]),
    name: match[2],
    filename,
    sql,
    checksum: checksum(sql),
  };
}

/** Sorts by version and rejects duplicate numbers. */
export function orderMigrations(migrations: Migration[]): Migration[] {
  const sorted = [...migrations].sort((a, b) => a.version - b.version);
  for (let i = 1; i < sorted.length; i++) {
    const prev = sorted[i - 1];
    const cur = sorted[i];
    if (prev && cur && prev.version === cur.version) {
      throw new MigrationError(
        `duplicate migration number ${String(cur.version).padStart(3, "0")}: ` +
          `${prev.filename} and ${cur.filename}`,
      );
    }
  }
  return sorted;
}

/** Reads every .sql file in `dir`. Non-.sql files (READMEs) are ignored. */
export async function loadMigrations(dir: string): Promise<Migration[]> {
  const entries = (await readdir(dir)).filter((f) => f.endsWith(".sql"));
  const migrations = await Promise.all(
    entries.map(async (f) =>
      parseMigration(f, await readFile(join(dir, f), "utf8")),
    ),
  );
  return orderMigrations(migrations);
}

/**
 * Pure decision: given what is on disk and what the ledger says, which files
 * still need applying? Throws on any disagreement that means drift.
 */
export function planMigrations(
  available: Migration[],
  applied: AppliedMigration[],
): Migration[] {
  const onDisk = new Map(available.map((m) => [m.version, m]));
  const done = new Map(applied.map((a) => [a.version, a]));

  for (const a of applied) {
    const file = onDisk.get(a.version);
    if (!file) {
      throw new MigrationError(
        `migration ${String(a.version).padStart(3, "0")}_${a.name} is recorded ` +
          `as applied but its file is missing from the migrations directory`,
      );
    }
    if (file.checksum !== a.checksum) {
      throw new MigrationError(
        `migration ${file.filename} was edited after it was applied ` +
          `(checksum mismatch). Never edit an applied migration; add a new ` +
          `numbered file instead.`,
      );
    }
  }

  const highestApplied = Math.max(0, ...applied.map((a) => a.version));
  const pending = available.filter((m) => !done.has(m.version));
  for (const m of pending) {
    if (m.version < highestApplied) {
      throw new MigrationError(
        `migration ${m.filename} is numbered below one already applied ` +
          `(${String(highestApplied).padStart(3, "0")}); renumber it above ` +
          `the highest applied migration`,
      );
    }
  }
  return pending;
}

/** True when the file opens its own transaction (e.g. migration 001). */
export function managesOwnTransaction(sql: string): boolean {
  return /^\s*(BEGIN|START\s+TRANSACTION)\b/im.test(sql);
}

const CREATE_LEDGER = `
CREATE TABLE IF NOT EXISTS schema_migrations (
  version     INTEGER      PRIMARY KEY,
  name        TEXT         NOT NULL,
  checksum    TEXT         NOT NULL,
  applied_at  TIMESTAMPTZ  NOT NULL DEFAULT now()
)`;

const RECORD =
  "INSERT INTO schema_migrations (version, name, checksum) VALUES ($1, $2, $3)";

/**
 * Applies every pending migration. `client` must be a single session (a
 * pg.Client or a checked-out PoolClient), not a Pool: the advisory lock is
 * held by the session that took it.
 */
export async function migrate(options: MigrateOptions): Promise<MigrateResult> {
  const { client } = options;
  const log = options.logger ?? console;
  const migrations = orderMigrations(options.migrations);

  await client.query("SELECT pg_advisory_lock($1)", [MIGRATION_LOCK_KEY]);
  try {
    await client.query(CREATE_LEDGER);
    const { rows } = await client.query(
      "SELECT version, name, checksum FROM schema_migrations ORDER BY version",
    );
    const applied: AppliedMigration[] = rows.map((r) => ({
      version: Number(r["version"]),
      name: String(r["name"]),
      checksum: String(r["checksum"]),
    }));

    const pending = planMigrations(migrations, applied);
    const done: string[] = [];

    for (const m of pending) {
      const params = [m.version, m.name, m.checksum];
      if (managesOwnTransaction(m.sql)) {
        await client.query(m.sql);
        await client.query(RECORD, params);
      } else {
        await client.query("BEGIN");
        try {
          await client.query(m.sql);
          await client.query(RECORD, params);
          await client.query("COMMIT");
        } catch (err) {
          await client.query("ROLLBACK");
          throw new MigrationError(`migration ${m.filename} failed`, {
            cause: err,
          });
        }
      }
      log.log(`[migrate] applied ${m.filename}`);
      done.push(m.filename);
    }

    log.log(
      `[migrate] schema up to date (${applied.length + done.length} applied, ` +
        `${done.length} new)`,
    );
    return { applied: done, alreadyApplied: applied.length };
  } finally {
    await client.query("SELECT pg_advisory_unlock($1)", [MIGRATION_LOCK_KEY]);
  }
}
