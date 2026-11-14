/**
 * The migration runner's job is to refuse loudly whenever the database and the
 * migrations directory disagree, and otherwise apply each pending file exactly
 * once, atomically, under a lock. These tests drive it through a recording fake
 * client, so they need no Postgres; the end-to-end run against a real server is
 * recorded in the reliability hand-off.
 */
import { describe, it, expect, vi } from "vitest";
import {
  checksum,
  defaultMigrationsDir,
  loadMigrations,
  managesOwnTransaction,
  migrate,
  MigrationError,
  MIGRATION_LOCK_KEY,
  orderMigrations,
  parseMigration,
  planMigrations,
  type AppliedMigration,
  type MigrationClient,
} from "../db/migrate.js";
import { connectWithRetry } from "../db/run-migrations.js";

const silent = { log: vi.fn(), error: vi.fn() };

const m = (filename: string, sql = "CREATE TABLE x (id int);") =>
  parseMigration(filename, sql);

const appliedFrom = (mig: ReturnType<typeof m>): AppliedMigration => ({
  version: mig.version,
  name: mig.name,
  checksum: mig.checksum,
});

/** Records every statement; answers the ledger SELECT with `applied`. */
function fakeClient(
  applied: AppliedMigration[] = [],
  failOn?: string,
): MigrationClient & { calls: string[] } {
  const calls: string[] = [];
  return {
    calls,
    async query(sql: string, params?: unknown[]) {
      const tag = params
        ? `${sql.trim()} ${JSON.stringify(params)}`
        : sql.trim();
      calls.push(tag);
      if (failOn && sql.includes(failOn)) throw new Error("boom");
      if (sql.startsWith("SELECT version, name, checksum")) {
        return { rows: applied.map((a) => ({ ...a })) };
      }
      return { rows: [] };
    },
  };
}

describe("parseMigration", () => {
  it("reads version and name from NNN_snake_case.sql", () => {
    const mig = m("007_add_dedup_table.sql");
    expect(mig.version).toBe(7);
    expect(mig.name).toBe("add_dedup_table");
  });

  it.each([
    "1_events.sql",
    "001-events.sql",
    "001_Events.sql",
    "001_events.SQL",
  ])("rejects %s", (name) => {
    expect(() => m(name)).toThrow(MigrationError);
  });
});

describe("checksum", () => {
  it("ignores full-line comments and trailing whitespace", () => {
    const a = "-- header\nCREATE TABLE x (id int);   \n";
    const b = "-- a corrected header comment\n\nCREATE TABLE x (id int);";
    expect(checksum(a)).toBe(checksum(b));
  });

  it("changes when the SQL changes", () => {
    expect(checksum("CREATE TABLE x (id int);")).not.toBe(
      checksum("CREATE TABLE x (id bigint);"),
    );
  });
});

describe("orderMigrations", () => {
  it("sorts by number, not by the order the filesystem returned", () => {
    const ordered = orderMigrations([
      m("010_c.sql"),
      m("002_b.sql"),
      m("001_a.sql"),
    ]);
    expect(ordered.map((x) => x.version)).toEqual([1, 2, 10]);
  });

  it("rejects two files with the same number", () => {
    expect(() => orderMigrations([m("002_a.sql"), m("002_b.sql")])).toThrow(
      /duplicate migration number 002/,
    );
  });
});

describe("planMigrations", () => {
  const one = m("001_a.sql");
  const two = m("002_b.sql");

  it("returns everything on a fresh database", () => {
    expect(planMigrations([one, two], [])).toEqual([one, two]);
  });

  it("returns only what has not been applied", () => {
    expect(planMigrations([one, two], [appliedFrom(one)])).toEqual([two]);
  });

  it("returns nothing when up to date", () => {
    expect(
      planMigrations([one, two], [appliedFrom(one), appliedFrom(two)]),
    ).toEqual([]);
  });

  it("refuses when an applied migration was edited", () => {
    const edited = m("001_a.sql", "CREATE TABLE x (id bigint);");
    expect(() => planMigrations([edited], [appliedFrom(one)])).toThrow(
      /001_a\.sql was edited after it was applied/,
    );
  });

  it("refuses when an applied migration's file has gone", () => {
    expect(() =>
      planMigrations([two], [appliedFrom(one), appliedFrom(two)]),
    ).toThrow(/001_a is recorded as applied but its file is missing/);
  });

  it("refuses a new file numbered below the highest applied one", () => {
    const three = m("003_c.sql");
    expect(() =>
      planMigrations([one, two, three], [appliedFrom(one), appliedFrom(three)]),
    ).toThrow(/002_b\.sql is numbered below one already applied \(003\)/);
  });
});

describe("managesOwnTransaction", () => {
  it("detects a file that opens its own transaction", () => {
    expect(
      managesOwnTransaction("-- hi\nBEGIN;\nCREATE TABLE x();\nCOMMIT;"),
    ).toBe(true);
  });

  it("does not mistake a column or comment for BEGIN", () => {
    expect(
      managesOwnTransaction("CREATE TABLE x (began_at timestamptz);"),
    ).toBe(false);
  });
});

describe("migrate", () => {
  it("takes the advisory lock first and releases it last", async () => {
    const client = fakeClient();
    await migrate({ client, migrations: [m("001_a.sql")], logger: silent });
    expect(client.calls[0]).toBe(
      `SELECT pg_advisory_lock($1) [${MIGRATION_LOCK_KEY}]`,
    );
    expect(client.calls.at(-1)).toBe(
      `SELECT pg_advisory_unlock($1) [${MIGRATION_LOCK_KEY}]`,
    );
  });

  it("wraps a plain file and its ledger row in one transaction", async () => {
    const client = fakeClient();
    const mig = m("002_b.sql");
    const result = await migrate({ client, migrations: [mig], logger: silent });

    const begin = client.calls.indexOf("BEGIN");
    expect(begin).toBeGreaterThan(-1);
    expect(client.calls.slice(begin, begin + 4)).toEqual([
      "BEGIN",
      mig.sql,
      `INSERT INTO schema_migrations (version, name, checksum) VALUES ($1, $2, $3) ${JSON.stringify([2, "b", mig.checksum])}`,
      "COMMIT",
    ]);
    expect(result).toEqual({ applied: ["002_b.sql"], alreadyApplied: 0 });
  });

  it("does not nest a transaction around a file that has its own", async () => {
    const client = fakeClient();
    const sql = "BEGIN;\nCREATE TABLE IF NOT EXISTS x (id int);\nCOMMIT;";
    await migrate({
      client,
      migrations: [m("001_a.sql", sql)],
      logger: silent,
    });
    expect(client.calls).not.toContain("BEGIN");
    expect(client.calls).toContain(sql);
  });

  it("applies nothing when the ledger is up to date", async () => {
    const one = m("001_a.sql");
    const client = fakeClient([appliedFrom(one)]);
    const result = await migrate({ client, migrations: [one], logger: silent });
    expect(result).toEqual({ applied: [], alreadyApplied: 1 });
    expect(client.calls).not.toContain(one.sql);
  });

  it("rolls back, names the file, and still unlocks when a migration fails", async () => {
    const client = fakeClient([], "bad_column");
    const mig = m("002_bad.sql", "ALTER TABLE x ADD COLUMN bad_column int;");
    await expect(
      migrate({ client, migrations: [mig], logger: silent }),
    ).rejects.toThrow(/migration 002_bad\.sql failed/);
    expect(client.calls).toContain("ROLLBACK");
    expect(client.calls).not.toContain("COMMIT");
    expect(client.calls.at(-1)).toMatch(/pg_advisory_unlock/);
  });

  it("unlocks when drift is detected before anything runs", async () => {
    const one = m("001_a.sql");
    const client = fakeClient([{ ...appliedFrom(one), checksum: "stale" }]);
    await expect(
      migrate({ client, migrations: [one], logger: silent }),
    ).rejects.toThrow(MigrationError);
    expect(client.calls.at(-1)).toMatch(/pg_advisory_unlock/);
  });
});

describe("the real migrations directory", () => {
  it("loads, is well-formed, and starts at 001_create_events_table", async () => {
    const migrations = await loadMigrations(defaultMigrationsDir());
    expect(migrations.length).toBeGreaterThan(0);
    expect(migrations[0]?.filename).toBe("001_create_events_table.sql");
    // Numbers are contiguous from 1: a gap usually means a lost file.
    expect(migrations.map((x) => x.version)).toEqual(
      migrations.map((_, i) => i + 1),
    );
  });
});

describe("connectWithRetry", () => {
  it("retries until the connection succeeds", async () => {
    let n = 0;
    const connect = vi.fn(async () => {
      if (++n < 3) throw new Error("ECONNREFUSED");
    });
    await connectWithRetry(connect, 5, 0, silent);
    expect(connect).toHaveBeenCalledTimes(3);
  });

  it("gives up after the last attempt with the underlying error", async () => {
    const connect = vi.fn(async () => {
      throw new Error("ECONNREFUSED");
    });
    await expect(connectWithRetry(connect, 2, 0, silent)).rejects.toThrow(
      "ECONNREFUSED",
    );
    expect(connect).toHaveBeenCalledTimes(2);
  });
});
