/**
 * These tests are about *which* client the probes use, not just what they
 * return.
 *
 * Both probes used to dial a connection of their own on every poll. Returning
 * the right string is the easy half of the contract; the half worth pinning is
 * that the check now travels over the shared pool and the shared NATS
 * connection, because that is what makes the answer mean "this orchestrator is
 * ready" rather than "the broker is up for somebody". A revert to a private
 * client would still pass a pure up/down assertion, so each probe is also
 * asserted to have gone through the shared module.
 */
import { describe, it, expect, vi, beforeEach } from "vitest";

vi.mock("../db/client.js", () => ({ query: vi.fn() }));
vi.mock("../nats/client.js", () => ({ ping: vi.fn() }));

import { query } from "../db/client.js";
import { ping } from "../nats/client.js";
import { checkDb } from "../health/db.js";
import { checkNats } from "../health/nats.js";

const mockQuery = vi.mocked(query);
const mockPing = vi.mocked(ping);

beforeEach(() => {
  vi.clearAllMocks();
});

describe("checkDb", () => {
  it("returns 'up' when the shared pool answers", async () => {
    mockQuery.mockResolvedValue({ rows: [{ "?column?": 1 }] } as never);

    await expect(checkDb()).resolves.toBe("up");
  });

  it("queries through the shared pool rather than its own client", async () => {
    mockQuery.mockResolvedValue({ rows: [] } as never);

    await checkDb();

    expect(mockQuery).toHaveBeenCalledTimes(1);
    expect(mockQuery).toHaveBeenCalledWith("SELECT 1");
  });

  it("returns 'down' when the query rejects", async () => {
    mockQuery.mockRejectedValue(new Error("ECONNREFUSED"));

    await expect(checkDb()).resolves.toBe("down");
  });

  // getPool() throws synchronously when DATABASE_URL is unset. An
  // orchestrator with no configured database is not ready, and the probe has
  // to say so rather than propagate.
  it("returns 'down' — never throws — when the pool cannot be built", async () => {
    mockQuery.mockImplementation(() => {
      throw new Error("DATABASE_URL is not set.");
    });

    await expect(checkDb()).resolves.toBe("down");
  });
});

describe("checkNats", () => {
  it("returns 'up' when the broker answers the ping", async () => {
    mockPing.mockResolvedValue(undefined);

    await expect(checkNats()).resolves.toBe("up");
  });

  it("pings over the shared connection rather than dialling its own", async () => {
    mockPing.mockResolvedValue(undefined);

    await checkNats();

    expect(mockPing).toHaveBeenCalledTimes(1);
  });

  it("returns 'down' when the ping rejects", async () => {
    mockPing.mockRejectedValue(new Error("connection is closed"));

    await expect(checkNats()).resolves.toBe("down");
  });
});
