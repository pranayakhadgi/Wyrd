import { describe, it, expect, vi, beforeEach } from "vitest";
import request from "supertest";

// Mock the health check modules so tests run without live infra
vi.mock("../health/db.js", () => ({
  checkDb: vi.fn(),
}));
vi.mock("../health/nats.js", () => ({
  checkNats: vi.fn(),
}));

import { checkDb } from "../health/db.js";
import { checkNats } from "../health/nats.js";
import { app } from "../app.js";
import pkg from "../../package.json" with { type: "json" };

const mockCheckDb = vi.mocked(checkDb);
const mockCheckNats = vi.mocked(checkNats);

describe("GET /healthz", () => {
  // Asserted against package.json rather than a literal — /healthz derives the
  // version from package.json, so hardcoding it here just re-breaks the test on
  // every version bump without catching anything real.
  it("returns 200 with the package version", async () => {
    const res = await request(app).get("/healthz");
    expect(res.status).toBe(200);
    expect(res.body).toEqual({ status: "ok", version: pkg.version });
  });
});

describe("GET /healthz/db", () => {
  beforeEach(() => {
    vi.clearAllMocks();
  });

  it("returns 200 with services.db='up' when database is reachable", async () => {
    mockCheckDb.mockResolvedValue("up");
    const res = await request(app).get("/healthz/db");
    expect(res.status).toBe(200);
    expect(res.body).toEqual({ status: "ok", services: { db: "up" } });
  });

  it("returns 503 with services.db='down' when database is unreachable", async () => {
    mockCheckDb.mockResolvedValue("down");
    const res = await request(app).get("/healthz/db");
    expect(res.status).toBe(503);
    expect(res.body).toEqual({ status: "degraded", services: { db: "down" } });
  });
});

describe("GET /healthz/nats", () => {
  beforeEach(() => {
    vi.clearAllMocks();
  });

  it("returns 200 with services.nats='up' when NATS is reachable", async () => {
    mockCheckNats.mockResolvedValue("up");
    const res = await request(app).get("/healthz/nats");
    expect(res.status).toBe(200);
    expect(res.body).toEqual({ status: "ok", services: { nats: "up" } });
  });

  it("returns 503 with services.nats='down' when NATS is unreachable", async () => {
    mockCheckNats.mockResolvedValue("down");
    const res = await request(app).get("/healthz/nats");
    expect(res.status).toBe(503);
    expect(res.body).toEqual({ status: "degraded", services: { nats: "down" } });
  });
});
