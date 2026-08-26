import express, { type Express } from "express";
import { checkDb } from "./health/db.js";
import { checkNats } from "./health/nats.js";
import { workflowsRouter } from "./routes/workflows.js";

export const app: Express = express();

app.use(express.json());

// ── API routes ────────────────────────────────────────────────────────────────
app.use("/workflows", workflowsRouter);

// Basic liveness — no external deps
app.get("/healthz", (_req, res) => {
  res.json({ status: "ok", version: "0.1.0" });
});

// PostgreSQL readiness probe
app.get("/healthz/db", async (_req, res) => {
  const db = await checkDb();
  const status = db === "up" ? "ok" : "degraded";
  res.status(db === "up" ? 200 : 503).json({
    status,
    services: { db },
  });
});

// NATS JetStream readiness probe
app.get("/healthz/nats", async (_req, res) => {
  const nats = await checkNats();
  const status = nats === "up" ? "ok" : "degraded";
  res.status(nats === "up" ? 200 : 503).json({
    status,
    services: { nats },
  });
});
