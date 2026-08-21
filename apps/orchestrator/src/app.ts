import express, { type Express } from "express";

export const app: Express = express();

app.use(express.json());

app.get("/healthz", (_req, res) => {
  res.json({ status: "ok", version: "0.1.0" });
});
