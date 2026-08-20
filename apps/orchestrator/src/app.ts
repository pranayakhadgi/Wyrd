import express from "express";

export const app = express();

app.use(express.json());

app.get("/healthz", (_req, res) => {
  res.json({ status: "ok" });
});
