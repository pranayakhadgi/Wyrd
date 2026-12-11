import { NotImplementedError, type Backend, type TrialResult, type TrialSpec } from "./types.js";

export interface DistributedBackendOptions {
  orchestratorUrl: string; // e.g. http://localhost:3000
  /** SSE endpoint the viewer reads; used for the seq round-trip latency. */
  eventsUrl: string;
  /** How to kill and restart the orchestrator (e.g. docker compose restart). */
  killCommand: string;
  restartCommand: string;
  workers: { name: string; lang: "ts" | "go" }[];
}

/**
 * Typed stub for the real system (Postgres + NATS + TS/Go workers).
 * Blocked on: dependency gating at dispatch, a wyrd.results consumer,
 * replay/projection, JetStream durable consumers, idempotency keys, and an
 * SSE endpoint on the orchestrator. See HANDOFF.md.
 */
export class DistributedBackend implements Backend {
  readonly name = "distributed";
  constructor(readonly opts: DistributedBackendOptions) {}
  async runTrial(_spec: TrialSpec): Promise<TrialResult> {
    throw new NotImplementedError("DistributedBackend.runTrial");
  }
}
