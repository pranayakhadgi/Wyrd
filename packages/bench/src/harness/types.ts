import type { SyntheticTask } from "../generate.js";

/** Description of the workload a trial runs. Recorded verbatim in the CSV. */
export interface Workload {
  n: number;
  depth: number;
  maxFanIn: number;
  seed: number;
  tasks: SyntheticTask[];
  edges: number;
}

/** Passed to the crashAt hook after every event the backend persists. */
export interface CrashContext {
  /** 0-based index of the event just persisted. */
  eventIndex: number;
  /** Total events the uncrashed run would persist, if the backend knows it. */
  expectedEvents?: number;
  /** Backend clock at that event (simulated ms for Zero, wall ms otherwise). */
  at: number;
}

export interface TrialSpec {
  workload: Workload;
  trial: number;
  /** Return true to crash the orchestrator right after this event. */
  crashAt?: (ctx: CrashContext) => boolean;
  /** Free-form label for the crash policy, written to the CSV (e.g. "frac=0.5"). */
  crashLabel?: string;
}

/**
 * One row of evidence. A metric the backend cannot measure is `null`
 * (written as an empty CSV cell), never a made-up zero.
 */
export interface TrialResult {
  backend: string;
  completed: boolean;
  events: number;
  makespanMs: number;
  referenceMakespanMs: number | null;
  wallMs: number;
  crashed: boolean;
  crashEventIndex: number | null;
  // Durability
  exactRebuild: boolean | null;
  recoveryMs: number | null;
  // Observability (event-to-render; single-clock seq round trip)
  latencyMedianMs: number | null;
  latencyP95Ms: number | null;
  latencyMaxMs: number | null;
  // Scalability
  workerShare: Record<string, number> | null;
  workerShareMaxDevPct: number | null;
  // Correctness
  duplicatesDelivered: number | null;
  duplicatesVisible: number | null;
  notes: string;
}

export interface Backend {
  readonly name: string;
  runTrial(spec: TrialSpec): Promise<TrialResult>;
}

/** Crash after the event at fraction `f` of the expected log (0 < f < 1). */
export function crashAtFraction(f: number): (ctx: CrashContext) => boolean {
  return (ctx) =>
    ctx.expectedEvents !== undefined &&
    ctx.eventIndex === Math.max(0, Math.floor(f * ctx.expectedEvents) - 1);
}

export class NotImplementedError extends Error {
  constructor(what: string) {
    super(`${what} is not implemented yet`);
    this.name = "NotImplementedError";
  }
}
