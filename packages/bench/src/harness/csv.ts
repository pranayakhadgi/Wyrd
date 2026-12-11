import type { TrialResult, TrialSpec } from "./types.js";

/**
 * Experiment CSV schema, one row per trial. Column order is the contract;
 * append new columns at the end only.
 */
export const EXPERIMENT_COLUMNS = [
  "backend", "n", "edges", "depth", "max_fan_in", "seed", "trial", "crash_policy",
  "completed", "events", "makespan_ms", "reference_makespan_ms", "wall_ms",
  "crashed", "crash_event_index",
  // durability
  "exact_rebuild", "recovery_ms",
  // observability
  "latency_median_ms", "latency_p95_ms", "latency_max_ms",
  // scalability
  "worker_share", "worker_share_max_dev_pct",
  // correctness
  "duplicates_delivered", "duplicates_visible",
  "notes",
] as const;

const cell = (v: unknown): string => {
  if (v === null || v === undefined) return "";
  if (typeof v === "number") return Number.isInteger(v) ? String(v) : v.toFixed(4);
  const s = String(v);
  return /[",\n]/.test(s) ? `"${s.replace(/"/g, '""')}"` : s;
};

export function toCsvRow(spec: TrialSpec, r: TrialResult): string {
  const w = spec.workload;
  const share = r.workerShare
    ? Object.entries(r.workerShare).map(([k, v]) => `${k}:${v.toFixed(3)}`).join(";")
    : null;
  return [
    r.backend, w.n, w.edges, w.depth, w.maxFanIn, w.seed, spec.trial,
    spec.crashLabel ?? "none",
    r.completed, r.events, r.makespanMs, r.referenceMakespanMs, r.wallMs,
    r.crashed, r.crashEventIndex,
    r.exactRebuild, r.recoveryMs,
    r.latencyMedianMs, r.latencyP95Ms, r.latencyMaxMs,
    share, r.workerShareMaxDevPct,
    r.duplicatesDelivered, r.duplicatesVisible,
    r.notes,
  ].map(cell).join(",");
}

export const csvHeader = (): string => EXPERIMENT_COLUMNS.join(",");
