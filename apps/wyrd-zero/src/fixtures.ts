/**
 * Shared task graphs used by the tests and by `run.ts`.
 * Kept separate so the shapes are easy to eyeball without reading test code.
 */
import type { Task } from "./wyrd-zero.js";

/** A → B → C, strictly sequential. Makespan 600. */
export const chain: Task[] = [
  { id: "A", dependsOn: [], durationMs: 100 },
  { id: "B", dependsOn: ["A"], durationMs: 200 },
  { id: "C", dependsOn: ["B"], durationMs: 300 },
];

/**
 * The diamond — the graph that proves the engine actually works.
 *
 *            ┌─ transform-a (300) ─┐
 *   fetch ───┤                     ├─── load (100)
 *   (300)    └─ transform-b (600) ─┘
 *
 * transform-a and transform-b must run in parallel; load must wait for BOTH.
 * Makespan 1000, not 1300.
 */
export const diamond: Task[] = [
  { id: "fetch", dependsOn: [], durationMs: 300 },
  { id: "transform-a", dependsOn: ["fetch"], durationMs: 300 },
  { id: "transform-b", dependsOn: ["fetch"], durationMs: 600 },
  { id: "load", dependsOn: ["transform-a", "transform-b"], durationMs: 100 },
];

/** One root, three independent children. Makespan 600. */
export const fanOut: Task[] = [
  { id: "root", dependsOn: [], durationMs: 100 },
  { id: "x", dependsOn: ["root"], durationMs: 500 },
  { id: "y", dependsOn: ["root"], durationMs: 400 },
  { id: "z", dependsOn: ["root"], durationMs: 300 },
];

/** No edges at all — everything starts at once. Makespan 300. */
export const independent: Task[] = [
  { id: "p", dependsOn: [], durationMs: 100 },
  { id: "q", dependsOn: [], durationMs: 200 },
  { id: "r", dependsOn: [], durationMs: 300 },
];

/** A → B → A. Must be rejected, never executed. */
export const cyclic: Task[] = [
  { id: "A", dependsOn: ["B"], durationMs: 100 },
  { id: "B", dependsOn: ["A"], durationMs: 100 },
];

/** Depends on a task that was never submitted. Must be rejected. */
export const danglingDep: Task[] = [
  { id: "A", dependsOn: ["ghost"], durationMs: 100 },
];
