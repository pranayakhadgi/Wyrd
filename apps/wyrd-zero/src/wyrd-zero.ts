/**
 * Wyrd Zero — a single-file reference implementation of the Wyrd engine.
 *
 * No Postgres. No NATS. No Docker. No network. No async.
 * Just the *idea* of the engine, in a form small enough to hold in your head:
 *
 *     an array of events        ← this is Postgres  (Urðr)
 *     a virtual clock           ← this is real time
 *     a simulated dispatch loop ← this is NATS + the worker pool (Verðandi)
 *     replay + frontier         ← this is the orchestrator (Skuld)
 *
 * Why this exists: the distributed Wyrd is correct only if it produces the same
 * execution order as this file. That makes Wyrd Zero both a learning exercise
 * and a test oracle — see docs/decisions/0007-reference-implementation-first.md.
 *
 * Everything below is a stub. Fill them in one at a time, running
 * `pnpm --filter @wyrd/wyrd-zero test` after every change, and kill exactly one
 * failing test at a time. The tests in __tests__/ define the expected behaviour.
 */

// ── Data model ───────────────────────────────────────────────────────────────

/** A node in the task DAG. `dependsOn` IS the adjacency list — there is no Graph class. */
export interface Task {
  id: string;
  /** IDs of tasks that must be "done" before this one may start. */
  dependsOn: string[];
  /** How long this task takes, in simulated milliseconds. */
  durationMs: number;
}

/** Where a single task is in its lifecycle. */
export type Status = "pending" | "running" | "done";

/**
 * The append-only log. This array is the whole point: state is never stored,
 * only derived by replaying these in order.
 */
export interface WyrdEvent {
  type: "started" | "completed";
  taskId: string;
  /** Simulated milliseconds since the workflow began. */
  at: number;
}

/** What `run()` hands back — the full history plus the makespan. */
export interface ExecutionResult {
  events: WyrdEvent[];
  totalDurationMs: number;
}

// ── Errors ───────────────────────────────────────────────────────────────────

export class CyclicDagError extends Error {
  constructor(public readonly involved: string[]) {
    super(`DAG contains a cycle involving: ${involved.join(", ")}`);
    this.name = "CyclicDagError";
  }
}

export class UnknownDependencyError extends Error {
  constructor(
    public readonly taskId: string,
    public readonly unknownDepId: string
  ) {
    super(`Task "${taskId}" depends on unknown task "${unknownDepId}".`);
    this.name = "UnknownDependencyError";
  }
}

// ── 1. replay ────────────────────────────────────────────────────────────────

/**
 * Fold the event log down into current state. This is event sourcing, entire.
 *
 * Plan, in English:
 *   1. start with every task "pending"
 *   2. walk the events in order
 *   3. "started"   → that task becomes "running"
 *      "completed" → that task becomes "done"
 *   4. return the map
 *
 * Note it takes `tasks` too — a task with no events yet still needs to appear
 * in the result as "pending", and the log alone can't tell you it exists.
 */
export function replay(
  _tasks: Task[],
  _events: WyrdEvent[]
): Map<string, Status> {
  throw new Error("not implemented — replay");
}

// ── 2. runnable ──────────────────────────────────────────────────────────────

/**
 * The dispatch frontier: which tasks may start right now?
 *
 * Plan, in English:
 *   for each task:
 *     skip it unless it is still "pending"
 *     check every id in dependsOn — are they all "done"?
 *     if so, it is runnable
 *
 * A for-loop, an if, and a push is enough. Idiomatic `.filter()/.every()` is a
 * refactor for *after* the test is green, not a prerequisite for writing it.
 */
export function runnable(_tasks: Task[], _state: Map<string, Status>): Task[] {
  throw new Error("not implemented — runnable");
}

// ── 3. validate ──────────────────────────────────────────────────────────────

/**
 * Reject graphs that can never execute, before wasting a run on them.
 *
 * Plan, in English:
 *   1. every id in every dependsOn must name a real task
 *      → else UnknownDependencyError
 *   2. the graph must have no cycle
 *      → else CyclicDagError
 *
 * Hint for (2): you do not need a fancy algorithm. Repeatedly remove tasks whose
 * dependencies are all already removed. If you get stuck with tasks left over,
 * those tasks are in (or downstream of) a cycle. That is Kahn's algorithm, and
 * you just derived it.
 */
export function validate(_tasks: Task[]): void {
  throw new Error("not implemented — validate");
}

// ── 4. run ───────────────────────────────────────────────────────────────────

/**
 * The engine loop, on a virtual clock — no setTimeout, no async, fully
 * deterministic, so the same DAG always produces the same log.
 *
 * Plan, in English:
 *   1. validate the graph
 *   2. now = 0; events = []; nothing in flight
 *   3. loop:
 *        a. ask runnable() what may start at `now`
 *        b. for each, append a "started" event at `now` and note when it will
 *           finish (now + durationMs)
 *        c. if nothing is in flight, we are finished — stop
 *        d. advance `now` to the earliest finish time among in-flight tasks
 *        e. append a "completed" event for every task finishing at that instant
 *   4. return the events and the final `now` as totalDurationMs
 *
 * Step (d) is the whole trick: instead of waiting in real time, jump the clock
 * straight to the next interesting moment. Real Wyrd replaces this jump with
 * "wait for a message on wyrd.results" — the loop is otherwise identical.
 *
 * Ties matter: when two tasks finish at the same instant, both complete before
 * the next dispatch round, and dispatch order follows the input task order.
 */
export function run(_tasks: Task[]): ExecutionResult {
  throw new Error("not implemented — run");
}
