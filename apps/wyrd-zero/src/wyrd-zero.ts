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
 * and a test oracle — see docs/decisions/0007-reference-implementation-before-distribution.md.
 *
 * Each function keeps its "Plan, in English" comment above the code that
 * implements it. The tests in __tests__/ are the specification:
 * `pnpm --filter @wyrd/wyrd-zero test`.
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
export function replay(tasks: Task[], events: WyrdEvent[]): Map<string, Status> {
  const state = new Map<string, Status>();
  for (const task of tasks) {
    state.set(task.id, "pending");
  }
  for (const event of events) {
    state.set(event.taskId, event.type === "started" ? "running" : "done");
  }
  return state;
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
export function runnable(tasks: Task[], state: Map<string, Status>): Task[] {
  const ready: Task[] = [];
  for (const task of tasks) {
    if (state.get(task.id) !== "pending") continue;
    if (task.dependsOn.every((dep) => state.get(dep) === "done")) {
      ready.push(task);
    }
  }
  return ready;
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
export function validate(tasks: Task[]): void {
  const known = new Set(tasks.map((t) => t.id));
  for (const task of tasks) {
    for (const dep of task.dependsOn) {
      if (!known.has(dep)) throw new UnknownDependencyError(task.id, dep);
    }
  }

  // Kahn's algorithm, the slow-and-obvious way: keep removing tasks whose
  // dependencies have all been removed. Whatever is left is stuck on a cycle.
  const removed = new Set<string>();
  let progress = true;
  while (progress) {
    progress = false;
    for (const task of tasks) {
      if (removed.has(task.id)) continue;
      if (task.dependsOn.every((dep) => removed.has(dep))) {
        removed.add(task.id);
        progress = true;
      }
    }
  }

  const stuck = tasks.filter((t) => !removed.has(t.id)).map((t) => t.id);
  if (stuck.length > 0) throw new CyclicDagError(stuck);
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
export function run(tasks: Task[]): ExecutionResult {
  validate(tasks);

  let now = 0;
  const events: WyrdEvent[] = [];
  /** taskId → simulated time it will finish. Map keeps insertion (= dispatch) order. */
  const inFlight = new Map<string, number>();

  for (;;) {
    // a + b: dispatch everything on the frontier, in input order
    for (const task of runnable(tasks, replay(tasks, events))) {
      events.push({ type: "started", taskId: task.id, at: now });
      inFlight.set(task.id, now + task.durationMs);
    }

    // c: nothing running and nothing runnable → finished
    if (inFlight.size === 0) break;

    // d: jump the clock to the next completion
    now = Math.min(...inFlight.values());

    // e: complete every task finishing at that instant, in input order
    for (const task of tasks) {
      if (inFlight.get(task.id) === now) {
        events.push({ type: "completed", taskId: task.id, at: now });
        inFlight.delete(task.id);
      }
    }
  }

  return { events, totalDurationMs: now };
}
