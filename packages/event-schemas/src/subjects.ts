/**
 * The NATS transport contract — subjects and queue groups.
 *
 * Lives alongside the event schemas because it is the same kind of thing: a
 * language-neutral agreement the orchestrator and both workers have to share
 * exactly. worker-go mirrors these constants by hand (see
 * apps/worker-go/cmd/worker/subjects.go) and its tests assert the strings match.
 *
 * ── Why one subject per pool ────────────────────────────────────────────────
 *
 * Every worker used to subscribe to a single `wyrd.tasks` with no queue group.
 * Core NATS fans a subject out to *all* interested subscribers, so every worker
 * received every task. That was invisible while workers only logged what they
 * received; once tasks carried real work (ADR-0008) it meant the same task got
 * executed once per running worker.
 *
 * Two properties are needed, and a queue group per pool gives both:
 *
 *   1. Exactly one worker executes each task — NATS delivers a queue-group
 *      message to a single member, so N replicas of a pool share the load
 *      instead of duplicating it.
 *   2. `workerHint` is finally honoured — the orchestrator publishes to the
 *      subject for the requested pool rather than broadcasting and hoping.
 *
 * `any` is the interesting case: both pools join the *same* queue group on
 * `wyrd.tasks.any`, so exactly one worker across both languages takes the task.
 * That is what "first available" has to mean for it to be true.
 */

/** Root of the task subject space. Not published to directly. */
export const TASKS_SUBJECT_ROOT = "wyrd.tasks";

/** Which worker pool a task is routed to. Mirrors TaskCreatedEvent.workerHint. */
export type WorkerHint = "node" | "go" | "any";

/**
 * The subject a task with this hint is published to.
 *
 * @example taskSubject("go")  // "wyrd.tasks.go"
 * @example taskSubject("any") // "wyrd.tasks.any"
 */
export function taskSubject(hint: WorkerHint): string {
  return `${TASKS_SUBJECT_ROOT}.${hint}`;
}

/**
 * The queue group a worker joins when subscribing to `taskSubject(hint)`.
 *
 * Pool-specific groups ("node", "go") load-balance across replicas of one
 * runtime. The shared "any" group deliberately spans both runtimes, so an
 * unpinned task goes to whichever worker is free rather than to both.
 */
export function taskQueueGroup(hint: WorkerHint): string {
  return `wyrd.workers.${hint}`;
}

/**
 * Every subject a worker of this runtime must subscribe to: its own pool's
 * subject, plus the shared `any` subject.
 *
 * Returned as hints rather than raw strings so callers get the matching queue
 * group from `taskQueueGroup` without re-deriving it and risking a mismatch —
 * subscribing with the wrong group silently reintroduces duplicate execution.
 */
export function subscribedHints(runtime: "node" | "go"): WorkerHint[] {
  return [runtime, "any"];
}

/** Subject workers publish task outcomes to. Nothing consumes it yet. */
export const RESULTS_SUBJECT = "wyrd.results";
