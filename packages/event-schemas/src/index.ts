/**
 * @wyrd/event-schemas
 *
 * Urðr contract — Zod-validated TypeScript event types for the Wyrd event bus.
 *
 * All events flowing through `wyrd.tasks` and `wyrd.results` must conform to
 * one of the schemas defined here. Both worker-node (TS) and worker-go (Go)
 * use these shapes as their canonical message contract.
 *
 * Event lifecycle:
 *   TaskCreatedEvent  → TaskStartedEvent → TaskCompletedEvent
 *                                        → TaskFailedEvent
 *
 * A TaskCreatedEvent carries a `spec` describing the work to perform; workers
 * dispatch on `spec.kind` against their own handler registry.
 */
import { z } from "zod";

// The NATS transport contract — subjects and queue groups — is part of the same
// shared agreement as the event shapes, so it is re-exported from here.
export * from "./subjects.js";

// ── Base ────────────────────────────────────────────────────────────────────

/**
 * Fields shared by every Wyrd event.
 */
const BaseEventSchema = z.object({
  /** ISO-8601 timestamp of when this event was created */
  occurredAt: z.string().datetime(),
  /** The workflow this task belongs to */
  workflowId: z.string().min(1),
  /** The unique task identifier within the workflow */
  taskId: z.string().min(1),
});

// ── TaskSpec ─────────────────────────────────────────────────────────────────

/**
 * What a task should actually *do*.
 *
 * `kind` names a handler that a worker has registered — workers look this up in
 * their own handler registry and refuse the task if nothing matches. `input` is
 * whatever that handler needs, and is deliberately unvalidated here: the wire
 * contract knows which handler to call, and the handler owns the shape of its
 * own arguments. Validating it centrally would mean this package had to know
 * every task type in the system, which is exactly the coupling the polyglot
 * worker pool is meant to avoid.
 *
 * @example { kind: "sleep", input: { ms: 500 } }
 * @example { kind: "hash",  input: { text: "hello" } }
 */
export const TaskSpecSchema = z.object({
  /** Handler name — must match a handler registered by the receiving worker */
  kind: z.string().min(1),
  /** Handler-specific arguments; shape is owned by the handler, not this schema */
  input: z.unknown().optional(),
});

export type TaskSpec = z.infer<typeof TaskSpecSchema>;

// ── TaskCreatedEvent ─────────────────────────────────────────────────────────

/**
 * Emitted when a task is first registered in the DAG.
 * Published to `wyrd.tasks` by the orchestrator (Skuld).
 */
export const TaskCreatedEventSchema = BaseEventSchema.extend({
  type: z.literal("TaskCreatedEvent"),
  /** Human-readable task name */
  name: z.string().min(1),
  /** IDs of tasks that must complete before this one can start */
  dependsOn: z.array(z.string()).default([]),
  /**
   * Hint to the dispatcher about which worker pool should handle this task.
   * "node" → worker-node (TS), "go" → worker-go, "any" → first available.
   */
  workerHint: z.enum(["node", "go", "any"]).default("any"),
  /** Estimated duration in milliseconds (used for critical path computation) */
  estimatedDurationMs: z.number().int().nonnegative().optional(),
  /**
   * The work to perform. Optional because the event store already contains
   * TaskCreatedEvent rows written before this field existed, and replaying an
   * append-only log means never breaking on an old event. A task with no spec
   * is unexecutable — workers treat it as an error, not as a no-op.
   */
  spec: TaskSpecSchema.optional(),
});

export type TaskCreatedEvent = z.infer<typeof TaskCreatedEventSchema>;

// ── TaskStartedEvent ─────────────────────────────────────────────────────────

/**
 * Emitted when a worker claims a task and begins execution.
 * Published to `wyrd.results` by the worker (Verðandi).
 */
export const TaskStartedEventSchema = BaseEventSchema.extend({
  type: z.literal("TaskStartedEvent"),
  /** Identifier of the worker that claimed this task */
  workerId: z.string().min(1),
  /** Which runtime is executing this task */
  workerType: z.enum(["node", "go"]),
});

export type TaskStartedEvent = z.infer<typeof TaskStartedEventSchema>;

// ── TaskCompletedEvent ───────────────────────────────────────────────────────

/**
 * Emitted when a worker successfully completes a task.
 * Published to `wyrd.results` by the worker (Verðandi).
 */
export const TaskCompletedEventSchema = BaseEventSchema.extend({
  type: z.literal("TaskCompletedEvent"),
  /** Identifier of the worker that completed the task */
  workerId: z.string().min(1),
  /** Actual execution duration in milliseconds */
  durationMs: z.number().int().nonnegative(),
  /** Arbitrary result payload — structure is task-type-specific */
  result: z.unknown().optional(),
});

export type TaskCompletedEvent = z.infer<typeof TaskCompletedEventSchema>;

// ── TaskFailedEvent ──────────────────────────────────────────────────────────

/**
 * Emitted when a worker encounters a terminal failure on a task.
 * Published to `wyrd.results` by the worker (Verðandi).
 */
export const TaskFailedEventSchema = BaseEventSchema.extend({
  type: z.literal("TaskFailedEvent"),
  /** Identifier of the worker that failed */
  workerId: z.string().min(1),
  /** Human-readable error message */
  errorMessage: z.string(),
  /** Number of retries attempted before giving up */
  retryCount: z.number().int().nonnegative().default(0),
});

export type TaskFailedEvent = z.infer<typeof TaskFailedEventSchema>;

// ── Union ────────────────────────────────────────────────────────────────────

/**
 * Discriminated union of all Wyrd event types.
 * Use this to parse an unknown NATS message payload.
 *
 * @example
 * ```ts
 * const event = WyrdEventSchema.parse(JSON.parse(msg.data));
 * switch (event.type) {
 *   case "TaskCreatedEvent": ...
 *   case "TaskStartedEvent": ...
 *   case "TaskCompletedEvent": ...
 *   case "TaskFailedEvent": ...
 * }
 * ```
 */
export const WyrdEventSchema = z.discriminatedUnion("type", [
  TaskCreatedEventSchema,
  TaskStartedEventSchema,
  TaskCompletedEventSchema,
  TaskFailedEventSchema,
]);

export type WyrdEvent = z.infer<typeof WyrdEventSchema>;

// ── Parse helper ─────────────────────────────────────────────────────────────

/**
 * Safely parse a raw NATS message payload into a WyrdEvent.
 * Returns the parsed event or an error — never throws.
 */
export function parseWyrdEvent(
  raw: string
): { success: true; event: WyrdEvent } | { success: false; error: z.ZodError } {
  try {
    const json: unknown = JSON.parse(raw);
    const result = WyrdEventSchema.safeParse(json);
    if (result.success) {
      return { success: true, event: result.data };
    }
    return { success: false, error: result.error };
  } catch {
    return {
      success: false,
      error: new z.ZodError([
        {
          code: "custom",
          message: "Invalid JSON — could not parse NATS message payload",
          path: [],
        },
      ]),
    };
  }
}
