/**
 * POST /workflows — submit a DAG workflow for execution
 *
 * Validates the request body, runs critical-path analysis, persists a
 * TaskCreatedEvent for each task to the Urðr event store, then publishes
 * the same event to NATS subject `wyrd.tasks` for the worker pool.
 *
 * Each task carries a `spec: { kind, input }` naming the work to perform;
 * workers resolve `kind` against their own handler registry. Tasks are
 * published to the subject for their `workerHint`, and workers subscribe with a
 * queue group so exactly one worker executes each task.
 *
 * GET /workflows/:id rebuilds a workflow's state from the event log on every
 * request (ADR-0007: replay, no projection table yet).
 *
 * Remaining Phase 2 TODO:
 *   - Return a WebSocket subscription URL for live status updates
 *   - Add idempotency key support (Idempotency-Key header)
 */
import { Router, type Request, type Response } from "express";
import { z } from "zod";
import { randomUUID } from "node:crypto";
import {
  TaskCreatedEventSchema,
  TaskSpecSchema,
  taskSubject,
} from "@wyrd/event-schemas";
import { query } from "../db/client.js";
import { publish } from "../nats/client.js";
import { computeCriticalPath } from "../dag/critical-path.js";
import { loadWorkflowEvents } from "../engine/event-store.js";
import { project, workflowStatus, type TaskStatus } from "../engine/projection.js";
import { blockedBy, runnable, waitingOn } from "../engine/gating.js";

export const workflowsRouter: Router = Router();

// ── Request schema ────────────────────────────────────────────────────────────

const TaskInputSchema = z.object({
  /** Caller-supplied stable ID (e.g. "fetch-data", "transform-csv") */
  id: z.string().min(1).max(128),
  /** Human-readable label shown in the visualizer */
  name: z.string().min(1).max(256),
  /** IDs of tasks that must complete before this one can start */
  dependsOn: z.array(z.string()).default([]),
  /** Estimated execution duration in milliseconds — used for critical-path */
  estimatedDurationMs: z.number().int().nonnegative(),
  /** Routing hint: which worker pool should handle this task */
  workerHint: z.enum(["node", "go", "any"]).default("any"),
  /**
   * The work to perform. Defaults to a no-op so that a caller who only cares
   * about DAG topology (the common case while the engine is being built) can
   * still submit a graph — a diamond of noops exercises ordering perfectly
   * well. Real work is `{ kind: "sleep", input: { ms: 500 } }` and friends.
   */
  spec: TaskSpecSchema.default({ kind: "noop" }),
});

const CreateWorkflowSchema = z.object({
  /** Optional caller-supplied name for display purposes */
  name: z.string().min(1).max(256).optional(),
  /** The task DAG — at least one node required */
  tasks: z.array(TaskInputSchema).min(1),
});

export type CreateWorkflowInput = z.infer<typeof CreateWorkflowSchema>;

// ── Route ─────────────────────────────────────────────────────────────────────

/**
 * POST /workflows
 *
 * Body: CreateWorkflowInput (JSON)
 *
 * Success 201:
 *   {
 *     workflowId: string,
 *     taskCount: number,
 *     criticalPath: { path: string[], totalDurationMs: number }
 *   }
 *
 * Error 400: validation failure or invalid DAG (cycle / unknown dependency)
 * Error 500: unexpected server error
 */
workflowsRouter.post(
  "/",
  async (req: Request, res: Response): Promise<void> => {
    // ── 1. Parse & validate ─────────────────────────────────────────────────
    const parsed = CreateWorkflowSchema.safeParse(req.body);
    if (!parsed.success) {
      res.status(400).json({
        error: "Invalid request body",
        details: parsed.error.flatten(),
      });
      return;
    }

    const { name, tasks } = parsed.data;
    const workflowId = randomUUID();
    const now = new Date().toISOString();

    // ── 2. Critical-path analysis (pure, no DB) ─────────────────────────────
    let criticalPath: { path: string[]; totalDurationMs: number };
    try {
      const cp = computeCriticalPath(tasks);
      criticalPath = { path: cp.path, totalDurationMs: cp.totalDurationMs };
    } catch (err) {
      // CyclicDagError and UnknownDependencyError are client errors
      if (
        err instanceof Error &&
        (err.name === "CyclicDagError" || err.name === "UnknownDependencyError")
      ) {
        res.status(400).json({ error: err.message });
        return;
      }
      throw err; // unexpected — let the error handler deal with it
    }

    // ── 3. Persist TaskCreatedEvent for each task, then publish to NATS ─────
    try {
      for (const task of tasks) {
        const event = TaskCreatedEventSchema.parse({
          type: "TaskCreatedEvent",
          occurredAt: now,
          workflowId,
          taskId: task.id,
          name: task.name,
          dependsOn: task.dependsOn,
          workerHint: task.workerHint,
          estimatedDurationMs: task.estimatedDurationMs,
          spec: task.spec,
        });

        await query(
          `INSERT INTO events (event_type, workflow_id, task_id, payload)
           VALUES ($1, $2, $3, $4)`,
          ["TaskCreatedEvent", workflowId, task.id, JSON.stringify(event)]
        );

        // Routed by workerHint: "node" and "go" pin the task to one pool,
        // "any" goes to a subject both pools share. Every worker subscribes
        // with a queue group, so exactly one of them executes it.
        //
        // Postgres is the source of truth (Urðr) — a publish failure here
        // shouldn't fail the request, since the event is already durably
        // persisted. Core NATS is fire-and-forget/at-most-once, same as the
        // worker subscribers, so a dropped message here is consistent with
        // the rest of the system's current delivery guarantees.
        try {
          await publish(taskSubject(event.workerHint), event);
        } catch (err) {
          console.error(
            `[workflows] failed to publish ${event.type} for task "${task.id}":`,
            err
          );
        }
      }
    } catch (err) {
      console.error("[workflows] failed to persist events:", err);
      res.status(500).json({ error: "Failed to persist workflow events" });
      return;
    }

    // ── 4. Respond ──────────────────────────────────────────────────────────
    res.status(201).json({
      workflowId,
      name: name ?? null,
      taskCount: tasks.length,
      criticalPath,
    });
  }
);

// ── GET /workflows/:id ────────────────────────────────────────────────────────

/** POST mints ids with randomUUID(), so anything else cannot exist. */
const WorkflowIdParamSchema = z.object({ id: z.string().uuid() });

/**
 * GET /workflows/:id
 *
 * Replays the workflow's events into its current state.
 *
 * Success 200:
 *   {
 *     workflowId, status: "pending" | "running" | "completed" | "failed",
 *     taskCount, counts: { pending, ready, running, done, failed },
 *     criticalPath: { path, totalDurationMs } | null,
 *     runnable: string[],        // ready tasks: dependencies all done, no result yet
 *     tasks: [{ id, name, status, dependsOn, workerHint, estimatedDurationMs?,
 *               workerId?, durationMs?, errorMessage?, startedAt?, finishedAt?,
 *               waitingOn: string[], blockedBy: string[] }],
 *     anomalies: [...],          // events the fold refused (duplicates, unknown tasks)
 *     invalidEvents: [...],      // rows that failed schema validation
 *     eventCount
 *   }
 *
 * Error 400: id is not a UUID
 * Error 404: no TaskCreatedEvent for this id
 * Error 500: event store unreachable
 */
workflowsRouter.get(
  "/:id",
  async (req: Request, res: Response): Promise<void> => {
    const params = WorkflowIdParamSchema.safeParse(req.params);
    if (!params.success) {
      res.status(400).json({
        error: "Invalid workflow id (expected a UUID)",
        details: params.error.flatten(),
      });
      return;
    }
    const workflowId = params.data.id;

    let loaded;
    try {
      loaded = await loadWorkflowEvents(workflowId);
    } catch (err) {
      console.error(`[workflows] failed to read events for ${workflowId}:`, err);
      res.status(500).json({ error: "Failed to read the event store" });
      return;
    }

    const state = project(loaded.events);
    if (state.tasks.size === 0) {
      res.status(404).json({ error: `Workflow "${workflowId}" not found` });
      return;
    }

    const tasks = [...state.tasks.values()];
    const counts: Record<TaskStatus, number> = { pending: 0, ready: 0, running: 0, done: 0, failed: 0 };
    for (const task of tasks) counts[task.status]++;

    // Every stored workflow passed this same analysis on POST, so a throw here
    // would mean the log itself is inconsistent. Say so; do not hide the tasks.
    let criticalPath: { path: string[]; totalDurationMs: number } | null = null;
    try {
      const cp = computeCriticalPath(tasks);
      criticalPath = { path: cp.path, totalDurationMs: cp.totalDurationMs };
    } catch (err) {
      console.error(`[workflows] critical path failed for ${workflowId}:`, err);
    }

    res.status(200).json({
      workflowId,
      status: workflowStatus(state),
      taskCount: tasks.length,
      counts,
      criticalPath,
      runnable: runnable(state).map((t) => t.id),
      tasks: tasks.map((task) => ({
        id: task.id,
        name: task.name,
        status: task.status,
        dependsOn: task.dependsOn,
        workerHint: task.workerHint,
        estimatedDurationMs: task.estimatedDurationMs,
        workerId: task.workerId,
        durationMs: task.durationMs,
        errorMessage: task.errorMessage,
        startedAt: task.startedAt,
        finishedAt: task.finishedAt,
        waitingOn: waitingOn(state, task),
        blockedBy: blockedBy(state, task),
      })),
      anomalies: state.anomalies,
      invalidEvents: loaded.invalid,
      eventCount: loaded.events.length + loaded.invalid.length,
    });
  }
);
