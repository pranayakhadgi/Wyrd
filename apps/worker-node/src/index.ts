/**
 * Wyrd worker-node — Verðandi (TypeScript NATS consumer)
 *
 * Subscribes to `wyrd.tasks.node` and the shared `wyrd.tasks.any`, validates
 * each message against the canonical Wyrd event schema, then executes the work
 * named by `spec.kind` against the local handler registry.
 *
 * Both subscriptions join a queue group, so exactly one worker executes each
 * task no matter how many replicas are running. See subjects.ts in
 * @wyrd/event-schemas for why.
 *
 * Not yet closed: results are logged, not published. Nothing goes back to
 * `wyrd.results`, so the orchestrator still never hears how a task turned out —
 * that is the next stage, and it is what dependency gating is blocked on.
 */
import { connect, StringCodec, type Subscription } from "nats";
import {
  parseWyrdEvent,
  subscribedHints,
  taskQueueGroup,
  taskSubject,
  type TaskCreatedEvent,
} from "@wyrd/event-schemas";
import { execute, knownKinds } from "./handlers.js";

const NATS_URL = process.env["NATS_URL"] ?? "nats://localhost:4222";
const WORKER_ID = process.env["WORKER_ID"] ?? `worker-node-${process.pid}`;

/**
 * Run one task and log the outcome.
 *
 * Deliberately never throws: a task failing is normal operation, and taking the
 * subscription loop down with it would turn one bad task into an outage. Once
 * `wyrd.results` exists, the two branches here become a TaskCompletedEvent and
 * a TaskFailedEvent respectively.
 */
async function handleTask(event: TaskCreatedEvent): Promise<void> {
  const label = `${event.workflowId}/${event.taskId}`;

  // A task with no spec is unexecutable. Treated as a failure rather than a
  // no-op — reporting success for work nobody performed would put a lie in the
  // event log, and dependency gating would then unblock tasks whose inputs were
  // never produced.
  if (!event.spec) {
    console.error(
      `[worker-node] ${label} "${event.name}" carries no spec — cannot execute. ` +
        `Submit tasks with spec: { kind, input }; this worker knows ${knownKinds().join(", ")}.`
    );
    return;
  }

  const { kind, input } = event.spec;
  console.log(`[worker-node] ${label} starting — kind="${kind}"`);

  const startedAt = Date.now();
  try {
    const result = await execute(kind, input);
    const durationMs = Date.now() - startedAt;
    console.log(
      `[worker-node] ${label} completed in ${durationMs}ms —`,
      JSON.stringify(result)
    );
    // TODO (next stage): publish TaskStartedEvent then TaskCompletedEvent
    //                    to wyrd.results so the orchestrator can gate on it.
  } catch (err) {
    const durationMs = Date.now() - startedAt;
    const message = err instanceof Error ? err.message : String(err);
    console.error(`[worker-node] ${label} failed after ${durationMs}ms — ${message}`);
    // TODO (next stage): publish TaskFailedEvent to wyrd.results.
  }
}

/**
 * Drain one subscription, running each task it delivers.
 *
 * Tasks are awaited one at a time within a subscription. Across the two
 * subscriptions they can overlap, so this worker's effective concurrency is 2 —
 * a consequence of the routing rather than a tuned choice. A real pool size is
 * a later, measurable decision.
 */
async function consume(sub: Subscription, subject: string): Promise<void> {
  const sc = StringCodec();

  for await (const msg of sub) {
    const raw = sc.decode(msg.data);

    // Validate against the WyrdEvent discriminated union. parseWyrdEvent does
    // JSON parsing and Zod validation in one step and never throws — malformed
    // messages surface through result.error.
    const result = parseWyrdEvent(raw);

    if (!result.success) {
      console.warn(
        `[worker-node] invalid event on ${subject} — schema validation failed:`,
        result.error.flatten()
      );
      continue;
    }

    const event = result.event;

    switch (event.type) {
      case "TaskCreatedEvent":
        await handleTask(event);
        break;

      default:
        // The task subjects should only ever carry TaskCreatedEvent. The
        // Started / Completed / Failed events travel the other way, on
        // wyrd.results.
        console.warn(
          `[worker-node] unexpected event type on ${subject}: ${event.type} — ignoring`
        );
    }
  }
}

async function main(): Promise<void> {
  console.log(`[worker-node] connecting to NATS at ${NATS_URL}…`);

  const nc = await connect({ servers: NATS_URL });

  // One subscription per hint this runtime serves: "node" for tasks pinned to
  // this pool, "any" for unpinned ones. The queue group is what stops every
  // replica from executing the same task.
  const hints = subscribedHints("node");
  const subs = hints.map((hint) => {
    const subject = taskSubject(hint);
    const queue = taskQueueGroup(hint);
    console.log(`[worker-node] subscribing to ${subject} (queue "${queue}")`);
    return { subject, sub: nc.subscribe(subject, { queue }) };
  });

  console.log(
    `[worker-node] ${WORKER_ID} waiting for tasks — handlers: ${knownKinds().join(", ")}`
  );

  // Both loops run until their subscription closes; if either throws, the
  // process should fail loudly rather than limp along half-subscribed.
  await Promise.all(subs.map(({ sub, subject }) => consume(sub, subject)));

  console.log("[worker-node] subscriptions closed — draining connection…");
  await nc.drain();
}

main().catch((err: unknown) => {
  console.error("[worker-node] fatal error:", err);
  process.exit(1);
});
