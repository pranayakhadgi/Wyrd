/**
 * Wyrd worker-node — Verðandi (TypeScript NATS consumer)
 *
 * Subscribes to `wyrd.tasks`, validates each message against the canonical Wyrd
 * event schema, then executes the work named by `spec.kind` against the local
 * handler registry.
 *
 * Not yet closed: results are logged, not published. Nothing goes back to
 * `wyrd.results`, so the orchestrator still never hears how a task turned out —
 * that is the next stage, and it is what dependency gating is blocked on.
 */
import { connect, StringCodec } from "nats";
import { parseWyrdEvent, type TaskCreatedEvent } from "@wyrd/event-schemas";
import { execute, knownKinds } from "./handlers.js";

const NATS_URL = process.env["NATS_URL"] ?? "nats://localhost:4222";
const SUBJECT = "wyrd.tasks";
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

async function main(): Promise<void> {
  console.log(`[worker-node] connecting to NATS at ${NATS_URL}…`);

  const nc = await connect({ servers: NATS_URL });
  console.log(`[worker-node] connected as ${WORKER_ID} — subscribing to ${SUBJECT}`);

  const sc = StringCodec();
  const sub = nc.subscribe(SUBJECT);

  console.log(
    `[worker-node] waiting for tasks on "${SUBJECT}" — handlers: ${knownKinds().join(", ")}`
  );

  for await (const msg of sub) {
    const raw = sc.decode(msg.data);

    // Validate against the WyrdEvent discriminated union. parseWyrdEvent does
    // JSON parsing and Zod validation in one step and never throws — malformed
    // messages surface through result.error.
    const result = parseWyrdEvent(raw);

    if (!result.success) {
      console.warn(
        "[worker-node] received invalid event — schema validation failed:",
        result.error.flatten()
      );
      continue;
    }

    const event = result.event;

    switch (event.type) {
      case "TaskCreatedEvent":
        // Awaited deliberately: one task at a time, so the worker has a
        // concurrency of exactly 1 and the execution order in the log is
        // readable. A real pool size is a later, measurable decision.
        await handleTask(event);
        break;

      default:
        // wyrd.tasks should only ever carry TaskCreatedEvent. The Started /
        // Completed / Failed events travel the other way, on wyrd.results.
        console.warn(
          `[worker-node] unexpected event type on ${SUBJECT}: ${event.type} — ignoring`
        );
    }
  }

  console.log("[worker-node] subscription closed — draining connection…");
  await nc.drain();
}

main().catch((err: unknown) => {
  console.error("[worker-node] fatal error:", err);
  process.exit(1);
});
