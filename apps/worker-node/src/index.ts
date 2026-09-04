/**
 * Wyrd worker-node — Verðandi (TypeScript NATS consumer)
 *
 * Subscribes to the `wyrd.tasks` JetStream subject and validates received
 * task payloads against the canonical Wyrd event schema before processing.
 * This is the I/O-bound worker in the polyglot Verðandi pool.
 */
import { connect, StringCodec } from "nats";
import { parseWyrdEvent } from "@wyrd/event-schemas";

const NATS_URL = process.env["NATS_URL"] ?? "nats://localhost:4222";
const SUBJECT = "wyrd.tasks";

async function main(): Promise<void> {
  console.log(`[worker-node] connecting to NATS at ${NATS_URL}…`);

  const nc = await connect({ servers: NATS_URL });
  console.log(`[worker-node] connected — subscribing to ${SUBJECT}`);

  const sc = StringCodec();
  const sub = nc.subscribe(SUBJECT);

  console.log(`[worker-node] waiting for tasks on "${SUBJECT}"…`);

  for await (const msg of sub) {
    const raw = sc.decode(msg.data);

    // Validate the incoming message against the WyrdEvent discriminated union.
    // parseWyrdEvent handles JSON parsing + Zod validation in one step and
    // never throws — any malformed message is reported via result.error.
    const result = parseWyrdEvent(raw);

    if (!result.success) {
      console.warn(
        "[worker-node] received invalid event — schema validation failed:",
        result.error.flatten()
      );
      continue;
    }

    const event = result.event;
    console.log(`[worker-node] received ${event.type}:`, JSON.stringify(event, null, 2));

    // Route to the appropriate handler based on the discriminated event type.
    switch (event.type) {
      case "TaskCreatedEvent":
        // TODO (Phase 2): execute the task described by `event`, then publish
        //                 a TaskStartedEvent followed by TaskCompletedEvent / TaskFailedEvent
        //                 to wyrd.results
        console.log(
          `[worker-node] task "${event.taskId}" in workflow "${event.workflowId}" queued for execution`
        );
        break;

      default:
        // worker-node only handles task dispatch — other event types (Started,
        // Completed, Failed) are published by workers and consumed by the orchestrator.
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
