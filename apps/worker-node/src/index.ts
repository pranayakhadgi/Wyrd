/**
 * Wyrd worker-node — Verðandi (TypeScript NATS consumer)
 *
 * Subscribes to the `wyrd.tasks` JetStream subject and logs received task payloads.
 * This is the I/O-bound worker in the polyglot Verðandi pool.
 */
import { connect, StringCodec } from "nats";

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
    try {
      const payload: unknown = JSON.parse(raw);
      console.log("[worker-node] received task:", JSON.stringify(payload, null, 2));
      // TODO (Phase 2): validate with TaskCreatedEvent schema, execute task,
      //                 publish TaskCompletedEvent to wyrd.results
    } catch {
      console.warn("[worker-node] received non-JSON message:", raw);
    }
  }

  console.log("[worker-node] subscription closed — draining connection…");
  await nc.drain();
}

main().catch((err: unknown) => {
  console.error("[worker-node] fatal error:", err);
  process.exit(1);
});
