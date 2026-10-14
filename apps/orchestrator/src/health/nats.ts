/**
 * Skuld health check — verifies NATS connectivity.
 * Returns "up" if NATS is reachable, "down" otherwise.
 * Never throws — always returns a status string.
 *
 * Checked over the shared connection the publish path uses, for the same reason
 * the database probe uses the shared pool: opening a second connection per poll
 * answers "is the broker up?" when readiness means "can this orchestrator still
 * dispatch tasks?". The old probe dialled a fresh connection, asked the
 * JetStream manager for a "WYRD" stream, discarded the answer, and drained —
 * three round trips to learn less than one `flush` does.
 *
 * It no longer claims to probe JetStream, because nothing here uses JetStream:
 * no stream is provisioned and both workers subscribe with core NATS. Probing
 * for a stream that is deliberately absent only made the check look stricter
 * than it was. That becomes a real assertion when durable delivery lands.
 */
import { ping } from "../nats/client.js";

export async function checkNats(): Promise<"up" | "down"> {
  try {
    await ping();
    return "up";
  } catch {
    return "down";
  }
}
