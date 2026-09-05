/**
 * Skuld — NATS client
 *
 * Exports a singleton core-NATS connection configured from NATS_URL, and a
 * `publish` helper for sending JSON-encodable payloads to a subject.
 *
 * This uses plain core NATS publish (fire-and-forget, at-most-once), matching
 * how worker-node/worker-go currently subscribe with `nc.subscribe(...)`.
 * There is no JetStream stream provisioned yet — upgrading to durable
 * JetStream consumers/streams is a deliberate future step, not implicit here.
 *
 * Usage:
 *   import { publish } from "./nats/client.js";
 *   await publish("wyrd.tasks", event);
 */
import { connect, StringCodec, type NatsConnection } from "nats";

let _connection: NatsConnection | null = null;
const sc = StringCodec();

/**
 * Returns the shared NatsConnection, connecting on first call.
 * Call `closeConnection()` during graceful shutdown.
 */
async function getConnection(): Promise<NatsConnection> {
  if (!_connection) {
    const servers = process.env["NATS_URL"] ?? "nats://localhost:4222";
    _connection = await connect({ servers });
  }
  return _connection;
}

/**
 * Publishes a JSON-encodable payload to the given NATS subject.
 */
export async function publish(subject: string, payload: unknown): Promise<void> {
  const nc = await getConnection();
  nc.publish(subject, sc.encode(JSON.stringify(payload)));
}

/**
 * Close the connection — call this in your SIGTERM / SIGINT handler.
 */
export async function closeConnection(): Promise<void> {
  if (_connection) {
    await _connection.drain();
    _connection = null;
  }
}
