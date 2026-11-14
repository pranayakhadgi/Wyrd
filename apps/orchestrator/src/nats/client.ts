/**
 * Skuld — NATS client
 *
 * Exports a singleton core-NATS connection configured from NATS_URL, a
 * `publish` helper for sending JSON-encodable payloads to a subject, and a
 * `ping` helper the readiness probe uses to check that connection is live.
 *
 * This uses plain core NATS publish (fire-and-forget, at-most-once), matching
 * how worker-node/worker-go currently subscribe with `nc.subscribe(...)`.
 * There is no JetStream stream provisioned yet — upgrading to durable
 * JetStream consumers/streams is a deliberate future step, not implicit here.
 *
 * Usage:
 *   import { publish } from "./nats/client.js";
 *   await publish("wyrd.tasks.any", event);
 */
import {
  connect,
  StringCodec,
  type JetStreamClient,
  type JetStreamManager,
  type NatsConnection,
} from "nats";

/**
 * The in-flight or settled connect, not the connection.
 *
 * Caching the *promise* rather than the resolved connection is what makes this
 * a singleton under concurrency. Awaiting a connection before storing it leaves
 * a window where a second caller sees `null` and dials again: two requests
 * arriving together — or a publish racing a `/healthz/nats` probe — would each
 * open their own socket, and every one but the last would be leaked, never
 * drained and invisible to `closeConnection()`.
 */
let _connecting: Promise<NatsConnection> | null = null;

const sc = StringCodec();

/**
 * How long to wait for the initial dial.
 *
 * Bounded because `/healthz/nats` sits on this path: a readiness probe that
 * hangs is worse than one that reports "down", since whatever is polling it
 * gets no answer at all rather than a negative one. This is the connect
 * deadline only — nats.js keeps reconnecting on its own afterwards.
 */
const CONNECT_TIMEOUT_MS = 3_000;

/**
 * Returns the shared NatsConnection, connecting on first call.
 * Call `closeConnection()` during graceful shutdown.
 */
async function getConnection(): Promise<NatsConnection> {
  if (!_connecting) {
    const servers = process.env["NATS_URL"] ?? "nats://localhost:4222";
    // Clear the cache on a failed dial so the next caller retries rather than
    // awaiting a permanently rejected promise forever.
    _connecting = connect({ servers, timeout: CONNECT_TIMEOUT_MS }).catch(
      (err: unknown) => {
        _connecting = null;
        throw err;
      }
    );
  }
  return _connecting;
}

/**
 * Publishes a JSON-encodable payload to the given NATS subject.
 */
export async function publish(subject: string, payload: unknown): Promise<void> {
  const nc = await getConnection();
  nc.publish(subject, sc.encode(JSON.stringify(payload)));
}

/**
 * JetStream handles over the shared connection (ADR-0011). The manager is for
 * provisioning (ensureStreams); the client is for consuming WYRD_RESULTS.
 */
export async function getJetStream(): Promise<{
  js: JetStreamClient;
  jsm: JetStreamManager;
}> {
  const nc = await getConnection();
  return { js: nc.jetstream(), jsm: await nc.jetstreamManager() };
}

/**
 * Round-trips the broker over the shared connection. Resolves if NATS answered,
 * throws otherwise.
 *
 * `flush` rather than a bare `isClosed()` check because the point is to prove
 * the broker is still answering, not just that this process has not closed its
 * own socket: nats.js reports a connection as open while it is reconnecting
 * underneath, so the cheap local check would report "up" during an outage.
 *
 * A connection found permanently closed is dropped from the cache, so the next
 * probe dials again instead of reporting "down" forever against a dead handle.
 */
export async function ping(): Promise<void> {
  const nc = await getConnection();
  if (nc.isClosed()) {
    _connecting = null;
    throw new Error("NATS connection is closed");
  }
  await nc.flush();
}

/**
 * Close the connection — call this in your SIGTERM / SIGINT handler.
 *
 * `drain` rather than `close`: it flushes what has already been published
 * before tearing the socket down. Under core NATS an unflushed publish is
 * simply lost, and the orchestrator's publishes are task dispatches.
 */
export async function closeConnection(): Promise<void> {
  if (!_connecting) return;
  const connecting = _connecting;
  _connecting = null;

  const nc = await connecting;
  if (!nc.isClosed()) {
    await nc.drain();
  }
}
