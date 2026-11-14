/**
 * Verðandi's transport half of ADR-0011: JetStream provisioning and the
 * durable results consumer.
 *
 * Why this exists: under core NATS a result published while the orchestrator
 * is down is gone, so the workflow hangs after a restart. That restart is the
 * moment the demo exists to show. Here the results land in a file-backed
 * stream, and the orchestrator reads them through a durable consumer that
 * remembers its position across restarts.
 *
 * Contract with the projection (Urðr, Agent 2), which is injected rather than
 * imported, so this module never decides what a result *means*:
 *
 *   onResult(event, meta) resolves  → message acked (after the caller's
 *                                      Postgres commit, because it awaits it)
 *   onResult(event, meta) throws    → message nak'd with a backoff delay and
 *                                      redelivered; never dropped
 *   payload fails the schema        → message terminated (a poison message
 *                                      retried forever blocks nothing useful)
 *                                      and logged loudly
 *
 * At-least-once: a crash between the commit and the ack redelivers a result
 * that is already stored. `meta.idempotencyKey` is what makes that harmless.
 * The append (migration 002, a unique index) uses it to drop the second copy.
 *
 * Only WYRD_RESULTS is provisioned for now. WYRD_TASKS (ADR-0011) waits until
 * the workers move to durable pull consumers: a work-queue stream with no
 * consumer would only pile up copies of tasks the queue groups already
 * delivered.
 */
import {
  AckPolicy,
  DeliverPolicy,
  DiscardPolicy,
  RetentionPolicy,
  StorageType,
  nanos,
  type ConsumerConfig,
  type JetStreamClient,
  type JetStreamManager,
  type StreamConfig,
} from "nats";
import {
  RESULTS_SUBJECT,
  parseWyrdEvent,
  type TaskCompletedEvent,
  type TaskFailedEvent,
  type TaskStartedEvent,
  type WyrdEvent,
} from "@wyrd/event-schemas";

// ── Names and configuration ──────────────────────────────────────────────────

export const RESULTS_STREAM = "WYRD_RESULTS";
export const RESULTS_DURABLE = "orchestrator-results";

const DAY_MS = 24 * 60 * 60 * 1000;

/** Limits retention, so a second reader (the benchmark tap) can count duplicates. */
export const RESULTS_STREAM_CONFIG: Partial<StreamConfig> = {
  name: RESULTS_STREAM,
  subjects: [RESULTS_SUBJECT],
  retention: RetentionPolicy.Limits,
  storage: StorageType.File,
  discard: DiscardPolicy.Old,
  max_age: nanos(7 * DAY_MS),
  duplicate_window: nanos(2 * 60 * 1000),
  num_replicas: 1,
};

/** Backoff for a nak'd result, indexed by delivery count (capped at the end). */
export const RESULT_NAK_BACKOFF_MS = [1_000, 5_000, 15_000] as const;

export const RESULTS_CONSUMER_CONFIG: Partial<ConsumerConfig> = {
  durable_name: RESULTS_DURABLE,
  filter_subject: RESULTS_SUBJECT,
  ack_policy: AckPolicy.Explicit,
  deliver_policy: DeliverPolicy.All,
  ack_wait: nanos(30_000),
  // Results must never be dropped: a dropped TaskCompletedEvent is a workflow
  // that hangs forever. Retries are bounded in time by the nak backoff.
  max_deliver: -1,
};

// ── Narrow interfaces (fakes in tests implement these) ───────────────────────

/** The slice of JetStreamManager provisioning needs. */
export interface ProvisioningApi {
  streams: {
    info(name: string): Promise<{ config: Partial<StreamConfig> }>;
    add(cfg: Partial<StreamConfig>): Promise<unknown>;
    update(name: string, cfg: Partial<StreamConfig>): Promise<unknown>;
  };
  consumers: {
    info(stream: string, durable: string): Promise<unknown>;
    add(stream: string, cfg: Partial<ConsumerConfig>): Promise<unknown>;
  };
}

/** The slice of JsMsg the consumer loop needs. */
export interface ResultMessage {
  string(): string;
  info: { redeliveryCount: number; streamSequence: number };
  ack(): void;
  nak(millis?: number): void;
  term(reason?: string): void;
}

// Mirrors the binding contract in team/architect/INTERFACE.md §2
// (apps/orchestrator/src/engine/types.ts, owned by Urðr). At integration,
// import ResultEvent / ResultMeta / ResultSink / idempotencyKey from there and
// delete these local copies; they are structurally identical.

export type ResultEvent =
  TaskStartedEvent | TaskCompletedEvent | TaskFailedEvent;

export interface ResultMeta {
  /** `workflowId:taskId:attempt:eventType`; attempt is 1 in Phase 1. */
  idempotencyKey: string;
  /** JetStream delivery count; 1 on first delivery, >1 is a redelivery. */
  deliveryCount: number;
  /** Position in WYRD_RESULTS, for logs. */
  streamSeq: number;
}

/**
 * Implemented by the projection owner. Must resolve only after the event is
 * durably in Postgres (or found to be a duplicate).
 */
export type OnResult = (
  event: ResultEvent,
  meta: ResultMeta,
) => Promise<"applied" | "duplicate">;

/** The ResultSink object from INTERFACE.md, or a bare function. */
export type ResultHandler = OnResult | { onResult: OnResult };

function toOnResult(h: ResultHandler): OnResult {
  return typeof h === "function" ? h : (e, m) => h.onResult(e, m);
}

export type Logger = Pick<Console, "log" | "warn" | "error">;

// ── Provisioning ─────────────────────────────────────────────────────────────

function isNotFound(err: unknown): boolean {
  const msg = err instanceof Error ? err.message : String(err);
  return /not found/i.test(msg);
}

function sameSubjects(
  a: string[] | undefined,
  b: string[] | undefined,
): boolean {
  const x = [...(a ?? [])].sort();
  const y = [...(b ?? [])].sort();
  return x.length === y.length && x.every((s, i) => s === y[i]);
}

/**
 * Creates the stream if it is missing, and fixes its subjects if they drifted.
 * Safe to run on every start, by every replica.
 */
export async function ensureStream(
  jsm: ProvisioningApi,
  cfg: Partial<StreamConfig>,
  log: Pick<Logger, "log"> = console,
): Promise<"created" | "updated" | "unchanged"> {
  const name = cfg.name;
  if (!name) throw new Error("stream config needs a name");
  try {
    const info = await jsm.streams.info(name);
    if (sameSubjects(info.config.subjects, cfg.subjects)) return "unchanged";
    await jsm.streams.update(name, {
      ...info.config,
      subjects: cfg.subjects ?? [],
    });
    log.log(`[jetstream] stream ${name} subjects updated`);
    return "updated";
  } catch (err) {
    if (!isNotFound(err)) throw err;
  }
  try {
    await jsm.streams.add(cfg);
  } catch (err) {
    // Another replica created it between our info and our add: that is the
    // outcome we wanted, so it is not an error.
    if (/already in use|already exists/i.test(String(err))) return "unchanged";
    throw err;
  }
  log.log(`[jetstream] stream ${name} created`);
  return "created";
}

/** Creates the durable consumer if missing. An existing one keeps its position. */
export async function ensureConsumer(
  jsm: ProvisioningApi,
  stream: string,
  cfg: Partial<ConsumerConfig>,
  log: Pick<Logger, "log"> = console,
): Promise<"created" | "unchanged"> {
  const durable = cfg.durable_name;
  if (!durable) throw new Error("consumer config needs a durable_name");
  try {
    await jsm.consumers.info(stream, durable);
    return "unchanged";
  } catch (err) {
    if (!isNotFound(err)) throw err;
  }
  try {
    await jsm.consumers.add(stream, cfg);
  } catch (err) {
    if (/already in use|already exists/i.test(String(err))) return "unchanged";
    throw err;
  }
  log.log(`[jetstream] consumer ${stream}/${durable} created`);
  return "created";
}

/** Everything the orchestrator needs to exist before it consumes results. */
export async function ensureStreams(
  jsm: ProvisioningApi,
  log: Pick<Logger, "log"> = console,
): Promise<void> {
  await ensureStream(jsm, RESULTS_STREAM_CONFIG, log);
  await ensureConsumer(jsm, RESULTS_STREAM, RESULTS_CONSUMER_CONFIG, log);
}

// ── Consuming ────────────────────────────────────────────────────────────────

export function idempotencyKey(
  event: Pick<WyrdEvent, "workflowId" | "taskId" | "type">,
  attempt = 1,
): string {
  return `${event.workflowId}:${event.taskId}:${attempt}:${event.type}`;
}

export function nakDelayMs(deliveryCount: number): number {
  const i =
    Math.min(Math.max(deliveryCount, 1), RESULT_NAK_BACKOFF_MS.length) - 1;
  return RESULT_NAK_BACKOFF_MS[i] ?? 15_000;
}

function isResultEvent(e: WyrdEvent): e is ResultEvent {
  return (
    e.type === "TaskStartedEvent" ||
    e.type === "TaskCompletedEvent" ||
    e.type === "TaskFailedEvent"
  );
}

/** "acked" = applied; "duplicate" = acked, but the store already had it. */
export type HandleOutcome = "acked" | "duplicate" | "nakked" | "terminated";

/** One message: parse, hand to onResult, then ack / nak / term. Never throws. */
export async function handleResultMessage(
  msg: ResultMessage,
  onResult: OnResult,
  log: Logger = console,
): Promise<HandleOutcome> {
  const seq = msg.info.streamSequence;
  const parsed = parseWyrdEvent(msg.string());
  if (!parsed.success) {
    log.error(
      `[results] seq ${seq} failed schema validation — terminated, will not be redelivered:`,
      parsed.error.flatten(),
    );
    msg.term("schema validation failed");
    return "terminated";
  }
  const event = parsed.event;
  if (!isResultEvent(event)) {
    log.error(
      `[results] seq ${seq} is a ${event.type}, which never belongs on ${RESULTS_SUBJECT} — terminated`,
    );
    msg.term(`unexpected ${event.type}`);
    return "terminated";
  }

  const deliveryCount = msg.info.redeliveryCount;
  const meta: ResultMeta = {
    idempotencyKey: idempotencyKey(event),
    deliveryCount,
    streamSeq: seq,
  };
  if (deliveryCount > 1) {
    log.warn(
      `[results] redelivery #${deliveryCount} of ${meta.idempotencyKey} (seq ${seq})`,
    );
  }

  let outcome: "applied" | "duplicate";
  try {
    outcome = await onResult(event, meta);
  } catch (err) {
    const delay = nakDelayMs(deliveryCount);
    log.error(
      `[results] onResult failed for ${meta.idempotencyKey} (seq ${seq}); ` +
        `redelivering in ${delay}ms:`,
      err,
    );
    msg.nak(delay);
    return "nakked";
  }
  msg.ack();
  if (outcome === "duplicate") {
    log.warn(
      `[results] ${meta.idempotencyKey} (seq ${seq}) was already stored — duplicate acked`,
    );
    return "duplicate";
  }
  return "acked";
}

/**
 * Runs until `messages` ends (the consumer was stopped or the connection
 * drained). One message at a time, in stream order, so the projection sees
 * results in the order they were stored; a nak'd message is redelivered later
 * without blocking the ones behind it.
 */
export async function runResultsLoop(
  messages: AsyncIterable<ResultMessage>,
  onResult: OnResult,
  log: Logger = console,
): Promise<Record<HandleOutcome, number>> {
  const counts = { acked: 0, duplicate: 0, nakked: 0, terminated: 0 };
  for await (const msg of messages) {
    const outcome = await handleResultMessage(msg, onResult, log);
    counts[outcome]++;
  }
  return counts;
}

export interface ResultsConsumerHandle {
  /** Stops pulling; in-flight message finishes first. */
  stop(): Promise<void>;
  /** Settles when the loop ends. */
  done: Promise<unknown>;
}

/**
 * Wires the loop to a real JetStream connection. Call after `ensureStreams`.
 */
export async function startResultsConsumer(
  js: JetStreamClient,
  sink: ResultHandler,
  log: Logger = console,
): Promise<ResultsConsumerHandle> {
  const consumer = await js.consumers.get(RESULTS_STREAM, RESULTS_DURABLE);
  const messages = await consumer.consume({ max_messages: 64 });
  log.log(`[results] consuming ${RESULTS_STREAM}/${RESULTS_DURABLE}`);
  const done = runResultsLoop(messages, toOnResult(sink), log).catch(
    (err: unknown) => {
      log.error("[results] consumer loop ended with an error:", err);
      throw err;
    },
  );
  return {
    stop: async () => {
      await messages.close();
      await done.catch(() => undefined);
    },
    done,
  };
}

/** Type guard used by the adapter in client.ts. */
export function asProvisioningApi(jsm: JetStreamManager): ProvisioningApi {
  return jsm as unknown as ProvisioningApi;
}
