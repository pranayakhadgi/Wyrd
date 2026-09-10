/**
 * worker-node handler registry — Verðandi, the I/O-bound half of the pool.
 *
 * A `TaskCreatedEvent` carries a `spec: { kind, input }`. The worker looks
 * `kind` up here and runs the matching handler. A kind with no handler is a
 * failure, not a no-op: silently succeeding on work nobody performed would put
 * a lie in the event log, and once dependency gating lands that lie would
 * unblock downstream tasks whose inputs never actually got produced.
 *
 * Handlers own the shape of their own `input` and must validate it themselves —
 * `@wyrd/event-schemas` deliberately types `input` as `unknown`, because a
 * central schema that knew every task type would couple the wire contract to
 * every worker in the pool.
 *
 * The three kinds here are deliberately toys. They exist so the dispatch path
 * can be exercised end to end before any real workload is written, and they map
 * onto the research question: `sleep` is I/O-bound (worker-node's specialty),
 * `hash` is CPU-bound (worker-go's), and running both on both workers is how
 * the polyglot comparison eventually gets measured.
 */
import { createHash } from "node:crypto";

// ── Types ────────────────────────────────────────────────────────────────────

/** Runs one task's work. Resolves with a result, or throws to fail the task. */
export type Handler = (input: unknown) => Promise<unknown>;

/** Raised when a spec names a kind this worker has not registered. */
export class UnknownTaskKindError extends Error {
  constructor(
    public readonly kind: string,
    public readonly known: string[]
  ) {
    super(
      `No handler registered for task kind "${kind}". ` +
        `This worker knows: ${known.join(", ")}.`
    );
    this.name = "UnknownTaskKindError";
  }
}

/** Raised when a handler's `input` is missing or the wrong shape. */
export class InvalidTaskInputError extends Error {
  constructor(kind: string, detail: string) {
    super(`Invalid input for task kind "${kind}": ${detail}`);
    this.name = "InvalidTaskInputError";
  }
}

// ── Input guards ─────────────────────────────────────────────────────────────

function asRecord(input: unknown): Record<string, unknown> {
  if (typeof input !== "object" || input === null || Array.isArray(input)) {
    throw new InvalidTaskInputError("<unknown>", "expected a JSON object");
  }
  return input as Record<string, unknown>;
}

// ── Handlers ─────────────────────────────────────────────────────────────────

/**
 * `noop` — does nothing, successfully. Useful for exercising DAG topology
 * without caring about the work: a diamond of noops still has to run in order.
 */
const noop: Handler = async () => null;

/**
 * `echo` — returns its input unchanged. The simplest handler that proves a
 * result actually travelled back from the worker.
 */
const echo: Handler = async (input) => input;

/**
 * `sleep` — waits `input.ms` milliseconds. The I/O-bound stand-in: it occupies
 * the worker without occupying the CPU, which is precisely the workload
 * worker-node is hypothesised to handle better than worker-go.
 */
const sleep: Handler = async (input) => {
  const { ms } = asRecord(input);
  if (typeof ms !== "number" || !Number.isFinite(ms) || ms < 0) {
    throw new InvalidTaskInputError("sleep", "`ms` must be a non-negative number");
  }
  await new Promise((resolve) => setTimeout(resolve, ms));
  return { sleptMs: ms };
};

/**
 * `hash` — SHA-256 of `input.text`, optionally `input.rounds` times. The
 * CPU-bound stand-in; `rounds` is the knob that makes it expensive enough to
 * show the difference between the two worker runtimes.
 */
const hash: Handler = async (input) => {
  const { text, rounds } = asRecord(input);
  if (typeof text !== "string") {
    throw new InvalidTaskInputError("hash", "`text` must be a string");
  }
  if (
    rounds !== undefined &&
    (typeof rounds !== "number" || !Number.isInteger(rounds) || rounds < 1)
  ) {
    throw new InvalidTaskInputError("hash", "`rounds` must be a positive integer");
  }

  const iterations = typeof rounds === "number" ? rounds : 1;
  let digest = text;
  for (let i = 0; i < iterations; i++) {
    digest = createHash("sha256").update(digest).digest("hex");
  }
  return { digest, rounds: iterations };
};

// ── Registry ─────────────────────────────────────────────────────────────────

export const handlers: Readonly<Record<string, Handler>> = Object.freeze({
  noop,
  echo,
  sleep,
  hash,
});

/** Every kind this worker can execute — reported in UnknownTaskKindError. */
export function knownKinds(): string[] {
  return Object.keys(handlers).sort();
}

/**
 * Look up and run the handler for `kind`.
 *
 * Throws UnknownTaskKindError if nothing is registered, InvalidTaskInputError
 * if the handler rejects its input, or whatever the handler itself threw.
 */
export async function execute(kind: string, input: unknown): Promise<unknown> {
  // Object.hasOwn, not a truthiness check: `handlers["toString"]` would resolve
  // off Object.prototype and hand back a function that is not a handler. `kind`
  // arrives off the wire, so it has to be treated as untrusted input.
  if (!Object.hasOwn(handlers, kind)) {
    throw new UnknownTaskKindError(kind, knownKinds());
  }
  const handler = handlers[kind];
  if (!handler) {
    throw new UnknownTaskKindError(kind, knownKinds());
  }
  return handler(input);
}
