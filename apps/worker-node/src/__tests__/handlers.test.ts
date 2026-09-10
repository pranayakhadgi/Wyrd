import { describe, it, expect } from "vitest";
import { createHash } from "node:crypto";
import {
  execute,
  handlers,
  knownKinds,
  InvalidTaskInputError,
  UnknownTaskKindError,
} from "../handlers.js";

const sha256 = (s: string): string =>
  createHash("sha256").update(s).digest("hex");

describe("registry", () => {
  it("registers the four toy kinds", () => {
    expect(knownKinds()).toEqual(["echo", "hash", "noop", "sleep"]);
  });

  it("is frozen — handlers cannot be swapped at runtime", () => {
    expect(Object.isFrozen(handlers)).toBe(true);
  });

  it("rejects an unregistered kind and reports what it does know", async () => {
    await expect(execute("launch-missiles", {})).rejects.toThrow(
      UnknownTaskKindError
    );
    await expect(execute("launch-missiles", {})).rejects.toThrow(/echo, hash/);
  });

  it("does not resolve inherited object properties as handlers", async () => {
    // `handlers["toString"]` would be truthy on a plain object literal
    await expect(execute("toString", {})).rejects.toThrow(UnknownTaskKindError);
  });
});

describe("noop", () => {
  it("succeeds with null and ignores its input", async () => {
    expect(await execute("noop", undefined)).toBeNull();
    expect(await execute("noop", { anything: true })).toBeNull();
  });
});

describe("echo", () => {
  it("returns its input unchanged", async () => {
    expect(await execute("echo", { a: 1 })).toEqual({ a: 1 });
  });
});

describe("sleep", () => {
  it("waits roughly the requested duration", async () => {
    const startedAt = Date.now();
    const result = await execute("sleep", { ms: 40 });
    // Timer slack is generous — this asserts "it actually waited", not precision
    expect(Date.now() - startedAt).toBeGreaterThanOrEqual(30);
    expect(result).toEqual({ sleptMs: 40 });
  });

  it("accepts zero", async () => {
    expect(await execute("sleep", { ms: 0 })).toEqual({ sleptMs: 0 });
  });

  it("rejects a missing, negative, or non-numeric ms", async () => {
    for (const input of [{}, { ms: -1 }, { ms: "500" }, { ms: NaN }]) {
      await expect(execute("sleep", input)).rejects.toThrow(
        InvalidTaskInputError
      );
    }
  });

  it("rejects an input that is not an object", async () => {
    for (const input of [undefined, null, 42, "ms", [1, 2]]) {
      await expect(execute("sleep", input)).rejects.toThrow(
        InvalidTaskInputError
      );
    }
  });
});

describe("hash", () => {
  it("computes SHA-256 of the input text", async () => {
    expect(await execute("hash", { text: "hello" })).toEqual({
      digest: sha256("hello"),
      rounds: 1,
    });
  });

  it("re-hashes its own digest when rounds > 1", async () => {
    expect(await execute("hash", { text: "hello", rounds: 3 })).toEqual({
      digest: sha256(sha256(sha256("hello"))),
      rounds: 3,
    });
  });

  it("treats an explicit rounds of 1 the same as omitting it", async () => {
    const once = await execute("hash", { text: "x" });
    const explicit = await execute("hash", { text: "x", rounds: 1 });
    expect(explicit).toEqual(once);
  });

  it("is deterministic", async () => {
    const a = await execute("hash", { text: "wyrd", rounds: 2 });
    const b = await execute("hash", { text: "wyrd", rounds: 2 });
    expect(a).toEqual(b);
  });

  it("hashes the empty string rather than rejecting it", async () => {
    expect(await execute("hash", { text: "" })).toEqual({
      digest: sha256(""),
      rounds: 1,
    });
  });

  it("rejects a non-string text", async () => {
    for (const input of [{}, { text: 42 }, { text: null }]) {
      await expect(execute("hash", input)).rejects.toThrow(
        InvalidTaskInputError
      );
    }
  });

  it("rejects a non-positive or fractional rounds", async () => {
    for (const rounds of [0, -1, 1.5, "3"]) {
      await expect(execute("hash", { text: "x", rounds })).rejects.toThrow(
        InvalidTaskInputError
      );
    }
  });
});
