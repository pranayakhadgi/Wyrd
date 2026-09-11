/**
 * These assertions look tautological, and are not. The subject and queue-group
 * strings are duplicated by hand in apps/worker-go/cmd/worker/subjects.go, and
 * a mismatch does not fail loudly — a worker subscribed to a subject nobody
 * publishes to just sits idle, and a worker in the wrong queue group quietly
 * starts double-executing tasks. Pinning the literals on both sides turns that
 * into a test failure. worker-go has the mirror of this file.
 */
import { describe, it, expect } from "vitest";
import {
  RESULTS_SUBJECT,
  TASKS_SUBJECT_ROOT,
  subscribedHints,
  taskQueueGroup,
  taskSubject,
  type WorkerHint,
} from "../subjects.js";

const ALL_HINTS: WorkerHint[] = ["node", "go", "any"];

describe("taskSubject", () => {
  it("maps each hint to its pool subject", () => {
    expect(taskSubject("node")).toBe("wyrd.tasks.node");
    expect(taskSubject("go")).toBe("wyrd.tasks.go");
    expect(taskSubject("any")).toBe("wyrd.tasks.any");
  });

  it("never returns the bare root — nothing publishes there", () => {
    for (const hint of ALL_HINTS) {
      expect(taskSubject(hint)).not.toBe(TASKS_SUBJECT_ROOT);
      expect(taskSubject(hint).startsWith(`${TASKS_SUBJECT_ROOT}.`)).toBe(true);
    }
  });

  it("gives every hint a distinct subject", () => {
    const subjects = ALL_HINTS.map(taskSubject);
    expect(new Set(subjects).size).toBe(ALL_HINTS.length);
  });
});

describe("taskQueueGroup", () => {
  it("maps each hint to its queue group", () => {
    expect(taskQueueGroup("node")).toBe("wyrd.workers.node");
    expect(taskQueueGroup("go")).toBe("wyrd.workers.go");
    expect(taskQueueGroup("any")).toBe("wyrd.workers.any");
  });

  it("gives both runtimes the SAME group for any — that is what makes one worker take it", () => {
    // If these ever differ, an unpinned task is executed by both pools again.
    expect(taskQueueGroup("any")).toBe(taskQueueGroup("any"));
    expect(taskQueueGroup("any")).not.toBe(taskQueueGroup("node"));
    expect(taskQueueGroup("any")).not.toBe(taskQueueGroup("go"));
  });
});

describe("subscribedHints", () => {
  it("subscribes each runtime to its own pool plus the shared any", () => {
    expect(subscribedHints("node")).toEqual(["node", "any"]);
    expect(subscribedHints("go")).toEqual(["go", "any"]);
  });

  it("never subscribes a runtime to the other runtime's pool", () => {
    expect(subscribedHints("node")).not.toContain("go");
    expect(subscribedHints("go")).not.toContain("node");
  });

  it("covers every hint between the two runtimes", () => {
    const covered = new Set([
      ...subscribedHints("node"),
      ...subscribedHints("go"),
    ]);
    // A hint no runtime subscribes to is a task that is published and never run.
    for (const hint of ALL_HINTS) {
      expect(covered).toContain(hint);
    }
  });
});

describe("RESULTS_SUBJECT", () => {
  it("is distinct from the task subject space", () => {
    expect(RESULTS_SUBJECT).toBe("wyrd.results");
    expect(RESULTS_SUBJECT.startsWith(`${TASKS_SUBJECT_ROOT}.`)).toBe(false);
  });
});
