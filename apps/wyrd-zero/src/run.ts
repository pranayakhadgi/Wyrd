/**
 * Runs the diamond graph and prints the execution log.
 *
 *   pnpm --filter @wyrd/wyrd-zero start
 *
 * Target output (this is the spec — write the program until this is what prints):
 *
 *   [0ms]    started:   fetch
 *   [300ms]  completed: fetch
 *   [300ms]  started:   transform-a
 *   [300ms]  started:   transform-b
 *   [600ms]  completed: transform-a
 *   [900ms]  completed: transform-b
 *   [900ms]  started:   load
 *   [1000ms] completed: load
 *   workflow complete in 1000ms
 */
import { run } from "./wyrd-zero.js";
import { diamond } from "./fixtures.js";

const result = run(diamond);

for (const event of result.events) {
  const stamp = `[${event.at}ms]`.padEnd(9);
  const label = `${event.type}:`.padEnd(11);
  console.log(`${stamp}${label}${event.taskId}`);
}

console.log(`workflow complete in ${result.totalDurationMs}ms`);
