import { mulberry32, randInt } from "./prng.js";

/** Same shape as the orchestrator's DagNode, kept structural on purpose. */
export interface SyntheticTask {
  id: string;
  estimatedDurationMs: number;
  dependsOn: string[];
}

export interface LayeredDagOptions {
  /** Number of tasks. Must be >= depth. */
  n: number;
  /** Number of layers. The longest path (in hops) is exactly depth - 1 edges. */
  depth: number;
  /** Maximum number of dependencies per task (fan-in). >= 1. */
  maxFanIn: number;
  /** PRNG seed. Same options + seed => byte-identical DAG. */
  seed: number;
  /** Inclusive duration range in ms. Default [1, 1000]. */
  minDurationMs?: number;
  maxDurationMs?: number;
}

export interface SyntheticDag {
  tasks: SyntheticTask[];
  edges: number;
  layers: number[];
}

/**
 * Generates a layered DAG.
 *
 * - Every layer gets at least one task; remaining tasks are spread randomly.
 * - Every task outside layer 0 depends on one task in the layer directly
 *   above (so depth is exact) plus up to maxFanIn - 1 extra distinct tasks
 *   from any earlier layer.
 * - Edges only point from lower to higher layers, so the graph is acyclic
 *   by construction.
 * - The returned task array is shuffled, so consumers cannot rely on input
 *   order being topological.
 */
export function generateLayeredDag(opts: LayeredDagOptions): SyntheticDag {
  const { n, depth, maxFanIn, seed } = opts;
  const minD = opts.minDurationMs ?? 1;
  const maxD = opts.maxDurationMs ?? 1000;
  if (!Number.isInteger(n) || n < 1) throw new Error("n must be a positive integer");
  if (!Number.isInteger(depth) || depth < 1 || depth > n)
    throw new Error("depth must be an integer in [1, n]");
  if (!Number.isInteger(maxFanIn) || maxFanIn < 1) throw new Error("maxFanIn must be >= 1");

  const rand = mulberry32(seed);
  const width = String(n).length;
  const id = (i: number) => `t${String(i).padStart(width, "0")}`;

  // Assign tasks to layers: one guaranteed per layer, rest random.
  const layerOf: number[] = [];
  for (let l = 0; l < depth; l++) layerOf.push(l);
  for (let i = depth; i < n; i++) layerOf.push(randInt(rand, 0, depth - 1));
  layerOf.sort((a, b) => a - b);

  const byLayer: number[][] = Array.from({ length: depth }, () => []);
  layerOf.forEach((l, i) => byLayer[l]!.push(i));

  const tasks: SyntheticTask[] = [];
  let edges = 0;
  // Indices of all tasks in layers < l (grows as we go).
  const earlier: number[] = [];
  for (let l = 0; l < depth; l++) {
    for (const i of byLayer[l]!) {
      const deps = new Set<number>();
      if (l > 0) {
        const above = byLayer[l - 1]!;
        deps.add(above[randInt(rand, 0, above.length - 1)]!);
        const extra = randInt(rand, 0, maxFanIn - 1);
        for (let k = 0; k < extra && deps.size < earlier.length; k++) {
          deps.add(earlier[randInt(rand, 0, earlier.length - 1)]!);
        }
      }
      edges += deps.size;
      tasks.push({
        id: id(i),
        estimatedDurationMs: randInt(rand, minD, maxD),
        dependsOn: [...deps].sort((a, b) => a - b).map(id),
      });
    }
    earlier.push(...byLayer[l]!);
  }

  // Fisher-Yates shuffle with the same PRNG.
  for (let i = tasks.length - 1; i > 0; i--) {
    const j = randInt(rand, 0, i);
    [tasks[i], tasks[j]] = [tasks[j]!, tasks[i]!];
  }

  return { tasks, edges, layers: byLayer.map((b) => b.length) };
}
