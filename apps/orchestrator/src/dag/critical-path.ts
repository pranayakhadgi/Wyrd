/**
 * Critical-path analysis for Wyrd DAGs
 *
 * Implements the longest-path algorithm via topological sort + DP,
 * as decided in ADR-0005 (dag-longest-path-for-critical-path).
 *
 * The "critical path" in a project-scheduling DAG is the sequence of
 * dependent tasks whose total estimated duration is the longest — it
 * determines the minimum possible makespan of the entire workflow.
 *
 * Time complexity:  O(V + E)
 * Space complexity: O(V + E)
 *
 * All durations are in milliseconds.
 */

// ── Types ────────────────────────────────────────────────────────────────────

/**
 * A node in the task DAG.
 * `dependsOn` holds the IDs of tasks that must complete before this one starts.
 */
export interface DagNode {
  id: string;
  /** Estimated execution duration in milliseconds. Defaults to 0 if omitted. */
  estimatedDurationMs?: number;
  /** IDs of upstream tasks (direct predecessors). */
  dependsOn: string[];
}

/**
 * The result of critical-path analysis.
 */
export interface CriticalPathResult {
  /** The critical path as an ordered list of task IDs (source → sink). */
  path: string[];
  /** Total estimated duration of the critical path in milliseconds. */
  totalDurationMs: number;
  /**
   * Earliest-start time for every task, keyed by task ID.
   * EST[t] = max(EST[p] + duration[p]) over all predecessors p of t.
   */
  earliestStart: Map<string, number>;
}

// ── Errors ───────────────────────────────────────────────────────────────────

export class CyclicDagError extends Error {
  constructor(public readonly cycle: string[]) {
    super(`DAG contains a cycle: ${cycle.join(" → ")}`);
    this.name = "CyclicDagError";
  }
}

export class UnknownDependencyError extends Error {
  constructor(
    public readonly taskId: string,
    public readonly unknownDepId: string
  ) {
    super(
      `Task "${taskId}" depends on unknown task "${unknownDepId}". ` +
        "Add it to the DAG or remove the dependency."
    );
    this.name = "UnknownDependencyError";
  }
}

// ── Core algorithm ───────────────────────────────────────────────────────────

/**
 * Compute the critical path of a task DAG.
 *
 * @param nodes  - Array of DAG nodes. Order does not matter.
 * @returns      - Critical path, total duration, and earliest-start times.
 * @throws       - `CyclicDagError` if the graph contains a cycle.
 * @throws       - `UnknownDependencyError` if a `dependsOn` ID is not in the graph.
 *
 * @example
 * ```ts
 * const result = computeCriticalPath([
 *   { id: "A", estimatedDurationMs: 3000, dependsOn: [] },
 *   { id: "B", estimatedDurationMs: 2000, dependsOn: ["A"] },
 *   { id: "C", estimatedDurationMs: 5000, dependsOn: ["A"] },
 *   { id: "D", estimatedDurationMs: 1000, dependsOn: ["B", "C"] },
 * ]);
 * // result.path          → ["A", "C", "D"]
 * // result.totalDurationMs → 9000
 * ```
 */
export function computeCriticalPath(nodes: DagNode[]): CriticalPathResult {
  if (nodes.length === 0) {
    return { path: [], totalDurationMs: 0, earliestStart: new Map() };
  }

  // ── Step 1: build adjacency structures ─────────────────────────────────────

  const nodeMap = new Map<string, DagNode>();
  for (const n of nodes) nodeMap.set(n.id, n);

  // Validate that all dependsOn IDs exist in the graph
  for (const n of nodes) {
    for (const dep of n.dependsOn) {
      if (!nodeMap.has(dep)) throw new UnknownDependencyError(n.id, dep);
    }
  }

  // Successor lists (forward edges) and in-degrees.
  // Two passes so wiring edges does not depend on input order.
  const successors = new Map<string, string[]>();
  const inDegree = new Map<string, number>();
  for (const n of nodes) {
    successors.set(n.id, []);
    inDegree.set(n.id, n.dependsOn.length);
  }
  for (const n of nodes) {
    for (const dep of n.dependsOn) {
      successors.get(dep)!.push(n.id);
    }
  }

  // ── Step 2: Kahn's algorithm — topological sort + cycle detection ──────────

  const queue: string[] = [];
  for (const [id, deg] of inDegree) {
    if (deg === 0) queue.push(id);
  }

  const topoOrder: string[] = [];
  while (queue.length > 0) {
    // Stable sort for deterministic output in tests
    queue.sort();
    const current = queue.shift()!;
    topoOrder.push(current);

    for (const succ of successors.get(current) ?? []) {
      const newDeg = inDegree.get(succ)! - 1;
      inDegree.set(succ, newDeg);
      if (newDeg === 0) queue.push(succ);
    }
  }

  if (topoOrder.length !== nodes.length) {
    // Find the cycle for a useful error message
    const visited = new Set(topoOrder);
    const cycleNodes = nodes.filter((n) => !visited.has(n.id)).map((n) => n.id);
    throw new CyclicDagError(cycleNodes);
  }

  // ── Step 3: longest-path DP in topological order ───────────────────────────

  // dist[id] = earliest finish time of task `id`
  const dist = new Map<string, number>();
  // prev[id] = predecessor on the longest path leading to `id`
  const prev = new Map<string, string | null>();

  const earliestStart = new Map<string, number>();

  for (const id of topoOrder) {
    const node = nodeMap.get(id)!;
    const dur = node.estimatedDurationMs ?? 0;

    let maxPredFinish = 0;
    let maxPredId: string | null = null;

    for (const dep of node.dependsOn) {
      const predFinish = dist.get(dep)!;
      // >= so a predecessor that finishes at time 0 still sits on the path
      if (predFinish >= maxPredFinish) {
        maxPredFinish = predFinish;
        maxPredId = dep;
      }
    }

    earliestStart.set(id, maxPredFinish);
    dist.set(id, maxPredFinish + dur);
    prev.set(id, maxPredId);
  }

  // ── Step 4: trace back the critical path ───────────────────────────────────

  // Sink = node with the highest finish time; ties go to the later topo node
  // so a zero-duration chain still traces back through all tasks.
  let sinkId = topoOrder[0]!;
  for (const id of topoOrder) {
    if (dist.get(id)! >= dist.get(sinkId)!) sinkId = id;
  }

  const path: string[] = [];
  let cursor: string | null = sinkId;
  while (cursor !== null) {
    path.unshift(cursor);
    cursor = prev.get(cursor) ?? null;
  }

  return {
    path,
    totalDurationMs: dist.get(sinkId)!,
    earliestStart,
  };
}
