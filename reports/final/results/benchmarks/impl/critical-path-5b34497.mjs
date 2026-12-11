/**
 * the analyzer implements the longest-path algorithm as a default.
 * using topological + DP alrgorithms
 * sequences the list of dependent tasks in terms of each task's work execution period.
 * once the analyser figures out a pattern for a list of task, it makes sure it finds the
 * most minimal makespan of the entire workflow itself.
 *
 * time comp. :- O(V + E)
 * space comp. :- O(V + E)
 * */
/**
 * error handlers for possible edge cases
 */
export class CyclicDagError extends Error {
    cycle;
    constructor(cycle) {
        super(`DAG contains a cycle: ${cycle.join(" -> ")}`);
        this.cycle = cycle;
        this.name = "CyclicDagError";
    }
}
export class UnknownDependencyError extends Error {
    taskId;
    unknownDepId;
    constructor(taskId, unknownDepId) {
        super(`Task "${taskId}" depends on unknown task "${unknownDepId}". ` +
            "Add to the DAG workflow, or just remove it.");
        this.taskId = taskId;
        this.unknownDepId = unknownDepId;
        this.name = "UnknownDependencyError";
    }
}
//the main algorithm
/**
 * computes the critical path of a task DAG.
 *
 * @param nodes - Array of unordered Dag Nodes.
 * @returns     - CriticalPathResult w/ Critical path (string array),
 *                total duration (in ms), and earliest-start time stored
 *                in map dictionary
 * @throws      - CyclicDagError if the graph contains a graph already.
 * @throws      - UnknownDependencyError if the task is dependant on a task
 *                unknown to the system.
 */
export function computeCriticalPath(nodes) {
    // FIX: ==== → === (four equals is not a valid JS operator)
    if (nodes.length === 0) {
        return {
            path: [],
            totalDurationMs: 0,
            earliestStart: new Map()
        };
    }
    const nodeMap = new Map();
    for (const n of nodes)
        nodeMap.set(n.id, n);
    //validates teh depend on id with UnknownDepend error handler
    for (const n of nodes) {
        for (const dep of n.dependsOn) {
            if (!nodeMap.has(dep))
                // FIX: UnknownDependendencyError → UnknownDependencyError (typo: extra 'd')
                throw new UnknownDependencyError(n.id, dep);
        }
    }
    /**
     * successort listst (forward edges) and their in-degrees
     * @const successors and @const inDegree gets passed such as
     * the wiring edges does not depend on input order.
     */
    const successors = new Map();
    const inDegree = new Map();
    for (const n of nodes) {
        successors.set(n.id, []);
        inDegree.set(n.id, n.dependsOn.length);
    }
    for (const n of nodes) {
        for (const dep of n.dependsOn) {
            successors.get(dep).push(n.id);
        }
    }
    /*
    * using Kahn's algorithm
    * i.e:- topological sort + cycle detection
    */
    // Sort once at initialization for deterministic topological order.
    // Sorting inside the loop was O(V² log V) — the algorithm is O(V + E).
    const queue = [];
    for (const [id, deg] of inDegree) {
        if (deg === 0)
            queue.push(id);
    }
    queue.sort();
    // FIX: string[] - [] → string[] = [] (minus sign is not valid array initializer)
    const topOrder = [];
    while (queue.length > 0) {
        const current = queue.shift();
        topOrder.push(current);
        for (const succ of successors.get(current) ?? []) {
            const newDeg = inDegree.get(succ) - 1;
            inDegree.set(succ, newDeg);
            if (newDeg === 0)
                queue.push(succ);
        }
    }
    if (topOrder.length !== nodes.length) {
        const visited = new Set(topOrder);
        const cycleNodes = nodes.filter((n) => !visited.has(n.id)).map((n) => n.id);
        throw new CyclicDagError(cycleNodes);
    }
    // find the longest-path DP in topological order
    const dist = new Map();
    const prev = new Map();
    // FIX: Map<string,, number> → Map<string, number> (double comma is a syntax error)
    const earliestStart = new Map();
    for (const id of topOrder) {
        const node = nodeMap.get(id);
        const dur = node.estimatedDurationMs ?? 0;
        let maxPredFinish = 0;
        let maxPredId = null;
        for (const dep of node.dependsOn) {
            const predFinish = dist.get(dep);
            if (predFinish >= maxPredFinish) {
                maxPredFinish = predFinish;
                maxPredId = dep;
            }
        }
        earliestStart.set(id, maxPredFinish);
        dist.set(id, maxPredFinish + dur);
        prev.set(id, maxPredId);
    }
    // trace back the critical path
    // The path must end at a sink (a node nothing depends on). With
    // non-negative durations the longest finish time is always reached at a
    // sink, so this never changes a real result, but it stops ties from ending
    // the path early: with all-zero durations every node finishes at 0 and the
    // old scan stopped at the first node in topological order.
    // Among sinks, strict > keeps the first maximum on ties (deterministic).
    let sinkId = null;
    for (const id of topOrder) {
        if ((successors.get(id) ?? []).length > 0)
            continue;
        if (sinkId === null || dist.get(id) > dist.get(sinkId))
            sinkId = id;
    }
    // topOrder is non-empty and acyclic here, so at least one sink exists.
    if (sinkId === null)
        throw new Error("critical-path: no sink found");
    const path = [];
    let cursor = sinkId;
    while (cursor !== null) {
        path.unshift(cursor);
        cursor = prev.get(cursor) ?? null;
    }
    return {
        path,
        // FIX: totalDurationsMs → totalDurationMs (extra 's'; also semicolon → comma in object literal)
        totalDurationMs: dist.get(sinkId),
        earliestStart,
    };
}
