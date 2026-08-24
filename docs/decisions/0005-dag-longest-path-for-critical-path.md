# ADR-0005: DAG Critical Path via Longest-Path Algorithm

**Project:** Wyrd  
**Date:** 2026-08-19  
**Status:** Accepted

---

## Context

Wyrd's core research question is: _given a DAG of tasks with known or estimated durations, which tasks are on the critical path, and how does the choice of worker type affect the minimum makespan?_

Answering this requires computing the **critical path** — the longest weighted path from source to sink in the DAG, which determines the minimum possible total execution time.

Algorithms considered:

| Algorithm | Complexity | Notes |
|-----------|-----------|-------|
| Longest path (topological DP) | O(V + E) | Optimal for DAGs; standard PERT/CPM technique |
| PERT (three-point estimates) | O(V + E) | Adds probabilistic duration model — Phase 2 enhancement |
| LP relaxation | O(V³) | Overkill for DAG; used in general scheduling |
| Bellman-Ford | O(VE) | Handles negative weights — unnecessary here |

Since task graphs in Wyrd are always DAGs (cycles are rejected at submission), topological dynamic programming is both optimal and straightforward to implement.

## Decision

Implement **longest-path via topological sort + DP** in the orchestrator (Skuld), recomputed whenever the DAG state changes (task start or completion event). The algorithm:

1. Topological sort of the DAG (Kahn's algorithm)
2. Forward pass: `earliest_start[v] = max(earliest_start[u] + weight(u,v)) for all u → v`
3. Backward pass: `latest_start[v] = min(latest_start[w] - weight(v,w)) for all v → w`
4. Critical path: nodes where `earliest_start[v] == latest_start[v]` (zero float)

The computation runs in the orchestrator process. At research scale (< 10,000 nodes), this is fast enough to recompute on every event without caching.

## Consequences

**Gains:**
- O(V + E) complexity — negligible overhead at research scale
- Exact critical path identification enables the core research comparison (TS worker vs. Go worker impact on makespan)
- Live recomputation on every event gives the visualizer real-time critical path highlighting

**Trade-offs accepted:**
- Deterministic duration estimates only (Phase 1); probabilistic PERT extensions are Phase 2
- Recomputation on every event is O(V + E) per event — may need incremental update for very large DAGs (> 10K nodes)
- Cycle detection must be enforced at DAG submission time; malformed input is rejected with a 400 error
