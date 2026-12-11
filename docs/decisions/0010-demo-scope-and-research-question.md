# ADR-0010: Re-anchor on the Approved Research Question and Fix the Demo Scope

**Date:** 2026-11-13
**Status:** Proposed

Supersedes: ADR-0006 (Terraform + AWS). Amends: README "Architecture" paragraph on the research question,
ADR-0003 (role of the polyglot pool), and the "deferred past v0.x" line in `claude-setup/agents/architect.md`.

---

## Context

The approved research proposal (12 Sep 2026) asks one question: can a system at the scale of one student
project provide **durable recovery and live observability at the same time**, without enterprise operational
weight? It fixes four evaluation criteria in advance:

| Criterion | Proposal wording |
|---|---|
| Durability | exact state reconstructions after an orchestrator crash, and recovery time |
| Observability | event-to-render latency; median, p95, max; target 95% within 500 ms |
| Scalability | three workers, each within 15% of an equal share |
| Correctness | idempotency keys and dedup records; one visible outcome per task under at-least-once delivery; duplicates reported |

The minimum promised result is all four criteria on 10- and 50-task DAGs.

The repository has drifted from that question in three places:

1. The README says the research question is that "a mixed TS/Go pool schedules mixed workloads better than
   either alone". That is not the approved question. The proposal itself expects "task type matters more than
   the language", so the polyglot claim is at most a secondary observation.
2. ADR-0006 records Terraform + AWS as Accepted. The approved proposal removed AWS and Terraform: the project
   runs entirely on a laptop with Docker and needs no cloud account.
3. The house architect agent file says observability, WebSockets and snapshots are deferred past v0.x.
   Observability is half of the research question; it cannot be deferred.

Separately, the project is about four to six weeks behind the proposal timeline (Week 13 of 16). The core loop
(results consumed → projection → dependency gating → recovery) is not built, and nothing has been measured yet.
A first public milestone is planned: a live demonstration to the solution teams. Its scope has to be fixed now,
or every remaining week will be spent on features that do not reach it.

## Decision

**The approved durability-vs-observability question is the research question of this repository, and the
first launch is a laptop demonstration that measures both on the same run.**

### Research framing
- The README and architecture doc state the approved question and the four criteria above.
- The polyglot pool (ADR-0003) stays. Its job is (a) to force a language-neutral event contract, and
  (b) to provide the three workers for the scalability criterion. Whether a mixed pool schedules mixed
  workloads better is recorded as a secondary observation, not a hypothesis under test.

### Operational definitions (so the metrics can be computed, not argued)
- **Exact rebuild:** after restart, the orchestrator's projection equals `replay()` of the same log prefix
  as computed by Wyrd Zero (ADR-0007), and the final projection equals that of an uninterrupted control run
  with the same seed. Each task has exactly one `TaskCompletedEvent`.
- **Recovery time:** server-clock time from SIGKILL of the orchestrator to its first dispatch after restart;
  also reported to "projection rebuilt".
- **Event-to-render latency:** the server stamps each pushed event with its `events.id` sequence; the browser
  echoes the id after rendering; latency is measured on the server clock (single-clock round trip, as in the
  proposal's clock-skew mitigation).
- **Equal share:** measured on the `any` pool with three replicas and equal-cost tasks. Runs with
  `node`/`go` hints are reported separately, because hint routing makes equal share impossible by design.
- **Duplicate / visible-outcome violation:** a task with more than one execution is a duplicate (reported);
  a task with more than one *visible* terminal outcome is a violation (target: zero). Idempotency key:
  `workflowId:taskId:attempt`.

### Demo scope (first launch)
Required:
1. Dependency gating across TS and Go workers.
2. Durable transport: JetStream streams with durable consumers for tasks and results, so that results
   produced while the orchestrator is down are not lost.
3. Crash recovery: SIGKILL mid-run, restart, projection rebuilt from the Postgres log, workflow finishes.
4. A minimal read-only live graph page (React Flow), pushed over **Server-Sent Events**, with a visible
   "disconnected" state during the crash and a panel with the four criteria for the current run.
5. A harness producing CSV results for 10- and 50-task DAGs, at least 10 crash-injected runs each.
6. One command (`pnpm demo`) on a clean clone with Docker Compose; a recorded backup.

Out of scope for the first launch: 100-task runs (optional), 300-task runs, snapshots (only if replay time
is measured to need them), network-partition injection (optional), Prometheus/Grafana, any cloud deployment.

### Infrastructure
**ADR-0006 is superseded.** Local Docker Compose is the only supported deployment. No `infra/terraform`.

## Consequences

**Gains:**
- The repository, the proposal and the report describe the same project; the midterm and final report can
  cite the ADRs as evidence without explaining contradictions.
- The four metrics have operational definitions before data is collected, which keeps the results honest.
- A fixed demo scope makes it possible to say "no" to work that does not reach it.
- SSE gives automatic browser reconnection with `Last-Event-ID`, so the viewer's recovery after the crash
  comes from the platform rather than from custom reconnect code.

**Trade-offs accepted:**
- The proposal says "WebSocket updates". SSE is a revision of the transport, not of the criterion; the echo
  goes back over a plain HTTP POST. If bidirectional push becomes necessary, switching is local to the viewer
  and one endpoint.
- The visualization is deliberately minimal. Usability is not evaluated (it was already optional).
- No new event type is added for dispatch; dispatch is derived from the projection, and duplicate publishes
  during recovery are absorbed by JetStream message-id deduplication and worker-side idempotency. If dispatch
  latency must be analysed later, an optional field or event can be added under the ADR-0008 replay rule.
- 100-task results may not exist by the end of the semester. The minimum result does not need them.
- The polyglot hypothesis in the README is demoted. If the data later shows a real effect, it is reported as a
  finding.
