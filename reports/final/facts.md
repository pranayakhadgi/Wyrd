# Wyrd: evidence audit (facts.md)

Audit date: 2026-12-11 (UTC ~18:10). Read-only; read copies in /tmp/audit-{main,fix,int,docs}; probe scripts in /tmp/audit-scripts.
Method: every item read from code at the stated ref. Line numbers are in the file at the ref named. Test counts are static `it(`/`test(`/`func Test` line counts, not executed results, except where CI is cited.

## 0. READ FIRST: the premise "integration/phase-1 is NOT merged" is out of date

GitHub main moved while this audit ran. Verified through the GitHub REST API (`gh api`), not `git ls-remote` alone. My first `ls-remote` showed main = c25002b, and about 10 minutes later it showed fb171ad.

| Fact | Evidence |
|---|---|
| PR #3 "Integration/phase 1" (head d5a24c4, 32 commits, 67 files, +4844/-143) was merged into GitHub `main` at 2026-12-11T18:08:30Z, merge commit **fb171ad** (parents c25002b, d5a24c4). | `gh api repos/pranayakhadgi/wyrd/pulls/3`; `commits/fb171ad` |
| fb171ad's tree (3f375f8fb3...) is byte-identical to d5a24c4's tree. | `gh api commits/fb171ad` vs `git rev-parse d5a24c4^{tree}` |
| So GitHub main now contains everything on integration/phase-1: the 5b34497 fix, Wyrd Zero implemented, the engine/projection/gating, JetStream results, migration runner, Dockerfiles, viewer, bench, GET /workflows/:id and ADR-0010/0011/0012. | tree equality |
| CI "Wyrd CI" on main@fb171ad (run 48844018158): both jobs `success` (TS lint/typecheck/test/build and worker-go vet/fmt/test). Same on PR #3 head (run 48843974825). | `gh api actions/runs/<id>/jobs` |
| This is the first green CI on main since 21 Aug (see section 3). | run list |
| Local `origin/main` (c25002b) is a stale bundle remote. The real remote is `gh`. | `git remote -v` |
| **LOCATION tags used below** | |
| `[GH-main@c25002b]` | the pre-12-Dec GitHub main lineage (what the midterm saw) |
| `[FIX local]` | 5b34497 as a ref. The ref is local only, but the commit is now reachable from GitHub main via PR #3. |
| `[INT]` | d5a24c4 = integration/phase-1 branch on GitHub = **now also GitHub main (fb171ad)** |
| Still not on GitHub at all | the local feature and `origin/*` local refs; commit 0a6802a (.gitattributes, a local chore branch, not an ancestor of d5a24c4); any `team/architect/INTERFACE.md`; the "reliability hand-off" notes |

Caveat: the verdicts in section 6 are given for both lineages, as asked. For a report written today, "main" must mean fb171ad, which equals the [INT] column. The report must not say integration is unmerged, and it must not use the midterm's "not merged" wording for 5b34497.

PR #3 also drew a GitGuardian comment: "2 secrets" (Generic Password) in `infra/docker-compose.yml`, commits 4ea30c5 and 5e56124. This is the dev default `wyrd_dev` password in compose and in ADR-0004. Do not describe it as a leaked credential without checking.

---

## 1. Verified project capabilities

Status values: IT = implemented+tested, IU = implemented untested, P = partial, D = documented only.
"Tested" always means unit tests with fakes or mocks unless stated. No test in any ref connects to a real Postgres, NATS or Docker (grep for `nats://`, `DATABASE_URL` and testcontainers in tests: only mock/env-unset references).

| # | Claim | Evidence (file:lines @ref; commit/ADR) | Status | LOCATION |
|---|---|---|---|---|
| 1.1 | POST /workflows validates a body (Zod), rejects cycle/unknown dep with 400, persists one TaskCreatedEvent per task, publishes each to core NATS. | apps/orchestrator/src/routes/workflows.ts:83-111 (validate+CP), 128-132 (INSERT), 143-150 (publish). Commit 29318d7 (25 Aug), aacc0b7 (5 Sep), 3c5c1ad (10 Sep). | P. The route is not tested: `grep` shows no route test for POST. Only computeCriticalPath is tested. | GH-main@c25002b, FIX, INT |
| 1.2 | Critical path: topological sort + longest-path DP returning {path,totalDurationMs,earliestStart}. | apps/orchestrator/src/dag/critical-path.ts (see 2.1). 13 unit tests, apps/orchestrator/src/__tests__/critical-path.test.ts:22-158. | IT | all |
| 1.3 | Zero-duration critical-path fix. | 5b34497, critical-path.ts:174-188. The pre-fix defect is reproduced in 6.8. | IT: the failing test "treats missing estimatedDurationMs as 0", test.ts:114, existed since 9e57186. 5b34497 adds no new test. | FIX local; INT/GH-main now |
| 1.4 | Task spec `{kind,input}`; handlers noop/echo/sleep/hash mirrored in TS and Go. | See 2.4. Commit a287772 (9 Sep), ADR-0008. TS 17 tests (handlers.test.ts), Go 10 (handlers_test.go). | IT | all |
| 1.5 | Routing by workerHint with queue groups. | packages/event-schemas/src/subjects.ts:31-67; workers subscribe with queue groups (worker-node/src/index.ts:158-164; worker-go/cmd/worker/main.go:124-155). Commit 3c5c1ad, ADR-0009. Tests pin the strings (subjects.test.ts 9, subjects_test.go 4). No test with a real broker, so "exactly one worker executes" is by NATS semantics, not demonstrated. | IT for the strings; the one-delivery property is untested | all |
| 1.6 | Both workers publish Started then Completed/Failed to `wyrd.results`, with schema validation before publishing in worker-node. | worker-node/src/results.ts:61-126; worker-go/cmd/worker/results.go:47-138. PR #1 (1d0b975). | IT (fakes) | GH-main@c25002b (core NATS); INT (JetStream, 2.7) |
| 1.7 | worker-node validates inbound events with the shared Zod schema. | worker-node/src/index.ts:115-123 (`parseWyrdEvent`). Commit 615d92c. | IT (worker.test.ts, 2 tests) | all |
| 1.8 | worker-go validates inbound events with the shared schema. **FALSE.** It does `json.Unmarshal` into a local struct and checks `Type == "TaskCreatedEvent"` only. | worker-go/cmd/worker/main.go:131-146. README:26 says "both workers ... validate messages against the shared schema package"; that holds only for worker-node. | n/a | all |
| 1.9 | Graceful shutdown (drain NATS, close Postgres on SIGTERM/SIGINT) and readiness probes over the shared pool/connection. | orchestrator/src/index.ts:194-206 @main (`createShutdownHandler`); lifecycle.ts (126 lines). PR #2 (c5e52e0, 58656f8). Tests: lifecycle.test.ts 8, health.test.ts 7, nats-client.test.ts 11. | IT | all |
| 1.10 | Health endpoints /healthz, /healthz/db, /healthz/nats. | app.ts:226-248 @main. `/healthz/nats` does a core-NATS `flush` (nats/client.ts:82-89), not a JetStream check. | IT | all |
| 1.11 | Wyrd Zero (replay/runnable/validate/run) implemented, 31 tests. | See 2.7. | **GH-main@c25002b and FIX: stubs that throw "not implemented"**. INT: IT | INT only |
| 1.12 | Projection (fold events to TaskState incl. `ready`/`failed`), anomalies list. | apps/orchestrator/src/engine/projection.ts:78-164. Tests: projection.test.ts 23; differential.test.ts 3 (vs Wyrd Zero). | IT | INT |
| 1.13 | GET /workflows/:id replays the event log on each request. | routes/workflows.ts:176-271 @INT. 6 tests, all with `loadWorkflowEvents` mocked (workflows-get.test.ts:9). | IT (mocked store). Never exercised against Postgres. | INT |
| 1.14 | Engine gating (`createEngine`, `dispatchReady`, `onResult`, `start`). | engine/engine.ts:58-131; gating.ts:13-41. 15 tests with fakes (engine.test.ts). Commit 9adef9b's own message says "Not wired yet". | IT as a module; **not wired into the running service** (6.1). | INT |
| 1.15 | JetStream: `WYRD_RESULTS` stream + durable consumer `orchestrator-results`, provisioned at orchestrator start. | nats/jetstream.ts:54-83 (config), 164-227 (ensure*), index.ts:39-56. 17 tests with fakes. Stream provisioning runs at start, but the consumer loop `startResultsConsumer` is never called (index.ts:57-60 is a comment). | P | INT |
| 1.16 | Workers publish results via JetStream with PubAck wait, `Nats-Msg-Id`, 5 retries. | worker-node/src/results.ts:166-210; worker-go/cmd/worker/results.go:155-215. Commits fab7982, 81c89e6. | IT (fakes) | INT |
| 1.17 | Hand-written migration runner (ledger `schema_migrations`, checksum, advisory lock), runs on orchestrator start. | db/migrate.ts:1-120; db/run-migrations.ts; index.ts:30-37. Commit 14b5769. 23 tests with a recording fake client (migrate.test.ts:1-8). | IT (fake). The "fresh Postgres 16 run" is claimed in the midterm and commit notes, but the evidence is not in the repo (section 5). | INT |
| 1.18 | Dockerfiles for orchestrator, worker-node, worker-go + full-stack compose. | See 6.4. | IU. The files say "UNTESTED" in the header comments. | INT |
| 1.19 | Live DAG viewer over SSE. | apps/viewer (see 6.6). | P: a fake feed only | INT |
| 1.20 | Bench harness: seeded layered-DAG generator, critical-path benchmark, `ZeroBackend`. | packages/bench/src/generate.ts, run-critical-path.ts, harness/zero-backend.ts. 11 tests. `DistributedBackend.runTrial` throws NotImplementedError (harness/distributed-backend.ts:22-24). | P: Zero backend only | INT |
| 1.21 | CI: TS job (lint, typecheck, test, build) and Go job (`go mod tidy`, vet, gofmt, test). | .github/workflows/ci.yml:1-95 (unchanged across refs). | n/a | all |

---

## 2. Implementation details and architectural decisions

### 2.1 Critical-path algorithm (apps/orchestrator/src/dag/critical-path.ts @5b34497, identical at INT)

| Step | Lines | What it does |
|---|---|---|
| 0 | 76-82 | Empty input returns `{path:[],totalDurationMs:0,earliestStart:Map()}`. |
| 1 | 84-86 | `nodeMap` id to node. Later duplicates overwrite earlier ones. |
| 2 | 89-95 | Any `dependsOn` id not in `nodeMap` throws `UnknownDependencyError(taskId, depId)`. |
| 3 | 102-112 | `successors` (forward adjacency) and `inDegree = dependsOn.length`. |
| 4 | 118-138 | Kahn: zero in-degree nodes are queued in Map insertion order. **The queue is sorted once (line 124, `queue.sort()`) before the loop.** Loop: `shift()`, push to `topOrder`, decrement successors, enqueue at 0. Newly released nodes are appended in discovery order and not re-sorted. |
| 5 | 140-144 | If `topOrder.length != nodes.length`, throw `CyclicDagError(unvisited ids)`. This list includes nodes downstream of a cycle, not only the cycle. |
| 6 | 147-172 | DP in topological order. `dur = estimatedDurationMs ?? 0`. `maxPredFinish` starts at 0. For each dep in `dependsOn` order, `if (dist[dep] >= maxPredFinish)` takes it, so on ties the **last** dep listed wins. `earliestStart[id] = maxPredFinish`, `dist[id] = maxPredFinish + dur`, `prev[id] = maxPredId`. |
| 7 | 174-188 (**new in 5b34497**) | Pick the end node by scanning `topOrder`. **Skip any node that has successors.** Among the sinks, take the first with the strictly greatest `dist` (`>`). Throws "no sink found" if none (unreachable for an acyclic graph). |
| 8 | 190-202 | Walk `prev` back from the sink with `unshift`, then return `{path, totalDurationMs: dist[sink], earliestStart}`. |

- The model is node-weighted: duration sits on nodes, and edges have zero weight.
- It returns one path. Ties are broken by input order (see 6.8 and section 5).
- ADR-0005 states O(V+E). The code is O(V+E) plus an initial sort over the sources and `Array.shift()`; the measurement in 6.8 shows the real cost.
- Duplicate task ids in a POST are reported as `CyclicDagError` with a misleading message (probe: ids [A,A] throws CyclicDagError). There is no explicit duplicate-id validation.

### 2.2 events table (apps/orchestrator/migrations/001_create_events_table.sql; the path in CHANGELOG.md:35 is wrong)

| Column | Lines | Type |
|---|---|---|
| id | 23 | BIGSERIAL PRIMARY KEY |
| event_type | 26 | TEXT NOT NULL |
| workflow_id | 27 | TEXT NOT NULL |
| task_id | 28 | TEXT NOT NULL |
| payload | 33 | JSONB NOT NULL |
| recorded_at | 37 | TIMESTAMPTZ NOT NULL DEFAULT now() |

- Indexes: `events_workflow_id_idx (workflow_id, id ASC)` at L43-44, `events_task_id_idx (task_id, id ASC)` at L47-48, `events_event_type_idx (event_type)` at L51-52. The table comment at L56 says never UPDATE or DELETE.
- There is **no `idempotency_key` column and no unique constraint** at any ref. "Migration 002" is mentioned in nats/jetstream.ts:24 and ADR-0011:75, but it does not exist (`ls migrations/` shows only 001 at d5a24c4).
- INT changed only the header comment of 001 (checksum ignores `--` comments).
- Only POST writes to `events` (workflows.ts:128-132), and it writes only TaskCreatedEvent. **No code path in the running service writes Started, Completed or Failed rows**, at any ref. The result-writing `EventAppender` interface (engine/types.ts:48-51) has no implementation; it is only faked in tests.

### 2.3 NATS subjects and queue groups

| Item | Value | Source |
|---|---|---|
| Task subjects | `wyrd.tasks.node`, `wyrd.tasks.go`, `wyrd.tasks.any` (`taskSubject(hint)`, root `wyrd.tasks`) | event-schemas/src/subjects.ts:31,43 |
| Queue groups | `wyrd.workers.node`, `wyrd.workers.go`, `wyrd.workers.any` (`taskQueueGroup`) | subjects.ts:54 |
| "any" semantics | Both pools join `wyrd.workers.any` on `wyrd.tasks.any`, so one worker across both languages takes it. | subjects.ts:25-27,53-55 |
| Worker subscriptions | `subscribedHints(runtime)` = [runtime, "any"] | subjects.ts:65-67; go: subjects.go:46-48 |
| Results subject | `wyrd.results` (`RESULTS_SUBJECT`) | subjects.ts:70 |
| Go mirror | Hard-coded copy; subjects_test.go pins the strings. | subjects.go:20-48 |
| Orchestrator publish | Core NATS `nc.publish` (no ack) at every ref. | nats/client.ts:65-68; workflows.ts:150 @INT |
| WYRD_TASKS stream | **Not provisioned at any ref.** Explicit in jetstream.ts:26-29. | |
| Pre-3c5c1ad | Single `wyrd.tasks`, no queue group, so every worker got every task (subjects.ts:9-16). | |

### 2.4 Task spec and handlers

TaskSpec (event-schemas/src/index.ts:53-58): `{kind: string(min 1), input?: unknown}`. `input` is deliberately not validated centrally. `spec` is `optional()` on TaskCreatedEvent (index.ts:87) so old rows replay. POST defaults a missing spec to `{kind:"noop"}` (workflows.ts:50 @main). A task that arrives with no spec is reported as TaskFailed (worker-node/src/index.ts:63-70; worker-go main.go:62-71).

| kind | worker-node (handlers.ts) | worker-go (handlers.go) |
|---|---|---|
| noop | L65: returns null | L55: nil |
| echo | L71: returns input unchanged | L58-67: unmarshals and returns input; empty input returns nil |
| sleep | L78-85: `input.ms` finite, >= 0, else InvalidTaskInputError; `setTimeout`; returns `{sleptMs: ms}` | L71-83: `ms` must be present and >= 0; `time.Sleep(Duration(ms) * ms)`. No finite check, and fractional ms truncate. Returns `{sleptMs}`. |
| hash | L92-110: `{text: string, rounds?: positive integer}`, default rounds 1. Iterates `digest = sha256(digest).hex` `rounds` times, starting from `text`, so each round hashes the previous hex string. Returns `{digest, rounds}`. | L88-118: same shape; `rounds` must be an integer >= 1; same hex-chain semantics (comment L109-111); returns `{digest, rounds}`. |
| unknown kind | UnknownTaskKindError (L136-137, uses `Object.hasOwn`) becomes TaskFailed | UnknownKindError (L141-143) becomes TaskFailed |

- The two registries are intended to give identical results, and handlers tests exist on both sides. No cross-language test runs the same input through both.
- The README label "sleep is I/O-bound (worker-node), hash is CPU-bound (worker-go)" is a hypothesis in code comments (handlers.ts:15-19, handlers.go:69-70). Either worker can run either kind, and **no measurement exists** in the repo.
- worker-node concurrency is effectively 2, one per subscription (index.ts:94-101). worker-go callbacks are per subscription.

### 2.5 Result events (event-schemas/src/index.ts:98-140)

- All events carry `type`, `occurredAt` (ISO datetime), `workflowId` and `taskId`.
- Started: `workerId`, `workerType` in {node, go}.
- Completed: `workerId`, `durationMs` (int >= 0), `result?`.
- Failed: `workerId`, `errorMessage`, `retryCount` (default 0). It is always 0 (retries do not exist).
- `WyrdEventSchema` is a discriminated union. There is **no idempotency or attempt field** on the wire. The key is derived: `workflowId:taskId:attempt:type`, attempt fixed at 1 (engine/types.ts:54-56).

### 2.6 Projection and gating (INT only; engine/projection.ts, gating.ts, engine.ts)

- States: TaskStatus = pending | ready | running | done | failed (projection.ts:28).
- `apply` (L90-140):
  - A duplicate TaskCreated is rejected (L102).
  - A result for an unknown task is rejected (L116).
  - A result for a terminal task is rejected as an anomaly (L117). Done and failed are terminal.
  - Started sets running; Completed sets done with durationMs; Failed sets failed with errorMessage.
  - Then `promoteReady` (L148-155): pending becomes ready when every dep is done. This is O(tasks) per event. A failed dependency never counts as done, so downstream stays pending.
- Event order is by `events.id`, not `occurredAt` (event-store.ts:1-8,34-35).
- `workflowStatus` (L158-164): any failed gives failed; all done gives completed; any started or later gives running; otherwise pending.
- Gating: `runnable(state)` is the tasks with status `ready`, in creation order (gating.ts:13-15). `waitingOn` and `blockedBy` (transitive failed ancestors) feed GET.
- Engine (engine.ts):
  - `dispatchReady` (L77-93) publishes each ready task not in the in-memory `published` set. The key is `wf.task.1`; the key is claimed before the await and released on failure.
  - `onResult` (L113-126) appends inside a transaction, returns "duplicate" without folding, and otherwise folds and calls `dispatchReady`.
  - `start` (L96-105) replays all events and then `dispatchReady` for every workflow.
  - The published set is never persisted, so a restart republishes the frontier (ADR-0012).
- ADR-0012 (Proposed) records no `TaskDispatchedEvent`; "dispatched" is in-memory only.

### 2.7 Wyrd Zero (apps/wyrd-zero)

- Design (wyrd-zero.ts @INT):
  - Data: `Task{id,dependsOn,durationMs}`, `Status = pending | running | done`, `WyrdEvent{type: started | completed, taskId, at}`.
  - `replay` (L86-95): everything starts pending, and the last event for a task wins.
  - `runnable` (L111-120): pending tasks whose deps are all done, in input order.
  - `validate` (L138-163): unknown dep throws UnknownDependencyError; a cycle (quadratic Kahn-style peeling) throws CyclicDagError.
  - `run` (L190-221): a virtual clock.
    1. Dispatch the frontier at `now`.
    2. Stop if nothing is in flight.
    3. Jump `now` to the minimum finish time.
    4. Complete every task finishing at that instant, in input order.
    5. Repeat.
    It is deterministic, has no failure modelling and an unbounded worker pool (ADR-0007 trade-offs).
- Status by ref:
  - **GH-main@c25002b and FIX @5b34497:** every function throws `new Error("not implemented — …")` (wyrd-zero.ts:90,108,128,157). The header says "Everything below is a stub" (L16). `vitest.config.ts:14-21` excludes all tests when `CI` is set, so CI does not run them. Locally all 31 fail.
  - **INT:** implemented. vitest.config.ts is deleted (fb36331). package.json adds `exports` for the dist build. There are 31 tests (wyrd-zero.test.ts). CI on d5a24c4 and fb171ad is green with this suite included (turbo `globalEnv: ["CI"]`).
- Used as an oracle: engine/__tests__/differential.test.ts (3 tests); engine.test.ts:249 "publishes each task at the instant Wyrd Zero starts it" for chain, diamond, fanOut and independent.
- **Fixtures only.** Wyrd Zero runs on synthetic fixtures and generated DAGs. It is not connected to the real engine's runtime, only to its tests.

### 2.8 JetStream results stream and consumer (INT; nats/jetstream.ts)

| Setting | Value | Lines |
|---|---|---|
| Stream | `WYRD_RESULTS`; subjects [`wyrd.results`]; retention Limits; storage File; discard Old; max_age 7 days; `duplicate_window` 2 min; replicas 1 | 54, 60-69 |
| Consumer | durable `orchestrator-results`; filter `wyrd.results`; AckPolicy Explicit; DeliverPolicy All; ack_wait 30 s; max_deliver -1 | 55, 74-83 |
| Ack rule | `onResult` resolves, then `ack`. `onResult` throws, then `nak(delay)` with backoff [1 s, 5 s, 15 s]. Parse failure or a non-result event gets `term`. | 256-313; 72 |
| Idempotency key (consumer side) | `${workflowId}:${taskId}:${attempt=1}:${type}` | 231-236 |
| Worker side | `Nats-Msg-Id = workflowId.taskId.1.type`; retry delays 250/500/1000/2000/4000 ms, about 7.75 s total, then logged and dropped | worker-node results.ts:166-210; worker-go results.go:172-215 |
| Provisioning | `ensureStreams` at orchestrator start; fails closed (`process.exit(1)`) after 15 retries at 1 s | index.ts:42-56 |
| NATS container | `-js -sd /data` with a `nats_data` volume at INT. Main used `-js` only (no volume). | docker-compose.yml:51-53 @INT |
| **Consumer wiring** | **`startResultsConsumer` has no caller in production code.** `grep` for `startResultsConsumer` shows only its definition and a comment at index.ts:59. | |

### 2.9 Other architecture facts

- Stack versions: Postgres 16-alpine, NATS 2.10-alpine, Node >= 22, pnpm 11, Go 1.22. No go.sum is committed at any ref (CI uses `go mod tidy`, ci.yml:73-75).
- infra/: docker-compose + prometheus.yml only. **No Terraform and no AWS code exists** (ADR-0006 "Accepted" is documentation only; ADR-0010 proposes superseding it). Prometheus/Grafana are commented out and there is no `/metrics` endpoint.
- ADR status: 0001-0009 Accepted; 0004 amended 2026-11-13 (Proposed amendment). **0010, 0011, 0012 are "Proposed"** (0011: "Not implemented").
- ADR-0010 states the repo is "four to six weeks behind" (Week 13 of 16) and that the core loop is not built and nothing has been measured.
- Bench generator (packages/bench/src/generate.ts): layered DAG, seeded (mulberry32), exact depth, fan-in <= maxFanIn, shuffled output.

---

## 3. Evidence of development progress

### 3.1 Dated commit timeline (author-local dates; GitHub UTC differs, so evening commits fall on the next UTC day)

Several commits share a timestamp to the minute (23 Aug: 6 commits in 11 min; 5 Sep: 3 in one minute; 13 Nov: 32 commits in one day). Commit dates therefore show when work was committed, not when it was done.

| Date | Commit | What | Where now |
|---|---|---|---|
| 19 Aug | 6388a49, b0b26c0, f11f642, 6d7987e, ff47a03 + CI fixes | Monorepo, /healthz, compose, ADR 0001-0006, CI | GH main |
| 20 Aug | e5c141a | healthz version | GH main (CI "success" runs 20-21 Aug) |
| 23 Aug | 34ba61c, f7cf2fd, cfb881d, 3c01b98, 8092b0c, 67e6ff7 | Rename skein to wyrd, Norns doc, health/db+nats, scaffold workers, Zod schemas, compose | GH main |
| 24 Aug | 3c141b8 | CHANGELOG | GH main |
| 25 Aug | 29318d7 | Event store, critical-path DP, POST /workflows | GH main |
| 26-27 Aug | b639653, a79cb1b | Missing deps, CHANGELOG 0.3.2 | GH main |
| 29 Aug | 9e57186, 015bdc9 | CP "independent of input order and zero-duration ties" | GH main |
| 2-3 Sep | 07f6d9e, 615d92c | CP rework; "6 bugs", worker-node schema validation, healthz version | GH main |
| 4 Sep | 4721035 | `queue.sort()` moved out of the Kahn loop; sink scan `>=` changed to `>` (introduces the zero-duration bug, see 6.8) | GH main |
| 5 Sep | aacc0b7, a5f0a44, efe4b26 | Publish TaskCreated to NATS; private notes removed; README rewrite | GH main |
| 8 Sep | 0eb5700 | Wyrd Zero stubs + 31 tests | GH main |
| 9-10 Sep | a287772, 8545ee5, 3c5c1ad | Task spec + handlers + Go CI job; `go mod tidy`; routing/queue groups | GH main |
| 12 Sep (13 Sep UTC) | 1d0b975 / merge 0988096 | **PR #1** merged 2026-09-13T04:52:27Z. Workers publish to wyrd.results. | GH main |
| 13 Oct (14 Oct UTC) | c5e52e0, 58656f8 / merge c25002b | **PR #2** merged 2026-10-14T03:18:33Z. Lifecycle drain, probes. | GH main (c25002b) |
| 10 Nov | 0a6802a | .gitattributes only (a local chore branch) | **not on GitHub** |
| 10 Nov | 5b34497 | Zero-duration CP fix + README line | FIX local; now in GH main via PR #3 |
| 13 Nov (14 Nov UTC) | 32 commits on local feature branches, merged into integration/phase-1 d5a24c4 | Wyrd Zero impl (c791587 and f32d519, two parallel implementations merged), migration runner 14b5769, JetStream results c87f27d/fab7982/81c89e6/a71a753, projection 756886a, GET 4cdd02b, engine 9adef9b, viewer 68e367a, bench 82b882b/78a1463, Dockerfiles 4ea30c5, ADR-0010/0011/0012, ADR-0004 amendment d51c489 | integration/phase-1 on GitHub (PR #3, opened 2026-12-11T18:08:13Z); GH main fb171ad (18:08:30Z) |
| 11 Dec | fb171ad | PR #3 merge | GH main |

- The midterm calls the 13 Nov work "started on 13 Nov, not yet on GitHub". It was pushed as `integration/phase-1` and merged on 11 Dec.
- The gaps are real: only PR #1/#2 plus 2 commits between 13 Sep and 9 Nov, as the midterm says.
- CHANGELOG.md stops at 0.3.2 (27 Aug) and covers none of Sep-Dec. The orchestrator package.json is 0.2.0.

### 3.2 Pull requests (GitHub REST)

| PR | Title | Created (UTC) | Merged (UTC) | Size | Notes |
|---|---|---|---|---|---|
| #1 | feat(workers): publish task outcomes to wyrd.results | 2026-09-13T04:48:47Z | 04:52:27Z, merge 0988096 | 1 commit, 7 files, +805/-42 | CodeRabbit auto-comment (0 formal reviews). CI "failure" at Test on PR head and on merge (run 34738917050); worker-go job passed. |
| #2 | chore: graceful shutdown, and readiness probes over the shared clients | 2026-10-14T03:15:11Z | 03:18:33Z, merge c25002b | 2 commits, 12 files, +973/-42 | CodeRabbit auto-comment. CI failure at Test (run 38505577090); Go passed. |
| #3 | Integration/phase 1 | 2026-12-11T18:08:13Z | 18:08:30Z, merge fb171ad | 32 commits, 67 files, +4844/-143 | GitGuardian comment (2 "secrets", dev compose password); CodeRabbit skipped. CI success on head and main. Opened and merged 17 seconds apart. |

- The midterm gives "merged 12 Sep" and "13 Oct". These are local dates, and GitHub UTC is the next day.
- Main CI history: "CI" workflow failed 19-20 Aug, then passed 20-21 Aug. "Wyrd CI" failed on every push to main from 24 Aug to 14 Oct; the TS job failed at "Install dependencies" on 4-5 Sep and at "Test" on 10 Sep, 11 Sep, 13 Sep and 14 Oct (steps checked for those runs only; other failing runs not step-checked). The Go job passed on 10 Sep, 11 Sep, 13 Sep and 14 Oct (the runs checked). The TS job first went green on 11 Dec (main/PR #3).
- The midterm's "TS job failing most pushes 26 Aug-14 Oct" is consistent with this.
- The ref-level cause of the "Test" failure is probably the red critical-path test (README:40 @main). Not confirmed from logs.

### 3.3 Test counts per ref (static counts of `it(`/`test(`/`func Test`; not pass counts)

| Ref | Test files | TS tests | Go tests | Notes |
|---|---|---|---|---|
| 615d92c | 5 | not tallied | not tallied | orchestrator critical-path, healthz, go main_test, worker.test, event-schemas |
| 4721035 | 5 | same files | | the same set as 615d92c |
| origin/main c25002b = 5b34497 (FIX) | 16 | 137 (of which 31 are Wyrd Zero, skipped in CI) = 106 runnable in CI | 28 | orch 44 (13+7+5+8+11); worker-node 33 (17+8+6+2); event-schemas 29 (20+9); wyrd-zero 31 |
| docs/demo-roadmap | 16 | same as main | 28 | docs only |
| d5a24c4 INT = GH main fb171ad | 26 | 245 | 30 | orch 135; viewer 2; bench 11; worker-node 37; event-schemas 29; wyrd-zero 31 |

- The midterm's "106 TS tests, 44 / 33 / 29" matches the static counts at 5b34497 exactly. Those are 137 minus the 31 Wyrd Zero tests, consistent with `CI=1`.
- The 5b34497 commit itself added no test (the red test already existed).
- CI is green on d5a24c4 and fb171ad (both jobs). I did not execute the suites.

---

## 4. Explicitly unimplemented or nonfunctional capabilities (code-verified)

| # | Gap | Evidence | Applies to |
|---|---|---|---|
| 4.1 | Dependency gating is NOT in the real dispatch path. POST still publishes every task immediately over core NATS regardless of `dependsOn`. | workflows.ts:121-157 @INT (loop over all tasks: INSERT then `publish`). `createEngine` has zero production callers. Commit 9adef9b: "Not wired yet: POST still publishes every task directly". | all lineages |
| 4.2 | Nothing consumes `wyrd.results` in the orchestrator, so no result is ever written to Postgres. | `startResultsConsumer` uncalled (index.ts:57-60 comment). No `EventAppender` implementation. | all |
| 4.3 | Therefore GET /workflows/:id, in a running system, can show only TaskCreated-derived states (pending or ready); it can never show running, done or failed. | Follows from 4.2 and 2.2. Correct for fixtures and mocks only. **Inference from code; never run end to end.** | INT |
| 4.4 | No `TaskPublisher` implementation (`publishTask` with `Nats-Msg-Id` on a WYRD_TASKS stream). | only an interface (types.ts:38-45) and test fakes | INT |
| 4.5 | No `WYRD_TASKS` stream, no durable or pull consumers for workers. Task delivery is core NATS at-most-once. | jetstream.ts:26-29; workflows.ts:144-148 comment | all |
| 4.6 | No idempotency key stored in Postgres (no column, no unique index, no migration 002). | migrations/ has only 001; grep `idempotency_key` hits only comments and ADR-0011 | all |
| 4.7 | No retries or attempts (`retryCount` is always 0; `attempt` fixed at 1); no worker KV dedup record (ADR-0011 layer 2). | results.ts comments; ADR-0011/0012 | all |
| 4.8 | No automatic crash recovery in the running system. `engine.start()` exists but is never called. | index.ts has no engine. | all |
| 4.9 | No live viewer on real events (6.6). The orchestrator has no SSE or WebSocket endpoint. | grep `event-stream` in orchestrator/src is empty | all |
| 4.10 | `DistributedBackend` (the real-system benchmark) throws NotImplementedError. No distributed benchmark runner exists. | harness/distributed-backend.ts:22-24 | INT |
| 4.11 | Containers never built or run in the audited record. worker-go's image cannot build (needs `go.sum`; none committed at any ref). | Dockerfile headers; 6.4 | INT |
| 4.12 | Terraform/AWS (ADR-0006), Prometheus/Grafana, `/metrics`, node-cron reconciliation, WebSocket push and "at-least-once task dispatch with persistent streams" appear only in docs. | docs/architecture/norns-model.md:13-17,91,111-112,130 vs code (no `node-cron`, no `ws`, no stream for tasks) | docs vs code |
| 4.13 | No snapshots (ADR-0002 defers them). | | all |
| 4.14 | No POST idempotency (`Idempotency-Key` header is a TODO, workflows.ts:15). A re-POST creates a new workflow. No explicit duplicate-task-id validation (6.8 note). | | all |
| 4.15 | No measured results of any of the four research criteria in the repo (durability, observability latency, scalability share, correctness). The bench harness exists; no results are committed (reports/final/results holds the measurements for this report). | | all |

---

## 5. Unverified claims that must not appear in the report

| # | Claim / source | Why it is unverified |
|---|---|---|
| 5.1 | "Exactly one worker executes each task" as an observed result. | Only the queue-group configuration is tested, with strings pinned and no broker. Never demonstrated against a real NATS. |
| 5.2 | "Migration runner applied the schema to a fresh Postgres 16 and was a no-op on the second run" (midterm; commit 14b5769 text). | Tests use a recording fake; the real-DB run is "recorded in the reliability hand-off", which is not in the repo. |
| 5.3 | "`docker compose config` passes and the build commands succeed natively" (commit 4ea30c5). | Not reproduced. `docker` binary exists here, but I did not build. Dockerfiles are self-labelled UNTESTED. Possible build issue: the orchestrator/worker-node images `COPY` only wyrd-zero's package.json, but the filter `"@wyrd/orchestrator..."` includes workspace devDependencies such as wyrd-zero, whose build needs sources. **Hypothesis only; not checked.** |
| 5.4 | Any claim that tasks run in dependency order in the live system. | 4.1: not true for POST dispatch. Only the engine module with fakes and Wyrd Zero order tasks. |
| 5.5 | Any claim of crash recovery, "exact rebuild", recovery time or duplicate-handling numbers. | ZeroBackend (6.5) simulates a crash on an in-memory log; the engine's `start()` test uses fakes. No real SIGKILL test exists. |
| 5.6 | "Event-to-render latency" numbers from the viewer. | The feed is synthetic (6.6). Latency measures SSE round trip to a browser, not orchestrator events. |
| 5.7 | Midterm "critical path median < 0.2 ms up to 300 tasks, 50 trials, 2-vCPU VM". | Harness exists (run-critical-path.ts); results are not in the repo. Check reports/final/results. It times only in-process analysis. |
| 5.8 | The midterm's "O(V+E) fix on 4 Sep". | Partly true: the sort is no longer in the loop (6.8), but `shift()` and the initial sort remain. Measured growth on a star is superlinear (6.8). The 615d92c cost was 55 s at V=80,000 (star). Say "removed the per-iteration sort", not "proved O(V+E)". |
| 5.9 | "Independent of input order" for the critical path. | Only for the source nodes (sorted once). Probe: two input orders of the same DAG with tied sinks give different paths at 5b34497 (6.8). The 615d92c version was order-independent because it re-sorted each iteration. |
| 5.10 | CHANGELOG "12 unit tests", `db/migrations/` path, "NATS JetStream readiness probe", Prometheus/Grafana in compose (v0.1.0/0.2.0 entries). | Actual: 13 tests; migrations at apps/orchestrator/migrations/; `/healthz/nats` does a core flush; Prometheus/Grafana are commented out. |
| 5.11 | README (INT) text. README at d5a24c4 still says "No GET /workflows/:id", "Delivery is at-most-once ... no stream is provisioned", and "nothing subscribes to wyrd.results". It was only partly updated at merge (Dockerfile, migration and Wyrd Zero lines). | Partly stale versus INT code: GET exists, and WYRD_RESULTS is provisioned. The task-delivery part of "at-most-once" is still true. |
| 5.12 | README line "polyglot pool schedules mixed workloads better" as the research question. | ADR-0010 (Proposed) says this is not the approved question; the midterm says the same. |
| 5.13 | ADR-0010/0011/0012 as decisions. | All are "Proposed". ADR-0011 says "Not implemented", and the amendment to ADR-0004 awaits sign-off. ADR-0006 is still marked Accepted. |
| 5.14 | `team/architect/INTERFACE.md`, a local setup note, "wyrd-migrations skill" are cited in code and ADRs. | They are not in the repo. |
| 5.15 | Midterm: "weekly research log, Weeks 1-2" and a supervisor-meeting record. | docs/research-log is not in the tree (moved out 5 Sep, only in history at b639653). |
| 5.16 | Test pass counts. | My counts are static. CI success exists only for d5a24c4 and fb171ad. No CI run exists for 5b34497 (never pushed); the midterm's counts were a local run. |
| 5.17 | Dates: PR merge dates differ by timezone (12 Sep vs 13 Sep UTC; 13 Oct vs 14 Oct UTC). | Say which convention is used. |
| 5.18 | "The Go worker passed on GitHub on three runs" (midterm). | Four Go-success runs were seen in the sample (10 Sep, 11 Sep, 13 Sep, 14 Oct), and the Go job also exists on later runs. |
| 5.19 | worker-go `sleep` fractional ms and worker-node/Go behavioural equivalence for all inputs. | Not tested cross-language. Go does not reject NaN or Infinity (JSON cannot encode them, so low risk). |
| 5.20 | The "GitGuardian secrets" flag. | A dev password default; do not call it a breach. |

---

## 6. Verdicts

Lineage columns: **MAIN-LINEAGE** = GH-main@c25002b plus FIX 5b34497. **INT** = integration/phase-1 d5a24c4, now equal to GitHub main fb171ad.

| # | Question | MAIN-LINEAGE (c25002b / 5b34497) | INT (d5a24c4 = GH main now) |
|---|---|---|---|
| 6.1 | Dependency gating: engine only, or wired into the real NATS dispatch path? | **Not implemented.** POST publishes every task at once (workflows.ts:134-156 @main). README:33 says so. | **Engine-only, not wired.** Pure `runnable`/`dispatchReady` in engine/gating.ts:13 and engine.ts:77, tested with fakes (engine.test.ts, 15 tests; differential vs Wyrd Zero). The route still publishes all tasks (workflows.ts:121-157). `createEngine` has no production reader (grep). A real run would execute dependents concurrently with their dependencies. |
| 6.2 | Projection / replay | None. Wyrd Zero `replay` throws. No read path. | **Implemented and tested with mocks.** `project()` and `apply()` (projection.ts:78-140); GET /workflows/:id replays on every request (workflows.ts:202-271). Never run against real Postgres. Live results never reach the table (4.2). |
| 6.3 | At-most-once delivery: core NATS vs JetStream; idempotency keys | **Core NATS, at-most-once** on both legs (nats/client.ts:8-11; worker results are core publishes). No idempotency keys. No stream. | **Mixed.** Task dispatch is still core NATS at-most-once. Worker to orchestrator results go through JetStream `WYRD_RESULTS`, with a PubAck wait, `Nats-Msg-Id` and a 2-minute dedup window. The durable consumer config exists but **no consumer runs**. Result delivery is therefore stored but unread, so "at-least-once" is a property of the design, not of the running service. Idempotency keys are a pure function (`idempotencyKey`) and a Msg-Id only; **no DB column or unique index** (4.6). Dedup in Postgres does not exist. |
| 6.4 | Containers: Dockerfiles; tested? | None (README:37: "Nothing is containerized"). Compose has Postgres + NATS only. | Dockerfiles exist for orchestrator (41 lines), worker-node (39), worker-go (26), plus `.dockerignore` and a full-stack compose with 2x worker-node and 1x worker-go. **Untested** (headers and README:37 say so). worker-go's image `COPY go.mod go.sum` fails by design, since no go.sum is committed at any ref. CI does not build images. |
| 6.5 | Migrations: manual vs runner | **Manual `psql` only** (README quickstart; SQL header gave a wrong path). | **Runner implemented** (db/migrate.ts, run-migrations.ts, `migrate` script, auto-runs at start unless `MIGRATE_ON_START=false`). Only one migration (001). Runner is unit-tested with a fake client. Real-DB behaviour not in the repo (5.2). |
| 6.6 | Wyrd Zero: stubs vs implemented | **Stubs** (all four functions throw; tests excluded under CI). | **Implemented**, 31 tests, CI green. Fixtures only (2.7). |
| 6.7 | Live viewer; real or fake events? | None. | `apps/viewer`: static `public/index.html` (SVG, `EventSource("/events")`) served by `src/fake-feed.ts`. The feed builds a seeded DAG with `generateLayeredDag`, runs **Wyrd Zero**, and replays its log over SSE in real time; "Worker names are SIMULATED (round-robin)" (fake-feed.ts:8,42-52). **Fake events only.** It has no connection to the orchestrator, Postgres or NATS. SSE `id`/Last-Event-ID resume and a server-clock `/ack` latency round trip work against this feed (protocol.test.ts has 2 tests). |
| 6.8 | Crash-recovery test? | None. | **No real crash-recovery test.** (a) engine.test.ts:192-244 "start — replay and republish the frontier" uses in-memory fakes. (b) bench `ZeroBackend`/`resumeFromLog` simulates a crash on an in-memory Wyrd Zero log (zero-backend.ts:20-57,124-150). (c) fake-feed restart reloads `feed-log.jsonl`. No test kills the orchestrator process or restarts against a real DB or broker. |
| 6.9 | GET /workflows/:id | **Does not exist.** | **Exists** (workflows.ts:176-271): 400 for a non-UUID, 404 for no events, 200 with status/counts/criticalPath/runnable/tasks[waitingOn,blockedBy]/anomalies/invalidEvents/eventCount, 500 on store failure. 6 tests, store mocked. Without the results consumer it cannot show progress (4.3). |

### 6.10 Critical-path complexity at 615d92c vs 4721035 vs 5b34497 (code + measured)

| Ref | Kahn sort | Sink selection | Code facts |
|---|---|---|---|
| **615d92c** (3 Sep) | **`queue.sort()` inside the `while` loop** (critical-path.ts:125-127). That is O(V² log V) in the worst case, while the header (L8-9) claims O(V+E). | `>=`, so the last maximal node wins (L174-177) | 6 syntax/typo fixes. Deterministic for tied sources and successors, because the queue is re-sorted every pop. |
| **4721035** (4 Sep) | Sort once before the loop (L118-124); loop has no sort. Remaining costs are the initial sort and `Array.shift()`. | Changed to strict `>` (first maximal wins), starting at `topOrder[0]` | **Introduced the zero-duration bug**: with all-zero durations no node beats `topOrder[0]`, so the path is just the first node. |
| **5b34497** (10 Nov) | Unchanged from 4721035 | **Sink-restricted scan (L181-188):** skip nodes with successors, first max among sinks (`>`), throw if none | Fixes the truncation. 2 files, +13/-5, no new test. Also edits README:40 ("test suite is green"). |

Empirical probe (Node 22 `--experimental-transform-types`, importing each ref's critical-path.ts; run once, indicative only):

| Case | 615d92c | 4721035 | 5b34497 |
|---|---|---|---|
| zero-duration chain A to B | [A,B] | **[A]** | [A,B] |
| all-zero diamond A to {B,C} to D | [A,C,D] | **[A]** | [A,C,D] |
| normal chain A(2s) B(3s) C(1s) | [A,B,C] 6000 | same | same |
| two tied independent sinks A, B (5 ms each) | picks [B] (last) | [A] | [A] |
| S to X,Y tied sinks; input order swapped | [S,Y] / [S,Y] (order-independent) | n/m | [S,X] / **[S,Y]** (**input-order dependent**) |
| star, V = 20,000 | 3162 ms | 131 ms | 75 ms |
| star, V = 80,000 | **55,151 ms** | 685 ms | 880 ms |

- At 5b34497, 4x the nodes costs about 12x the time (75 to 880 ms). That is superlinear, consistent with `shift()` cost, but it is still milliseconds at research scale.
- So the claim "removed an O(V² log V) sort" is true and measured (about 60-80x at V = 80k). The claim "strictly O(V+E)" is not proven.
- The 4721035 commit message says the sort was the quadratic part. The README says "O(V+E)".
- What 5b34497 changed: only the end-node choice. It now ends the path at a sink, with the first maximal sink winning ties. Results for nonzero-duration graphs are unchanged ("With non-negative durations the longest finish time is always reached at a sink", critical-path.ts:175-180).
- The midterm's phrase for the fix ("with all durations at zero, the critical path stopped at the first node") is accurate.
- The bug existed from 4721035 (4 Sep) until 5b34497 (10 Nov), about 67 days. Main CI was red for the "Test" step throughout much of that period (the link is probable, not confirmed from logs).

---

## 7. Missing or ambiguous items needing a human decision

- Decide which wording to use for the state of "main" in the final report. See section 0.
- Whether to call the 13 Nov work "implemented" given 4.1-4.3: the modules exist and are unit-tested, but the end-to-end loop (results consumed, persisted, gating at dispatch, recovery) is not connected in the running service at d5a24c4 or fb171ad.
- Whether to run an end-to-end demonstration (docker compose + kill orchestrator) before the report; the repo currently has no evidence for it.
