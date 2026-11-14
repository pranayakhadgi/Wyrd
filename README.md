# Wyrd

An event-sourced DAG execution engine. You hand it a graph of tasks with dependencies between them; it works out the critical path, and dispatches tasks across a pool of workers written in different languages.

Named after the Old English word for fate. The architecture borrows the three Norns who sit at the Well of Urðr and weave what happens:

| | | |
|---|---|---|
| **Urðr** | what has become | Postgres — an append-only log of everything that happened |
| **Verðandi** | what is becoming | Workers (TypeScript + Go) — executing right now |
| **Skuld** | what shall become | Orchestrator — deciding what runs next |

It's a research project, built in the open, mostly to understand distributed systems by building one rather than reading about one. It is **not** production software and doesn't pretend to be.

---

## Where it actually is

The interesting parts of the skeleton exist and work. The loop that would make it a real execution engine does not close yet.

**Working today**

- `POST /workflows` accepts a task DAG, validates it, rejects cycles and dangling dependencies with a `400`
- Critical-path analysis — longest-path DP over a topological sort, `O(V+E)`, returns the path, total duration, and earliest-start time per task
- Every task is persisted as a `TaskCreatedEvent` to the Postgres event store, then published to NATS on the subject for its `workerHint` — `wyrd.tasks.node`, `wyrd.tasks.go`, or the shared `wyrd.tasks.any`
- Both workers — TypeScript and Go — connect, consume, and validate messages against the shared schema package, subscribing with a queue group so exactly one worker executes each task
- Tasks carry a `spec: { kind, input }` and both workers execute it against their own handler registry — `noop`, `echo`, `sleep` (I/O-bound), `hash` (CPU-bound), mirrored in TypeScript and Go
- Both workers publish task outcomes to `wyrd.results` — started, then completed or failed — validated against the shared schema before they go on the wire, with an unexecutable task reported as a failure rather than silently dropped
- Health probes for the process, Postgres, and NATS

**Not working yet**

- **Dependencies aren't enforced at dispatch.** Every task in a submitted graph is published at once, whether or not its dependencies are satisfied. The critical path gets computed and then gates nothing. This is the next thing to fix and it's the one that matters most — it's the whole point of a DAG engine.
- **The loop is half-closed.** Workers now report every outcome to `wyrd.results` — a `TaskStartedEvent`, then a `TaskCompletedEvent` or `TaskFailedEvent`. Nothing subscribes to that subject yet. The orchestrator has no projection to fold those events into, so it still cannot answer "which tasks have their dependencies satisfied?", and a dispatched task is still never heard from again.
- **No read path.** There's no `GET /workflows/:id`, so you can write events but never replay them. Event sourcing without replay is just inserts.
- **Delivery is at-most-once.** Everything runs on core NATS pub/sub. JetStream is enabled on the broker and the ADRs talk about durable streams, but no stream is provisioned and no consumer is durable. Restart the orchestrator mid-flight and in-flight work is gone. This got sharper with queue-group routing ([ADR-0009](docs/decisions/0009-task-routing-by-subject-and-queue-group.md)): exactly one worker now takes each task, so if it dies mid-task the task is simply gone — there is no longer a second worker accidentally running it too. Publishing to a pool with no worker running also drops the task silently, with no queue depth to notice it by.
- **Containers are untested.** Dockerfiles for all three services and a full-stack `docker compose` exist (`pnpm demo:up`), but were written without a Docker daemon and have not been built yet; worker-go's image also needs a committed `go.sum`.

Known bugs live in the same place as everything else, and the test suite is green.

---

## Wyrd Zero

Every gap above has the same root cause: the orchestrator has **no projection**. It has events, an append-only log, and a command side, but no function that folds the log back into "the current state of workflow X" — so it cannot answer *"which tasks have their dependencies satisfied?"*, and dependency gating is impossible until it can.

`apps/wyrd-zero` is that engine, extracted and shrunk until nothing is left but the idea:

```
an array of events        ← this is Postgres
a virtual clock           ← this is real time
a simulated dispatch loop ← this is NATS and the worker pool
replay + runnable         ← this is the orchestrator
```

No network, no database, no containers, no async. Four functions, deterministic, milliseconds to run:

```bash
pnpm --filter @wyrd/wyrd-zero test
pnpm --filter @wyrd/wyrd-zero start   # runs the diamond graph, prints the log
```

It exists for two reasons. It isolates the scheduling model from the infrastructure, so the loop can be understood before it is distributed. And it is a **test oracle** — the distributed engine is correct only if it produces the same execution order as Wyrd Zero for the same graph, which turns "does this work?" into an assertion instead of a judgement call.

It is currently **all stubs**. Every function throws, all 31 tests are red, and the tests are the specification for filling them in. The suite is skipped in CI so it doesn't mask real regressions — see [ADR-0007](docs/decisions/0007-reference-implementation-before-distribution.md) for the reasoning and the trade-offs (unbounded worker pool, no failure modelling, two implementations that can drift).

Ordering from here: ~~task payloads~~ (done, [ADR-0008](docs/decisions/0008-task-spec-opaque-kind-and-input.md)) → ~~one-worker-per-task routing~~ (done, [ADR-0009](docs/decisions/0009-task-routing-by-subject-and-queue-group.md)) → ~~publishing to `wyrd.results`~~ (done) → consuming it: replay and the read path → dependency gating → durable delivery. Gating is the most valuable of those, but it can't come first — nothing currently reports that a task finished, so there's nothing for it to gate on.

---

## Architecture

```
                POST /workflows
                      │
                      ▼
        ┌───────────────────────────┐
        │  Orchestrator  ·  Skuld   │────────► Postgres  ·  Urðr
        │  validate → critical path │          append-only events
        └───────────┬───────────────┘
                    │  NATS  ·  wyrd.tasks.{node,go,any}
                    │  routed by workerHint; queue groups
                    │  mean exactly one worker takes each task
         ┌──────────┴──────────┐
         ▼                     ▼
 ┌────────────────┐    ┌────────────────┐
 │  worker-node   │    │   worker-go    │   Verðandi
 │  (TypeScript)  │    │     (Go)       │
 └────────┬───────┘    └───────┬────────┘
          │                    │
          └── wyrd.results ────┘        ◄── published, not consumed
                    ╎
                    ╎  (results reach the subject; nothing
                    ▼   subscribes, so nothing unlocks yet)
             Orchestrator
```

Two workers in two languages isn't redundancy for its own sake — it's the research question. TypeScript handles I/O-bound tasks, Go handles CPU-bound ones, and the hypothesis is that a mixed pool schedules mixed workloads better than either alone. Keeping both honest is also what forces the event schema to be a real language-neutral contract instead of a TypeScript interface that happens to get serialized.

The longer version lives in [`docs/architecture/norns-model.md`](docs/architecture/norns-model.md).

---

## Running it

You'll need Node ≥ 22, pnpm ≥ 11, Go ≥ 1.22, and Docker.

```bash
git clone https://github.com/pranayakhadgi/wyrd.git
cd wyrd
pnpm install
cp .env.example .env
```

**Whole stack in containers (untested, see above):** `pnpm demo:up` builds and starts Postgres, NATS, the orchestrator, two worker-node replicas and one worker-go, and waits until they are healthy. `pnpm demo:down` stops it.

**From source**, start Postgres and NATS:

```bash
pnpm infra:up
docker compose -f infra/docker-compose.yml ps   # both should read "healthy"
```

Then run the orchestrator. On start it applies any pending migrations from `apps/orchestrator/migrations/` (recorded in a `schema_migrations` table), and refuses to start — with the reason in its log — if Postgres is unreachable or a migration fails:

```bash
pnpm --filter @wyrd/orchestrator dev     # http://localhost:3000
```

To apply migrations without starting the server, run `pnpm --filter @wyrd/orchestrator migrate`. Set `MIGRATE_ON_START=false` to skip the on-start step.

In another terminal, start a worker so you can watch tasks arrive:

```bash
pnpm --filter @wyrd/worker-node dev
```

Submit a graph:

```bash
curl -X POST http://localhost:3000/workflows \
  -H 'Content-Type: application/json' \
  -d '{
    "name": "example",
    "tasks": [
      { "id": "fetch",     "name": "Fetch data", "estimatedDurationMs": 3000, "dependsOn": [],
        "spec": { "kind": "sleep", "input": { "ms": 300 } } },
      { "id": "transform", "name": "Transform",  "estimatedDurationMs": 5000, "dependsOn": ["fetch"],
        "spec": { "kind": "hash",  "input": { "text": "wyrd", "rounds": 50000 } } },
      { "id": "load",      "name": "Load",       "estimatedDurationMs": 1000, "dependsOn": ["transform"],
        "spec": { "kind": "echo",  "input": { "done": true } } }
    ]
  }'
```

You'll get back the workflow id and its critical path, see three rows land in the `events` table, and watch the worker actually run all three tasks and log their results — all at once, which is exactly the dependency-gating bug described above. Omit `spec` and a task defaults to `{ kind: "noop" }`, which is enough to exercise topology.

Tear down with `pnpm infra:down`. Tests are `pnpm test`.

---

## Layout

```
apps/
  orchestrator/    Express API, critical-path analysis, event store writes, NATS publishing
  worker-node/     TypeScript NATS consumer
  worker-go/       Go NATS consumer
  wyrd-zero/       Single-file reference implementation — the engine with no infrastructure
packages/
  event-schemas/   Zod event definitions — the wire contract both workers validate against
infra/
  docker-compose.yml
docs/
  architecture/    How the pieces fit together
  decisions/       ADRs — every significant choice, with the alternatives that lost
```

---

## Decisions

Every meaningful choice is written down in [`docs/decisions/`](docs/decisions/), including the options that were rejected and why: NATS over Kafka, event sourcing over snapshotting, two worker languages, Postgres over SQLite, longest-path for critical-path analysis, and Terraform for the eventual AWS deployment.

They're worth reading before opening an issue about any of them — the reasoning is usually in there, and where the code has since drifted from the decision (delivery guarantees, mainly) that's noted above rather than quietly ignored.

---

## License

Not licensed yet — all rights reserved by default until one is added.
