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
- Every task is persisted as a `TaskCreatedEvent` to the Postgres event store, then published to NATS on `wyrd.tasks`
- Both workers — TypeScript and Go — connect, consume, and validate messages against the shared schema package
- Health probes for the process, Postgres, and NATS

**Not working yet**

- **Dependencies aren't enforced at dispatch.** Every task in a submitted graph is published at once, whether or not its dependencies are satisfied. The critical path gets computed and then gates nothing. This is the next thing to fix and it's the one that matters most — it's the whole point of a DAG engine.
- **The loop is open.** Workers consume tasks and log them. Nothing is published back to `wyrd.results`, and the orchestrator doesn't subscribe to it, so a dispatched task is never heard from again.
- **Tasks carry no work.** A `TaskCreatedEvent` describes a task's name, dependencies, and estimated duration — nothing about what to actually execute. Workers have nothing to run even once the loop closes.
- **No read path.** There's no `GET /workflows/:id`, so you can write events but never replay them. Event sourcing without replay is just inserts.
- **Delivery is at-most-once.** Everything runs on core NATS pub/sub. JetStream is enabled on the broker and the ADRs talk about durable streams, but no stream is provisioned and no consumer is durable. Restart the orchestrator mid-flight and in-flight work is gone.
- **Nothing is containerized.** No Dockerfiles, so the ECS/Fargate deployment described in ADR-0006 has nothing to deploy.
- **Migrations are manual.** There's a `.sql` file and no runner (see quickstart).

Known bugs live in the same place as everything else — the critical-path sink selection picks the wrong node when every task has a zero duration, which is why one test is currently red.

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
                    │  NATS  ·  wyrd.tasks
         ┌──────────┴──────────┐
         ▼                     ▼
 ┌────────────────┐    ┌────────────────┐
 │  worker-node   │    │   worker-go    │   Verðandi
 │  (TypeScript)  │    │     (Go)       │
 └────────┬───────┘    └───────┬────────┘
          │                    │
          └── wyrd.results ────┘        ◄── not built yet
                    ╎
                    ╎  (results would flow back here,
                    ▼   unlocking downstream tasks)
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

Start Postgres and NATS:

```bash
pnpm infra:up
docker compose -f infra/docker-compose.yml ps   # both should read "healthy"
```

Create the events table. There's no migration runner yet, so apply the SQL by hand — this is required before `POST /workflows` will do anything but 500:

```bash
docker compose -f infra/docker-compose.yml exec -T postgres \
  psql -U wyrd -d wyrd < apps/orchestrator/migrations/001_create_events_table.sql
```

Then run the orchestrator:

```bash
pnpm --filter @wyrd/orchestrator dev     # http://localhost:3000
```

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
      { "id": "fetch",     "name": "Fetch data",  "estimatedDurationMs": 3000, "dependsOn": [] },
      { "id": "transform", "name": "Transform",   "estimatedDurationMs": 5000, "dependsOn": ["fetch"] },
      { "id": "load",      "name": "Load",        "estimatedDurationMs": 1000, "dependsOn": ["transform"] }
    ]
  }'
```

You'll get back the workflow id and its critical path, see three rows land in the `events` table, and watch the worker log all three messages — all at once, which is exactly the dependency-gating bug described above.

Tear down with `pnpm infra:down`. Tests are `pnpm test`.

---

## Layout

```
apps/
  orchestrator/    Express API, critical-path analysis, event store writes, NATS publishing
  worker-node/     TypeScript NATS consumer
  worker-go/       Go NATS consumer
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
