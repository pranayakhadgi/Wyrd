# Wyrd: An Event-Sourced Workflow Orchestration Engine for Studying Durability and Observability Trade-offs in Distributed Task Execution

::center Pranaya Bista K. Shahi
::center Department of Computer Science, Truman State University
::center CS486 Independent Research, Fall 2026. Supervisor: Kafi Rahman
::center Final Project Report, 12 December 2026

## Abstract
Small teams that run multi-step task pipelines need durable recovery after a crash and a clear live view of a running workflow. This project asks whether a system at the scale of one student project can provide both properties at the same time. To study the question, the project built Wyrd, a workflow engine with a TypeScript REST orchestrator, an append-only Postgres event store, NATS messaging and workers in TypeScript and Go. Wyrd validates task graphs, computes the critical path, stores one event per task and routes tasks through NATS queue groups. It also includes a projection that folds the event log into workflow state, a dependency-gating engine checked against an in-memory reference engine, and durable publishing of task results. All 262 TypeScript tests, which use mocked infrastructure, and the Go test job pass in continuous integration. Removing a sort from inside Kahn's loop cut critical-path analysis on a 100,000-task wide graph from 13.7 s to 0.31 s. In a handler-level benchmark, Go gave two to four times the throughput of TypeScript on CPU-bound hashing, and both performed about the same on I/O-bound tasks. The loop that connects results, gating and recovery in the running service is not yet wired, so the four planned criteria remain unmeasured. The main finding is design evidence: both properties depend on one mechanism, the projection of the event log.

## 1. Introduction

### 1.1 Problem domain

A workflow orchestrator runs a set of tasks whose dependencies form a directed acyclic graph (DAG). A data pipeline, a build process or a batch of experiments all fit this model. When one task fails, the operator must answer three questions: which task failed, why later tasks are blocked, and whether it is safe to restart. The target user of this project is a student developer or a small team without a platform engineer. A second stakeholder is an instructor who needs a system small enough to teach replay and idempotent execution.

### 1.2 Motivation

Event sourcing stores every change to application state as an event in an ordered log [1]. The log can then serve as the single source of truth, and other views of the data can be derived from it [2]. In principle, this design supports both properties: recovery replays the log, and a live view follows new events as they arrive. The systems reviewed in Section 2 each address part of this need, but the search for this project found no small, readable system that measures both properties on the same run.

### 1.3 Research question and objectives

The research question has not changed since the approved proposal and the midterm report. It asks: *can a system built at the scale of one student project give durable recovery after a crash and a live view of a running workflow at the same time?*

The planned contribution had three parts: (1) a documented reference implementation, (2) a benchmark harness that injects crashes and measures both properties together, and (3) measurements for four criteria fixed in advance. These were durability, observability (95% of updates within 500 ms), scalability (three workers, each within 15% of an equal share) and correctness (one visible outcome per task under at-least-once delivery). The proposal's minimum result is these four criteria on 10- and 50-task graphs, and the midterm report made 100-task runs optional.

### 1.4 Outline

Section 2 reviews related systems and ideas. Section 3 describes the architecture, technologies and key algorithms of Wyrd. Section 4 states the contribution and connects it to the research gap. Section 5 reports the test results and the benchmarks. Section 6 summarizes the findings, the limitations and future work. The appendix lists the repository, the evidence files and extra data.

## 2. Related Study

### 2.1 Temporal: durable execution through event history

Temporal keeps an Event History for each workflow execution, which its documentation describes as an append-only log of events [3]. The service stores this history durably, so a workflow can recover from a crash and continue [3]. To recover, Temporal replays the workflow code and compares the commands it produces with the stored history, and for this reason workflow code must be deterministic [4]. The strength of this design is a documented recovery mechanism based on replay. Its cost is the determinism rule that user code must follow. Wyrd shares the central idea that an append-only history is the basis for recovery. It differs in the recovery method: Wyrd folds the event log into workflow state with a projection and never re-runs user code, so it has no determinism rule. Because Wyrd is a prototype, the comparison covers only this design choice and not reliability or scale.

### 2.2 Apache Airflow: DAG-based scheduling

Apache Airflow models a workflow as a DAG, which its documentation defines as a model holding everything needed to run a workflow [5]. A scheduler creates task instances, and DAG metadata lives in a metadata database [5]. Airflow shows that the DAG is a natural unit of work and that a central scheduler with a persistent store is a workable design. Wyrd uses the same DAG model and also accepts a graph, validates it and stores it. Wyrd differs in its storage model, because it records every state change as a row in an append-only event table and derives current state from that table. Wyrd also accepts the graph at run time over REST. The comparison is limited to design, since Wyrd is not a replacement for Airflow and a feature or throughput comparison would mislead.

### 2.3 Ray: task graphs on distributed workers

Ray is a distributed framework that runs task-parallel and actor-based computation on one dynamic execution engine [6]. It uses a distributed scheduler and keeps system control state in a separate fault-tolerant store, and its authors report more than 1.8 million tasks per second [6]. Wyrd follows the same separation at a very small scale: workers are stateless, and the orchestrator and the event store hold the state. Ray targets very large numbers of short tasks for AI workloads, while Wyrd has one orchestrator and one Postgres database. Wyrd therefore belongs to the same family of task-graph executors, but its size rules out any fair latency or scale comparison with Ray.

### 2.4 Critical Path Method and topological sorting

Kelley and Walker introduced critical-path planning and scheduling for project activities in 1959 [7]. The critical path is the longest chain of dependent activities, which sets the shortest finishing time of the project. Kahn described a general method for putting the nodes of a large network in topological order [8]. A topological order lets a single pass compute the longest path through a DAG. Both methods are simple and well understood, and Kahn's method runs in time linear in the number of nodes and edges. Their limit for orchestration is that they assume fixed, known durations, while real task times vary. Wyrd applies the two ideas to software tasks with estimated durations and does not extend either method. Its work in this area is an efficient and correct implementation, which Section 5 evaluates.

### 2.5 Idempotent processing and position of this work

Helland argued that scalable applications should avoid distributed transactions and that receivers must handle repeated messages safely [9]. The argument gives a clear rule for at-least-once messaging, but it is a design position and not a system that can be measured. It guides Wyrd's plan for idempotent results.

Taken together, these works show a gap. Temporal, Airflow and Ray each address part of the problem as production systems, and none of the reviewed sources reports durability and observability measured on the same run under the same injected failures. Wyrd aims at this gap with a small engine whose state comes entirely from one event log.

## 3. System Description

### 3.1 Architecture

Wyrd is a monorepo with five applications and two shared packages. Figure 1 shows the components.

![Figure 1. Architecture block diagram of Wyrd. Grey components existed at the midterm; dashed orange components were added in the final phase and merged into main in December 2026.](../results/diagrams/architecture-report.png|6.2)

The **orchestrator** is an Express service in TypeScript. It exposes POST /workflows, GET /workflows/:id and three health endpoints. The **event store** is one append-only Postgres table with the columns id, event_type, workflow_id, task_id, payload and recorded_at. Indexes on (workflow_id, id) and (task_id, id) support replay in insertion order. **NATS** carries tasks on the subjects wyrd.tasks.node, wyrd.tasks.go and wyrd.tasks.any. Each worker pool joins a matching queue group, and NATS delivers each message on a subject to only one member of a queue group [10]. The **workers** in TypeScript and Go run tasks described by a small {kind, input} specification and publish their outcomes on wyrd.results. The shared **event-schemas** package defines four event types with Zod: TaskCreated, TaskStarted, TaskCompleted and TaskFailed. **Wyrd Zero** is an in-memory reference engine that serves as a test oracle. The **bench** package generates seeded DAGs and runs benchmarks.

Figure 2 shows the data flow for one workflow. A client posts a task graph. The orchestrator validates the body, computes the critical path, writes one TaskCreatedEvent per task to Postgres and then publishes the task. The event is written before the task is published, so the log stays the source of truth. A worker in the matching queue group runs the task and publishes a started event and then a completed or failed event. POST /workflows publishes every task at once, whatever its dependencies, so the live system does not yet run tasks in dependency order. Task delivery uses core NATS, which is at-most-once [10].

![Figure 2. Data flow for one workflow, from submission to the read path.](../results/diagrams/dataflow-report.png|4.4)

### 3.2 Technologies used

Table 1 lists the main technologies and the reason each was chosen. Most choices are recorded as architecture decision records (ADRs) in the repository.

Table 1. Technologies and their justification.
| Technology | Role | Justification |
|---|---|---|
| TypeScript, Node.js 22, Express | Orchestrator, TS worker | One language for the API, the schemas and one worker pool; the Zod schemas are shared at compile time. |
| Go 1.22 | Second worker pool | ADR-0003 plans I/O-bound tasks for TypeScript and CPU-bound tasks for Go; Go can run work on several cores. |
| Postgres 16 | Event store | Safe concurrent writers and an append-only table with ordered ids; SQLite allows only one writer at a time (ADR-0002, ADR-0004). |
| NATS 2.10 with JetStream | Messaging | One small container with no cluster setup, unlike Kafka; queue groups for one-worker delivery and JetStream for durable streams (ADR-0001). |
| Zod, Vitest, go test, GitHub Actions, pnpm, Turborepo | Schemas, tests, CI, build | One schema definition gives runtime checks and types; one command builds and tests every package on each push. |

### 3.3 Implementation details

**Critical-path analysis.** The function computeCriticalPath first checks that every dependency names a known task. It then builds the successor lists and the in-degree of each task. Kahn's algorithm [8] places all tasks with no dependencies in a queue, sorted once by id, so the order of the source tasks is fixed. The loop removes a task, appends it to the topological order and lowers the in-degree of each successor. A successor whose in-degree reaches zero joins the queue. If the final order is shorter than the task list, the graph has a cycle, and the request fails with HTTP 400. A dynamic-programming pass then walks the order. For each task it takes the latest finish time among its dependencies as the earliest start, and it adds the task's own duration. The path ends at the sink with the greatest finish time and is rebuilt by following predecessor links.

Two changes to this function are part of the project's work. In the version at commit 615d92c, the queue was sorted again on every loop step, which costs O(V² log V) in the worst case. Commit 4721035 moved the sort out of the loop. That commit also changed the end-node rule, and a new bug appeared: when all durations were zero, the path stopped at the first node. Commit 5b34497 fixed this by choosing the end node only among sinks. With non-negative durations, the greatest finish time is always reached at a sink, so results on other graphs did not change.

**Task specification and handlers.** Each task carries a {kind, input} specification that the core does not inspect (ADR-0008). Both workers implement noop, echo, sleep and hash. The sleep task waits input.ms milliseconds and stands for I/O-bound work. The hash task applies SHA-256 rounds times to the previous hex digest and stands for CPU-bound work. An unknown kind produces a TaskFailed event instead of a crash.

**Projection and dependency gating.** The projection reads the events of one workflow in id order and folds them into a state for each task: pending, ready, running, done or failed. A task becomes ready when all of its dependencies are done. A failed dependency never counts as done, so the tasks after it stay pending. The projection also records anomalies, such as a result for an unknown task or a second result for a finished task. GET /workflows/:id replays the log on each request. It returns the workflow status, the runnable tasks and, for each waiting task, the dependencies it waits on and the failed tasks that block it. The gating engine publishes each ready task once and, after each new result, publishes the tasks that became ready. Its unit tests check that it starts each task at the same step at which Wyrd Zero starts it, on chain, diamond, fan-out and independent graphs. The engine is tested as a module, but the running service does not call it yet. In a live run, GET can therefore show only pending or ready tasks, because no result reaches the log.

**Reference engine.** Wyrd Zero implements replay, runnable, validate and run in one file (ADR-0007). Its run function uses a virtual clock that jumps from one task finish time to the next. It is deterministic and has no failure model, which makes it a simple oracle for differential tests.

**Durable results.** Both workers publish results to a JetStream stream named WYRD_RESULTS and wait for an acknowledgement. Each message carries a Nats-Msg-Id built from the workflow, the task, the attempt and the event type. JetStream rejects a message whose id it has already seen within the stream's duplicate window [11], which Wyrd sets to two minutes. The orchestrator creates the stream and runs pending database migrations at start-up, but no orchestrator component consumes the stream yet.

### 3.4 Reproducibility

The README gives the commands to start Postgres and NATS (pnpm infra:up) and to run each service. The test commands, benchmark scripts, raw data, seeds and run counts are listed in Appendix A and in reports/final/results/methodology.md.

## 4. Contribution

**C1. A small, readable reference implementation.** Wyrd joins an append-only event store, NATS messaging, workers in two languages and a projection-based read path in a codebase that one person can read. All workflow state that the read path reports comes from one log. This addresses the small-system half of the gap in Section 2.5, where the reviewed systems are production platforms.

**C2. A reference engine used as a test oracle.** Wyrd Zero gives an exact, deterministic statement of what the engine should do. The real projection and gating code are tested against it on the same graphs, so the scheduling logic can be checked without Docker, Postgres or NATS. The same oracle is intended to check the full distributed system later, which links this part to the measurement half of the gap.

**C3. A measured and corrected critical-path implementation.** The project found and removed a per-step sort in Kahn's loop and then fixed a zero-duration bug that the first change introduced. Section 5 measures the effect on graphs of up to 100,000 tasks and two shapes.

**C4. A design finding about the research question.** Building the system showed that durable recovery and the live view depend on the same mechanism: the projection that folds the log into state. Without the projection, the system has neither recovery nor a live view. With it, both become reads of the same log. This supports the working idea that, at this scale, the two properties do not compete. However, it is an argument from the design, not a measured result.

These contributions advance practice in a small way, as a readable teaching example with an infrastructure-free test method. The planned harness for the four criteria was not delivered, so Wyrd does not yet measure durability and observability together.

## 5. Results

### 5.1 Methodology

The evaluation used unit tests in both languages, run locally and in GitHub Actions. It also used a controlled benchmark of three versions of the critical-path function and an in-process comparison of the TypeScript and Go task handlers.

All local measurements ran on a shared 2-vCPU cloud virtual machine (Intel Xeon, 2.30 GHz, about 8 GB of memory) with Node.js 22.23 and Go 1.24.7. The critical-path benchmark used the project's seeded layered-DAG generator, with a maximum fan-in of 3 and durations from 1 to 1,000 ms. Two shapes were tested: a *wide* shape with 10 very large layers and a *narrow* shape with about √V layers. Every version ran on the same graphs, checked by a hash of each graph. Graph generation was timed separately from the algorithm. Each cell had warm-up runs and then 15 timed runs, or 7 runs at 100,000 tasks, in a fresh Node.js process. The worker benchmark called each handler directly with the same inputs: hash with 1,000 and 100,000 rounds, and sleep with 10 ms. It ran sequentially and with 16 concurrent calls, plus 256 for sleep, for 5 trials each.

### 5.2 Test results

Table 2 summarizes the test results. On the current main branch (commit fb171ad), GitHub Actions run 48844018158 passed both CI jobs. The TypeScript job ran 262 tests with no failures, and the Go job passed vet, format and test checks. The same counts were reproduced locally at commit d5a24c4, which has the same file tree. At the midterm commit 5b34497, the 106 TypeScript tests that CI runs all passed.

Table 2. Test results by package (pass/fail; no tests were skipped).
| Package | Midterm, 5b34497 (local) | Final, main fb171ad (CI) |
|---|---|---|
| event-schemas | 29 / 0 | 29 / 0 |
| orchestrator | 44 / 0 | 150 / 0 |
| worker-node | 33 / 0 | 37 / 0 |
| wyrd-zero | excluded in CI (31 stub tests fail by design) | 31 / 0 |
| bench | not present | 13 / 0 |
| viewer | not present | 2 / 0 |
| TypeScript total | 106 / 0 | 262 / 0 |
| worker-go (go test) | 28 / 0 (local, stubbed NATS client) | job passed |

This is the first green CI run on main since August, because the CI workflow failed on every push to main from 24 August to 14 October. Every test uses mocks or fakes for Postgres and NATS, so the tests check components in isolation, not together over a real broker and database.

### 5.3 Critical-path performance

On wide graphs (Table 3, Figure 3), the old version grew much faster than the new ones. At 100,000 tasks, the median time fell from 13,651 ms at 615d92c to 312 ms at 5b34497, about 44 times faster. At 10,000 tasks, the gain was about 10 times. On narrow graphs the gain was smaller, at most about 2.3 times at 100,000 tasks.


Table 3. Median critical-path time in ms (V tasks, E edges).
| Shape | V | E | 615d92c (before) | 4721035 | 5b34497 (current) |
|---|---|---|---|---|---|
| Wide | 1,000 | 1,834 | 2.05 | 1.25 | 1.18 |
| Wide | 10,000 | 18,019 | 137.5 | 17.3 | 14.1 |
| Wide | 100,000 | 180,077 | 13,651 | 425 | 312 |
| Narrow | 1,000 | 1,974 | 1.27 | 0.58 | 0.69 |
| Narrow | 10,000 | 19,784 | 32.8 | 16.2 | 24.5 |
| Narrow | 100,000 | 199,504 | 1,146 | 500 | 509 |

![Figure 3. Median critical-path analysis time against graph size for three versions, on narrow (left) and wide (right) layered DAGs. Bars show the minimum and maximum. Both axes are logarithmic.](../results/charts/critical_path_scaling.png|6.5)

The shape explains the difference. The old version sorted the ready queue on every step, so its cost depended on how many tasks were ready at once. Wide graphs keep thousands of tasks in the queue, while narrow graphs keep about √V. On a log-log scale, the slope of the old version on wide graphs was 1.91, against 1.21 for the current version, measured from 1,000 to 100,000 tasks. The current slope is above 1.0, possibly because removing items from the front of a JavaScript array is not free, and a slope from three points on one machine does not prove a complexity class. The safe conclusion is that the change removed a per-step sort whose total cost grew roughly with V² on wide graphs. On narrow graphs, the current version was slower than 4721035 at 1,000 and 10,000 tasks (0.69 against 0.58 ms and 24.5 against 16.2 ms). The 5b34497 change only alters the end-node scan, and the cause of this gap was not investigated. In addition, a short compile job overlapped the start of the 100,000-task wide run of the old version, which adds some noise to that cell. At 100 tasks, all versions took 0.12 to 0.14 ms, so graph analysis will not limit experiments at 10 and 50 tasks.

### 5.4 Worker execution: TypeScript and Go

Figure 4 and Table 4 compare the two worker runtimes. On the CPU-bound hash task, Go had about twice the sequential throughput of TypeScript at 1,000 rounds and 2.4 times at 100,000 rounds. With 16 concurrent hash calls, TypeScript throughput did not increase, because Node.js runs the handler on one thread. Go can use both cores and reached 3.6 to 4.1 times the TypeScript throughput. On the I/O-bound sleep task, the two languages were close. Median latency stayed near the 10 ms target, and TypeScript throughput was 3% to 6% higher under concurrency.

![Figure 4. Handler-level comparison of the TypeScript and Go workers on hash (CPU-bound) and sleep (I/O-bound) tasks. Bars show the median, and black ticks show the 95th percentile.](../results/charts/worker_hash_sleep.png|4.9)

Table 4. Worker throughput in calls per second (median of 5 trials).
| Workload | Mode | TypeScript | Go | Go / TS |
|---|---|---|---|---|
| hash, 1,000 rounds | sequential | 2,043 | 4,058 | 2.0 |
| hash, 1,000 rounds | 16 concurrent | 2,038 | 7,340 | 3.6 |
| hash, 100,000 rounds | sequential | 18.5 | 44.7 | 2.4 |
| hash, 100,000 rounds | 16 concurrent | 17.0 | 69.3 | 4.1 |
| sleep, 10 ms | 16 concurrent | 1,569 | 1,529 | 0.97 |
| sleep, 10 ms | 256 concurrent | 24,978 | 23,587 | 0.94 |

These results partly support ADR-0003: CPU-bound tasks favor Go, but I/O-bound tasks show parity, not a TypeScript advantage. The results leave out NATS transport, JSON decoding and the event store. A mixed-pool, end-to-end benchmark was not possible, because gating is not yet in the live dispatch path (Section 5.5).

### 5.5 Results against the stated objectives

Table 5 compares the outcome with the midterm plan.

Table 5. Status of the midterm plan (rows from the midterm's Table 2).
| Objective | Status |
|---|---|
| Green CI on main; README and ADR-0006 corrected | Partly met: CI green (run 48844018158); README and ADR-0006 not updated |
| Wyrd Zero merged, 31 tests in CI | Met (apps/wyrd-zero) |
| Durable transport and migration runner | Partly met: results stream and runner exist; tasks still use core NATS |
| Every transition stored; GET from replay | Partly met: GET replays the log; only TaskCreated rows are written |
| Dependency gating at dispatch | Partly met: engine tested (src/engine), not called by src/index.ts |
| Crash recovery; core results; reproducible demo | Not met: no crash test, no measurement, containers untested |
| Benchmark harness | Partly met: simulated backend only (packages/bench) |
| Live graph page | Prototype on simulated events only (apps/viewer) |

For the research question, the parts that the four criteria depend on exist as tested modules, but the orchestrator does not yet read results back, write them to the log or gate dispatch on them. The running service therefore cannot rebuild state after a crash or show live progress, and the question remains open.

## 6. Conclusion

This project tested whether a student-scale system can give durable crash recovery and a live view of a running workflow at the same time. The approach was a small event-sourced engine with a Postgres event log, NATS routing, TypeScript and Go workers and a projection.

The engine modules pass all 262 TypeScript tests and the Go job in CI with mocked infrastructure, and the projection and gating logic match the Wyrd Zero oracle. Critical-path analysis became about 44 times faster on 100,000-task wide graphs, and zero-duration paths are now correct. Go handlers gave two to four times the TypeScript throughput on CPU-bound work and equal throughput on I/O-bound work. Building the system also showed that recovery and observability rest on one mechanism, the projection.

The work has several limitations. Task dispatch still uses core NATS, which gives at-most-once delivery, so a task can be lost without any error if its worker stops. No component consumes the results stream, so results never reach the event log, and GET /workflows/:id cannot show progress in a live run. Dependency gating is not wired into dispatch, and the containers are untested, with the Go image still needing a go.sum file. The live viewer replays simulated events. Every test uses mocks, and no experiment has measured the four criteria. The benchmarks ran on a shared two-core machine with a single generator, and the worker results leave out transport costs. The project also fell five to six weeks behind its plan, mainly because of long gaps in commits between mid-September and early November.

Future work follows directly from these limits. The first step is to start the results consumer and store each result with an idempotency key. Dispatch should then move into the gating engine on a durable task stream. After that, a test should kill the orchestrator during a run on real Postgres and NATS. The harness can then report the four criteria on 10- and 50-task graphs, and the viewer can be connected to the real event log.

The broader value of the work is a readable example of event-sourced orchestration with an infrastructure-free test oracle. If the remaining loop confirms the design finding, small teams and courses could get both recovery and observability from one log.

## References

::ref [1] M. Fowler, "Event Sourcing," martinfowler.com, Dec. 12, 2005. [Online]. Available: https://martinfowler.com/eaaDev/EventSourcing.html (accessed Dec. 11, 2026).
::ref [2] M. Kleppmann, *Designing Data-Intensive Applications*. Sebastopol, CA, USA: O'Reilly Media, 2017.
::ref [3] Temporal Technologies, Inc., "Events and Event History," *Temporal Documentation*. [Online]. Available: https://docs.temporal.io/workflow-execution/event (accessed Dec. 11, 2026).
::ref [4] Temporal Technologies, Inc., "Temporal Workflow Definition," *Temporal Documentation*. [Online]. Available: https://docs.temporal.io/workflow-definition (accessed Dec. 11, 2026).
::ref [5] The Apache Software Foundation, "Dags," *Apache Airflow Documentation*, v3.4.0. [Online]. Available: https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/dags.html (accessed Dec. 11, 2026).
::ref [6] P. Moritz *et al.*, "Ray: A distributed framework for emerging AI applications," in *Proc. 13th USENIX Symp. Operating Systems Design and Implementation (OSDI '18)*, Carlsbad, CA, USA, 2018, pp. 561–577.
::ref [7] J. E. Kelley, Jr. and M. R. Walker, "Critical-path planning and scheduling," in *Proc. Eastern Joint Computer Conf.*, 1959, pp. 160–173.
::ref [8] A. B. Kahn, "Topological sorting of large networks," *Commun. ACM*, vol. 5, no. 11, pp. 558–562, Nov. 1962, doi: 10.1145/368996.369025.
::ref [9] P. Helland, "Life beyond distributed transactions: an apostate's opinion," in *Proc. 3rd Biennial Conf. Innovative Data Systems Research (CIDR)*, Asilomar, CA, USA, 2007.
::ref [10] The NATS Authors, "Queue groups," *NATS Documentation*. [Online]. Available: https://docs.nats.io/learn/core-nats/queue-groups (accessed Dec. 11, 2026).
::ref [11] The NATS Authors, "JetStream API headers," *NATS Documentation*. [Online]. Available: https://docs.nats.io/reference/jetstream/api/headers (accessed Dec. 11, 2026).

## Appendix

### A. Repository and evidence

- Public repository: https://github.com/pranayakhadgi/Wyrd
- Code evaluated: main at commit fb171ad (merge of pull request #3, commits up to d5a24c4); the report files were added in the next commit.
- CI run on main, both jobs passing: https://github.com/pranayakhadgi/Wyrd/actions/runs/48844018158
- Evidence folder: https://github.com/pranayakhadgi/Wyrd/tree/main/reports/final (added with this report)
- facts.md: implementation inventory with file paths, line numbers and commit hashes.
- related.md: verified notes on each reference.
- results/tests/: raw test logs for 5b34497 and d5a24c4, plus summary.csv.
- results/benchmarks/: generator, drivers, cp-runs.csv, cp-summary.csv, cp-slopes.json and the worker benchmark code.
- results/logs/: hardware details, benchmark driver logs, worker results (JSONL) and the CI log of run 48844018158.
- results/charts/ and results/diagrams/: chart scripts, Mermaid sources and rendered figures.
- results/methodology.md: commands, versions, seeds, run counts and threats to validity.

Commit dates in this report use the author's local time. GitHub shows some merges one day later in UTC.

### B. Key commits

Table 6. Commits referred to in this report.
| Commit | Date | Change |
|---|---|---|
| 29318d7 | 25 Aug 2026 | Event store, critical-path analysis, POST /workflows |
| 615d92c | 3 Sep 2026 | Critical-path corrections (version with the sort inside Kahn's loop) |
| 4721035 | 4 Sep 2026 | Sort moved out of Kahn's loop |
| a287772, 3c5c1ad | 9–10 Sep 2026 | Task specification, handlers, queue-group routing |
| 1d0b975 (PR #1) | 12 Sep 2026 | Workers publish outcomes to wyrd.results |
| c5e52e0, 58656f8 (PR #2) | 13 Oct 2026 | Graceful shutdown and readiness probes |
| 5b34497 | 10 Nov 2026 | Zero-duration critical-path fix |
| c791587, 756886a, 4cdd02b, 9adef9b | 13 Nov 2026 | Wyrd Zero, projection, GET /workflows/:id, gating engine |
| c87f27d, fab7982, 81c89e6, 14b5769 | 13 Nov 2026 | JetStream results stream, worker acknowledgements, migration runner |
| fb171ad (PR #3) | 11 Dec 2026 | Merge of the final-phase work into main |

### C. Test and benchmark commands

- TypeScript tests: CI=1 pnpm test (pnpm 11.22, Node.js 22.23).
- Go tests: go mod tidy, then go vet ./... and go test ./... in apps/worker-go. In the local run, the Go module proxy was not reachable, so the NATS client was replaced by a compile-only stub. This was valid because the Go tests use fakes. The unmodified Go job passed in CI.
- Critical-path benchmark: node run-cp.mjs in results/benchmarks/ (seed 486 + V, maximum fan-in 3, 5/5/3/2 warm-ups and 15/15/15/7 timed runs for V = 100/1,000/10,000/100,000).
- Worker benchmark: node bench-node.mjs and the Go program in results/benchmarks/workers/, with inputs from configs.json.

### D. Narrow-graph and small-graph measurements

Table 7. Median critical-path time at V = 100 (ms).
| Shape | E | 615d92c | 4721035 | 5b34497 |
|---|---|---|---|---|
| Wide | 185 | 0.137 | 0.114 | 0.118 |
| Narrow | 185 | 0.141 | 0.117 | 0.119 |

At V = 100 both shapes have 10 layers and the same edge count, so the two rows are repeated measurements of equivalent graphs.

The full table, with the first and third quartiles, the minimum and the maximum, is in results/benchmarks/cp-summary.csv.
