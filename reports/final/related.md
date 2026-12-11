# Related work research notes (Wyrd, CS486 final report)

Access date for all URLs: 2026-12-11. Notes only, not report prose.
Rule: Wyrd is a student prototype. Make no performance, scale, or feature-parity claim against any source below.
Claims about each system are limited to what the fetched page said (quoted or paraphrased). Anything not seen is marked "not verified".

Chosen set: [1] Temporal docs, [2] Airflow docs, [3] Ray (OSDI 2018), [4] Kelley and Walker (CPM, 1959), [5] Fowler (event sourcing).
Backups (midterm already cited): [6] Helland (CIDR 2007), [7] Kleppmann (book).

---

## [1] Temporal: Events and Event History (and Workflow Definition) [official documentation]
- Bibliographic: Temporal Technologies, Inc. (corporate author; no personal authors listed), "Events and Event History," and "Temporal Workflow Definition," Temporal Documentation, web pages, no print date. Version/date of page not stated; retrieved 2026-12-11.
- IEEE: [1] Temporal Technologies, Inc., "Events and Event History," *Temporal Documentation*. [Online]. Available: https://docs.temporal.io/workflow-execution/event (accessed Dec. 11, 2026). Also: "Temporal Workflow Definition," *Temporal Documentation*. [Online]. Available: https://docs.temporal.io/workflow-definition (accessed Dec. 11, 2026).
- URLs: https://docs.temporal.io/workflow-execution/event ; https://docs.temporal.io/workflow-definition. Verified via WebFetch (page titles "Events and Event History | Temporal Documentation" and "Temporal Workflow Definition | Temporal Documentation").
- What it does (per fetched pages):
  - Event History is "An append-only log of Events for your application."
  - It "is durably persisted by the Temporal Service, so your application state survives crashes or failures," and lets a Workflow Execution "recover from a crash and continue making progress."
  - Workflow code must be deterministic. On replay, "the Commands that are emitted are compared with the existing Event History"; a mismatch gives a non-deterministic error.
  - Also serves as an audit log for debugging.
- Strengths:
  - Closest production analogue of "append-only history gives crash recovery."
  - Recovery by replay is a clear, documented mechanism.
- Limitations / scope:
  - Imposes deterministic-workflow constraint on user code.
  - Full server architecture, guarantees, and delivery semantics were not on the fetched pages (not verified here).
- Similar to Wyrd:
  - Append-only event record per workflow is the source of truth for recovery.
  - Events are durable in a database, so a crash does not lose recorded state.
  - History doubles as an audit/debug record.
- Differs:
  - Temporal recovers by re-running workflow code against history (replay); Wyrd's plan is to fold the event log into workflow state with a projection (state, not code, is rebuilt).
  - Wyrd takes a declared task DAG over REST; Temporal workflows are code.
  - Wyrd pushed code is core NATS at-most-once; Temporal's delivery semantics not verified here, so do not compare.
  - Wyrd has no determinism requirement because it does not replay user code.
- Fair comparison: shared design idea (durable append-only history as recovery basis); difference in recovery mechanism (projection vs code replay).
- Misleading: any claim about reliability, throughput, maturity, or "Wyrd is simpler/better than Temporal." Wyrd's unpushed JetStream/projection work must not be described as implemented if not pushed.

---

## [2] Apache Airflow: Dags (core concepts) [official documentation]
- Bibliographic: The Apache Software Foundation (organization; no personal authors listed), "Dags," *Apache Airflow Documentation*, version 3.4.0 as shown on the fetched page (stable docs), web page, no print date.
- IEEE: [2] The Apache Software Foundation, "Dags," *Apache Airflow Documentation*, v3.4.0. [Online]. Available: https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/dags.html (accessed Dec. 11, 2026).
- URL: https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/dags.html. Verified via WebFetch (title "Dags — Airflow 3.4.0 Documentation"). Note: "stable" URL changes with release; cite version.
- What it does (per fetched page):
  - "A Dag is a model that encapsulates everything needed to execute a workflow."
  - Scheduler schedules task instances; dags can be paused; dag metadata stored in a metadata database (page mentions the scheduler stores the Dag in the database and that metadata can be deleted).
  - Task instance states exist (page named only "removed").
- Strengths: mainstream DAG workflow orchestrator; shows DAG-as-unit-of-work model and scheduled execution with persisted metadata.
- Limitations / scope:
  - The fetched page did not describe event sourcing, delivery semantics, or critical-path computation. Do not claim Airflow lacks or has these; not verified.
  - Airflow is aimed at scheduled/batch pipelines (general knowledge, not from fetched page; verify before stating).
- Similar to Wyrd: workflow = DAG of tasks with dependencies; central component validates/schedules tasks; state persisted in a database.
- Differs:
  - Wyrd stores state as an append-only event log (one event per task) rather than mutable state rows. Airflow storage design beyond "metadata database" not verified here.
  - Wyrd dispatches over NATS subjects/queue groups; Airflow executor model not covered by the fetched page.
  - Wyrd accepts DAG over REST at runtime; Airflow DAGs are defined as code (the page says a Dag is a "model"; the code-definition detail is not quoted from the page).
- Fair comparison: both model workflows as DAGs with a scheduler and persistent store; differing storage model (event log vs metadata DB).
- Misleading: feature-count comparisons, scale/throughput comparisons, or implying Wyrd replaces Airflow.

---

## [3] Ray: A Distributed Framework for Emerging AI Applications [academic publication]
- Bibliographic: P. Moritz, R. Nishihara, S. Wang, A. Tumanov, R. Liaw, E. Liang, M. Elibol, Z. Yang, W. Paul, M. I. Jordan, I. Stoica, "Ray: A Distributed Framework for Emerging AI Applications," in *Proc. 13th USENIX Symp. Operating Systems Design and Implementation (OSDI '18)*, Carlsbad, CA, USA, Oct. 2018 (year 2018 verified; month not seen on page, check before use), pp. 561-577. USENIX Association.
- IEEE: [3] P. Moritz *et al.*, "Ray: A distributed framework for emerging AI applications," in *Proc. 13th USENIX Symp. Operating Systems Design and Implementation (OSDI '18)*, Carlsbad, CA, USA, 2018, pp. 561-577.
- URL: https://www.usenix.org/conference/osdi18/presentation/moritz. Verified via WebFetch (authors, title, venue, pages, abstract). No DOI seen; none given.
- What it does (per abstract): one interface for task-parallel and actor-based computation on a single dynamic execution engine; distributed scheduler plus distributed, fault-tolerant store for system control state; authors report >1.8 million tasks/second.
- Strengths: peer-reviewed; dynamic task-graph execution; fault-tolerant control state store.
- Limitations / scope: aimed at AI/RL workloads with fine-grained tasks; internals beyond the abstract (lineage, re-execution details) not fetched here, so not described.
- Similar to Wyrd: tasks form a graph and run on distributed workers pulled from a scheduler; control state is kept in a store separate from workers.
- Differs: Ray targets millions of short tasks/s with distributed scheduler; Wyrd has one orchestrator and Postgres, workers via NATS queue groups. Wyrd's store is an event log.
- Fair comparison: placing Wyrd in the family of task-graph executors where control state is stored durably apart from workers.
- Misleading: any scale or latency comparison (Ray figure is the authors' reported result, different hardware/goal); implying Wyrd handles AI workloads.

---

## [4] Kelley and Walker, "Critical-Path Planning and Scheduling" (CPM) [academic publication]
- Bibliographic: J. E. Kelley, Jr. and M. R. Walker, "Critical-Path Planning and Scheduling," in *Proc. Eastern Joint Computer Conf.*, 1959, pp. 160-173. (Printed running heads spell the name "Kelly"; the proceedings are credited to the Computer History Museum collection; publisher not printed in the copy.)
- IEEE: [4] J. E. Kelley, Jr. and M. R. Walker, "Critical-path planning and scheduling," in *Proc. Eastern Joint Computer Conf.*, 1959, pp. 160-173.
- URL: https://mosaicprojects.com.au/PDF/PM-History_Critical_Path_Planning_&_Scheduling_Kelley_and_Walker_1959.pdf. Verified via WebFetch of the PDF (title, authors, conference, 1959, pp. 160-173). Also seen in search results: archive.org and DTIC copies (not fetched).
- DOI: NOT VERIFIED. I tried https://doi.org/10.1145/1460299.1460318 (from memory); the fetch was blocked (robots_disallowed) and a search for it did not confirm it. Do not put a DOI in the report unless confirmed. The PDF shows no DOI.
- Related but separate: a search hit "Critical-Path Planning and Scheduling: Mathematical Basis" at https://pubsonline.informs.org/doi/fpi/10.1287/opre.9.3.296 (Operations Research 9(3), seen in search results only; author/year/pages not verified). Do not cite without fetching.
- What it does: introduces critical-path scheduling of project activities (title and conference verified; detailed content not extracted in this session, so the technical description rests on the title only).
- Strengths: the original CPM source; supports citing "critical path" as a established concept.
- Limitations / scope: 1959 project-management context (not computing workflows); does not give Kahn's algorithm. Kahn's algorithm source (A. B. Kahn, 1962) was NOT researched here; if the report cites it, verify separately.
- Similar to Wyrd: critical path as the longest path through a dependency network.
- Differs: Wyrd computes it via topological order (Kahn) over software tasks; CPM paper is about planning with activity durations for projects.
- Fair: "Wyrd applies the standard critical-path idea to task DAGs." Misleading: claiming Wyrd extends or improves CPM, or that the paper describes the topological-order method.

---

## [5] Fowler, "Event Sourcing" [official documentation / article; closest category: web article (not a book or journal)]
- Bibliographic: M. Fowler, "Event Sourcing," martinfowler.com (EAA Dev), 12 Dec. 2005.
- IEEE: [5] M. Fowler, "Event Sourcing," martinfowler.com, Dec. 12, 2005. [Online]. Available: https://martinfowler.com/eaaDev/EventSourcing.html (accessed Dec. 11, 2026).
- URL: https://martinfowler.com/eaaDev/EventSourcing.html. Verified via WebFetch (title, author, date 12 December 2005, quote).
- Label note: assignment gives only three labels; this is a web article. Use [official documentation]-style web source label or decide when writing.
- What it does: defines event sourcing: "Event Sourcing ensures that all changes to application state are stored as a sequence of events."
- Strengths: concise standard definition, already cited at midterm.
- Limitations / scope: general pattern description; not a system and no benchmark. Page content beyond the quote not extracted here.
- Similar to Wyrd: state changes recorded as events in an append-only table.
- Differs: Wyrd records one event per task; whether current state is derived from the log depends on unpushed projection work.
- Fair: Wyrd uses the event sourcing pattern at small scale. Misleading: calling the pushed code a full event-sourced system if state is not yet folded from the log.

---

## [6] Backup: Helland, "Life beyond Distributed Transactions: an Apostate's Opinion" [academic publication]
- Bibliographic: P. Helland (Amazon.com), "Life beyond distributed transactions: an apostate's opinion," in *Proc. 3rd Biennial Conf. Innovative Data Systems Research (CIDR)*, Asilomar, CA, USA, 2007. Page numbers not verified; omitted.
- IEEE: [6] P. Helland, "Life beyond distributed transactions: an apostate's opinion," in *Proc. 3rd Biennial Conf. Innovative Data Systems Research (CIDR)*, Asilomar, CA, USA, 2007.
- URL: https://ics.uci.edu/~cs223/papers/cidr07p15 . Verified via WebFetch (title, author, venue, year, abstract). No DOI.
- What it does: argues large scalable apps avoid distributed transactions; describes entities and messaging; assumes at-least-once messaging, recipients must handle redundant messages (idempotence).
- Strengths: grounds idempotent handling under redelivery.
- Limitations: conceptual, not a workflow engine.
- Similar to Wyrd: message-driven tasks; idempotence matters if delivery is retried (relevant once JetStream/redelivery is added).
- Differs: pushed Wyrd uses at-most-once core NATS, i.e. loss not duplication; idempotence is not yet the issue there.
- Fair: motivates idempotent workers if at-least-once delivery is adopted. Misleading: saying Wyrd implements Helland's entity/idempotence design.

---

## [7] Backup: Kleppmann, Designing Data-Intensive Applications [book]
- Bibliographic: M. Kleppmann, *Designing Data-Intensive Applications*. Sebastopol, CA, USA: O'Reilly Media, 2017 (O'Reilly page: March 2017, 616 pages, ISBN 9781491903063). Edition not stated on the page; the listing suggests first edition but not confirmed. Place (Sebastopol, CA) is from general knowledge, not seen on the page; verify before using.
- IEEE: [7] M. Kleppmann, *Designing Data-Intensive Applications*. O'Reilly Media, 2017.
- URL: https://www.oreilly.com/library/view/designing-data-intensive-applications/9781491903063/ . Verified via WebFetch (author, title, publisher, March 2017, 616 pages, ISBN).
- What it does / strengths / similar: chapter content (logs vs derived views) NOT verified this session beyond bibliographic data; midterm already uses it for that point. Do not add chapter or page numbers without checking the book.
- Limits: general textbook, not a workflow engine.
- Fair: background on log as source of truth, derived views. Misleading: pinning claims to specific pages unverified.

---

## Open items
- CPM DOI unverified; use the PDF URL or confirm the ACM DOI.
- Kahn's algorithm (1962) not researched.
- Temporal, Airflow pages are unversioned/undated web docs; cite access date.
- Fowler label does not fit the three labels exactly.
