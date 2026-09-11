// The NATS transport contract, mirrored from packages/event-schemas/src/subjects.ts.
//
// These strings have to match the TypeScript side exactly. A typo here does not
// fail loudly — the worker simply subscribes to a subject nobody publishes to
// and sits idle forever, or joins the wrong queue group and starts executing
// tasks another worker is already running. subjects_test.go pins the strings so
// a drift is a test failure rather than a silent one.
//
// Why one subject per pool, and why queue groups: every worker used to
// subscribe to a single `wyrd.tasks` with no queue group, and core NATS fans a
// subject out to all interested subscribers. So every worker received every
// task. Invisible while workers only logged; once tasks carried real work
// (ADR-0008) it meant each task was executed once per running worker.
package main

import "fmt"

// tasksSubjectRoot is the root of the task subject space. Never published to
// directly.
const tasksSubjectRoot = "wyrd.tasks"

// resultsSubject is where workers publish task outcomes. Nothing consumes it yet.
const resultsSubject = "wyrd.results"

// workerRuntime identifies this binary's pool. Tasks with workerHint "go" are
// pinned here; "any" is shared with worker-node.
const workerRuntime = "go"

// taskSubject returns the subject a task with this hint is published to.
func taskSubject(hint string) string {
	return fmt.Sprintf("%s.%s", tasksSubjectRoot, hint)
}

// taskQueueGroup returns the queue group to join when subscribing to
// taskSubject(hint).
//
// Pool-specific groups ("node", "go") load-balance across replicas of one
// runtime. The shared "any" group deliberately spans both runtimes, so an
// unpinned task goes to whichever worker is free rather than to both.
func taskQueueGroup(hint string) string {
	return fmt.Sprintf("wyrd.workers.%s", hint)
}

// subscribedHints lists every hint this worker serves: its own pool, plus the
// shared "any" pool.
func subscribedHints() []string {
	return []string{workerRuntime, "any"}
}
