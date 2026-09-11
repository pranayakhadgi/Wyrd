// Mirror of packages/event-schemas/src/__tests__/subjects.test.ts.
//
// The literals below are duplicated from the TypeScript contract on purpose. If
// the two drift, nothing fails at runtime: a worker on a subject nobody
// publishes to just sits idle, and a worker in the wrong queue group quietly
// double-executes tasks. Pinning the strings on both sides makes drift a test
// failure instead of a mystery.
package main

import "testing"

func TestTaskSubject(t *testing.T) {
	cases := map[string]string{
		"node": "wyrd.tasks.node",
		"go":   "wyrd.tasks.go",
		"any":  "wyrd.tasks.any",
	}
	for hint, want := range cases {
		if got := taskSubject(hint); got != want {
			t.Errorf("taskSubject(%q) = %q, want %q", hint, got, want)
		}
	}
}

func TestTaskQueueGroup(t *testing.T) {
	cases := map[string]string{
		"node": "wyrd.workers.node",
		"go":   "wyrd.workers.go",
		"any":  "wyrd.workers.any",
	}
	for hint, want := range cases {
		if got := taskQueueGroup(hint); got != want {
			t.Errorf("taskQueueGroup(%q) = %q, want %q", hint, got, want)
		}
	}
}

// This worker must serve its own pool and the shared "any" pool, and must not
// subscribe to worker-node's pool — doing so would execute tasks explicitly
// pinned to the other runtime.
func TestSubscribedHints(t *testing.T) {
	want := []string{"go", "any"}
	got := subscribedHints()

	if len(got) != len(want) {
		t.Fatalf("subscribedHints() = %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("subscribedHints()[%d] = %q, want %q", i, got[i], want[i])
		}
	}
	for _, hint := range got {
		if hint == "node" {
			t.Error("worker-go must not subscribe to the node pool")
		}
	}
}

func TestSubjectRootsAreDistinct(t *testing.T) {
	if tasksSubjectRoot != "wyrd.tasks" {
		t.Errorf("tasksSubjectRoot = %q, want %q", tasksSubjectRoot, "wyrd.tasks")
	}
	if resultsSubject != "wyrd.results" {
		t.Errorf("resultsSubject = %q, want %q", resultsSubject, "wyrd.results")
	}
	if workerRuntime != "go" {
		t.Errorf("workerRuntime = %q, want %q", workerRuntime, "go")
	}
}
