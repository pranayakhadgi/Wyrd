// Mirror of apps/worker-node/src/__tests__/results.test.ts.
//
// What matters about a result event is not its Go struct but the JSON that
// leaves the process: the orchestrator will parse events from both workers with
// one Zod schema, so a field named differently here than in
// packages/event-schemas fails in another process, in another language, at
// runtime. These tests pin the marshalled keys and values so that drift is a
// test failure instead.
package main

import (
	"encoding/json"
	"errors"
	"regexp"
	"testing"
	"time"
)

var (
	testRef      = taskRef{workflowID: "wf-001", taskID: "task-001"}
	testIdentity = workerIdentity{workerID: "worker-go-1", workerType: "go"}
)

// capturingTransport stands in for *nats.Conn so these tests need no broker.
type capturingTransport struct {
	subjects []string
	payloads [][]byte
	msgIDs   []string
	err      error
	failN    int // fail the first failN calls with err
	calls    int
}

func (c *capturingTransport) Publish(subject string, data []byte, msgID string) error {
	c.calls++
	if c.err != nil && (c.failN == 0 || c.calls <= c.failN) {
		return c.err
	}
	c.subjects = append(c.subjects, subject)
	c.payloads = append(c.payloads, data)
	c.msgIDs = append(c.msgIDs, msgID)
	return nil
}

// noSleep shortens the retry loop for the duration of a test.
func noSleep(t *testing.T) {
	t.Helper()
	prev := retrySleep
	retrySleep = func(time.Duration) {}
	t.Cleanup(func() { retrySleep = prev })
}

// decode unmarshals a captured payload into a generic map, which is the closest
// Go equivalent of what the TypeScript consumer actually sees.
func decode(t *testing.T, payload []byte) map[string]any {
	t.Helper()
	var got map[string]any
	if err := json.Unmarshal(payload, &got); err != nil {
		t.Fatalf("published payload is not valid JSON: %v", err)
	}
	return got
}

// marshalled round-trips an event the same way publishResult does.
func marshalled(t *testing.T, event resultEvent) map[string]any {
	t.Helper()
	payload, err := json.Marshal(event)
	if err != nil {
		t.Fatalf("could not marshal %s: %v", event.eventType(), err)
	}
	return decode(t, payload)
}

func TestTaskStartedEventJSON(t *testing.T) {
	got := marshalled(t, newTaskStarted(testRef, testIdentity))

	want := map[string]any{
		"type":       "TaskStartedEvent",
		"workflowId": "wf-001",
		"taskId":     "task-001",
		"workerId":   "worker-go-1",
		"workerType": "go",
	}
	for key, expected := range want {
		if got[key] != expected {
			t.Errorf("%s = %v, want %v", key, got[key], expected)
		}
	}

	if _, ok := got["occurredAt"]; !ok {
		t.Error("occurredAt is missing — the schema requires it")
	}
}

func TestTaskCompletedEventJSON(t *testing.T) {
	result := json.RawMessage(`{"digest":"abc123"}`)
	got := marshalled(t, newTaskCompleted(testRef, testIdentity, 1500, result))

	if got["type"] != "TaskCompletedEvent" {
		t.Errorf("type = %v, want TaskCompletedEvent", got["type"])
	}
	// JSON numbers decode to float64; the schema wants an integer, and 1500
	// must survive the trip as 1500 rather than as a string.
	if got["durationMs"] != float64(1500) {
		t.Errorf("durationMs = %v (%T), want 1500", got["durationMs"], got["durationMs"])
	}

	nested, ok := got["result"].(map[string]any)
	if !ok {
		t.Fatalf("result = %v (%T), want an object", got["result"], got["result"])
	}
	if nested["digest"] != "abc123" {
		t.Errorf("result.digest = %v, want abc123", nested["digest"])
	}
}

// `result` is optional in the schema and plenty of handlers return nothing
// worth reporting, so a completion with no payload must still be publishable.
func TestTaskCompletedEventOmitsEmptyResult(t *testing.T) {
	got := marshalled(t, newTaskCompleted(testRef, testIdentity, 5, nil))

	if _, present := got["result"]; present {
		t.Errorf("result should be omitted when there is none, got %v", got["result"])
	}
}

func TestTaskFailedEventJSON(t *testing.T) {
	got := marshalled(t, newTaskFailed(testRef, testIdentity, "handler exploded"))

	if got["type"] != "TaskFailedEvent" {
		t.Errorf("type = %v, want TaskFailedEvent", got["type"])
	}
	if got["errorMessage"] != "handler exploded" {
		t.Errorf("errorMessage = %v, want \"handler exploded\"", got["errorMessage"])
	}
	// Carried explicitly rather than omitted: the consumer should read the
	// field, not infer zero from its absence.
	if got["retryCount"] != float64(0) {
		t.Errorf("retryCount = %v, want 0", got["retryCount"])
	}
}

// The TypeScript worker stamps Date.toISOString(). Matching it byte for byte
// means timestamps from the two pools sort and read identically in the log.
func TestOccurredAtMatchesJavaScriptISOFormat(t *testing.T) {
	stamp := occurredAt()

	pattern := regexp.MustCompile(`^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z$`)
	if !pattern.MatchString(stamp) {
		t.Errorf("occurredAt() = %q, want an ISO-8601 UTC instant with milliseconds", stamp)
	}
	if _, err := time.Parse(time.RFC3339, stamp); err != nil {
		t.Errorf("occurredAt() = %q, which does not parse as RFC3339: %v", stamp, err)
	}
}

// The schema rejects a negative duration. A clock that steps backwards mid-task
// must not be able to produce an event the orchestrator will refuse.
func TestNewTaskCompletedFloorsNegativeDuration(t *testing.T) {
	if got := newTaskCompleted(testRef, testIdentity, -1, nil).DurationMs; got != 0 {
		t.Errorf("durationMs = %d, want 0", got)
	}
}

func TestPublishResultUsesResultsSubject(t *testing.T) {
	transport := &capturingTransport{}

	publishResult(transport, newTaskStarted(testRef, testIdentity))

	if len(transport.subjects) != 1 {
		t.Fatalf("published %d messages, want 1", len(transport.subjects))
	}
	if transport.subjects[0] != resultsSubject {
		t.Errorf("published to %q, want %q", transport.subjects[0], resultsSubject)
	}
}

// The task already ran by the time we publish. Losing the report is bad;
// crashing the subscription and losing every task after it is worse.
func TestPublishResultSurvivesTransportError(t *testing.T) {
	noSleep(t)
	transport := &capturingTransport{err: errors.New("connection closed")}

	publishResult(transport, newTaskFailed(testRef, testIdentity, "whatever"))

	if want := len(publishRetryDelays) + 1; transport.calls != want {
		t.Errorf("made %d attempts, want %d", transport.calls, want)
	}
}

// Mirrors worker-node: a stream that is not there yet (orchestrator still
// starting) is retried, not treated as a lost result.
func TestPublishResultRetriesThenSucceeds(t *testing.T) {
	noSleep(t)
	transport := &capturingTransport{err: errors.New("no responders"), failN: 2}

	publishResult(transport, newTaskStarted(testRef, testIdentity))

	if transport.calls != 3 || len(transport.payloads) != 1 {
		t.Fatalf("calls=%d stored=%d, want 3 calls and 1 stored", transport.calls, len(transport.payloads))
	}
}

// The msg id must be byte-identical to worker-node's resultMsgId, or the
// server's duplicate window treats the two runtimes' retries differently.
func TestPublishResultSetsMsgID(t *testing.T) {
	transport := &capturingTransport{}

	publishResult(transport, newTaskStarted(testRef, testIdentity))
	publishResult(transport, newTaskCompleted(testRef, testIdentity, 1, nil))

	want := []string{"wf-001.task-001.1.TaskStartedEvent", "wf-001.task-001.1.TaskCompletedEvent"}
	for i, id := range want {
		if transport.msgIDs[i] != id {
			t.Errorf("msgID[%d] = %q, want %q", i, transport.msgIDs[i], id)
		}
	}
}

// ── handleTask ───────────────────────────────────────────────────────────────
//
// The property worth protecting is that every path out of handleTask reports
// exactly one terminal event. A task the orchestrator never hears about looks
// identical to one still running, and would block its dependents forever once
// gating exists.

// types lists the "type" field of everything the transport captured, in order.
func (c *capturingTransport) types(t *testing.T) []string {
	t.Helper()
	var got []string
	for _, payload := range c.payloads {
		got = append(got, decode(t, payload)["type"].(string))
	}
	return got
}

func assertTypes(t *testing.T, transport *capturingTransport, want ...string) {
	t.Helper()
	got := transport.types(t)
	if len(got) != len(want) {
		t.Fatalf("published %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("event %d = %q, want %q", i, got[i], want[i])
		}
	}
}

func TestHandleTaskPublishesStartedThenCompleted(t *testing.T) {
	transport := &capturingTransport{}
	payload := TaskPayload{
		Type:       "TaskCreatedEvent",
		WorkflowID: "wf-001",
		TaskID:     "task-001",
		Name:       "echo something",
		Spec:       &TaskSpec{Kind: "echo", Input: json.RawMessage(`{"message":"hi"}`)},
	}

	handleTask(payload, transport, testIdentity)

	assertTypes(t, transport, "TaskStartedEvent", "TaskCompletedEvent")
}

func TestHandleTaskPublishesFailureForUnknownKind(t *testing.T) {
	transport := &capturingTransport{}
	payload := TaskPayload{
		Type:       "TaskCreatedEvent",
		WorkflowID: "wf-001",
		TaskID:     "task-001",
		Name:       "nonsense",
		Spec:       &TaskSpec{Kind: "definitely-not-a-handler"},
	}

	handleTask(payload, transport, testIdentity)

	assertTypes(t, transport, "TaskStartedEvent", "TaskFailedEvent")
}

// A task with no spec never starts, so it reports a failure and nothing else —
// claiming it started would put work in the log that no worker performed.
func TestHandleTaskPublishesOnlyFailureWhenSpecMissing(t *testing.T) {
	transport := &capturingTransport{}
	payload := TaskPayload{
		Type:       "TaskCreatedEvent",
		WorkflowID: "wf-001",
		TaskID:     "task-001",
		Name:       "specless",
	}

	handleTask(payload, transport, testIdentity)

	assertTypes(t, transport, "TaskFailedEvent")
}
