// The outbound half of the loop — building and publishing task outcomes.
//
// Mirror of apps/worker-node/src/results.ts. The struct tags below are the
// contract: they have to match the Zod schemas in packages/event-schemas
// exactly, because the orchestrator will parse both workers' events with the
// same parser. A renamed field does not fail here, it fails in a different
// process in a different language — which is why results_test.go pins the
// marshalled JSON rather than the Go struct.
//
// Nothing consumes `wyrd.results` yet. Publishing to a subject with no
// subscriber is a no-op under core NATS, which is fine: the projection that
// folds these events back into workflow state cannot be written against events
// nobody emits, so this side has to exist first.
package main

import (
	"encoding/json"
	"log"
	"time"
)

// isoMillis matches JavaScript's Date.toISOString() — UTC, exactly three
// fractional digits, "Z" suffix. Go's RFC3339Nano would also satisfy the
// schema, but matching the TypeScript worker's format byte for byte means
// timestamps from the two pools sort and read identically in the event log.
const isoMillis = "2006-01-02T15:04:05.000Z07:00"

// workerIdentity is stamped onto every result event this process emits.
type workerIdentity struct {
	workerID   string
	workerType string
}

// taskRef identifies the task a result refers to.
type taskRef struct {
	workflowID string
	taskID     string
}

// resultEvent is any event this worker publishes to wyrd.results. The method
// exists so publishResult can name the event in its log line without
// re-marshalling it.
type resultEvent interface {
	eventType() string
}

// taskStartedEvent is emitted when this worker claims a task, before the
// handler runs. Mirrors TaskStartedEventSchema.
type taskStartedEvent struct {
	Type       string `json:"type"`
	OccurredAt string `json:"occurredAt"`
	WorkflowID string `json:"workflowId"`
	TaskID     string `json:"taskId"`
	WorkerID   string `json:"workerId"`
	WorkerType string `json:"workerType"`
}

func (e taskStartedEvent) eventType() string { return e.Type }

// taskCompletedEvent is emitted when a handler returned normally. Mirrors
// TaskCompletedEventSchema.
type taskCompletedEvent struct {
	Type       string          `json:"type"`
	OccurredAt string          `json:"occurredAt"`
	WorkflowID string          `json:"workflowId"`
	TaskID     string          `json:"taskId"`
	WorkerID   string          `json:"workerId"`
	DurationMs int64           `json:"durationMs"`
	Result     json.RawMessage `json:"result,omitempty"`
}

func (e taskCompletedEvent) eventType() string { return e.Type }

// taskFailedEvent is emitted when a task cannot be completed: the handler
// returned an error, or the task was unexecutable in the first place. Mirrors
// TaskFailedEventSchema.
type taskFailedEvent struct {
	Type         string `json:"type"`
	OccurredAt   string `json:"occurredAt"`
	WorkflowID   string `json:"workflowId"`
	TaskID       string `json:"taskId"`
	WorkerID     string `json:"workerId"`
	ErrorMessage string `json:"errorMessage"`
	RetryCount   int    `json:"retryCount"`
}

func (e taskFailedEvent) eventType() string { return e.Type }

// occurredAt is the wall-clock time the worker observed, not the time the
// orchestrator receives. The event records when the work happened; the log
// records when it was heard about.
func occurredAt() string {
	return time.Now().UTC().Format(isoMillis)
}

func newTaskStarted(ref taskRef, id workerIdentity) taskStartedEvent {
	return taskStartedEvent{
		Type:       "TaskStartedEvent",
		OccurredAt: occurredAt(),
		WorkflowID: ref.workflowID,
		TaskID:     ref.taskID,
		WorkerID:   id.workerID,
		WorkerType: id.workerType,
	}
}

// newTaskCompleted floors durationMs at zero: the schema rejects a negative
// duration, and a clock that steps backwards mid-task must not be able to
// produce an event the orchestrator will refuse.
func newTaskCompleted(ref taskRef, id workerIdentity, durationMs int64, result json.RawMessage) taskCompletedEvent {
	if durationMs < 0 {
		durationMs = 0
	}
	return taskCompletedEvent{
		Type:       "TaskCompletedEvent",
		OccurredAt: occurredAt(),
		WorkflowID: ref.workflowID,
		TaskID:     ref.taskID,
		WorkerID:   id.workerID,
		DurationMs: durationMs,
		Result:     result,
	}
}

// newTaskFailed carries retryCount explicitly even though it is always 0 until
// retries exist, so the consumer reads the field rather than inferring its
// absence.
func newTaskFailed(ref taskRef, id workerIdentity, errorMessage string) taskFailedEvent {
	return taskFailedEvent{
		Type:         "TaskFailedEvent",
		OccurredAt:   occurredAt(),
		WorkflowID:   ref.workflowID,
		TaskID:       ref.taskID,
		WorkerID:     id.workerID,
		ErrorMessage: errorMessage,
		RetryCount:   0,
	}
}

// resultTransport is the slice of *nats.Conn this file needs, so tests can
// supply a fake without a broker.
type resultTransport interface {
	Publish(subject string, data []byte) error
}

// publishResult sends one result event and never fails the caller.
//
// The task already ran by the time this is called: losing the report of it is a
// real loss — under core NATS the event is simply gone — but refusing every
// task that follows would be a larger one. Durable delivery is what fixes the
// loss; not crashing is what keeps the worker useful until then.
func publishResult(pub resultTransport, event resultEvent) {
	label := event.eventType()

	payload, err := json.Marshal(event)
	if err != nil {
		log.Printf("[worker-go] could not encode %s — %v", label, err)
		return
	}

	if err := pub.Publish(resultsSubject, payload); err != nil {
		log.Printf("[worker-go] failed to publish %s — %v", label, err)
	}
}
