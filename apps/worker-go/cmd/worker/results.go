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
	"fmt"
	"log"
	"time"

	"github.com/nats-io/nats.go"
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
	ids() (workflowID, taskID string)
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

func (e taskStartedEvent) eventType() string     { return e.Type }
func (e taskStartedEvent) ids() (string, string) { return e.WorkflowID, e.TaskID }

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

func (e taskCompletedEvent) eventType() string     { return e.Type }
func (e taskCompletedEvent) ids() (string, string) { return e.WorkflowID, e.TaskID }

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

func (e taskFailedEvent) eventType() string     { return e.Type }
func (e taskFailedEvent) ids() (string, string) { return e.WorkflowID, e.TaskID }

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

// resultTransport is the slice of JetStream this file needs, so tests can
// supply a fake without a broker. msgID becomes the Nats-Msg-Id header.
type resultTransport interface {
	Publish(subject string, data []byte, msgID string) error
}

// jetStreamTransport publishes through JetStream and waits for the PubAck, so
// a nil error means the WYRD_RESULTS stream has stored the event (ADR-0011).
type jetStreamTransport struct {
	js nats.JetStreamContext
}

func (t jetStreamTransport) Publish(subject string, data []byte, msgID string) error {
	ack, err := t.js.Publish(subject, data, nats.MsgId(msgID))
	if err != nil {
		return err
	}
	if ack.Duplicate {
		log.Printf("[worker-go] %s was already stored (duplicate)", msgID)
	}
	return nil
}

// resultMsgID mirrors resultMsgId in worker-node: workflowId.taskId.attempt.type.
// attempt is 1 until orchestrator-driven retries exist.
func resultMsgID(event resultEvent) string {
	workflowID, taskID := event.ids()
	return fmt.Sprintf("%s.%s.1.%s", workflowID, taskID, event.eventType())
}

// publishRetryDelays mirrors worker-node's DEFAULT_RETRY_DELAYS_MS. Variables,
// not constants, so tests can shorten them.
var (
	publishRetryDelays = []time.Duration{
		250 * time.Millisecond, 500 * time.Millisecond, time.Second,
		2 * time.Second, 4 * time.Second,
	}
	retrySleep = time.Sleep
)

// publishResult sends one result event, retrying until the stream acks it,
// and never fails the caller.
//
// The task already ran by the time this is called: losing the report of it is a
// real loss, but refusing every task that follows would be a larger one. After
// the last retry the loss is logged, naming the event.
func publishResult(pub resultTransport, event resultEvent) {
	label := event.eventType()

	payload, err := json.Marshal(event)
	if err != nil {
		log.Printf("[worker-go] could not encode %s — %v", label, err)
		return
	}

	msgID := resultMsgID(event)
	for attempt := 0; ; attempt++ {
		err := pub.Publish(resultsSubject, payload, msgID)
		if err == nil {
			return
		}
		if attempt >= len(publishRetryDelays) {
			log.Printf(
				"[worker-go] failed to publish %s after %d attempts — %v. "+
					"Is the orchestrator up (it creates the WYRD_RESULTS stream)?",
				msgID, attempt+1, err,
			)
			return
		}
		delay := publishRetryDelays[attempt]
		log.Printf("[worker-go] publish of %s failed (%v); retrying in %s", msgID, err, delay)
		retrySleep(delay)
	}
}
