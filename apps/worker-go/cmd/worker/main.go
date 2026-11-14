// Wyrd worker-go — Verðandi (Go NATS consumer)
//
// Subscribes to `wyrd.tasks.go` and the shared `wyrd.tasks.any`, then executes
// the work named by spec.kind against the local handler registry (handlers.go).
// This is the CPU-bound worker in the polyglot Verðandi pool.
//
// Both subscriptions join a queue group, so exactly one worker executes each
// task no matter how many replicas are running — see subjects.go for why.
//
// Outcomes are published back to `wyrd.results` as TaskStartedEvent then
// TaskCompletedEvent or TaskFailedEvent — see results.go. Nothing subscribes to
// that subject yet, so the loop is half-closed: the worker now reports what it
// did, and the orchestrator still has no projection to fold those reports into.
package main

import (
	"encoding/json"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	nats "github.com/nats-io/nats.go"
)

// TaskSpec is the work a task carries. Mirrors TaskSpecSchema in
// packages/event-schemas. Input stays raw so each handler can own its own
// argument shape.
type TaskSpec struct {
	Kind  string          `json:"kind"`
	Input json.RawMessage `json:"input"`
}

// TaskPayload is the shape expected on the task subjects.
// Full schema is defined in packages/event-schemas (TypeScript Zod).
type TaskPayload struct {
	Type       string    `json:"type"`
	TaskID     string    `json:"taskId"`
	WorkflowID string    `json:"workflowId"`
	WorkerHint string    `json:"workerHint"`
	Name       string    `json:"name"`
	Spec       *TaskSpec `json:"spec"`
}

// handleTask runs one task, reports the outcome on wyrd.results, and logs it
// locally. It never panics or exits: a failing task is normal operation, and
// taking the subscription down with it would turn one bad task into an outage.
//
// Every exit from this function publishes exactly one terminal event —
// completed or failed — because a task the orchestrator hears nothing about is
// indistinguishable from one still running, and would block its dependents
// forever once gating exists.
func handleTask(payload TaskPayload, pub resultTransport, id workerIdentity) {
	label := fmt.Sprintf("%s/%s", payload.WorkflowID, payload.TaskID)
	ref := taskRef{workflowID: payload.WorkflowID, taskID: payload.TaskID}

	// A task with no spec is unexecutable — treated as a failure rather than a
	// no-op, so the event log never claims work happened that did not.
	if payload.Spec == nil || payload.Spec.Kind == "" {
		message := fmt.Sprintf(
			"task carries no spec — cannot execute. Submit tasks with "+
				"spec: {kind, input}; this worker knows %s.",
			strings.Join(knownKinds(), ", "),
		)
		log.Printf("[worker-go] %s %q %s", label, payload.Name, message)
		publishResult(pub, newTaskFailed(ref, id, message))
		return
	}

	log.Printf("[worker-go] %s starting — kind=%q", label, payload.Spec.Kind)
	publishResult(pub, newTaskStarted(ref, id))

	startedAt := time.Now()
	result, err := execute(payload.Spec.Kind, payload.Spec.Input)
	durationMs := time.Since(startedAt).Milliseconds()

	if err != nil {
		log.Printf("[worker-go] %s failed after %dms — %v", label, durationMs, err)
		publishResult(pub, newTaskFailed(ref, id, err.Error()))
		return
	}

	// The work succeeded, so the outcome is a completion regardless of whether
	// the result travels. A handler returning something unencodable is a bug in
	// that handler; reporting the task as failed because of it would put a lie
	// in the event log and block every dependent task.
	encoded, marshalErr := json.Marshal(result)
	if marshalErr != nil {
		log.Printf("[worker-go] %s completed in %dms, but result is not encodable — %v", label, durationMs, marshalErr)
		publishResult(pub, newTaskCompleted(ref, id, durationMs, nil))
		return
	}

	log.Printf("[worker-go] %s completed in %dms — %s", label, durationMs, string(encoded))
	publishResult(pub, newTaskCompleted(ref, id, durationMs, encoded))
}

func main() {
	natsURL := os.Getenv("NATS_URL")
	if natsURL == "" {
		natsURL = nats.DefaultURL // nats://localhost:4222
	}

	workerID := os.Getenv("WORKER_ID")
	if workerID == "" {
		workerID = fmt.Sprintf("worker-go-%d", os.Getpid())
	}
	identity := workerIdentity{workerID: workerID, workerType: workerRuntime}

	log.Printf("[worker-go] connecting to NATS at %s…", natsURL)

	nc, err := nats.Connect(natsURL)
	if err != nil {
		log.Fatalf("[worker-go] failed to connect: %v", err)
	}
	defer nc.Drain() //nolint:errcheck

	// Results are published through JetStream and acked as stored (ADR-0011).
	js, err := nc.JetStream()
	if err != nil {
		log.Fatalf("[worker-go] JetStream unavailable: %v", err)
	}
	results := jetStreamTransport{js: js}

	// One subscription per hint this runtime serves: "go" for tasks pinned to
	// this pool, "any" for unpinned ones. The queue group is what stops every
	// replica from executing the same task.
	for _, hint := range subscribedHints() {
		subject := taskSubject(hint)
		queue := taskQueueGroup(hint)

		// subject is declared inside the loop body, so each closure captures its
		// own copy and logs the subject it actually received on.
		if _, err := nc.QueueSubscribe(subject, queue, func(msg *nats.Msg) {
			var payload TaskPayload
			if err := json.Unmarshal(msg.Data, &payload); err != nil {
				log.Printf("[worker-go] received non-JSON message: %s", string(msg.Data))
				return
			}

			// The task subjects should only ever carry TaskCreatedEvent. The
			// Started / Completed / Failed events travel the other way, on
			// wyrd.results.
			if payload.Type != "TaskCreatedEvent" {
				log.Printf(
					"[worker-go] unexpected event type on %s: %q — ignoring",
					subject, payload.Type,
				)
				return
			}

			// Results go back out over the same connection tasks arrive on.
			handleTask(payload, results, identity)
		}); err != nil {
			log.Fatalf("[worker-go] failed to subscribe to %s: %v", subject, err)
		}

		log.Printf("[worker-go] subscribed to %s (queue %q)", subject, queue)
	}

	log.Printf(
		"[worker-go] %s waiting for tasks — handlers: %s",
		workerID, strings.Join(knownKinds(), ", "),
	)

	// Block until SIGINT or SIGTERM
	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit

	log.Println("[worker-go] shutting down…")
}
