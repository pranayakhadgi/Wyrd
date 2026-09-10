// Wyrd worker-go — Verðandi (Go NATS consumer)
//
// Subscribes to the `wyrd.tasks` NATS subject and executes the work named by
// spec.kind against the local handler registry (see handlers.go).
// This is the CPU-bound worker in the polyglot Verðandi pool.
//
// Not yet closed: results are logged, not published. Nothing goes back to
// `wyrd.results`, so the orchestrator still never hears how a task turned out.
package main

import (
	"encoding/json"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strings"
	"syscall"

	nats "github.com/nats-io/nats.go"
)

const subject = "wyrd.tasks"

// TaskSpec is the work a task carries. Mirrors TaskSpecSchema in
// packages/event-schemas. Input stays raw so each handler can own its own
// argument shape.
type TaskSpec struct {
	Kind  string          `json:"kind"`
	Input json.RawMessage `json:"input"`
}

// TaskPayload is the shape expected on the wyrd.tasks subject.
// Full schema is defined in packages/event-schemas (TypeScript Zod).
type TaskPayload struct {
	Type       string    `json:"type"`
	TaskID     string    `json:"taskId"`
	WorkflowID string    `json:"workflowId"`
	WorkerHint string    `json:"workerHint"`
	Name       string    `json:"name"`
	Spec       *TaskSpec `json:"spec"`
}

// handleTask runs one task and logs the outcome. It never panics or exits:
// a failing task is normal operation, and taking the subscription down with it
// would turn one bad task into an outage.
func handleTask(payload TaskPayload) {
	label := fmt.Sprintf("%s/%s", payload.WorkflowID, payload.TaskID)

	// A task with no spec is unexecutable — treated as a failure rather than a
	// no-op, so the event log never claims work happened that did not.
	if payload.Spec == nil || payload.Spec.Kind == "" {
		log.Printf(
			"[worker-go] %s %q carries no spec — cannot execute. "+
				"Submit tasks with spec: {kind, input}; this worker knows %s.",
			label, payload.Name, strings.Join(knownKinds(), ", "),
		)
		return
	}

	log.Printf("[worker-go] %s starting — kind=%q", label, payload.Spec.Kind)

	result, err := execute(payload.Spec.Kind, payload.Spec.Input)
	if err != nil {
		log.Printf("[worker-go] %s failed — %v", label, err)
		// TODO (next stage): publish TaskFailedEvent to wyrd.results.
		return
	}

	encoded, marshalErr := json.Marshal(result)
	if marshalErr != nil {
		log.Printf("[worker-go] %s completed, but result is not encodable — %v", label, marshalErr)
		return
	}
	log.Printf("[worker-go] %s completed — %s", label, string(encoded))
	// TODO (next stage): publish TaskStartedEvent then TaskCompletedEvent
	//                    to wyrd.results so the orchestrator can gate on it.
}

func main() {
	natsURL := os.Getenv("NATS_URL")
	if natsURL == "" {
		natsURL = nats.DefaultURL // nats://localhost:4222
	}

	log.Printf("[worker-go] connecting to NATS at %s…", natsURL)

	nc, err := nats.Connect(natsURL)
	if err != nil {
		log.Fatalf("[worker-go] failed to connect: %v", err)
	}
	defer nc.Drain() //nolint:errcheck

	log.Printf("[worker-go] connected — subscribing to %s", subject)

	_, err = nc.Subscribe(subject, func(msg *nats.Msg) {
		var payload TaskPayload
		if err := json.Unmarshal(msg.Data, &payload); err != nil {
			log.Printf("[worker-go] received non-JSON message: %s", string(msg.Data))
			return
		}

		// wyrd.tasks should only ever carry TaskCreatedEvent. The Started /
		// Completed / Failed events travel the other way, on wyrd.results.
		if payload.Type != "TaskCreatedEvent" {
			log.Printf(
				"[worker-go] unexpected event type on %s: %q — ignoring",
				subject, payload.Type,
			)
			return
		}

		handleTask(payload)
	})
	if err != nil {
		log.Fatalf("[worker-go] failed to subscribe: %v", err)
	}

	log.Printf(
		"[worker-go] waiting for tasks on %q — handlers: %s",
		subject, strings.Join(knownKinds(), ", "),
	)

	// Block until SIGINT or SIGTERM
	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit

	log.Println("[worker-go] shutting down…")
}
