// Wyrd worker-go — Verðandi (Go NATS consumer)
//
// Subscribes to the `wyrd.tasks` NATS subject and logs received task payloads.
// This is the CPU-bound worker in the polyglot Verðandi pool.
package main

import (
	"encoding/json"
	"log"
	"os"
	"os/signal"
	"syscall"

	nats "github.com/nats-io/nats.go"
)

const subject = "wyrd.tasks"

// TaskPayload is the minimal shape expected on the wyrd.tasks subject.
// Full schema is defined in packages/event-schemas (TypeScript Zod).
type TaskPayload struct {
	Type       string `json:"type"`
	TaskID     string `json:"taskId"`
	WorkflowID string `json:"workflowId"`
	WorkerHint string `json:"workerHint"`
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

		prettyJSON, _ := json.MarshalIndent(payload, "", "  ")
		log.Printf("[worker-go] received task:\n%s", string(prettyJSON))

		// TODO (Phase 2): execute task, publish TaskCompletedEvent to wyrd.results
	})
	if err != nil {
		log.Fatalf("[worker-go] failed to subscribe: %v", err)
	}

	log.Printf("[worker-go] waiting for tasks on %q…", subject)

	// Block until SIGINT or SIGTERM
	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit

	log.Println("[worker-go] shutting down…")
}
