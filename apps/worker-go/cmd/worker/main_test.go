package main

import (
	"encoding/json"
	"testing"
)

func TestTaskPayloadUnmarshal(t *testing.T) {
	raw := `{
		"type": "TaskCreatedEvent",
		"taskId": "task-001",
		"workflowId": "wf-001",
		"workerHint": "go",
		"name": "Hash something",
		"spec": { "kind": "hash", "input": { "text": "hello" } }
	}`

	var payload TaskPayload
	if err := json.Unmarshal([]byte(raw), &payload); err != nil {
		t.Fatalf("unexpected unmarshal error: %v", err)
	}

	if payload.Type != "TaskCreatedEvent" {
		t.Errorf("expected type TaskCreatedEvent, got %q", payload.Type)
	}
	if payload.TaskID != "task-001" {
		t.Errorf("expected taskId task-001, got %q", payload.TaskID)
	}
	if payload.WorkerHint != "go" {
		t.Errorf("expected workerHint go, got %q", payload.WorkerHint)
	}
	if payload.Spec == nil {
		t.Fatal("expected spec to be decoded, got nil")
	}
	if payload.Spec.Kind != "hash" {
		t.Errorf("expected spec.kind hash, got %q", payload.Spec.Kind)
	}
	// Input stays raw so each handler owns its own argument shape.
	if string(payload.Spec.Input) != `{ "text": "hello" }` {
		t.Errorf("expected spec.input to survive as raw JSON, got %s", string(payload.Spec.Input))
	}
}

// A TaskCreatedEvent written before spec existed must still decode — the event
// store is append-only, so old events are replayed forever.
func TestTaskPayloadWithoutSpec(t *testing.T) {
	raw := `{"type":"TaskCreatedEvent","taskId":"t","workflowId":"w"}`

	var payload TaskPayload
	if err := json.Unmarshal([]byte(raw), &payload); err != nil {
		t.Fatalf("unexpected unmarshal error: %v", err)
	}
	if payload.Spec != nil {
		t.Errorf("expected nil spec, got %v", payload.Spec)
	}
}

func TestTaskPayloadInvalidJSON(t *testing.T) {
	raw := `not-json`
	var payload TaskPayload
	if err := json.Unmarshal([]byte(raw), &payload); err == nil {
		t.Fatal("expected unmarshal error for invalid JSON, got nil")
	}
}
