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
		"workerHint": "go"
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
}

func TestTaskPayloadInvalidJSON(t *testing.T) {
	raw := `not-json`
	var payload TaskPayload
	if err := json.Unmarshal([]byte(raw), &payload); err == nil {
		t.Fatal("expected unmarshal error for invalid JSON, got nil")
	}
}
