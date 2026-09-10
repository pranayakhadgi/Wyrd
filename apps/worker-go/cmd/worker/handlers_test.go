package main

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"reflect"
	"testing"
)

func sha256Hex(s string) string {
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:])
}

func raw(t *testing.T, v any) json.RawMessage {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatalf("could not marshal test input: %v", err)
	}
	return b
}

func TestKnownKinds(t *testing.T) {
	want := []string{"echo", "hash", "noop", "sleep"}
	if got := knownKinds(); !reflect.DeepEqual(got, want) {
		t.Errorf("knownKinds() = %v, want %v", got, want)
	}
}

func TestExecuteUnknownKind(t *testing.T) {
	_, err := execute("launch-missiles", nil)
	var unknown *UnknownKindError
	if !errors.As(err, &unknown) {
		t.Fatalf("expected UnknownKindError, got %v", err)
	}
	if unknown.Kind != "launch-missiles" {
		t.Errorf("expected kind to be recorded, got %q", unknown.Kind)
	}
}

func TestNoop(t *testing.T) {
	result, err := execute("noop", raw(t, map[string]any{"anything": true}))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if result != nil {
		t.Errorf("expected nil result, got %v", result)
	}
}

func TestSleep(t *testing.T) {
	result, err := execute("sleep", raw(t, map[string]any{"ms": 5}))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	got, ok := result.(map[string]any)
	if !ok {
		t.Fatalf("expected a map result, got %T", result)
	}
	if got["sleptMs"] != float64(5) {
		t.Errorf("expected sleptMs=5, got %v", got["sleptMs"])
	}
}

func TestSleepRejectsBadInput(t *testing.T) {
	cases := []json.RawMessage{
		raw(t, map[string]any{}),
		raw(t, map[string]any{"ms": -1}),
		raw(t, map[string]any{"ms": "500"}),
		json.RawMessage(`not-json`),
	}
	for _, input := range cases {
		if _, err := execute("sleep", input); err == nil {
			t.Errorf("expected an error for input %s, got nil", string(input))
		}
	}
}

func TestHashMatchesWorkerNode(t *testing.T) {
	result, err := execute("hash", raw(t, map[string]any{"text": "hello"}))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	got := result.(map[string]any)
	if got["digest"] != sha256Hex("hello") {
		t.Errorf("digest = %v, want %v", got["digest"], sha256Hex("hello"))
	}
	if got["rounds"] != 1 {
		t.Errorf("rounds = %v, want 1", got["rounds"])
	}
}

// The equivalence that matters: worker-node re-hashes the hex digest of the
// previous round, so this worker must too. Hashing raw bytes instead would
// diverge silently for rounds > 1.
func TestHashRoundsRehashTheHexDigest(t *testing.T) {
	result, err := execute("hash", raw(t, map[string]any{"text": "hello", "rounds": 3}))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	want := sha256Hex(sha256Hex(sha256Hex("hello")))
	if got := result.(map[string]any)["digest"]; got != want {
		t.Errorf("digest = %v, want %v", got, want)
	}
}

func TestHashEmptyString(t *testing.T) {
	result, err := execute("hash", raw(t, map[string]any{"text": ""}))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if got := result.(map[string]any)["digest"]; got != sha256Hex("") {
		t.Errorf("digest = %v, want %v", got, sha256Hex(""))
	}
}

func TestHashRejectsBadInput(t *testing.T) {
	cases := []json.RawMessage{
		raw(t, map[string]any{}),
		raw(t, map[string]any{"text": 42}),
		raw(t, map[string]any{"text": "x", "rounds": 0}),
		raw(t, map[string]any{"text": "x", "rounds": -1}),
		raw(t, map[string]any{"text": "x", "rounds": 1.5}),
	}
	for _, input := range cases {
		if _, err := execute("hash", input); err == nil {
			t.Errorf("expected an error for input %s, got nil", string(input))
		}
	}
}

func TestEchoReturnsInputUnchanged(t *testing.T) {
	result, err := execute("echo", raw(t, map[string]any{"a": float64(1)}))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	want := map[string]any{"a": float64(1)}
	if !reflect.DeepEqual(result, want) {
		t.Errorf("echo = %v, want %v", result, want)
	}
}
