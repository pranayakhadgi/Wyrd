// worker-go handler registry — Verðandi, the CPU-bound half of the pool.
//
// Deliberately mirrors apps/worker-node/src/handlers.ts: the same kinds, the
// same input shapes, the same results. That symmetry is the point of running
// two workers in two languages — the same task must be executable by either,
// or the polyglot comparison measures the handlers rather than the runtimes.
//
// A kind with no handler is a failure, not a no-op. Reporting success for work
// nobody performed would put a lie in the event log, and once dependency gating
// lands that lie would unblock downstream tasks whose inputs never existed.
package main

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"sort"
	"time"
)

// Handler runs one task's work, returning a result or an error.
// input is the raw JSON of spec.input — handlers own their own argument shape,
// because a central schema that knew every task type would couple the wire
// contract to every worker in the pool.
type Handler func(input json.RawMessage) (any, error)

// UnknownKindError is returned when a spec names a kind this worker lacks.
type UnknownKindError struct {
	Kind  string
	Known []string
}

func (e *UnknownKindError) Error() string {
	return fmt.Sprintf(
		"no handler registered for task kind %q; this worker knows: %v",
		e.Kind, e.Known,
	)
}

// InvalidInputError is returned when a handler rejects its input.
type InvalidInputError struct {
	Kind   string
	Detail string
}

func (e *InvalidInputError) Error() string {
	return fmt.Sprintf("invalid input for task kind %q: %s", e.Kind, e.Detail)
}

// ── Handlers ────────────────────────────────────────────────────────────────

// noop does nothing, successfully — useful for exercising DAG topology without
// caring about the work. A diamond of noops still has to run in order.
func noop(json.RawMessage) (any, error) { return nil, nil }

// echo returns its input unchanged, proving a result travelled back at all.
func echo(input json.RawMessage) (any, error) {
	if len(input) == 0 {
		return nil, nil
	}
	var v any
	if err := json.Unmarshal(input, &v); err != nil {
		return nil, &InvalidInputError{Kind: "echo", Detail: "input is not valid JSON"}
	}
	return v, nil
}

// sleep waits input.ms milliseconds — the I/O-bound stand-in, which is
// worker-node's hypothesised specialty rather than this worker's.
func sleep(input json.RawMessage) (any, error) {
	var args struct {
		Ms *float64 `json:"ms"`
	}
	if err := json.Unmarshal(input, &args); err != nil {
		return nil, &InvalidInputError{Kind: "sleep", Detail: "expected a JSON object"}
	}
	if args.Ms == nil || *args.Ms < 0 {
		return nil, &InvalidInputError{Kind: "sleep", Detail: "`ms` must be a non-negative number"}
	}
	time.Sleep(time.Duration(*args.Ms) * time.Millisecond)
	return map[string]any{"sleptMs": *args.Ms}, nil
}

// hash computes SHA-256 of input.text, optionally input.rounds times.
// The CPU-bound stand-in; rounds is the knob that makes it expensive enough to
// show a difference between the two runtimes.
func hash(input json.RawMessage) (any, error) {
	var args struct {
		Text   *string  `json:"text"`
		Rounds *float64 `json:"rounds"`
	}
	if err := json.Unmarshal(input, &args); err != nil {
		return nil, &InvalidInputError{Kind: "hash", Detail: "expected a JSON object"}
	}
	if args.Text == nil {
		return nil, &InvalidInputError{Kind: "hash", Detail: "`text` must be a string"}
	}

	rounds := 1
	if args.Rounds != nil {
		r := *args.Rounds
		if r < 1 || r != float64(int(r)) {
			return nil, &InvalidInputError{Kind: "hash", Detail: "`rounds` must be a positive integer"}
		}
		rounds = int(r)
	}

	// Hash the hex digest of the previous round, matching worker-node exactly —
	// hashing raw bytes instead would produce a different answer for rounds > 1
	// and quietly break the equivalence between the two workers.
	digest := *args.Text
	for i := 0; i < rounds; i++ {
		sum := sha256.Sum256([]byte(digest))
		digest = hex.EncodeToString(sum[:])
	}
	return map[string]any{"digest": digest, "rounds": rounds}, nil
}

// ── Registry ────────────────────────────────────────────────────────────────

var handlers = map[string]Handler{
	"noop":  noop,
	"echo":  echo,
	"sleep": sleep,
	"hash":  hash,
}

// knownKinds lists every kind this worker can execute, sorted for stable output.
func knownKinds() []string {
	kinds := make([]string, 0, len(handlers))
	for kind := range handlers {
		kinds = append(kinds, kind)
	}
	sort.Strings(kinds)
	return kinds
}

// execute looks up and runs the handler for kind.
func execute(kind string, input json.RawMessage) (any, error) {
	handler, ok := handlers[kind]
	if !ok {
		return nil, &UnknownKindError{Kind: kind, Known: knownKinds()}
	}
	return handler(input)
}
