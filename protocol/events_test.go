package protocol_test

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/daedalus-garage/hands/protocol"
)

// ClassOf names the taxonomy class of a provider or store error, decided
// on the sentinels with errors.Is — never on strings (§2.1).
func TestClassOf(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want string
	}{
		{"no error", nil, ""},
		{"retriable", protocol.ErrRetriable, protocol.ClassRetriable},
		{"api exhausted", protocol.ErrAPIExhausted, protocol.ClassAPIExhausted},
		{"context window", protocol.ErrContextWindow, protocol.ClassContextWindow},
		{"terminal sentinel", protocol.ErrTerminal, protocol.ClassTerminal},
		{"wrapped sentinel keeps its class", joined{protocol.ErrRetriable}, protocol.ClassRetriable},
		{"unknown error is terminal", errors.New("mystery"), protocol.ClassTerminal},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := protocol.ClassOf(tt.err); got != tt.want {
				t.Errorf("ClassOf = %q, want %q", got, tt.want)
			}
		})
	}
}

// joined wraps another error, so the errors.Is chain is exercised, not
// just identity.
type joined struct{ err error }

func (j joined) Error() string { return "wrapped: " + j.err.Error() }
func (j joined) Unwrap() error { return j.err }

// The failure-class constants are the declared loop-death vocabulary
// (§2.8); the JSON tag strings are the caller-facing contract.
func TestClassConstants(t *testing.T) {
	want := map[string]string{
		protocol.ClassTerminal:      "terminal",
		protocol.ClassRetriable:     "retriable",
		protocol.ClassAPIExhausted:  "api-exhausted",
		protocol.ClassContextWindow: "context-window",
		protocol.ClassKilled:        "killed",
		protocol.ClassLivelock:      "livelock",
		protocol.ClassNoDelivery:    "no-delivery",
		protocol.ClassBudget:        "budget",
		protocol.ClassStuck:         "stuck",
		protocol.ClassDelivery:      "delivery-invalid",
		protocol.ClassStalled:       "stalled",
	}
	seen := map[string]bool{}
	for constant, wantValue := range want {
		if string(constant) != wantValue {
			t.Errorf("class constant %q, want its documented string %q", constant, wantValue)
		}
		if seen[wantValue] {
			t.Errorf("class value %q declared twice", wantValue)
		}
		seen[wantValue] = true
	}
}

// Every event kind carries exactly one typed payload, and the JSON shape
// is the D9 contract: one object per line with kind and payload fields.
func TestEventPayloadsRoundTrip(t *testing.T) {
	events := []protocol.Event{
		{RoundID: "r", Seq: 0, Kind: protocol.EventStarted, Payload: protocol.StartedPayload{Session: "s1"}},
		{RoundID: "r", Seq: 1, Kind: protocol.EventToolResult, Payload: protocol.ToolResultPayload{CallID: "c1", Name: "read", Text: "text", Truncated: true}},
		{RoundID: "r", Seq: 2, Kind: protocol.EventUsage, Payload: protocol.UsagePayload{InputTokens: 3, CostSource: "tokens_only"}},
		{RoundID: "r", Seq: 3, Kind: protocol.EventNote, Payload: protocol.NotePayload{Version: 2, Entries: 5}},
		{RoundID: "r", Seq: 4, Kind: protocol.EventWarning, Payload: protocol.WarningPayload{Message: "careful"}},
		{RoundID: "r", Seq: 5, Kind: protocol.EventDelivered, Payload: protocol.DeliveredPayload{Payload: json.RawMessage(`{"a":1}`)}},
		{RoundID: "r", Seq: 6, Kind: protocol.EventPartial, Payload: protocol.PartialPayload{Payload: json.RawMessage(`{}`), Reason: "brake"}},
		{RoundID: "r", Seq: 7, Kind: protocol.EventFailed, Payload: protocol.FailedPayload{Class: "killed", Reason: "why"}},
		{RoundID: "r", Seq: 8, Kind: protocol.EventText, Payload: protocol.TextPayload{Text: "a settled reply"}},
	}
	for _, ev := range events {
		line, err := json.Marshal(ev)
		if err != nil {
			t.Fatalf("%s event: %v", ev.Kind, err)
		}
		var back protocol.Event
		if err := json.Unmarshal(line, &back); err != nil {
			t.Fatalf("%s event round trip: %v", ev.Kind, err)
		}
		if back.Kind != ev.Kind {
			t.Errorf("%s event round-tripped as %s", ev.Kind, back.Kind)
		}
		if back.Payload == nil {
			t.Errorf("%s event lost its payload", ev.Kind)
		}
	}
	raw, _ := json.Marshal(events[0])
	for _, want := range []string{`"round_id":"r"`, `"seq":0`, `"kind":"started"`, `"session":"s1"`} {
		if !strings.Contains(string(raw), want) {
			t.Errorf("started event %s lacks %s", raw, want)
		}
	}
	// events[8] is the text event; its kind string and the payload's field
	// name are the wire contract the reply crosses on.
	raw, _ = json.Marshal(events[8])
	for _, want := range []string{`"kind":"text"`, `"text":"a settled reply"`} {
		if !strings.Contains(string(raw), want) {
			t.Errorf("text event %s lacks %s", raw, want)
		}
	}
}
