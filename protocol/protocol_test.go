package protocol_test

import (
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"

	"github.com/daedalus-garage/hands/protocol"
)

// The Kind constants are the wire vocabulary (D9: the machine mode is the
// exact protocol.Event stream) and the Go-side switch values callers build
// on. Both faces are pinned: the constants must carry their documented
// strings and stay pairwise distinct.

func TestEventKindValues(t *testing.T) {
	tests := []struct {
		kind protocol.EventKind
		want string
	}{
		{protocol.EventStarted, "started"},
		{protocol.EventToolCall, "tool_call"},
		{protocol.EventToolResult, "tool_result"},
		{protocol.EventText, "text"},
		{protocol.EventUsage, "usage"},
		{protocol.EventNote, "note"},
		{protocol.EventWarning, "warning"},
		{protocol.EventDelivered, "delivered"},
		{protocol.EventPartial, "partial"},
		{protocol.EventFailed, "failed"},
		{protocol.EventStatus, "round_status"},
	}
	seen := map[protocol.EventKind]string{}
	for _, tt := range tests {
		if got := string(tt.kind); got != tt.want {
			t.Errorf("event kind: value is %q, want %q", got, tt.want)
		}
		if prev, dup := seen[tt.kind]; dup {
			t.Errorf("event kind %q declared twice (as %q and %q)", tt.kind, prev, tt.want)
		}
		seen[tt.kind] = tt.want
	}
	if len(seen) != 11 {
		t.Errorf("event vocabulary has %d distinct kinds, want 11", len(seen))
	}
}

func TestMessageKindValues(t *testing.T) {
	tests := []struct {
		kind protocol.MessageKind
		want string
	}{
		{protocol.MessageSystem, "system"},
		{protocol.MessageUser, "user"},
		{protocol.MessageAssistant, "assistant"},
		{protocol.MessageToolCall, "tool_call"},
		{protocol.MessageToolResult, "tool_result"},
	}
	seen := map[protocol.MessageKind]string{}
	for _, tt := range tests {
		if got := string(tt.kind); got != tt.want {
			t.Errorf("message kind: value is %q, want %q", got, tt.want)
		}
		if prev, dup := seen[tt.kind]; dup {
			t.Errorf("message kind %q declared twice (as %q and %q)", tt.kind, prev, tt.want)
		}
		seen[tt.kind] = tt.want
	}
	if len(seen) != 5 {
		t.Errorf("message vocabulary has %d distinct kinds, want 5", len(seen))
	}
}

// The structs are the JSON vocabulary of the CLI --format json face and the
// serve transport (D9, §5.1): key names, omitempty behavior, and round-trip
// fidelity are the contract these tests pin.

func TestEventJSONRoundTrip(t *testing.T) {
	in := protocol.Event{
		RoundID: "round-7",
		Seq:     3,
		Kind:    protocol.EventToolCall,
		Payload: map[string]any{"name": "read", "path": "main.go"},
	}
	data, err := json.Marshal(in)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	var raw map[string]any
	if err := json.Unmarshal(data, &raw); err != nil {
		t.Fatalf("unmarshal to map: %v", err)
	}
	for _, key := range []string{"round_id", "seq", "kind", "payload"} {
		if _, ok := raw[key]; !ok {
			t.Errorf("event JSON is missing key %q (have keys %v)", key, raw)
		}
	}
	var out protocol.Event
	if err := json.Unmarshal(data, &out); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if !reflect.DeepEqual(in, out) {
		t.Errorf("event round-trip changed it:\n in: %+v\nout: %+v", in, out)
	}
}

func TestEventJSONMinimalShape(t *testing.T) {
	// seq is the D10 per-round cursor: it carries no omitempty, so a zero
	// seq still appears on the wire — reattach offsets stay well-defined.
	data, err := json.Marshal(protocol.Event{RoundID: "r1", Kind: protocol.EventStarted})
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	if got, want := string(data), `{"round_id":"r1","seq":0,"kind":"started"}`; got != want {
		t.Errorf("minimal event JSON:\n got %s\nwant %s", got, want)
	}
}

func TestEventPayloadOmittedWhenNil(t *testing.T) {
	data, err := json.Marshal(protocol.Event{RoundID: "r1", Kind: protocol.EventDelivered})
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	if strings.Contains(string(data), "payload") {
		t.Errorf("nil payload must be omitted, got %s", data)
	}
}

func TestRequestJSONRoundTrip(t *testing.T) {
	in := protocol.Request{
		RoundID:  "round-7",
		Session:  "018f6b2e-7c1d-7de0-9a4b-3f2c1d0e5a6b",
		Worktree: "/repo/worktree",
		Prompt:   "fix the flaky test",
		System:   []string{"be terse", "cite lines"},
		Delivery: protocol.DeliverySpec{Name: "deliver", Schema: json.RawMessage(`{"type":"object"}`)},
		Budget:   protocol.BudgetSpec{MaxTokens: 100000},
	}
	data, err := json.Marshal(in)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	var out protocol.Request
	if err := json.Unmarshal(data, &out); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if !reflect.DeepEqual(in, out) {
		t.Errorf("request round-trip changed it:\n in: %+v\nout: %+v", in, out)
	}
}

// BudgetSpec's wire shape is exactly the one opt-in cap: max_tokens, and
// nothing else — no USD, call, or wall brakes survive on the wire (R11).
func TestBudgetJSONShape(t *testing.T) {
	data, err := json.Marshal(protocol.BudgetSpec{MaxTokens: 250000})
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	if got, want := string(data), `{"max_tokens":250000}`; got != want {
		t.Errorf("budget JSON:\n got %s\nwant %s", got, want)
	}
}

// SkipToolCheck's wire name is the pinned envelope contract: the serve
// start frame's snake_case key — zero value rides as absent (omitempty),
// set rides as true — and round-trip faithful either way.
func TestRequestSkipToolCheckJSONShape(t *testing.T) {
	data, err := json.Marshal(protocol.Request{RoundID: "r1", Prompt: "p"})
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	if strings.Contains(string(data), "skip_tool_check") {
		t.Errorf("the zero flag must be omitted, got %s", data)
	}
	data, err = json.Marshal(protocol.Request{RoundID: "r1", Prompt: "p", SkipToolCheck: true})
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	if !strings.Contains(string(data), `"skip_tool_check":true`) {
		t.Fatalf("flagged request JSON %s lost the documented skip_tool_check key", data)
	}
	var out protocol.Request
	if err := json.Unmarshal(data, &out); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if !out.SkipToolCheck {
		t.Errorf("round trip lost the flag: %+v", out)
	}
}

func TestRequestSystemOmittedWhenEmpty(t *testing.T) {
	data, err := json.Marshal(protocol.Request{RoundID: "r1", Prompt: "p"})
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	if strings.Contains(string(data), "system") {
		t.Errorf("empty system list must be omitted, got %s", data)
	}
}

func TestMessageJSONRoundTrip(t *testing.T) {
	tests := []struct {
		name string
		in   protocol.Message
	}{
		{"system turn", protocol.Message{Kind: protocol.MessageSystem, Text: "harness rules"}},
		{"user turn", protocol.Message{Kind: protocol.MessageUser, Text: "fix the thing"}},
		{"assistant text turn", protocol.Message{Kind: protocol.MessageAssistant, Text: "on it"}},
		{"assistant tool-call turn", protocol.Message{Kind: protocol.MessageToolCall, Calls: []protocol.ToolCall{
			{ID: "t1", Name: "read", Args: json.RawMessage(`{"path":"main.go"}`)},
			{ID: "t2", Name: "grep"},
		}}},
		{"tool result turn", protocol.Message{Kind: protocol.MessageToolResult, CallID: "t1", Text: "file contents"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			data, err := json.Marshal(tt.in)
			if err != nil {
				t.Fatalf("marshal: %v", err)
			}
			var out protocol.Message
			if err := json.Unmarshal(data, &out); err != nil {
				t.Fatalf("unmarshal: %v", err)
			}
			if !reflect.DeepEqual(tt.in, out) {
				t.Errorf("message round-trip changed it:\n in: %+v\nout: %+v", tt.in, out)
			}
		})
	}
}

func TestMessageJSONMinimalShape(t *testing.T) {
	// A plain user turn carries only kind and text: empty calls and call_id
	// stay off the wire.
	data, err := json.Marshal(protocol.Message{Kind: protocol.MessageUser, Text: "hi"})
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	if got, want := string(data), `{"kind":"user","text":"hi"}`; got != want {
		t.Errorf("minimal message JSON:\n got %s\nwant %s", got, want)
	}
}

// Callers decide on error class with errors.Is/As, never string matching
// (§2.1): the four sentinels must stay distinct and survive wrapping.

func TestErrorSentinels(t *testing.T) {
	sentinels := []error{
		protocol.ErrRetriable,
		protocol.ErrAPIExhausted,
		protocol.ErrContextWindow,
		protocol.ErrTerminal,
	}
	for i, a := range sentinels {
		if a == nil {
			t.Fatalf("sentinel %d is nil", i)
		}
		if !errors.Is(a, a) {
			t.Errorf("sentinel %d does not match itself", i)
		}
		for _, b := range sentinels[i+1:] {
			if errors.Is(a, b) || errors.Is(b, a) {
				t.Errorf("distinct error classes must not match: %v vs %v", a, b)
			}
		}
	}
	wrapped := fmt.Errorf("send request: %w", protocol.ErrRetriable)
	if !errors.Is(wrapped, protocol.ErrRetriable) {
		t.Error("wrapped ErrRetriable must match through errors.Is")
	}
}

// SeqMessage is one stored row beside its store position: the seq rides at
// the top level with the Message fields inlined — the store row shape the
// JSONL lens and the resume projection share — and a projected row rides a
// negative seq.
func TestSeqMessageJSONShape(t *testing.T) {
	m := protocol.SeqMessage{
		Seq:     3,
		Message: protocol.Message{Kind: protocol.MessageUser, Text: "hi"},
	}
	b, err := json.Marshal(m)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	if got, want := string(b), `{"seq":3,"kind":"user","text":"hi"}`; got != want {
		t.Errorf("SeqMessage marshals as %s, want %s — seq at the top level, Message inlined", got, want)
	}

	var back protocol.SeqMessage
	if err := json.Unmarshal(b, &back); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if !reflect.DeepEqual(m, back) {
		t.Errorf("round trip changed the message:\n in: %+v\nout: %+v", m, back)
	}

	projected := protocol.SeqMessage{Seq: -1, Message: protocol.Message{Kind: protocol.MessageUser, Text: "summary"}}
	b, err = json.Marshal(projected)
	if err != nil {
		t.Fatalf("marshal projected: %v", err)
	}
	if got, want := string(b), `{"seq":-1,"kind":"user","text":"summary"}`; got != want {
		t.Errorf("a projected row marshals as %s, want %s", got, want)
	}
}
