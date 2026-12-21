package hands_test

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"github.com/daedalus-garage/hands"
	"github.com/daedalus-garage/hands/protocol"
)

// The embedder face (R1): everything a consumer names comes from the
// top-level hands package and protocol alone — no internal/ import, which
// Go bars to external modules anyway. *SessionStore satisfies the
// substitutable Store face the façade aliases.
var _ hands.Store = (*hands.SessionStore)(nil)

// memStore is an embedder's own Store: the persistence face is
// satisfiable with protocol types alone.
type memStore struct {
	rows map[string][]protocol.Message
}

func newMemStore() *memStore { return &memStore{rows: map[string][]protocol.Message{}} }

func (s *memStore) NewSession(ctx context.Context, _ string, _ json.RawMessage) (string, error) {
	return "embedder-session", nil
}

func (s *memStore) Append(ctx context.Context, session string, msg protocol.Message) (int64, error) {
	s.rows[session] = append(s.rows[session], msg)
	return int64(len(s.rows[session]) - 1), nil
}

func (s *memStore) ReplaySeq(ctx context.Context, session string) ([]protocol.SeqMessage, error) {
	rows := s.rows[session]
	out := make([]protocol.SeqMessage, len(rows))
	for i, m := range rows {
		out[i] = protocol.SeqMessage{Seq: int64(i), Message: m}
	}
	return out, nil
}

func (s *memStore) Compact(ctx context.Context, session string, from, to int64, summary protocol.Message) error {
	return nil
}

// The embedder path end to end: NewProvider against an SSE endpoint,
// NewTools jailed to a worktree, and Run over an embedder-owned store —
// one round, one delivered terminal, every completed message in the store.
func TestFacadeRunsARound(t *testing.T) {
	sse := func(event, data string) string { return "event: " + event + "\ndata: " + data + "\n\n" }
	body := sse("message_start", `{"message":{}}`) +
		sse("content_block_start", `{"index":0,"content_block":{"type":"tool_use","id":"tu_1","name":"deliver","input":{}}}`) +
		sse("content_block_delta", `{"index":0,"delta":{"type":"input_json_delta","partial_json":"{\"summary\":\"done\"}"}}`) +
		sse("content_block_stop", `{"index":0}`) +
		sse("message_stop", `{}`)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		io.WriteString(w, body)
	}))
	defer srv.Close()

	p, err := hands.NewProvider(hands.ProviderConfig{Type: "anthropic", Model: "m", Key: "k", URL: srv.URL}, nil)
	if err != nil {
		t.Fatalf("NewProvider: %v", err)
	}
	worktree := t.TempDir()
	delivery := protocol.DeliverySpec{
		Name:   "deliver",
		Schema: json.RawMessage(`{"type":"object","required":["summary"],"properties":{"summary":{"type":"string"}}}`),
	}
	set, err := hands.NewTools(worktree, delivery)
	if err != nil {
		t.Fatalf("NewTools: %v", err)
	}
	store := newMemStore()

	var events []protocol.Event
	term, err := hands.Run(context.Background(), p, store, set, protocol.Request{
		RoundID:  "facade-1",
		Worktree: worktree,
		Prompt:   "finish it",
		Delivery: delivery,
	}, hands.Knobs{}, func(ev protocol.Event) { events = append(events, ev) })
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if term.Kind != protocol.EventDelivered {
		t.Fatalf("terminal is %s, want delivered", term.Kind)
	}
	if len(events) == 0 || events[0].Kind != protocol.EventStarted {
		t.Fatalf("round did not open with started: %v", events)
	}
	started, ok := events[0].Payload.(protocol.StartedPayload)
	if !ok || started.Session != "embedder-session" {
		t.Fatalf("started payload %v, want the embedder store's own session token", events[0].Payload)
	}
	rows := store.rows["embedder-session"]
	want := []protocol.MessageKind{
		protocol.MessageSystem, protocol.MessageUser,
		protocol.MessageToolCall, protocol.MessageToolResult,
	}
	if len(rows) != len(want) {
		t.Fatalf("store holds %d rows, want %d", len(rows), len(want))
	}
	for i := range want {
		if rows[i].Kind != want[i] {
			t.Errorf("store row %d is %s, want %s", i, rows[i].Kind, want[i])
		}
	}
}

// OpenStore creates the store's file with its parent directories and the
// result is a usable hands.Store.
func TestFacadeOpenStore(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config", "hands", "hands.db")
	st, err := hands.OpenStore(path)
	if err != nil {
		t.Fatalf("OpenStore: %v", err)
	}
	defer st.Close()
	if _, err := os.Stat(path); err != nil {
		t.Fatalf("store file %s: %v", path, err)
	}
	var _ hands.Store = st
	if _, err := st.NewSession(context.Background(), "", nil); err != nil {
		t.Fatalf("NewSession on the opened store: %v", err)
	}
}
