package loop

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"testing"

	"github.com/daedalus-garage/hands/internal/provider"
	"github.com/daedalus-garage/hands/internal/tools"
	"github.com/daedalus-garage/hands/protocol"
)

// memStore is an in-memory Store: Run persists through the interface, not
// *session.Store — any implementation carrying the loop's four calls (open
// with the alias, append, the seq-carrying replay, the compaction row)
// runs a round end to end.
type memStore struct {
	mu       sync.Mutex
	sessions int
	replays  []string
	rows     map[string][]protocol.Message
}

func newMemStore() *memStore { return &memStore{rows: map[string][]protocol.Message{}} }

func (s *memStore) NewSession(ctx context.Context, _ string, _ json.RawMessage) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.sessions++
	return fmt.Sprintf("s-%d", s.sessions), nil
}

func (s *memStore) Append(ctx context.Context, session string, msg protocol.Message) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.rows[session] = append(s.rows[session], msg)
	return int64(len(s.rows[session]) - 1), nil
}

// ReplaySeq hands the stored rows back in gapless order, each with its
// position — the shape the compaction's store spans ride.
func (s *memStore) ReplaySeq(ctx context.Context, session string) ([]protocol.SeqMessage, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.replays = append(s.replays, session)
	rows := s.rows[session]
	out := make([]protocol.SeqMessage, len(rows))
	for i, m := range rows {
		out[i] = protocol.SeqMessage{Seq: int64(i), Message: m}
	}
	return out, nil
}

// Compact accepts the row: no test conversation below crosses the fold
// threshold, so recording it would pin nothing here.
func (s *memStore) Compact(ctx context.Context, session string, from, to int64, summary protocol.Message) error {
	return nil
}

// runWithStore drives one round against an explicit store, collecting the
// event stream.
func runWithStore(ctx context.Context, p provider.Provider, store Store, set *tools.Set, req protocol.Request) *result {
	res := &result{}
	res.term, res.err = Run(ctx, p, store, set, req, Knobs{}, func(ev protocol.Event) {
		res.events = append(res.events, ev)
	})
	return res
}

// A fresh round opens its own session through the store and records every
// completed message in it; a resume replays that session — no second
// session opened — and the replayed history rides the resumed request.
func TestRunPersistsThroughAnyStore(t *testing.T) {
	dir := t.TempDir()
	set, err := tools.New(dir, deliverSpec())
	if err != nil {
		t.Fatalf("tool set: %v", err)
	}
	store := newMemStore()
	p := newFakeProvider(0, 0,
		fakeTurn{Calls: []protocol.ToolCall{deliverCall("c1", `{"summary": "done"}`)}})

	req := testRequest(dir, "do the thing")
	res := runWithStore(context.Background(), p, store, set, req)
	assertStream(t, res, req.RoundID)
	if term := terminalOf(t, res); term.Kind != protocol.EventDelivered {
		t.Fatalf("terminal %s with error %v, want delivered", term.Kind, res.err)
	}
	if store.sessions != 1 {
		t.Fatalf("%d sessions opened, want exactly 1", store.sessions)
	}
	started := res.events[0].Payload.(protocol.StartedPayload)
	if started.Session != "s-1" {
		t.Fatalf("started session %q, want the store's own token", started.Session)
	}
	rows := store.rows["s-1"]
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

	// The resume path through the same store: replay seeds the
	// conversation, the new prompt rides last, nothing new is opened.
	p2 := newFakeProvider(0, 0,
		fakeTurn{Calls: []protocol.ToolCall{deliverCall("c2", `{"summary": "again"}`)}})
	req2 := req
	req2.Session = "s-1"
	req2.Prompt = "close it out"
	res2 := runWithStore(context.Background(), p2, store, set, req2)
	if term := terminalOf(t, res2); term.Kind != protocol.EventDelivered {
		t.Fatalf("resume terminal %s with error %v, want delivered", term.Kind, res2.err)
	}
	if store.sessions != 1 {
		t.Fatalf("resume opened %d sessions total, want still 1", store.sessions)
	}
	if len(store.replays) != 1 || store.replays[0] != "s-1" {
		t.Fatalf("replays %v, want exactly one for s-1", store.replays)
	}
	conv := p2.recorded()[0].Conv
	wantConv := []protocol.MessageKind{
		protocol.MessageSystem, protocol.MessageUser,
		protocol.MessageToolCall, protocol.MessageToolResult, protocol.MessageUser,
	}
	if len(conv) != len(wantConv) {
		t.Fatalf("resumed conversation holds %d messages, want %d: %v", len(conv), len(wantConv), kinds(res2.events))
	}
	for i := range wantConv {
		if conv[i].Kind != wantConv[i] {
			t.Errorf("resumed conversation %d is %s, want %s", i, conv[i].Kind, wantConv[i])
		}
	}
	if conv[4].Text != "close it out" {
		t.Errorf("resumed conversation ends with %q, want the new prompt", conv[4].Text)
	}
}
