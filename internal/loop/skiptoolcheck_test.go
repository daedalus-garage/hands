package loop

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/daedalus-garage/hands/protocol"
)

// Request.SkipToolCheck opts a round out of the no-tool-call tolerance
// (§2.6): the FIRST call-free turn is prose-terminal — failed with class
// no-delivery, naming the flag, no reminder recorded anywhere — and the
// stranded prose has already crossed to the caller as a text event and
// sits in the store (that crossing is why the terminal needs no new
// carrying channel).
func TestRunSkipToolCheckProseTurnIsTerminal(t *testing.T) {
	h := newHarness(t)
	prose := "the analysis, in prose, is the deliverable"
	p := newFakeProvider(0, 0,
		fakeTurn{Text: prose},
		fakeTurn{Calls: []protocol.ToolCall{deliverCall("c1", `{"summary": "never reached"}`)}},
	)
	req := testRequest(h.worktree, "answer in prose")
	req.SkipToolCheck = true
	res := runRound(h, nil, p, req, Knobs{})

	session := assertStream(t, res, req.RoundID)
	term := terminalOf(t, res)
	if term.Kind != protocol.EventFailed {
		t.Fatalf("terminal %s (err %v), want failed on the first call-free turn", term.Kind, res.err)
	}
	payload := failedPayload(t, term)
	if payload.Class != protocol.ClassNoDelivery {
		t.Fatalf("failure class %q, want no-delivery", payload.Class)
	}
	for _, want := range []string{"prose-terminal", "skip-tool-check"} {
		if !strings.Contains(payload.Reason, want) {
			t.Errorf("failure reason %q does not name %q", payload.Reason, want)
		}
	}
	if res.err == nil || !errors.Is(res.err, protocol.ErrTerminal) {
		t.Errorf("error %v does not carry protocol.ErrTerminal", res.err)
	}
	// The round ends on turn one: the scripted recovery turn never runs,
	// because there is no nudge turn to carry it.
	if got := len(p.recorded()); got != 1 {
		t.Errorf("%d requests hit the wire, want 1 — a flagged round takes no nudge turn", got)
	}
	wantKinds(t, res, "started", "text", "failed")
	var crossed string
	for _, ev := range res.events {
		if p, ok := ev.Payload.(protocol.TextPayload); ok {
			crossed = p.Text
		}
	}
	if crossed != prose {
		t.Errorf("text event carried %q, want the prose verbatim before the terminal", crossed)
	}

	// The store holds the prose and stays clean of the nudge: the
	// reminder is the derail vector, so it must never be recorded.
	rows, err := h.store.Replay(context.Background(), session)
	if err != nil {
		t.Fatalf("replay: %v", err)
	}
	wantRowKinds := []protocol.MessageKind{
		protocol.MessageSystem, protocol.MessageUser, protocol.MessageAssistant,
	}
	if len(rows) != len(wantRowKinds) {
		t.Fatalf("store holds %d rows, want %d — a reminder row would mean the tolerance still ran", len(rows), len(wantRowKinds))
	}
	for i, kind := range wantRowKinds {
		if rows[i].Kind != kind {
			t.Errorf("store row %d is %s, want %s", i, rows[i].Kind, kind)
		}
	}
	if rows[2].Text != prose {
		t.Errorf("stored assistant turn %q, want the prose persisted before the terminal", rows[2].Text)
	}
	for _, row := range rows {
		if strings.Contains(row.Text, "made no tool call") {
			t.Errorf("store row %s carries the nudge a flagged round must never record: %q", row.Kind, row.Text)
		}
	}
}

// The empty turn — no text, no calls — terminals the flagged round the
// same way: the rule is absolute, because the strike tolerance's recovery
// purpose is exactly what the caller opted out of.
func TestRunSkipToolCheckEmptyTurnIsTerminal(t *testing.T) {
	h := newHarness(t)
	p := newFakeProvider(0, 0,
		fakeTurn{},
		fakeTurn{Calls: []protocol.ToolCall{deliverCall("c1", `{"summary": "never reached"}`)}},
	)
	req := testRequest(h.worktree, "work")
	req.SkipToolCheck = true
	res := runRound(h, nil, p, req, Knobs{})

	assertStream(t, res, req.RoundID)
	term := terminalOf(t, res)
	if term.Kind != protocol.EventFailed {
		t.Fatalf("terminal %s (err %v), want failed on the empty turn", term.Kind, res.err)
	}
	payload := failedPayload(t, term)
	if payload.Class != protocol.ClassNoDelivery || !strings.Contains(payload.Reason, "skip-tool-check") {
		t.Fatalf("failure %q/%q, want no-delivery naming the flag", payload.Class, payload.Reason)
	}
	if got := len(p.recorded()); got != 1 {
		t.Errorf("%d requests hit the wire, want 1 — an empty turn gets no second chance under the flag", got)
	}
	wantKinds(t, res, "started", "failed")
}

// A flagged round that calls tools is untouched: it delivers like any
// round — the flag only answers the call-free turn.
func TestRunSkipToolCheckToolRoundsDeliver(t *testing.T) {
	h := newHarness(t)
	p := newFakeProvider(0, 0,
		fakeTurn{Calls: []protocol.ToolCall{toolCall("c1", "read", `{"path": "notes.txt"}`)}},
		fakeTurn{Calls: []protocol.ToolCall{deliverCall("c2", `{"summary": "done"}`)}},
	)
	req := testRequest(h.worktree, "read and answer")
	req.SkipToolCheck = true
	res := runRound(h, nil, p, req, Knobs{})

	assertStream(t, res, req.RoundID)
	term := terminalOf(t, res)
	if term.Kind != protocol.EventDelivered {
		t.Fatalf("terminal %s (err %v), want delivered — the flag changes nothing for tool turns", term.Kind, res.err)
	}
	wantKinds(t, res, "started", "tool_call", "tool_result", "tool_call", "tool_result", "delivered")
}
