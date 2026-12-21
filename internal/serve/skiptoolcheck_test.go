package serve

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/daedalus-garage/hands/protocol"
)

// Request.SkipToolCheck is caller input that rides the start frame's JSON
// envelope (D9, §5.1): this test speaks the raw wire — the documented
// snake_case key, hand-built — and pins that the server hands the decoded
// request to the loop untouched, so a flagged round prose-terminals on its
// first call-free turn exactly as the in-process face does.
func TestServeSkipToolCheckRidesEnvelopeToTheLoop(t *testing.T) {
	env := newEnv(t, fakeTurn{}) // one empty (call-free) turn; a second script entry would be a loop error
	conn := dialWS(t, env.sock)

	wt, err := json.Marshal(env.worktree)
	if err != nil {
		t.Fatalf("marshal worktree: %v", err)
	}
	req := `{"round_id":"stc-wire","worktree":` + string(wt) + `,"prompt":"answer in prose",` +
		`"delivery":{"name":"deliver","schema":{"type":"object","required":["summary"],"properties":{"summary":{"type":"string"}}}},` +
		`"budget":{"max_tokens":0},"skip_tool_check":true}`
	sendFrame(t, conn, []byte(`{"op":"start","request":`+req+`}`))

	events := readUntilTerminal(t, conn, "stc-wire", 0)
	// started, failed: the flag ended the round on the empty turn itself,
	// with no reminder turn in between.
	if len(events) != 2 {
		t.Fatalf("round produced %d events, want started+failed — the flagged empty turn is prose-terminal", len(events))
	}
	if events[0].Kind != protocol.EventStarted {
		t.Fatalf("first event is %s, want started", events[0].Kind)
	}
	term := events[1]
	if term.Kind != protocol.EventFailed {
		t.Fatalf("terminal is %s, want failed", term.Kind)
	}
	if class := payloadField(t, term, "class").(string); class != protocol.ClassNoDelivery {
		t.Fatalf("failure class %q, want no-delivery", class)
	}
	if reason := payloadField(t, term, "reason").(string); !strings.Contains(reason, "skip-tool-check") {
		t.Errorf("failure reason %q does not name the flag", reason)
	}
}
