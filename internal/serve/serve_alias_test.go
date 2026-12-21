package serve

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/daedalus-garage/hands/protocol"
)

// The serve path resolves Request.Session through the same chokepoint as
// every token-accepting face: uuid first, alias second, at the loop
// boundary — before the loop, so an unknown token is a death with one
// declared terminal, never a silent fresh conversation.

// A stored alias resumes the round it names: the replayed history rides
// the request and the round closes delivered.
func TestServeRoundResolvesSessionAlias(t *testing.T) {
	env := newEnv(t,
		fakeTurn{Calls: []protocol.ToolCall{deliverCall()}},
	)
	id, err := env.store.NewSession(context.Background(), "prior-round", nil)
	if err != nil {
		t.Fatalf("seed the named session: %v", err)
	}
	if _, err := env.store.Append(context.Background(), id, protocol.Message{
		Kind: protocol.MessageUser, Text: "first task",
	}); err != nil {
		t.Fatalf("seed the session's history: %v", err)
	}

	req := env.request("alias-1")
	req.Session = "prior-round"
	conn := dialWS(t, env.sock)
	sendFrame(t, conn, startFrame(req))

	events := readUntilTerminal(t, conn, "alias-1", 0)
	if events[0].Kind != protocol.EventStarted {
		t.Fatalf("first event is %s, want started", events[0].Kind)
	}
	if got := payloadField(t, events[0], "session").(string); got != id {
		t.Errorf("started session %q, want the resolved uuid %q — the canonical identity", got, id)
	}
	if last := events[len(events)-1]; last.Kind != protocol.EventDelivered {
		t.Fatalf("terminal is %s, want delivered — the alias resumed, not a fresh round", last.Kind)
	}
}

// An unknown token — uuid or alias shaped — dies before the loop's first
// event with one declared failed terminal; nothing fresh is started under
// a token the store never saw.
func TestServeRoundUnknownSessionTokenDiesDeclared(t *testing.T) {
	env := newEnv(t)
	req := env.request("ghost-1")
	req.Session = "no-such-token"
	conn := dialWS(t, env.sock)
	sendFrame(t, conn, startFrame(req))

	term := readEvent(t, conn, frameTimeout)
	if term.Kind != protocol.EventFailed || term.Seq != 0 {
		t.Fatalf("first event is %s seq %d, want failed seq 0", term.Kind, term.Seq)
	}
	reason := payloadField(t, term, "reason").(string)
	if !strings.Contains(reason, "no such session") {
		t.Errorf("failure reason %q does not carry session.ErrNoSession", reason)
	}
	expectSilence(t, conn, 300*time.Millisecond, "a round dead before the loop")

	// The buffer answers the recovery path with the one declared terminal.
	connB := dialWS(t, env.sock)
	sendFrame(t, connB, attachFrame("ghost-1", nil))
	ev := readEvent(t, connB, frameTimeout)
	if ev.Kind != protocol.EventFailed || ev.Seq != 0 {
		t.Fatalf("replayed event is %s seq %d, want the buffered failed seq 0", ev.Kind, ev.Seq)
	}
}

// seedResumeSmoke guards against accidental drift: a uuid token still
// resumes exactly as it always did.
func TestServeRoundResolvesUUIDToken(t *testing.T) {
	env := newEnv(t,
		fakeTurn{Calls: []protocol.ToolCall{deliverCall()}},
	)
	id, err := env.store.NewSession(context.Background(), "", nil)
	if err != nil {
		t.Fatalf("seed the session: %v", err)
	}
	if _, err := env.store.Append(context.Background(), id, protocol.Message{
		Kind: protocol.MessageUser, Text: "first task",
	}); err != nil {
		t.Fatalf("seed the session's history: %v", err)
	}

	req := env.request("uuid-1")
	req.Session = id
	conn := dialWS(t, env.sock)
	sendFrame(t, conn, startFrame(req))

	events := readUntilTerminal(t, conn, "uuid-1", 0)
	if last := events[len(events)-1]; last.Kind != protocol.EventDelivered {
		t.Fatalf("terminal is %s, want delivered for the uuid resume", last.Kind)
	}
}
