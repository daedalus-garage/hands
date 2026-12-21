package loop

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/daedalus-garage/hands/internal/config"
	"github.com/daedalus-garage/hands/internal/provider"
	"github.com/daedalus-garage/hands/protocol"
)

// The stream-silence liveness contract (§2.8) as streamSilence pins it:
// byte-dead silence dies retriable at the wire — the class the same
// outage's 502 face gets — and stuck keeps only true event-silence
// (backlog/bugs/silence-class-vs-timeout-ms-coupling.md).

// A byte-dead stream — 200 + SSE headers, then zero body bytes — trips the
// wire's per-read idle ceiling first, so the round lands class retriable
// after the loop's bounded re-sends, never stuck. The wire's clock is set
// here via timeout_ms; unset, the body read is unlimited (R11) and the
// loop's pinned 20m streamSilence is the only default clock — it would
// declare the same silence stuck, a policy unreachable in suite time.
func TestRunByteDeadStreamDiesRetriableAtTheWire(t *testing.T) {
	var reqs int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt64(&reqs, 1)
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		w.(http.Flusher).Flush()
		<-r.Context().Done() // byte-dead from here; the idle trip closes the connection
	}))
	defer srv.Close()

	p, err := provider.New(config.Provider{Type: "anthropic", Model: "m-test", URL: srv.URL, ContextTokens: 10000, TimeoutMS: 250}, nil)
	if err != nil {
		t.Fatalf("provider: %v", err)
	}
	h := newHarness(t)
	req := testRequest(h.worktree, "work")
	res := runRound(h, nil, p, req, Knobs{})

	assertStream(t, res, req.RoundID)
	term := terminalOf(t, res)
	if term.Kind != protocol.EventFailed {
		t.Fatalf("terminal %s, want failed", term.Kind)
	}
	payload := failedPayload(t, term)
	if payload.Class != protocol.ClassRetriable {
		t.Fatalf("failure class %q, want retriable — byte-dead silence is the wire's retriable face, not stuck", payload.Class)
	}
	if got := atomic.LoadInt64(&reqs); got != streamAttempts {
		t.Errorf("wire saw %d requests, want %d — the loop re-sends byte-dead silence instead of declaring it stuck", got, streamAttempts)
	}
}

// When the watchdog does fire — true event-silence past the interval — the
// round's declared death names the class and the interval, and wraps
// ErrTerminal. Driven through failErr directly: the watchdog's real clock
// is the pinned 20m policy, far past suite time.
func TestStuckDeathDeclaresClassAndInterval(t *testing.T) {
	var events []protocol.Event
	r := &runner{req: protocol.Request{RoundID: "round-1"}, emit: func(ev protocol.Event) { events = append(events, ev) }}
	_, err := r.failErr(errStuck)

	if len(events) != 1 || events[0].Kind != protocol.EventFailed {
		t.Fatalf("stuck death emitted %v, want exactly one failed event", kinds(events))
	}
	payload := failedPayload(t, events[0])
	if payload.Class != protocol.ClassStuck {
		t.Fatalf("failure class %q, want stuck", payload.Class)
	}
	if !strings.Contains(payload.Reason, "no stream activity for") || !strings.Contains(payload.Reason, streamSilence.String()) {
		t.Errorf("failure reason %q does not declare the silence interval", payload.Reason)
	}
	if err == nil || !errors.Is(err, protocol.ErrTerminal) {
		t.Errorf("error %v does not carry the terminal wrap", err)
	}
}

// A byte-alive stream must not just survive — its liveness must reach the
// loop at all: keep-alives ride the channel as WireAlive, fold to nothing
// in absorb, and the round completes. The watchdog reset itself is
// structural — once() re-arms its timer on every channel receive — so the
// suite-speed proof is liveness-only traffic flowing through the select
// without disturbing the turn
// (backlog/bugs/silence-watchdog-blind-to-keepalives.md).
func TestRunKeepaliveStreamCompletes(t *testing.T) {
	p := newFakeProvider(0, 0, fakeTurn{Alive: 3, Calls: []protocol.ToolCall{deliverCall("c1", `{"summary":"done"}`)}})
	h := newHarness(t)
	req := testRequest(h.worktree, "work")
	res := runRound(h, nil, p, req, Knobs{})

	assertStream(t, res, req.RoundID)
	// Keep-alives leave no caller-facing trace: the event stream is the
	// ordinary shape of a single-call delivering round.
	wantKinds(t, res, "started", "tool_call", "tool_result", "delivered")
	term := terminalOf(t, res)
	if term.Kind != protocol.EventDelivered {
		t.Fatalf("terminal %s, want delivered — keep-alives must ride the stream without disturbing the turn", term.Kind)
	}
}
