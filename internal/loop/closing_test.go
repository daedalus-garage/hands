package loop

import (
	"strings"
	"testing"
	"time"

	"github.com/daedalus-garage/hands/internal/provider"
	"github.com/daedalus-garage/hands/protocol"
)

// The closing delivery window (§2.5, R11): armed at the closing turn's
// first content-bearing stream event — not at enterClosing, and bare
// keep-alive liveness does not arm it — so the window covers 60 seconds of
// actual delivery attempt on every backend, however slow the closing
// request's own prefill. closingWindow is a var so these tests shrink it.

func shrinkClosingWindow(t *testing.T, d time.Duration) {
	t.Helper()
	old := closingWindow
	closingWindow = d
	t.Cleanup(func() { closingWindow = old })
}

// brakedRequest builds a round whose first turn trips the token cap, so
// its second turn runs inside the closing phase.
func brakedRequest(t *testing.T, closing fakeTurn) (*harness, *fakeProvider, protocol.Request) {
	t.Helper()
	h := newHarness(t)
	p := newFakeProvider(0, 0,
		fakeTurn{
			Calls: []protocol.ToolCall{toolCall("c1", "note", `{"text": "progress"}`)},
			Usage: &provider.Usage{InputTokens: 150, CostSource: provider.CostTokensOnly},
		},
		closing,
	)
	req := testRequest(h.worktree, "work")
	req.Budget.MaxTokens = 100
	return h, p, req
}

// Bare keep-alive liveness must not arm the window — and the window must
// not have been running since enterClosing: a closing turn that drips
// liveness across several window-widths before its delivery still lands.
func TestRunClosingWindowIgnoresBareLiveness(t *testing.T) {
	shrinkClosingWindow(t, 300*time.Millisecond)
	h, p, req := brakedRequest(t, fakeTurn{
		Alive: 3, AliveGap: 200 * time.Millisecond, // ~600ms of pure liveness: two window-widths
		Calls: []protocol.ToolCall{deliverCall("c2", `{"summary": "delivered after the slow prefill"}`)},
	})
	res := runRound(h, nil, p, req, Knobs{})

	assertStream(t, res, req.RoundID)
	term := terminalOf(t, res)
	if term.Kind != protocol.EventPartial {
		t.Fatalf("terminal %s (err %v), want partial — keep-alive liveness must not start the delivery window", term.Kind, res.err)
	}
	payload, ok := term.Payload.(protocol.PartialPayload)
	if !ok || !strings.Contains(string(payload.Payload), "slow prefill") {
		t.Fatalf("partial payload %v lost the late delivery", term.Payload)
	}
}

// The window does arm on content: a closing turn that streams a
// content-bearing event and then goes silent dies at the window's expiry,
// declared budget with the expiry named (§2.5).
func TestRunClosingWindowExpiresAfterContent(t *testing.T) {
	shrinkClosingWindow(t, 250*time.Millisecond)
	h, p, req := brakedRequest(t, fakeTurn{Text: "closing now", Stall: true})
	res := runRound(h, nil, p, req, Knobs{})

	assertStream(t, res, req.RoundID)
	term := terminalOf(t, res)
	if term.Kind != protocol.EventFailed {
		t.Fatalf("terminal %s (err %v), want failed — the delivery window must expire on a silent closing stream", term.Kind, res.err)
	}
	payload := failedPayload(t, term)
	if payload.Class != protocol.ClassBudget {
		t.Fatalf("failure class %q, want budget", payload.Class)
	}
	if !strings.Contains(payload.Reason, "closing window expired") {
		t.Errorf("failure reason %q does not name the expiry", payload.Reason)
	}
}
