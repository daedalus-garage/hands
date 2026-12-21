package loop

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/daedalus-garage/hands/protocol"
)

// The repetition-tail detector (repeat.go) and its single cut at
// settleAssistant: a settled reply that loops a span of itself is cropped
// before anything consumes it — the caller's text event, the store row,
// and every later request take the trimmed form — while healthy replies,
// however long, cross verbatim.

const loopSpan = "alpha bravo charlie delta echo foxtrot golf hotel" // one 8-word window

func looped(n int) string { return strings.Repeat(loopSpan+" ", n) }

// uniqueWords renders n globally distinct words: prose no window of which
// can ever recur.
func uniqueWords(first, n int) string {
	words := make([]string, n)
	for i := range words {
		words[i] = fmt.Sprintf("u%d", first+i)
	}
	return strings.Join(words, " ") + " "
}

// A window recurring the hard count flags the reply, and the crop lands at
// the loop's first occurrence with the recurrence count in the marker.
func TestDetectRepeatHardLoop(t *testing.T) {
	text := "p1 p2 p3 " + looped(5)
	hit, ok := detectRepeat(text)
	if !ok {
		t.Fatal("five copies of the span went undetected")
	}
	if want := len("p1 p2 p3 "); hit.off != want {
		t.Errorf("hit offset %d, want the span's first occurrence at %d", hit.off, want)
	}
	if hit.count != 5 {
		t.Errorf("hit count %d, want 5", hit.count)
	}
	if got, want := cropRepeat(text, hit), "p1 p2 p3 [...repeated 5×, truncated]"; got != want {
		t.Errorf("cropped form %q, want %q", got, want)
	}
}

// The earliest-starting hard loop wins the crop even when a later window
// recurs harder: the tail is cut where the reply first lost the plot.
func TestDetectRepeatEarliestHardLoopWins(t *testing.T) {
	prefix := "final answer follows here now okay then sure "
	text := prefix + looped(5) + strings.Repeat("one two three four five six seven eight ", 6)
	hit, ok := detectRepeat(text)
	if !ok {
		t.Fatal("two hard loops went undetected")
	}
	if hit.off != len(prefix) {
		t.Errorf("hit offset %d, want the first loop's start at %d", hit.off, len(prefix))
	}
	if hit.count != 5 {
		t.Errorf("hit count %d, want the first loop's 5, not the later loop's 6", hit.count)
	}
	if got, want := cropRepeat(text, hit), prefix+"[...repeated 5×, truncated]"; got != want {
		t.Errorf("cropped form %q, want %q", got, want)
	}
}

// No window reaches the hard count, but a reply blanketed by recurring
// windows flags anyway, citing the most repeated window.
func TestDetectRepeatCoverRule(t *testing.T) {
	text := looped(4) // four contiguous copies: every window recurs, none hard
	hit, ok := detectRepeat(text)
	if !ok {
		t.Fatal("a fully blanketed loop went undetected")
	}
	if hit.off != 0 || hit.count != 4 {
		t.Errorf("hit %+v, want the aligned window at 0 recurring 4 times", hit)
	}
	if got, want := cropRepeat(text, hit), "[...repeated 4×, truncated]"; got != want {
		t.Errorf("cropped form %q, want %q", got, want)
	}
}

// Replies below both flags stay untouched: a phrase repeated a few times
// inside varied prose is quoting, not looping — and a reply shorter than
// one window can never loop at all.
func TestDetectRepeatCleanReplies(t *testing.T) {
	// Four spread copies of the span, five gaps of fresh words between:
	// recurring windows cover well under the blanket fraction.
	var spread strings.Builder
	u := 0
	gap := func() {
		for j := 0; j < 20; j++ {
			fmt.Fprintf(&spread, "u%d ", u)
			u++
		}
	}
	gap()
	spread.WriteString(looped(1))
	gap()
	spread.WriteString(looped(1))
	gap()
	spread.WriteString(looped(1))
	gap()
	spread.WriteString(looped(1))
	gap()

	tests := []struct {
		name string
		text string
	}{
		{"varied prose", uniqueWords(0, 30)},
		{"four spread copies of one span", spread.String()},
		{"two copies in a long reply", uniqueWords(0, 60) + looped(2) + uniqueWords(60, 60)},
		{"exactly one window", loopSpan},
		{"under one window", "a reply too short to loop"},
		{"empty", ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if hit, ok := detectRepeat(tt.text); ok {
				t.Errorf("flagged %+v, want the reply left alone", hit)
			}
		})
	}
}

// The crop is one cut at the persist boundary (ruled D1): the caller's
// text event, the store row, and the next request's conversation all take
// the trimmed form — the degenerate tail lands nowhere.
func TestRunCropsRepetitionTailAtTheSingleCut(t *testing.T) {
	h := newHarness(t)
	p := newFakeProvider(0, 0,
		fakeTurn{
			Text:  "Answer: " + looped(5),
			Calls: []protocol.ToolCall{toolCall("c1", "read", `{"path": "notes.txt"}`)},
		},
		fakeTurn{Calls: []protocol.ToolCall{deliverCall("c2", `{"summary": "done"}`)}},
	)
	req := testRequest(h.worktree, "work")
	res := runRound(h, nil, p, req, Knobs{})

	session := assertStream(t, res, req.RoundID)
	term := terminalOf(t, res)
	if term.Kind != protocol.EventDelivered {
		t.Fatalf("terminal %s (err %v), want delivered", term.Kind, res.err)
	}
	wantKinds(t, res, "started", "text", "tool_call", "tool_result", "tool_call", "tool_result", "delivered")

	want := "Answer: [...repeated 5×, truncated]"
	var event string
	for _, ev := range res.events {
		if tp, ok := ev.Payload.(protocol.TextPayload); ok {
			event = tp.Text
		}
	}
	if event != want {
		t.Errorf("text event carried %q, want the trimmed %q", event, want)
	}

	replay, err := h.store.Replay(context.Background(), session)
	if err != nil {
		t.Fatalf("replay: %v", err)
	}
	var stored protocol.Message
	for _, m := range replay {
		if m.Kind == protocol.MessageToolCall && len(m.Calls) > 0 && m.Calls[0].ID == "c1" {
			stored = m
		}
	}
	if stored.Text != want {
		t.Errorf("store row text %q, want the trimmed %q", stored.Text, want)
	}

	for _, m := range p.recorded()[1].Conv {
		if m.Kind == protocol.MessageToolCall && len(m.Calls) > 0 && m.Calls[0].ID == "c1" && m.Text != want {
			t.Errorf("second request carried %q, want the trimmed %q", m.Text, want)
		}
	}
}
