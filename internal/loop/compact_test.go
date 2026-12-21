package loop

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"strings"
	"testing"

	"github.com/daedalus-garage/hands/internal/provider"
	"github.com/daedalus-garage/hands/protocol"
)

// Auto-compaction (§5.2), exercised end to end against the scripted
// provider and the real store: when the projection crosses the fraction of
// the window after prune, the oldest span folds into a model-generated
// summary on the session's own wire — no tools bound — the row persists
// before the conversation rewrites (write-last), and the round continues
// from summary + kept tail. Off at compact_frac >= 1; a fold that cannot
// make room leaves preflight's refusal standing.

// foldWindow sizes every test here: the refusal line sits at
// window − margin − minimum output (34880 tokens ≈ 139520 chars), so a
// 300k-char prompt crosses it at the default fraction, and a 20k-char one
// stays far below even a 0.5 line (20000 tokens ≈ 80000 chars).
const foldWindow = 40_000

// seedRows appends rows to a session for the resume-based fold tests,
// asserting the gapless order on the way in.
func seedRows(t *testing.T, h *harness, id string, msgs ...protocol.Message) {
	t.Helper()
	for i, m := range msgs {
		if _, err := h.store.Append(context.Background(), id, m); err != nil {
			t.Fatalf("seed row %d: %v", i, err)
		}
	}
}

// replaySeqs is the store's projected shape after a round: seqs only — the
// assertions below read it as the compaction rows' footprint.
func replaySeqs(t *testing.T, h *harness, id string) []protocol.SeqMessage {
	t.Helper()
	rows, err := h.store.ReplaySeq(context.Background(), id)
	if err != nil {
		t.Fatalf("replayseq: %v", err)
	}
	return rows
}

// The basic fold: the projection crosses the fraction, the span distills
// on the session's own wire with no tools bound, the row persists (raw
// rows keep full fidelity, the summary rides row-less at the span head),
// and the round carries on to a delivery from summary + kept tail. The
// summary's spend is the round's spend.
func TestRunCompactsWhenTheProjectionCrossesTheFraction(t *testing.T) {
	h := newHarness(t)
	big := strings.Repeat("p", 300_000)
	p := newFakeProvider(foldWindow, 16384,
		fakeTurn{
			Text:  "## Goal\ncheckpoint",
			Usage: &provider.Usage{InputTokens: 900, CostSource: provider.CostTokensOnly},
		},
		fakeTurn{Calls: []protocol.ToolCall{deliverCall("c1", `{"summary": "carried on"}`)}},
	)
	req := testRequest(h.worktree, big)
	res := runRound(h, nil, p, req, Knobs{}) // unset → the built-in fraction

	session := assertStream(t, res, req.RoundID)
	term := terminalOf(t, res)
	if term.Kind != protocol.EventDelivered {
		t.Fatalf("terminal %s (err %v), want the round carried on past the fold", term.Kind, res.err)
	}

	calls := p.recorded()
	if len(calls) != 2 {
		t.Fatalf("%d stream calls, want the summary request then the work request", len(calls))
	}
	summaryReq, workReq := calls[0], calls[1]

	// The summary request: the session's own wire, no tools bound, the
	// span verbatim, the pinned checkpoint ask last.
	if len(summaryReq.Tool) != 0 || summaryReq.Force != "" {
		t.Errorf("summary request offered tools %v (force %q), want a bare conversation — R8 bars a summary model", summaryReq.Tool, summaryReq.Force)
	}
	conv := summaryReq.Conv
	if len(conv) != 3 {
		t.Fatalf("summary request carries %d messages, want system + span + ask", len(conv))
	}
	if conv[0].Kind != protocol.MessageSystem {
		t.Errorf("summary request opens with %s, want the system prompt (the checkpoint must not restate it)", conv[0].Kind)
	}
	if conv[1].Kind != protocol.MessageUser || conv[1].Text != big {
		t.Errorf("the folded span rode as %+v, want the prompt verbatim (only tool results clip)", conv[1])
	}
	ask := conv[2]
	if ask.Kind != protocol.MessageUser ||
		!strings.HasPrefix(ask.Text, "[hands]: This conversation is about to be compacted") {
		t.Errorf("the checkpoint ask %+v is not the pinned final user message", ask)
	}
	for _, section := range []string{"## Goal", "## Progress", "## Next Steps", "## Files"} {
		if !strings.Contains(ask.Text, section) {
			t.Errorf("checkpoint ask %q lacks the %s section — structure is pinned, wording may adjust", ask.Text, section)
		}
	}

	// The work request: summary + kept tail under this round's own system
	// prompt — conv[0] never folds.
	if len(workReq.Conv) != 2 {
		t.Fatalf("work request carries %d messages, want system + summary (the span folded whole)", len(workReq.Conv))
	}
	if workReq.Conv[0].Kind != protocol.MessageSystem ||
		!strings.HasPrefix(workReq.Conv[0].Text, "You are the agent of hands") {
		t.Errorf("work request opens with %+v, want the standing instructions", workReq.Conv[0])
	}
	if workReq.Conv[1].Kind != protocol.MessageUser || workReq.Conv[1].Text != "## Goal\ncheckpoint" {
		t.Errorf("work request continues from %+v, want the model's own summary", workReq.Conv[1])
	}

	// Persisted: the projection carries the summary row-less at the span
	// head; the raw lens keeps the folded span at full fidelity. The
	// round's own rows ride past the summary as usual.
	ctx := context.Background()
	rows := replaySeqs(t, h, session)
	if len(rows) != 4 || rows[0].Seq != 0 || rows[1].Seq != -1 || rows[1].Text != "## Goal\ncheckpoint" {
		t.Fatalf("projection after the fold = %v, want [seq 0 system, seq -1 summary, then the round's rows]", rows)
	}
	raw, err := h.store.Messages(ctx, session)
	if err != nil {
		t.Fatalf("messages: %v", err)
	}
	if len(raw) != 4 || raw[1].Seq != 1 || raw[1].Text != big {
		t.Errorf("raw rows after the fold = %d rows (row 1: seq %d, %d chars), want the span at full fidelity", len(raw), raw[1].Seq, len(raw[1].Text))
	}

	// The summary's spend rode the round's usage.
	var summarySpend bool
	for _, ev := range res.events {
		if p, ok := ev.Payload.(protocol.UsagePayload); ok && p.InputTokens == 900 {
			summarySpend = true
		}
	}
	if !summarySpend {
		t.Error("the summary request's usage never reached the round's spend")
	}
}

// 1.0 is the off state: the projection crosses the refusal line, nothing
// folds, no summary request ever leaves, and preflight refuses as it
// would without compaction.
func TestRunCompactFracOneNeverCompactsBeforeTheRefusal(t *testing.T) {
	h := newHarness(t)
	p := newFakeProvider(foldWindow, 16384, fakeTurn{}) // nothing may consume a turn
	req := testRequest(h.worktree, strings.Repeat("p", 300_000))
	res := runRound(h, nil, p, req, Knobs{CompactFrac: 1})

	assertStream(t, res, req.RoundID)
	term := terminalOf(t, res)
	if term.Kind != protocol.EventFailed {
		t.Fatalf("terminal %s (err %v), want the standing refusal", term.Kind, res.err)
	}
	payload := failedPayload(t, term)
	if payload.Class != protocol.ClassContextWindow {
		t.Fatalf("failure class %q, want context-window", payload.Class)
	}
	if res.err == nil || !errors.Is(res.err, protocol.ErrContextWindow) {
		t.Errorf("error %v does not carry protocol.ErrContextWindow", res.err)
	}
	if got := len(p.recorded()); got != 0 {
		t.Errorf("%d requests left for the wire, want 0 — off means no summary request either", got)
	}
	rows := replaySeqs(t, h, streamSession(t, res))
	if len(rows) != 2 || rows[0].Seq != 0 || rows[1].Seq != 1 {
		t.Errorf("store holds %v, want the two untouched rows — off compaction writes nothing", rows)
	}
}

// streamSession recovers the round's session token from its started event.
func streamSession(t *testing.T, res *result) string {
	t.Helper()
	started, ok := res.events[0].Payload.(protocol.StartedPayload)
	if !ok {
		t.Fatalf("started payload is %T", res.events[0].Payload)
	}
	return started.Session
}

// The knob moves the fold line: at 0.5 the fold engages far below the
// refusal line; below the line the projection is byte-identical to a
// round without compaction; an unresolvable knob falls to the default,
// which is on.
func TestRunCompactFracKnob(t *testing.T) {
	t.Run("0.5 folds well before the refusal line", func(t *testing.T) {
		h := newHarness(t)
		p := newFakeProvider(foldWindow, 16384,
			fakeTurn{Text: "half checkpoint"},
			fakeTurn{Calls: []protocol.ToolCall{deliverCall("c1", `{"summary": "carried on"}`)}},
		)
		req := testRequest(h.worktree, strings.Repeat("p", 100_000))
		res := runRound(h, nil, p, req, Knobs{CompactFrac: 0.5})

		if term := terminalOf(t, res); term.Kind != protocol.EventDelivered {
			t.Fatalf("terminal %s (err %v), want the fold at the lower line", term.Kind, res.err)
		}
		calls := p.recorded()
		if len(calls) != 2 || len(calls[0].Tool) != 0 {
			t.Fatalf("%d stream calls (first: %d tools), want the summary request to fire at 0.5", len(calls), len(calls[0].Tool))
		}
	})

	t.Run("below the line the projection is untouched", func(t *testing.T) {
		h := newHarness(t)
		prompt := strings.Repeat("q", 20_000)
		p := newFakeProvider(foldWindow, 16384,
			fakeTurn{Calls: []protocol.ToolCall{deliverCall("c1", `{"summary": "plain"}`)}},
		)
		req := testRequest(h.worktree, prompt)
		res := runRound(h, nil, p, req, Knobs{CompactFrac: 0.5})

		if term := terminalOf(t, res); term.Kind != protocol.EventDelivered {
			t.Fatalf("terminal %s (err %v), want the plain round", term.Kind, res.err)
		}
		calls := p.recorded()
		if len(calls) != 1 {
			t.Fatalf("%d stream calls, want exactly the work request", len(calls))
		}
		conv := calls[0].Conv
		if len(conv) != 2 || conv[1].Kind != protocol.MessageUser || conv[1].Text != prompt {
			t.Errorf("below-threshold request = %d messages (tail %+v), want the projection byte-identical", len(conv), conv[len(conv)-1])
		}
		rows := replaySeqs(t, h, streamSession(t, res))
		if len(rows) != 4 {
			t.Fatalf("store holds %d rows, want the four plain rows (no compaction row)", len(rows))
		}
		for _, r := range rows {
			if r.Seq < 0 {
				t.Errorf("row %q rides seq %d, want every row stored — below the line nothing folds", r.Text, r.Seq)
			}
		}
	})

	t.Run("NaN falls to the default and folds", func(t *testing.T) {
		h := newHarness(t)
		p := newFakeProvider(foldWindow, 16384,
			fakeTurn{Text: "default checkpoint"},
			fakeTurn{Calls: []protocol.ToolCall{deliverCall("c1", `{"summary": "carried on"}`)}},
		)
		req := testRequest(h.worktree, strings.Repeat("p", 300_000))
		res := runRound(h, nil, p, req, Knobs{CompactFrac: math.NaN()})

		if term := terminalOf(t, res); term.Kind != protocol.EventDelivered {
			t.Fatalf("terminal %s (err %v), want an unresolvable knob to land on the on-by-default fraction", term.Kind, res.err)
		}
		calls := p.recorded()
		if len(calls) != 2 || len(calls[0].Tool) != 0 {
			t.Fatalf("%d stream calls (first: %d tools), want the default fraction's fold", len(calls), len(calls[0].Tool))
		}
	})
}

// A failing summary request is the round's death with the provider error
// surfaced as-is, one attempt, and nothing persisted (Q2's write-last
// ordering) — the re-drive restarts from the untouched raw rows.
func TestRunFailingSummaryRequestFailsRoundAndLeavesStoreUntouched(t *testing.T) {
	h := newHarness(t)
	p := newFakeProvider(foldWindow, 16384,
		fakeTurn{Fail: &provider.WireError{Class: protocol.ErrTerminal, Kind: "summary_boom"}},
	)
	req := testRequest(h.worktree, strings.Repeat("p", 300_000))
	res := runRound(h, nil, p, req, Knobs{})

	assertStream(t, res, req.RoundID)
	term := terminalOf(t, res)
	if term.Kind != protocol.EventFailed {
		t.Fatalf("terminal %s (err %v), want the round dead on its summary", term.Kind, res.err)
	}
	payload := failedPayload(t, term)
	if payload.Class != protocol.ClassTerminal {
		t.Fatalf("failure class %q, want the provider taxonomy's terminal", payload.Class)
	}
	if !strings.Contains(payload.Reason, "compaction") || !strings.Contains(payload.Reason, "summary_boom") {
		t.Errorf("failure reason %q does not carry the compaction context and the provider error", payload.Reason)
	}
	if res.err == nil || !errors.Is(res.err, protocol.ErrTerminal) {
		t.Errorf("error %v does not carry the provider's class", res.err)
	}
	if got := len(p.recorded()); got != 1 {
		t.Errorf("%d stream calls, want exactly one attempt — no auto-retry on the summary", got)
	}
	rows := replaySeqs(t, h, streamSession(t, res))
	if len(rows) != 2 || rows[0].Seq != 0 || rows[1].Seq != 1 {
		t.Errorf("store holds %v, want the two raw rows untouched — a failed fold persists nothing", rows)
	}
}

// A fold that cannot make room changes nothing about the refusal: the
// oversized summary lands (persist-last — the row is already in), the
// rewritten projection still overflows, and preflight refuses. Compaction
// never truncates blindly.
func TestRunFoldThatCannotMakeRoomLeavesTheRefusalStanding(t *testing.T) {
	h := newHarness(t)
	p := newFakeProvider(foldWindow, 16384,
		fakeTurn{Text: strings.Repeat("s", 300_000)}, // a summary as oversized as its span
	)
	req := testRequest(h.worktree, strings.Repeat("p", 300_000))
	res := runRound(h, nil, p, req, Knobs{})

	assertStream(t, res, req.RoundID)
	term := terminalOf(t, res)
	if term.Kind != protocol.EventFailed {
		t.Fatalf("terminal %s (err %v), want the refusal standing after the fold", term.Kind, res.err)
	}
	payload := failedPayload(t, term)
	if payload.Class != protocol.ClassContextWindow {
		t.Fatalf("failure class %q, want context-window", payload.Class)
	}
	if res.err == nil || !errors.Is(res.err, protocol.ErrContextWindow) {
		t.Errorf("error %v does not carry protocol.ErrContextWindow", res.err)
	}
	if got := len(p.recorded()); got != 1 {
		t.Errorf("%d stream calls, want only the summary request — the refused work request never left", got)
	}
	// Persist-last: the row landed even though the round still refused.
	rows := replaySeqs(t, h, streamSession(t, res))
	if len(rows) != 2 || rows[0].Seq != 0 || rows[1].Seq != -1 {
		t.Errorf("projection = %v, want the persisted summary row-less at the span head", rows)
	}
}

// The cut rule: the folded span takes the call with its result, and the
// kept side opens at an assistant boundary — no kept-side result whose
// call folded. Inside the summary request, a huge tool result clips to
// head+tail with the omitted count named, while the stored row keeps full
// fidelity.
func TestRunFoldKeepsCallResultPairsAndClipsTheSummaryRequest(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	id, err := h.store.NewSession(ctx, "", nil)
	if err != nil {
		t.Fatalf("seed session: %v", err)
	}
	bigResult := strings.Repeat("x", 1000) + strings.Repeat("y", 3000) + strings.Repeat("z", 1000)
	seedRows(t, h, id,
		protocol.Message{Kind: protocol.MessageSystem, Text: "round one's system prompt"},
		protocol.Message{Kind: protocol.MessageUser, Text: strings.Repeat("u", 300_000)},
		protocol.Message{Kind: protocol.MessageToolCall, Calls: []protocol.ToolCall{
			{ID: "t1", Name: "read", Args: json.RawMessage(`{"path": "notes.txt"}`)},
		}},
		protocol.Message{Kind: protocol.MessageToolResult, CallID: "t1", Text: bigResult},
		protocol.Message{Kind: protocol.MessageAssistant, Text: "kept anchor"},
	)

	p := newFakeProvider(foldWindow, 16384,
		fakeTurn{Text: "checkpointed"},
		fakeTurn{Calls: []protocol.ToolCall{deliverCall("c1", `{"summary": "carried on"}`)}},
	)
	req := testRequest(h.worktree, "resume prompt")
	req.Session = id
	res := runRound(h, ctx, p, req, Knobs{})

	assertStream(t, res, req.RoundID)
	if term := terminalOf(t, res); term.Kind != protocol.EventDelivered {
		t.Fatalf("terminal %s (err %v), want the resumed round folded and delivered", term.Kind, res.err)
	}
	calls := p.recorded()
	if len(calls) != 2 {
		t.Fatalf("%d stream calls, want the summary request then the work request", len(calls))
	}

	sum := calls[0].Conv
	if len(sum) != 5 {
		t.Fatalf("summary request carries %d messages, want system + span(3) + ask", len(sum))
	}
	if sum[2].Kind != protocol.MessageToolCall || sum[2].Calls[0].ID != "t1" ||
		sum[3].Kind != protocol.MessageToolResult || sum[3].CallID != "t1" {
		t.Fatalf("span rows %+v / %+v, want the call riding with its result", sum[2], sum[3])
	}
	clipped := sum[3].Text
	if len(clipped) >= len(bigResult) {
		t.Fatalf("summary request carried the %d-char result verbatim, want it clipped", len(clipped))
	}
	if !strings.Contains(clipped, "3000 characters clipped") {
		t.Errorf("clip marker %q does not name the omission", clipped)
	}
	if !strings.HasPrefix(clipped, strings.Repeat("x", 1000)) || !strings.HasSuffix(clipped, strings.Repeat("z", 1000)) {
		t.Errorf("clipped result (%d chars, head %q) lost its head or tail", len(clipped), clipped[:min(20, len(clipped))])
	}
	if strings.Contains(clipped, "yyy") {
		t.Error("the clipped result kept its middle")
	}

	work := calls[1].Conv
	if len(work) != 4 {
		t.Fatalf("work request carries %d messages, want system + summary + kept tail(2)", len(work))
	}
	if work[2].Kind != protocol.MessageAssistant || work[2].Text != "kept anchor" ||
		work[3].Kind != protocol.MessageUser || work[3].Text != "resume prompt" {
		t.Errorf("kept tail = %+v / %+v, want the newest turns from an assistant boundary", work[2], work[3])
	}
	for _, m := range work {
		if m.Kind == protocol.MessageToolResult {
			t.Errorf("kept side opens with %s — a result whose call folded is a wire-invalid request", m.Kind)
		}
	}

	// The store truth: span [1,3] folded row-less; the raw rows keep the
	// call, its full result, and everything else — including the rows this
	// round appended past the fold.
	rows := replaySeqs(t, h, id)
	if len(rows) != 6 || rows[0].Seq != 0 || rows[1].Seq != -1 || rows[2].Seq != 4 || rows[3].Seq != 5 {
		t.Fatalf("projection after the fold = %v, want [0, -1, 4, 5, then this round's rows]", rows)
	}
	raw, err := h.store.Messages(ctx, id)
	if err != nil {
		t.Fatalf("messages: %v", err)
	}
	if len(raw) != 8 || raw[3].Text != bigResult {
		t.Errorf("raw rows hold %d entries (row 3: %d chars), want the untouched span with the full result", len(raw), len(raw[3].Text))
	}
}

// Chained compaction: a resume whose history already carries a projected
// summary folds the next span starting AFTER that summary's span — the
// summary rides row-less so the new [from, to] never overlaps what is
// already folded, and the store's projection chains both summaries.
func TestRunCompactionChainsAfterTheProjectedSpan(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	id, err := h.store.NewSession(ctx, "", nil)
	if err != nil {
		t.Fatalf("seed session: %v", err)
	}
	seedRows(t, h, id,
		protocol.Message{Kind: protocol.MessageSystem, Text: "round one's system prompt"},
		protocol.Message{Kind: protocol.MessageUser, Text: "the earlier span"},
		protocol.Message{Kind: protocol.MessageUser, Text: strings.Repeat("b", 300_000)},
	)
	first := protocol.Message{Kind: protocol.MessageUser, Text: "earlier summary"}
	if err := h.store.Compact(ctx, id, 1, 1, first); err != nil {
		t.Fatalf("compact the fixture's first span: %v", err)
	}

	p := newFakeProvider(foldWindow, 16384,
		fakeTurn{Text: "second checkpoint"},
		fakeTurn{Calls: []protocol.ToolCall{deliverCall("c1", `{"summary": "chained"}`)}},
	)
	req := testRequest(h.worktree, "carry on")
	req.Session = id
	res := runRound(h, ctx, p, req, Knobs{})

	assertStream(t, res, req.RoundID)
	if term := terminalOf(t, res); term.Kind != protocol.EventDelivered {
		t.Fatalf("terminal %s (err %v), want the chained fold — an overlapping span would have died in Store.Compact", term.Kind, res.err)
	}
	work := p.recorded()[1].Conv
	if len(work) != 3 || work[1].Kind != protocol.MessageUser || work[1].Text != "second checkpoint" || work[2].Text != "carry on" {
		t.Errorf("work request = %+v, want the newest summary replacing what it folds", work)
	}
	for _, m := range work {
		if m.Text == "earlier summary" {
			t.Error("the superseded summary still rides the request — the fold must replace it")
		}
	}

	rows := replaySeqs(t, h, id)
	if len(rows) != 6 || rows[0].Seq != 0 || rows[1].Seq != -1 || rows[2].Seq != -1 || rows[3].Seq != 3 {
		t.Errorf("projection = %v, want both summaries chained row-less at their span heads", rows)
	}
	if rows[1].Text != "earlier summary" || rows[2].Text != "second checkpoint" {
		t.Errorf("chained summaries = %q then %q, want first the span's, then the newest", rows[1].Text, rows[2].Text)
	}
}

// A span with no stored row in it folds nothing: the whole projection is
// summaries, there is nothing to persist, no summary request leaves, and
// the overflow lands on preflight's refusal — compaction never truncates
// blindly.
func TestRunProjectedOnlySpanFoldsNothingAndRefuses(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	id, err := h.store.NewSession(ctx, "", nil)
	if err != nil {
		t.Fatalf("seed session: %v", err)
	}
	seedRows(t, h, id,
		protocol.Message{Kind: protocol.MessageSystem, Text: "round one's system prompt"},
		protocol.Message{Kind: protocol.MessageUser, Text: strings.Repeat("b", 300_000)},
	)
	hugeSummary := protocol.Message{Kind: protocol.MessageUser, Text: strings.Repeat("s", 300_000)}
	if err := h.store.Compact(ctx, id, 1, 1, hugeSummary); err != nil {
		t.Fatalf("compact the fixture's span: %v", err)
	}

	p := newFakeProvider(foldWindow, 16384, fakeTurn{}) // nothing may consume a turn
	req := testRequest(h.worktree, "carry on")
	req.Session = id
	res := runRound(h, ctx, p, req, Knobs{})

	assertStream(t, res, req.RoundID)
	term := terminalOf(t, res)
	if term.Kind != protocol.EventFailed {
		t.Fatalf("terminal %s (err %v), want the refusal standing", term.Kind, res.err)
	}
	if payload := failedPayload(t, term); payload.Class != protocol.ClassContextWindow {
		t.Fatalf("failure class %q, want context-window", payload.Class)
	}
	if got := len(p.recorded()); got != 0 {
		t.Errorf("%d stream calls, want 0 — a summary of summaries is no summary at all", got)
	}
	rows := replaySeqs(t, h, id)
	if len(rows) != 3 || rows[0].Seq != 0 || rows[1].Seq != -1 || rows[2].Seq != 2 {
		t.Errorf("projection = %v, want the fixture's summary untouched and no second row", rows)
	}
}
