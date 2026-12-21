package loop

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/daedalus-garage/hands/internal/config"
	"github.com/daedalus-garage/hands/internal/provider"
	"github.com/daedalus-garage/hands/internal/session"
	"github.com/daedalus-garage/hands/internal/tools"
	"github.com/daedalus-garage/hands/protocol"
)

// The round loop (§2.4–§2.8) is exercised end-to-end against a scripted
// provider and the real tool set over a temp worktree: the tests pin the
// observable contract — the typed event stream with exactly one terminal
// event, the durable store rows, and the request shape the wire sees.

// fakeTurn is one scripted provider reply.
type fakeTurn struct {
	Text     string
	Calls    []protocol.ToolCall
	Usage    *provider.Usage
	Fail     error         // returned by Stream before any channel exists
	Block    bool          // the stream emits nothing and closes only on ctx done
	Wedged   bool          // the stream emits nothing, ignores its context, and never closes on cancellation — closed late purely as a goroutine leak guard
	Stall    bool          // the stream emits its content, then goes silent until ctx done
	Alive    int           // keep-alive liveness events dripped before the turn's payload
	AliveGap time.Duration // pause between the dripped liveness events (paced from the consumer's side)
}

// streamCall records one Stream invocation's observable inputs.
type streamCall struct {
	Conv     []protocol.Message
	Tool     []string // offered tool names, in order
	Force    string
	MaxOut   int64
	OptsSent int // CallOptions the loop passed (their values are opaque here)
}

// fakeProvider replays script, one turn per Stream call.
type fakeProvider struct {
	mu     sync.Mutex
	script []fakeTurn
	calls  []*streamCall
	window int64
	defOut int64
}

func newFakeProvider(window, defOut int64, turns ...fakeTurn) *fakeProvider {
	if window <= 0 {
		window = 200_000
	}
	if defOut <= 0 {
		defOut = 16384
	}
	return &fakeProvider{script: turns, window: window, defOut: defOut}
}

func (f *fakeProvider) Stream(ctx context.Context, conv []protocol.Message, ts []provider.Tool, force string, opts ...provider.CallOption) (<-chan provider.WireEvent, error) {
	f.mu.Lock()
	i := len(f.calls)
	call := &streamCall{
		Conv:     append([]protocol.Message(nil), conv...),
		Force:    force,
		MaxOut:   f.defOut,
		OptsSent: len(opts),
	}
	for _, t := range ts {
		call.Tool = append(call.Tool, t.Name)
	}
	f.calls = append(f.calls, call)
	f.mu.Unlock()
	if i >= len(f.script) {
		return nil, fmt.Errorf("fake provider: no scripted turn %d", i)
	}
	turn := f.script[i]
	if turn.Fail != nil {
		return nil, turn.Fail
	}
	ch := make(chan provider.WireEvent, 8)
	if turn.Block {
		go func() {
			<-ctx.Done()
			close(ch)
		}()
		return ch, nil
	}
	if turn.Wedged {
		// A wedged stream: emits nothing, ignores its context, never
		// closes on cancellation — the provider shape the direct kill
		// watch in the drain's select exists for. The late close is a
		// goroutine leak guard only; the context is deliberately not
		// watched.
		go func() {
			time.Sleep(10 * time.Second)
			close(ch)
		}()
		return ch, nil
	}
	if turn.Stall {
		go func() {
			if turn.Text != "" {
				ch <- provider.WireEvent{Kind: provider.WireText, Text: turn.Text}
			}
			for _, c := range turn.Calls {
				ch <- provider.WireEvent{Kind: provider.WireToolCall, Call: c}
			}
			<-ctx.Done() // content delivered, then event-silence until the request dies
			close(ch)
		}()
		return ch, nil
	}
	feed := func() {
		for i := 0; i < turn.Alive; i++ {
			if turn.AliveGap > 0 && i > 0 {
				time.Sleep(turn.AliveGap)
			}
			ch <- provider.WireEvent{Kind: provider.WireAlive}
		}
		if turn.Text != "" {
			ch <- provider.WireEvent{Kind: provider.WireText, Text: turn.Text}
		}
		for _, c := range turn.Calls {
			ch <- provider.WireEvent{Kind: provider.WireToolCall, Call: c}
		}
		if turn.Usage != nil {
			ch <- provider.WireEvent{Kind: provider.WireUsage, Usage: *turn.Usage}
		}
		close(ch)
	}
	if turn.AliveGap > 0 {
		go feed() // paced: the consumer receives the events over real time
		return ch, nil
	}
	feed()
	return ch, nil
}

func (f *fakeProvider) Window() (int64, int64) { return f.window, f.defOut }

func (f *fakeProvider) recorded() []*streamCall {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]*streamCall(nil), f.calls...)
}

// harness is one round's test rig: a temp worktree, a real tool set, and a
// fresh store.
type harness struct {
	t        *testing.T
	worktree string
	store    *session.Store
	set      *tools.Set
}

func newHarness(t *testing.T) *harness {
	t.Helper()
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "notes.txt"), []byte("alpha line\nbeta line\n"), 0o644); err != nil {
		t.Fatalf("seed worktree: %v", err)
	}
	store, err := session.Open(filepath.Join(t.TempDir(), "hands.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	t.Cleanup(func() { store.Close() })
	set, err := tools.New(dir, deliverSpec())
	if err != nil {
		t.Fatalf("tool set: %v", err)
	}
	return &harness{t: t, worktree: dir, store: store, set: set}
}

func deliverSpec() protocol.DeliverySpec {
	return protocol.DeliverySpec{
		Name:   "deliver",
		Schema: json.RawMessage(`{"type":"object","required":["summary"],"properties":{"summary":{"type":"string"},"files_changed":{"type":"array","items":{"type":"string"}}}}`),
	}
}

func toolCall(id, name, args string) protocol.ToolCall {
	return protocol.ToolCall{ID: id, Name: name, Args: json.RawMessage(args)}
}

func deliverCall(id, args string) protocol.ToolCall {
	return toolCall(id, "deliver", args)
}

// result is one finished round: its event stream, terminal event, and
// Run's error.
type result struct {
	events []protocol.Event
	term   protocol.Event
	err    error
	h      *harness
}

func runRound(h *harness, ctx context.Context, p provider.Provider, req protocol.Request, knobs Knobs) *result {
	h.t.Helper()
	if ctx == nil {
		ctx = context.Background()
	}
	res := &result{h: h}
	res.term, res.err = Run(ctx, p, h.store, h.set, req, knobs, func(ev protocol.Event) {
		res.events = append(res.events, ev)
	})
	return res
}

func testRequest(worktree, prompt string) protocol.Request {
	return protocol.Request{
		RoundID:  "round-1",
		Worktree: worktree,
		Prompt:   prompt,
		Delivery: deliverSpec(),
	}
}

// terminalOf asserts the terminal contract — exactly one of delivered,
// partial, or failed, and it is the stream's last event (§2.7).
func terminalOf(t *testing.T, res *result) protocol.Event {
	t.Helper()
	var terms []protocol.Event
	for _, ev := range res.events {
		switch ev.Kind {
		case protocol.EventDelivered, protocol.EventPartial, protocol.EventFailed:
			terms = append(terms, ev)
		}
	}
	if len(terms) != 1 {
		t.Fatalf("round emitted %d terminal events (%v), want exactly one", len(terms), kinds(res.events))
	}
	if last := res.events[len(res.events)-1]; last.Seq != terms[0].Seq || last.Kind != terms[0].Kind {
		t.Fatalf("terminal event is not last: stream %v", kinds(res.events))
	}
	if res.term.Kind != terms[0].Kind {
		t.Fatalf("Run returned %s but streamed %s", res.term.Kind, terms[0].Kind)
	}
	return terms[0]
}

// assertStream stamps: every event carries the round id and gapless seqs
// from 0 (D10), and started opens the round with the session token.
func assertStream(t *testing.T, res *result, roundID string) string {
	t.Helper()
	for i, ev := range res.events {
		if ev.RoundID != roundID {
			t.Errorf("event %d carries round id %q, want %q", i, ev.RoundID, roundID)
		}
		if ev.Seq != int64(i) {
			t.Errorf("event %d has seq %d, want gapless %d", i, ev.Seq, i)
		}
	}
	if len(res.events) == 0 || res.events[0].Kind != protocol.EventStarted {
		t.Fatalf("round did not open with started: %v", kinds(res.events))
	}
	started, ok := res.events[0].Payload.(protocol.StartedPayload)
	if !ok || started.Session == "" {
		t.Fatalf("started payload %v lacks the session token", res.events[0].Payload)
	}
	return started.Session
}

func kinds(evs []protocol.Event) []string {
	out := make([]string, len(evs))
	for i, ev := range evs {
		out[i] = string(ev.Kind)
	}
	return out
}

func wantKinds(t *testing.T, res *result, want ...string) {
	t.Helper()
	if got := strings.Join(kinds(res.events), ","); got != strings.Join(want, ",") {
		t.Fatalf("event kinds %v, want %v", kinds(res.events), want)
	}
}

func failedPayload(t *testing.T, term protocol.Event) protocol.FailedPayload {
	t.Helper()
	p, ok := term.Payload.(protocol.FailedPayload)
	if !ok {
		t.Fatalf("failed payload is %T", term.Payload)
	}
	return p
}

// The vertical slice: a read, then a delivery — events in order, one
// terminal, and every completed message durably stored.
func TestRunReadsThenDelivers(t *testing.T) {
	h := newHarness(t)
	p := newFakeProvider(0, 0,
		fakeTurn{Calls: []protocol.ToolCall{toolCall("c1", "read", `{"path": "notes.txt"}`)}},
		fakeTurn{Calls: []protocol.ToolCall{deliverCall("c2", `{"summary": "done"}`)}},
	)
	req := testRequest(h.worktree, "summarize notes.txt")
	res := runRound(h, nil, p, req, Knobs{})

	session := assertStream(t, res, req.RoundID)
	term := terminalOf(t, res)
	if term.Kind != protocol.EventDelivered {
		t.Fatalf("terminal %s with error %v, want delivered", term.Kind, res.err)
	}
	if res.err != nil {
		t.Fatalf("delivered round returned error %v", res.err)
	}
	payload, ok := term.Payload.(protocol.DeliveredPayload)
	if !ok || !strings.Contains(string(payload.Payload), "done") {
		t.Fatalf("delivered payload %#v, want the delivery's summary", term.Payload)
	}
	wantKinds(t, res,
		"started", "tool_call", "tool_result", "tool_call", "tool_result", "delivered")

	// The store holds the round's truth: system, prompt, and each turn.
	replay, err := h.store.Replay(context.Background(), session)
	if err != nil {
		t.Fatalf("replay: %v", err)
	}
	want := []protocol.MessageKind{
		protocol.MessageSystem, protocol.MessageUser,
		protocol.MessageToolCall, protocol.MessageToolResult,
		protocol.MessageToolCall, protocol.MessageToolResult,
	}
	if len(replay) != len(want) {
		t.Fatalf("replay holds %d rows, want %d", len(replay), len(want))
	}
	for i := range want {
		if replay[i].Kind != want[i] {
			t.Errorf("replay row %d is %s, want %s", i, replay[i].Kind, want[i])
		}
	}
	if replay[3].Text == "" || !strings.Contains(replay[3].Text, "alpha line") {
		t.Errorf("stored tool result %q lost the read's content", replay[3].Text)
	}
}

// The delivery payload's optional `content` passthrough: the full
// deliverable the model supplied rides the delivered event's payload
// beside the summary — hands surfaces what the model wrote and never
// interprets it.
func TestRunDeliveredPayloadCarriesContent(t *testing.T) {
	h := newHarness(t)
	p := newFakeProvider(0, 0,
		fakeTurn{Calls: []protocol.ToolCall{deliverCall("c1", `{"summary": "done", "content": "the full deliverable text"}`)}},
	)
	req := testRequest(h.worktree, "work")
	res := runRound(h, nil, p, req, Knobs{})

	assertStream(t, res, req.RoundID)
	term := terminalOf(t, res)
	if term.Kind != protocol.EventDelivered {
		t.Fatalf("terminal %s with error %v, want delivered", term.Kind, res.err)
	}
	payload, ok := term.Payload.(protocol.DeliveredPayload)
	if !ok {
		t.Fatalf("delivered payload %#v, want protocol.DeliveredPayload", term.Payload)
	}
	var v struct {
		Summary string `json:"summary"`
		Content string `json:"content"`
	}
	if err := json.Unmarshal(payload.Payload, &v); err != nil {
		t.Fatalf("delivered payload %s is not JSON: %v", payload.Payload, err)
	}
	if v.Summary != "done" || v.Content != "the full deliverable text" {
		t.Errorf("delivered payload %s, want summary and content carried through", payload.Payload)
	}
}

// The first request carries the assembled system prompt, the prompt as the
// opening user turn, the whole tool set, and a free tool choice; the
// preflight's output clamp rides the CallOption (its value is the wire's
// contract — pinned against the real wire below).
func TestRunFirstRequestShape(t *testing.T) {
	h := newHarness(t)
	p := newFakeProvider(0, 0,
		fakeTurn{Calls: []protocol.ToolCall{deliverCall("c1", `{"summary": "ok"}`)}},
	)
	req := testRequest(h.worktree, "do the thing")
	res := runRound(h, nil, p, req, Knobs{})
	terminalOf(t, res)

	calls := p.recorded()
	if len(calls) != 1 {
		t.Fatalf("%d stream calls, want 1", len(calls))
	}
	call := calls[0]
	if len(call.Conv) != 2 {
		t.Fatalf("first request carries %d messages, want system + user", len(call.Conv))
	}
	if call.Conv[0].Kind != protocol.MessageSystem ||
		!strings.HasPrefix(call.Conv[0].Text, "You are the agent of hands") {
		t.Fatalf("first message %s/%q is not the assembled system prompt", call.Conv[0].Kind, call.Conv[0].Text)
	}
	if !strings.Contains(call.Conv[0].Text, h.worktree) {
		t.Error("system prompt does not name the worktree")
	}
	if call.Conv[1].Kind != protocol.MessageUser || call.Conv[1].Text != "do the thing" {
		t.Errorf("second message %s/%q, want the prompt", call.Conv[1].Kind, call.Conv[1].Text)
	}
	if call.Force != "" {
		t.Errorf("working phase forced tool_choice %q, want free choice", call.Force)
	}
	has := func(name string) bool {
		for _, n := range call.Tool {
			if n == name {
				return true
			}
		}
		return false
	}
	for _, name := range []string{"read", "note", "deliver"} {
		if !has(name) {
			t.Errorf("tool set lacks %q: %v", name, call.Tool)
		}
	}
	if call.OptsSent != 1 {
		t.Errorf("request carried %d CallOptions, want the preflight clamp", call.OptsSent)
	}
	if call.MaxOut != 16384 {
		t.Errorf("request max output %d, want the configured default", call.MaxOut)
	}
}

// A window too small for the prompt is refused before anything is sent:
// failed with the declared context-window class (§2.4, §7).
func TestRunPreflightRefusesOversizedPrompt(t *testing.T) {
	h := newHarness(t)
	p := newFakeProvider(5000, 16384, fakeTurn{})
	req := testRequest(h.worktree, "do the thing")
	res := runRound(h, nil, p, req, Knobs{})

	assertStream(t, res, req.RoundID)
	term := terminalOf(t, res)
	if term.Kind != protocol.EventFailed {
		t.Fatalf("terminal %s, want failed", term.Kind)
	}
	payload := failedPayload(t, term)
	if payload.Class != protocol.ClassContextWindow {
		t.Fatalf("failure class %q, want context-window", payload.Class)
	}
	if res.err == nil || !errors.Is(res.err, protocol.ErrContextWindow) {
		t.Fatalf("error %v does not carry protocol.ErrContextWindow", res.err)
	}
	if got := len(p.recorded()); got != 0 {
		t.Errorf("%d requests left for the wire, want 0", got)
	}
}

// A turn with no tool call earns one reminder; the second consecutive one
// fails the round declared (§2.6).
func TestRunNoToolCallTolerance(t *testing.T) {
	h := newHarness(t)
	p := newFakeProvider(0, 0, fakeTurn{Text: "thinking about it"}, fakeTurn{Text: "still thinking"})
	req := testRequest(h.worktree, "work")
	res := runRound(h, nil, p, req, Knobs{})

	assertStream(t, res, req.RoundID)
	term := terminalOf(t, res)
	if term.Kind != protocol.EventFailed {
		t.Fatalf("terminal %s, want failed", term.Kind)
	}
	payload := failedPayload(t, term)
	if payload.Class != protocol.ClassNoDelivery {
		t.Fatalf("failure class %q, want no-delivery", payload.Class)
	}
	calls := p.recorded()
	if len(calls) != 2 {
		t.Fatalf("%d stream calls, want 2", len(calls))
	}
	last := calls[1].Conv[len(calls[1].Conv)-1]
	if last.Kind != protocol.MessageUser || !strings.Contains(last.Text, "made no tool call") {
		t.Errorf("reminder not recorded before the second turn: %+v", last)
	}
}

// A settled turn's reply crosses to the caller as a text event (§2.7): a
// reply without a tool call is exactly the turn whose output would
// otherwise strand in the store, so the deliver payload alone is not the
// round's caller-visible output.
func TestRunReplyTextCrossesToTheCaller(t *testing.T) {
	h := newHarness(t)
	p := newFakeProvider(0, 0,
		fakeTurn{Text: "reading the notes first"},
		fakeTurn{Calls: []protocol.ToolCall{deliverCall("c1", `{"summary": "done"}`)}},
	)
	req := testRequest(h.worktree, "work")
	res := runRound(h, nil, p, req, Knobs{})

	assertStream(t, res, req.RoundID)
	term := terminalOf(t, res)
	if term.Kind != protocol.EventDelivered {
		t.Fatalf("terminal %s (err %v), want delivered", term.Kind, res.err)
	}
	wantKinds(t, res, "started", "text", "tool_call", "tool_result", "delivered")
	var replies []string
	for _, ev := range res.events {
		if p, ok := ev.Payload.(protocol.TextPayload); ok {
			replies = append(replies, p.Text)
		}
	}
	if len(replies) != 1 || replies[0] != "reading the notes first" {
		t.Errorf("text events carried %q, want the one reply verbatim", replies)
	}
}

// The reply text crosses verbatim and uncapped — the event cap truncates
// tool_result payloads only (§2.7) — and it rides a turn that also calls
// tools, not just a no-tool reply.
func TestRunReplyTextIsVerbatimAndUncapped(t *testing.T) {
	h := newHarness(t)
	// Varied words, not one repeated: past the tool_result event cap, yet
	// healthy — only a looping reply takes the repetition cropper's cut.
	big := uniqueWords(0, 800)
	p := newFakeProvider(0, 0,
		fakeTurn{Text: big, Calls: []protocol.ToolCall{toolCall("c1", "read", `{"path": "notes.txt"}`)}},
		fakeTurn{Calls: []protocol.ToolCall{deliverCall("c2", `{"summary": "done"}`)}},
	)
	req := testRequest(h.worktree, "read and answer")
	res := runRound(h, nil, p, req, Knobs{})

	assertStream(t, res, req.RoundID)
	term := terminalOf(t, res)
	if term.Kind != protocol.EventDelivered {
		t.Fatalf("terminal %s (err %v), want delivered", term.Kind, res.err)
	}
	wantKinds(t, res, "started", "text", "tool_call", "tool_result", "tool_call", "tool_result", "delivered")
	for _, ev := range res.events {
		if p, ok := ev.Payload.(protocol.TextPayload); ok {
			if p.Text != big {
				t.Errorf("text event is %d runes, want the reply verbatim at %d runes, uncapped",
					len([]rune(p.Text)), len([]rune(big)))
			}
			return
		}
	}
	t.Error("the turn's reply never crossed as a text event")
}

// An empty settled turn — no text, no calls — crosses no text event; its
// only answer is the tolerance reminder (§2.6).
func TestRunEmptyTurnEmitsNoTextEvent(t *testing.T) {
	h := newHarness(t)
	p := newFakeProvider(0, 0,
		fakeTurn{},
		fakeTurn{Calls: []protocol.ToolCall{deliverCall("c1", `{"summary": "recovered"}`)}},
	)
	req := testRequest(h.worktree, "work")
	res := runRound(h, nil, p, req, Knobs{})

	assertStream(t, res, req.RoundID)
	term := terminalOf(t, res)
	if term.Kind != protocol.EventDelivered {
		t.Fatalf("terminal %s (err %v), want delivered", term.Kind, res.err)
	}
	wantKinds(t, res, "started", "tool_call", "tool_result", "delivered")
}

// The same successful call three times in a row is livelock; refusals and
// errors break the pattern — a told model is a correcting model (§2.4, §7).
func TestRunLivelockKillsOnThirdIdenticalCall(t *testing.T) {
	h := newHarness(t)
	same := protocol.ToolCall{ID: "c1", Name: "read", Args: json.RawMessage(`{"path": "notes.txt"}`)}
	p := newFakeProvider(0, 0,
		fakeTurn{Calls: []protocol.ToolCall{same}},
		fakeTurn{Calls: []protocol.ToolCall{same}},
		fakeTurn{Calls: []protocol.ToolCall{same}},
	)
	req := testRequest(h.worktree, "loop away")
	res := runRound(h, nil, p, req, Knobs{})

	assertStream(t, res, req.RoundID)
	term := terminalOf(t, res)
	if term.Kind != protocol.EventFailed {
		t.Fatalf("terminal %s, want failed", term.Kind)
	}
	payload := failedPayload(t, term)
	if payload.Class != protocol.ClassLivelock {
		t.Fatalf("failure class %q, want livelock", payload.Class)
	}
	if !strings.Contains(payload.Reason, "three times in a row") {
		t.Errorf("reason %q does not name the livelock", payload.Reason)
	}
}

// A failing call is not livelock: three identical refused reads keep the
// round alive, and the model can still close with a delivery.
func TestRunLivelockIgnoresFailingCalls(t *testing.T) {
	h := newHarness(t)
	miss := protocol.ToolCall{ID: "c1", Name: "read", Args: json.RawMessage(`{"path": "absent.txt"}`)}
	p := newFakeProvider(0, 0,
		fakeTurn{Calls: []protocol.ToolCall{miss}},
		fakeTurn{Calls: []protocol.ToolCall{miss}},
		fakeTurn{Calls: []protocol.ToolCall{miss}},
		fakeTurn{Calls: []protocol.ToolCall{deliverCall("c2", `{"summary": "gave up on that file"}`)}},
	)
	req := testRequest(h.worktree, "try that file")
	res := runRound(h, nil, p, req, Knobs{})

	term := terminalOf(t, res)
	if term.Kind != protocol.EventDelivered {
		t.Fatalf("terminal %s (err %v), want delivered — failed calls are not livelock", term.Kind, res.err)
	}
}

// Ten consecutive failed or refused calls strike the round out declared
// stalled (§2.6): a regenerated failing call — new args every turn —
// escapes the byte-identical livelock brake, so the failed-run cap is the
// only bound on that shape.
func TestRunStalledAfterTenConsecutiveFailedCalls(t *testing.T) {
	h := newHarness(t)
	turns := make([]fakeTurn, 0, failCap+1)
	for i := 1; i <= failCap-1; i++ {
		turns = append(turns, fakeTurn{Calls: []protocol.ToolCall{
			toolCall(fmt.Sprintf("f%d", i), "read", fmt.Sprintf(`{"path": "absent-%d.txt"}`, i)),
		}})
	}
	// The run's last strike is a refusal, not an error: both prefixes of
	// the closed result vocabulary count as a failed call.
	turns = append(turns, fakeTurn{Calls: []protocol.ToolCall{
		toolCall("fx", "read", `{"path": ".env"}`),
	}})
	turns = append(turns, fakeTurn{Calls: []protocol.ToolCall{deliverCall("cd", `{"summary": "never reached"}`)}})
	p := newFakeProvider(0, 0, turns...)
	req := testRequest(h.worktree, "try and retry")
	res := runRound(h, nil, p, req, Knobs{})

	assertStream(t, res, req.RoundID)
	term := terminalOf(t, res)
	if term.Kind != protocol.EventFailed {
		t.Fatalf("terminal %s, want failed", term.Kind)
	}
	payload := failedPayload(t, term)
	if payload.Class != protocol.ClassStalled {
		t.Fatalf("failure class %q, want stalled", payload.Class)
	}
	if !strings.Contains(payload.Reason, fmt.Sprintf("%d tool calls in a row all failed", failCap)) {
		t.Errorf("reason %q does not name the failed run", payload.Reason)
	}
	if res.err == nil || !errors.Is(res.err, protocol.ErrTerminal) {
		t.Errorf("error %v does not carry protocol.ErrTerminal", res.err)
	}
	want := []string{"started"}
	for i := 0; i < failCap; i++ {
		want = append(want, "tool_call", "tool_result")
	}
	wantKinds(t, res, append(want, "failed")...)
	if got := len(p.recorded()); got != failCap {
		t.Errorf("%d requests hit the wire, want the cap to stop it at %d", got, failCap)
	}
}

// Any success resets the failed run: a round that finds its footing after
// near-cap failures still delivers (§2.6).
func TestRunSuccessResetsStalledRun(t *testing.T) {
	h := newHarness(t)
	turns := make([]fakeTurn, 0, failCap+2)
	for i := 1; i <= failCap-1; i++ {
		turns = append(turns, fakeTurn{Calls: []protocol.ToolCall{
			toolCall(fmt.Sprintf("f%d", i), "read", fmt.Sprintf(`{"path": "absent-%d.txt"}`, i)),
		}})
	}
	turns = append(turns, fakeTurn{Calls: []protocol.ToolCall{toolCall("ok", "read", `{"path": "notes.txt"}`)}})
	// Without the reset this failing call is strike failCap.
	turns = append(turns, fakeTurn{Calls: []protocol.ToolCall{
		toolCall("fx", "read", `{"path": "absent-after-success.txt"}`),
	}})
	turns = append(turns, fakeTurn{Calls: []protocol.ToolCall{deliverCall("cd", `{"summary": "got there"}`)}})
	p := newFakeProvider(0, 0, turns...)
	req := testRequest(h.worktree, "keep going")
	res := runRound(h, nil, p, req, Knobs{})

	assertStream(t, res, req.RoundID)
	term := terminalOf(t, res)
	if term.Kind != protocol.EventDelivered {
		t.Fatalf("terminal %s (err %v), want delivered — the success ended the failed run", term.Kind, res.err)
	}
}

// A call-free turn also ends a failed run (§2.6): the tolerance reminder's
// turn resets the strike count, so the next failing call starts fresh.
func TestRunCallFreeTurnResetsStalledRun(t *testing.T) {
	h := newHarness(t)
	turns := make([]fakeTurn, 0, failCap+3)
	for i := 1; i <= failCap-1; i++ {
		turns = append(turns, fakeTurn{Calls: []protocol.ToolCall{
			toolCall(fmt.Sprintf("f%d", i), "read", fmt.Sprintf(`{"path": "absent-%d.txt"}`, i)),
		}})
	}
	turns = append(turns, fakeTurn{Text: "let me reconsider"})
	// Without the reset this failing call is strike failCap.
	turns = append(turns, fakeTurn{Calls: []protocol.ToolCall{
		toolCall("fx", "read", `{"path": "absent-after-pause.txt"}`),
	}})
	turns = append(turns, fakeTurn{Calls: []protocol.ToolCall{deliverCall("cd", `{"summary": "recovered"}`)}})
	p := newFakeProvider(0, 0, turns...)
	req := testRequest(h.worktree, "think then act")
	res := runRound(h, nil, p, req, Knobs{})

	assertStream(t, res, req.RoundID)
	term := terminalOf(t, res)
	if term.Kind != protocol.EventDelivered {
		t.Fatalf("terminal %s (err %v), want delivered — the call-free turn ended the failed run", term.Kind, res.err)
	}
}

// An unknown tool name is result text, not a program error: the round
// carries on and can still deliver (§2.3).
func TestRunUnknownToolCallIsResultText(t *testing.T) {
	h := newHarness(t)
	p := newFakeProvider(0, 0,
		fakeTurn{Calls: []protocol.ToolCall{toolCall("c1", "ghost", `{}`)}},
		fakeTurn{Calls: []protocol.ToolCall{deliverCall("c2", `{"summary": "recovered"}`)}},
	)
	req := testRequest(h.worktree, "use your tools")
	res := runRound(h, nil, p, req, Knobs{})

	assertStream(t, res, req.RoundID)
	term := terminalOf(t, res)
	if term.Kind != protocol.EventDelivered {
		t.Fatalf("terminal %s (err %v), want delivered", term.Kind, res.err)
	}
	var resultText string
	for _, ev := range res.events {
		if p, ok := ev.Payload.(protocol.ToolResultPayload); ok && p.CallID == "c1" {
			resultText = p.Text
		}
	}
	if !strings.Contains(resultText, "unknown tool") {
		t.Errorf("unknown-tool result %q does not name the problem", resultText)
	}
}

// A schema-violating delivery never fails the round and earns no
// correction round: one warning names the violations, the parseable
// payload is salvaged, and the round closes partial with it (§2.6).
func TestRunViolatingDeliveryClosesPartial(t *testing.T) {
	h := newHarness(t)
	p := newFakeProvider(0, 0,
		fakeTurn{Calls: []protocol.ToolCall{deliverCall("c1", `{"summary": 123}`)}},
		fakeTurn{Calls: []protocol.ToolCall{deliverCall("c2", `{"summary": "never reached"}`)}},
	)
	req := testRequest(h.worktree, "deliver properly")
	res := runRound(h, nil, p, req, Knobs{})

	assertStream(t, res, req.RoundID)
	term := terminalOf(t, res)
	if term.Kind != protocol.EventPartial {
		t.Fatalf("terminal %s (err %v), want partial — a violating delivery is alert-only, never a failure", term.Kind, res.err)
	}
	if res.err != nil {
		t.Fatalf("partial round returned error %v", res.err)
	}
	payload, ok := term.Payload.(protocol.PartialPayload)
	if !ok {
		t.Fatalf("partial payload is %T", term.Payload)
	}
	if !strings.Contains(string(payload.Payload), "123") {
		t.Errorf("partial payload %s lost the violating delivery", payload.Payload)
	}
	if !strings.Contains(payload.Reason, "delivery accepted with violations") ||
		!strings.Contains(payload.Reason, "payload.summary is not a string") {
		t.Errorf("partial reason %q does not name the violations", payload.Reason)
	}

	warns := 0
	for _, ev := range res.events {
		if w, ok := ev.Payload.(protocol.WarningPayload); ok && strings.Contains(w.Message, "accepted with violations") {
			warns++
			if !strings.Contains(w.Message, "payload.summary is not a string") {
				t.Errorf("violation warning %q does not name the schema breach", w.Message)
			}
		}
	}
	if warns != 1 {
		t.Errorf("%d violation warnings, want exactly one declared alert", warns)
	}

	// No correction round: the round closed on the first delivery, and the
	// scripted second turn was never consumed — the model was never asked
	// to resubmit.
	if got := len(p.recorded()); got != 1 {
		t.Errorf("%d stream calls, want 1 — no correction round on a violating delivery", got)
	}
}

// The delivery tool refusing its arguments is one free retry: the reason
// rides the tool result, the round carries on, and the corrected second
// attempt delivers (§2.6).
func TestRunDeliveryRefusalEarnsFreeRetry(t *testing.T) {
	h := newHarness(t)
	p := newFakeProvider(0, 0,
		fakeTurn{Calls: []protocol.ToolCall{deliverCall("c1", "")}},
		fakeTurn{Calls: []protocol.ToolCall{deliverCall("c2", `{"summary": "second shape"}`)}},
	)
	req := testRequest(h.worktree, "deliver properly")
	res := runRound(h, nil, p, req, Knobs{})

	assertStream(t, res, req.RoundID)
	term := terminalOf(t, res)
	if term.Kind != protocol.EventDelivered {
		t.Fatalf("terminal %s (err %v), want delivered after the free retry", term.Kind, res.err)
	}
	if got := len(p.recorded()); got != 2 {
		t.Errorf("%d stream calls, want 2 — the refusal must earn the retry turn", got)
	}
	var refusal string
	for _, ev := range res.events {
		if r, ok := ev.Payload.(protocol.ToolResultPayload); ok && r.CallID == "c1" {
			refusal = r.Text
		}
	}
	if !strings.HasPrefix(refusal, "error:") {
		t.Errorf("refused delivery result %q does not speak the error vocabulary", refusal)
	}
}

// The delivery tool refusing its arguments twice fails the round declared
// delivery-invalid — the round's only delivery death (§2.6).
func TestRunDeliveryRejectedTwiceFails(t *testing.T) {
	h := newHarness(t)
	p := newFakeProvider(0, 0,
		fakeTurn{Calls: []protocol.ToolCall{deliverCall("c1", "")}},
		fakeTurn{Calls: []protocol.ToolCall{deliverCall("c2", "")}},
	)
	req := testRequest(h.worktree, "deliver properly")
	res := runRound(h, nil, p, req, Knobs{})

	assertStream(t, res, req.RoundID)
	term := terminalOf(t, res)
	if term.Kind != protocol.EventFailed {
		t.Fatalf("terminal %s (err %v), want failed", term.Kind, res.err)
	}
	payload := failedPayload(t, term)
	if payload.Class != protocol.ClassDelivery {
		t.Fatalf("failure class %q, want delivery-invalid", payload.Class)
	}
	if !strings.Contains(payload.Reason, "rejected twice") {
		t.Errorf("reason %q does not say the arguments were rejected twice", payload.Reason)
	}
}

// A spent token cap brakes the round into the closing phase: warnings in
// the stream, the delivery tool only, forced choice, and a partial
// terminal naming the brake (§2.5). The 70% warning rides the next tool
// result.
func TestRunTokenBudgetBrakesIntoClosingPhase(t *testing.T) {
	h := newHarness(t)
	p := newFakeProvider(0, 0,
		fakeTurn{
			Calls: []protocol.ToolCall{toolCall("c1", "note", `{"text": "a finding"}`)},
			Usage: &provider.Usage{InputTokens: 150, CostSource: provider.CostTokensOnly},
		},
		fakeTurn{Calls: []protocol.ToolCall{deliverCall("c2", `{"summary": "what got done"}`)}},
	)
	req := testRequest(h.worktree, "work under a tiny cap")
	req.Budget.MaxTokens = 100
	res := runRound(h, nil, p, req, Knobs{})

	assertStream(t, res, req.RoundID)
	term := terminalOf(t, res)
	if term.Kind != protocol.EventPartial {
		t.Fatalf("terminal %s (err %v), want partial", term.Kind, res.err)
	}
	if res.err != nil {
		t.Fatalf("partial round returned error %v", res.err)
	}
	payload, ok := term.Payload.(protocol.PartialPayload)
	if !ok {
		t.Fatalf("partial payload is %T", term.Payload)
	}
	if !strings.Contains(payload.Reason, "token budget exhausted") {
		t.Errorf("partial reason %q does not name the brake", payload.Reason)
	}
	if !strings.Contains(string(payload.Payload), "what got done") {
		t.Errorf("partial payload %s lost the delivery", payload.Payload)
	}

	var rode, brake string
	for _, ev := range res.events {
		switch p := ev.Payload.(type) {
		case protocol.ToolResultPayload:
			if strings.Contains(p.Text, "Start closing") {
				rode = p.Text
			}
		case protocol.WarningPayload:
			if strings.Contains(p.Message, "token budget exhausted") {
				brake = p.Message
			}
		case protocol.NotePayload:
			if p.Version != 1 || p.Entries != 1 {
				t.Errorf("note event %+v, want version 1 with 1 entry", p)
			}
		}
	}
	if rode == "" {
		t.Error("the 70% warning never rode a tool result")
	}
	if brake == "" {
		t.Error("the brake never surfaced as a warning event")
	}

	calls := p.recorded()
	if len(calls) != 2 {
		t.Fatalf("%d stream calls, want 2", len(calls))
	}
	closing := calls[1]
	if closing.Force != "deliver" {
		t.Errorf("closing phase force %q, want the delivery tool", closing.Force)
	}
	if len(closing.Tool) != 1 || closing.Tool[0] != "deliver" {
		t.Errorf("closing phase offered %v, want the delivery tool only", closing.Tool)
	}
}

// A braked round takes a violating delivery: accepted with a declared
// warning, still a partial (§2.5, §2.6).
func TestRunClosingAcceptsViolatingDelivery(t *testing.T) {
	h := newHarness(t)
	p := newFakeProvider(0, 0,
		fakeTurn{
			Calls: []protocol.ToolCall{toolCall("c1", "note", `{"text": "progress"}`)},
			Usage: &provider.Usage{InputTokens: 150, CostSource: provider.CostTokensOnly},
		},
		fakeTurn{Calls: []protocol.ToolCall{deliverCall("c2", `{"summary": 5}`)}},
	)
	req := testRequest(h.worktree, "work")
	req.Budget.MaxTokens = 100
	res := runRound(h, nil, p, req, Knobs{})

	term := terminalOf(t, res)
	if term.Kind != protocol.EventPartial {
		t.Fatalf("terminal %s (err %v), want partial", term.Kind, res.err)
	}
	if res.err != nil {
		t.Fatalf("partial round returned error %v", res.err)
	}
	payload := term.Payload.(protocol.PartialPayload)
	if !strings.Contains(string(payload.Payload), "5") {
		t.Errorf("partial payload %s lost the violating delivery", payload.Payload)
	}
	if !strings.Contains(payload.Reason, "token budget exhausted") {
		t.Errorf("partial reason %q does not name the brake — the brake outranks the violations", payload.Reason)
	}
	var warned bool
	for _, ev := range res.events {
		if p, ok := ev.Payload.(protocol.WarningPayload); ok && strings.Contains(p.Message, "accepted with violations") {
			warned = true
		}
	}
	if !warned {
		t.Error("violating closing delivery was not declared as a warning")
	}
}

// An unset budget is unlimited (§2.5, R11): usage far past any built-in
// default neither warns nor brakes — the round runs until it finishes.
func TestRunUnsetBudgetNeverBrakes(t *testing.T) {
	h := newHarness(t)
	p := newFakeProvider(0, 0,
		fakeTurn{
			Calls: []protocol.ToolCall{toolCall("c1", "note", `{"text": "big"}`)},
			Usage: &provider.Usage{InputTokens: 3_000_000, CostSource: provider.CostTokensOnly},
		},
		fakeTurn{Calls: []protocol.ToolCall{deliverCall("c2", `{"summary": "unbounded"}`)}},
	)
	req := testRequest(h.worktree, "work") // Budget stays the zero value
	res := runRound(h, nil, p, req, Knobs{})

	assertStream(t, res, req.RoundID)
	term := terminalOf(t, res)
	if term.Kind != protocol.EventDelivered {
		t.Fatalf("terminal %s (err %v), want delivered — an unset cap never brakes", term.Kind, res.err)
	}
	for _, ev := range res.events {
		if p, ok := ev.Payload.(protocol.WarningPayload); ok {
			t.Errorf("unexpected warning %q from an unset cap", p.Message)
		}
	}
}

// The caller's kill switch is cooperative: a cancelled context ends the
// round declared killed, never wedged (§2.8).
func TestRunKilledWhileStreamSilent(t *testing.T) {
	h := newHarness(t)
	p := newFakeProvider(0, 0, fakeTurn{Block: true})
	req := testRequest(h.worktree, "work")
	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		time.Sleep(50 * time.Millisecond)
		cancel()
	}()
	start := time.Now()
	res := runRound(h, ctx, p, req, Knobs{})

	assertStream(t, res, req.RoundID)
	term := terminalOf(t, res)
	if term.Kind != protocol.EventFailed {
		t.Fatalf("terminal %s, want failed", term.Kind)
	}
	payload := failedPayload(t, term)
	if payload.Class != protocol.ClassKilled {
		t.Fatalf("failure class %q, want killed", payload.Class)
	}
	// A plain cancellation names no caller: the reason is the in-process
	// truth, not a guessed "canceled by the caller" (D5).
	if !strings.Contains(payload.Reason, "terminated by signal") {
		t.Errorf("failure reason %q, want the plain-cancel default label", payload.Reason)
	}
	if elapsed := time.Since(start); elapsed > 5*time.Second {
		t.Fatalf("cancellation took %s to surface", elapsed)
	}
	if res.err == nil || !errors.Is(res.err, context.Canceled) {
		t.Errorf("error %v does not carry the cancellation", res.err)
	}
}

// A Provider is free to ignore its context and never close its channel —
// the kill is also watched directly in the drain's select, so a wedged
// stream still ends the round declared killed promptly, never wedged
// (§2.8).
func TestRunKilledWithWedgedStream(t *testing.T) {
	h := newHarness(t)
	p := newFakeProvider(0, 0, fakeTurn{Wedged: true})
	req := testRequest(h.worktree, "work")
	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		time.Sleep(50 * time.Millisecond)
		cancel()
	}()
	start := time.Now()
	res := runRound(h, ctx, p, req, Knobs{})

	assertStream(t, res, req.RoundID)
	term := terminalOf(t, res)
	if term.Kind != protocol.EventFailed {
		t.Fatalf("terminal %s, want failed", term.Kind)
	}
	payload := failedPayload(t, term)
	if payload.Class != protocol.ClassKilled {
		t.Fatalf("failure class %q, want killed", payload.Class)
	}
	if elapsed := time.Since(start); elapsed > 5*time.Second {
		t.Fatalf("cancellation took %s to surface", elapsed)
	}
	if res.err == nil || !errors.Is(res.err, context.Canceled) {
		t.Errorf("error %v does not carry the cancellation", res.err)
	}
}

// Resume replays the stored conversation under the round's fresh system
// prompt, closes an interrupted turn with a declared synthesized result,
// and persists the repair for the next resume (§5.3).
func TestRunResumeRepairsInterruptedTurn(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	id, err := h.store.NewSession(ctx, "", nil)
	if err != nil {
		t.Fatalf("seed session: %v", err)
	}
	seed := []protocol.Message{
		{Kind: protocol.MessageSystem, Text: "old system prompt"},
		{Kind: protocol.MessageUser, Text: "first task"},
		{Kind: protocol.MessageToolCall, Calls: []protocol.ToolCall{{ID: "x1", Name: "read", Args: json.RawMessage(`{"path": "notes.txt"}`)}}},
	}
	for _, m := range seed {
		if _, err := h.store.Append(ctx, id, m); err != nil {
			t.Fatalf("seed append: %v", err)
		}
	}

	p := newFakeProvider(0, 0, fakeTurn{Calls: []protocol.ToolCall{deliverCall("c9", `{"summary": "picked up"}`)}})
	req := testRequest(h.worktree, "resume prompt")
	req.Session = id
	res := runRound(h, ctx, p, req, Knobs{})

	assertStream(t, res, req.RoundID)
	term := terminalOf(t, res)
	if term.Kind != protocol.EventDelivered {
		t.Fatalf("terminal %s (err %v), want delivered", term.Kind, res.err)
	}

	calls := p.recorded()
	conv := calls[0].Conv
	if len(conv) != 5 {
		t.Fatalf("resumed request carries %d messages, want 5", len(conv))
	}
	if conv[0].Kind != protocol.MessageSystem || !strings.Contains(conv[0].Text, "You are the agent of hands") {
		t.Errorf("resume sent system %q, want this round's assembled prompt", conv[0].Text)
	}
	if conv[1].Text != "first task" {
		t.Errorf("replayed history lost the first task: %+v", conv[1])
	}
	if conv[2].Kind != protocol.MessageToolCall || conv[2].Calls[0].ID != "x1" {
		t.Errorf("replayed history lost the open call: %+v", conv[2])
	}
	if conv[3].Kind != protocol.MessageToolResult || conv[3].CallID != "x1" ||
		!strings.Contains(conv[3].Text, "interrupted") {
		t.Errorf("interrupted turn not repaired with a declared result: %+v", conv[3])
	}
	if conv[4].Kind != protocol.MessageUser || conv[4].Text != "resume prompt" {
		t.Errorf("resuming prompt misplaced: %+v", conv[4])
	}

	// The repair is durable: the next resume sees it too.
	replay, err := h.store.Replay(ctx, id)
	if err != nil {
		t.Fatalf("replay: %v", err)
	}
	if len(replay) != 7 {
		t.Fatalf("store holds %d rows after the resumed round, want 7", len(replay))
	}
	if replay[3].Kind != protocol.MessageToolResult || replay[3].CallID != "x1" {
		t.Errorf("repair row missing from the store: %+v", replay[3])
	}
}

// The notebook rides along: every bump re-injects the pad as a user
// message, stubbing the previous one, and the note event carries the pad's
// version and entry count (§2.3).
func TestRunReinjectsNotebookOnBump(t *testing.T) {
	h := newHarness(t)
	p := newFakeProvider(0, 0,
		fakeTurn{Calls: []protocol.ToolCall{toolCall("c1", "note", `{"text": "finding one"}`)}},
		fakeTurn{Calls: []protocol.ToolCall{toolCall("c2", "note", `{"text": "finding two"}`)}},
		fakeTurn{Calls: []protocol.ToolCall{deliverCall("c3", `{"summary": "noted"}`)}},
	)
	req := testRequest(h.worktree, "take notes")
	res := runRound(h, nil, p, req, Knobs{})

	assertStream(t, res, req.RoundID)
	term := terminalOf(t, res)
	if term.Kind != protocol.EventDelivered {
		t.Fatalf("terminal %s (err %v), want delivered", term.Kind, res.err)
	}

	var versions, entries []int
	for _, ev := range res.events {
		if p, ok := ev.Payload.(protocol.NotePayload); ok {
			versions = append(versions, p.Version)
			entries = append(entries, p.Entries)
		}
	}
	if len(versions) != 2 || versions[0] != 1 || versions[1] != 2 {
		t.Errorf("note versions %v, want [1 2]", versions)
	}
	if len(entries) != 2 || entries[0] != 1 || entries[1] != 2 {
		t.Errorf("note entry counts %v, want [1 2]", entries)
	}

	third := p.recorded()[2]
	var live, stubbed bool
	for _, m := range third.Conv {
		if strings.HasPrefix(m.Text, "[hands notebook v2]") {
			live = true
		}
		if strings.HasPrefix(m.Text, "[notebook v1 superseded by v2]") {
			stubbed = true
		}
	}
	if !live || !stubbed {
		t.Errorf("third request's conversation lost the pad ride-along (live %v, stubbed %v)", live, stubbed)
	}
}

// A retriable wire failure before any tool ran is retried by the loop;
// the round still completes (§3.4).
func TestRunRetriesRetriableWireFailure(t *testing.T) {
	h := newHarness(t)
	p := newFakeProvider(0, 0,
		fakeTurn{Fail: &provider.WireError{Class: protocol.ErrRetriable, Kind: "flaky"}},
		fakeTurn{Calls: []protocol.ToolCall{deliverCall("c1", `{"summary": "second try"}`)}},
	)
	req := testRequest(h.worktree, "work")
	res := runRound(h, nil, p, req, Knobs{})

	term := terminalOf(t, res)
	if term.Kind != protocol.EventDelivered {
		t.Fatalf("terminal %s (err %v), want delivered after the retry", term.Kind, res.err)
	}
	if got := len(p.recorded()); got != 2 {
		t.Errorf("%d stream calls, want the retry", got)
	}
}

// A terminal wire failure ends the round with the provider taxonomy's
// class (§2.1, §2.8).
func TestRunTerminalWireFailureFailsRound(t *testing.T) {
	h := newHarness(t)
	p := newFakeProvider(0, 0, fakeTurn{Fail: &provider.WireError{Class: protocol.ErrTerminal, Kind: "bad_request"}})
	req := testRequest(h.worktree, "work")
	res := runRound(h, nil, p, req, Knobs{})

	assertStream(t, res, req.RoundID)
	term := terminalOf(t, res)
	payload := failedPayload(t, term)
	if payload.Class != protocol.ClassTerminal {
		t.Fatalf("failure class %q, want terminal", payload.Class)
	}
	if !strings.Contains(payload.Reason, "bad_request") {
		t.Errorf("failure reason %q lost the wire's kind", payload.Reason)
	}
}

// A request the loop cannot run fails before the round begins — no
// started event, no session (§3.2).
func TestRunRejectsUnusableRequests(t *testing.T) {
	h := newHarness(t)
	p := newFakeProvider(0, 0, fakeTurn{})
	base := testRequest(h.worktree, "work")

	tests := []struct {
		name string
		mut  func(*protocol.Request)
		emit func(protocol.Event)
		want string
	}{
		{"missing round id", func(r *protocol.Request) { r.RoundID = "" }, func(protocol.Event) {}, "round_id"},
		{"missing worktree", func(r *protocol.Request) { r.Worktree = "" }, func(protocol.Event) {}, "worktree"},
		{"missing prompt", func(r *protocol.Request) { r.Prompt = "" }, func(protocol.Event) {}, "prompt"},
		{"missing emit", func(r *protocol.Request) {}, nil, "emit"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			req := base
			tt.mut(&req)
			_, err := Run(context.Background(), p, h.store, h.set, req, Knobs{}, tt.emit)
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("Run accepted the request; err %v, want it to mention %q", err, tt.want)
			}
			rows, err := h.store.List(context.Background())
			if err != nil {
				t.Fatalf("list: %v", err)
			}
			if len(rows) != 0 {
				t.Errorf("rejected round opened %d sessions, want 0", len(rows))
			}
		})
	}
}

// The eventTextCap truncates tool_result events; the store keeps the full
// text (§2.7).
func TestRunTruncatesToolResultEventsOnly(t *testing.T) {
	h := newHarness(t)
	big := strings.Repeat("x", 5000)
	if err := os.WriteFile(filepath.Join(h.worktree, "big.txt"), []byte(big), 0o644); err != nil {
		t.Fatalf("seed big file: %v", err)
	}
	p := newFakeProvider(0, 0,
		fakeTurn{Calls: []protocol.ToolCall{toolCall("c1", "read", `{"path": "big.txt"}`)}},
		fakeTurn{Calls: []protocol.ToolCall{deliverCall("c2", `{"summary": "read it"}`)}},
	)
	req := testRequest(h.worktree, "read the big file")
	res := runRound(h, nil, p, req, Knobs{})

	term := terminalOf(t, res)
	if term.Kind != protocol.EventDelivered {
		t.Fatalf("terminal %s (err %v), want delivered", term.Kind, res.err)
	}
	var evText string
	var truncated bool
	for _, ev := range res.events {
		if p, ok := ev.Payload.(protocol.ToolResultPayload); ok && p.CallID == "c1" {
			evText, truncated = p.Text, p.Truncated
		}
	}
	if !truncated {
		t.Error("oversized tool_result event not marked truncated")
	}
	if len([]rune(evText)) > eventTextCap+1 {
		t.Errorf("event text is %d runes, want at most the %d cap", len(evText), eventTextCap)
	}
	session := assertStream(t, res, req.RoundID)
	replay, err := h.store.Replay(context.Background(), session)
	if err != nil {
		t.Fatalf("replay: %v", err)
	}
	var stored string
	for _, m := range replay {
		if m.Kind == protocol.MessageToolResult && m.CallID == "c1" {
			stored = m.Text
		}
	}
	if !strings.Contains(stored, big) {
		t.Errorf("store lost the full result text (%d chars stored)", len(stored))
	}
}

// The loop passes its preflight clamp to the real wire: a narrow window
// shrinks the request's output ceiling below the configured default, on
// the wire's own parameter (§2.4).
func TestRunClampsOutputOnRealWire(t *testing.T) {
	var mu sync.Mutex
	var body map[string]any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		mu.Lock()
		_ = json.Unmarshal(b, &body)
		mu.Unlock()
		w.Header().Set("Content-Type", "text/event-stream")
		io.WriteString(w, sseDeliverTurn("t1", `{"summary": "done"}`))
	}))
	defer srv.Close()

	p, err := provider.New(config.Provider{Type: "anthropic", Model: "m-test", URL: srv.URL, ContextTokens: 10000}, nil)
	if err != nil {
		t.Fatalf("provider: %v", err)
	}
	h := newHarness(t)
	req := testRequest(h.worktree, "work")
	res := runRound(h, nil, p, req, Knobs{})

	term := terminalOf(t, res)
	if term.Kind != protocol.EventDelivered {
		t.Fatalf("terminal %s (err %v), want delivered", term.Kind, res.err)
	}
	mu.Lock()
	defer mu.Unlock()
	raw, ok := body["max_tokens"].(float64)
	if !ok {
		t.Fatalf("request body has no max_tokens: %v", body)
	}
	clamp := int64(raw)
	if clamp >= 16384 || clamp < minOutputTokens {
		t.Errorf("clamped max_tokens %d, want inside [%d, 16384)", clamp, minOutputTokens)
	}
}

// sseDeliverTurn renders one Anthropic SSE reply whose only act is a
// delivery tool call — the smallest stream that closes a round.
func sseDeliverTurn(id, payload string) string {
	ev := func(name, data string) string { return "event: " + name + "\ndata: " + data + "\n\n" }
	return ev("message_start", `{"message":{"usage":{"input_tokens":12,"output_tokens":1}}}`) +
		ev("content_block_start", `{"index":0,"content_block":{"type":"tool_use","id":"`+id+`","name":"deliver"}}`) +
		ev("content_block_delta", `{"index":0,"delta":{"type":"input_json_delta","partial_json":`+strconvQuote(payload)+`}}`) +
		ev("content_block_stop", `{"index":0}`) +
		ev("message_delta", `{"usage":{"output_tokens":5}}`) +
		ev("message_stop", `{}`)
}

func strconvQuote(s string) string {
	b, _ := json.Marshal(s)
	return string(b)
}
