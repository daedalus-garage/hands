package loop

import (
	"context"
	"encoding/json"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/daedalus-garage/hands/internal/provider"
	"github.com/daedalus-garage/hands/internal/tools"
	"github.com/daedalus-garage/hands/protocol"
)

// The composition root's extras (spec 002, §6 step 3): the task tool rides
// into the working phase beside the standard set, executes like any tool,
// never leaks into the set itself, and drops out once the closing phase
// takes over. A tool the round's allowlist scoped out refuses from the
// closed vocabulary — distinguishable from an unknown tool — and the
// refusal is result text the round survives (§6 step 5).

// stubTool is a minimal extra tool: it records the calls it receives and
// returns a canned result — the loop's observable contract around extras
// is offering, execution, and phase scoping, not the tool's own behavior.
type stubTool struct {
	name   string
	result string

	mu    sync.Mutex
	calls []string // the raw argument payloads, in call order
}

func (s *stubTool) Def() (string, json.RawMessage) {
	return s.name, json.RawMessage(`{"type":"object"}`)
}

func (s *stubTool) Call(_ context.Context, args json.RawMessage) string {
	s.mu.Lock()
	s.calls = append(s.calls, string(args))
	s.mu.Unlock()
	return s.result
}

func (s *stubTool) recorded() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.calls)
}

// runRoundExtra is runRound with the caller's extras (spec 002, §6 step 3).
func runRoundExtra(h *harness, ctx context.Context, p provider.Provider, req protocol.Request, knobs Knobs, extra ...tools.Tool) *result {
	h.t.Helper()
	if ctx == nil {
		ctx = context.Background()
	}
	res := &result{h: h}
	res.term, res.err = Run(ctx, p, h.store, h.set, req, knobs, func(ev protocol.Event) {
		res.events = append(res.events, ev)
	}, extra...)
	return res
}

func TestRunExtraToolRidesTheWorkingPhase(t *testing.T) {
	h := newHarness(t)
	task := &stubTool{name: "task", result: "child finished: mapped"}
	p := newFakeProvider(0, 0,
		fakeTurn{Calls: []protocol.ToolCall{toolCall("c1", "task", `{"name":"scout","prompt":"map it"}`)}},
		fakeTurn{Calls: []protocol.ToolCall{deliverCall("c2", `{"summary": "done"}`)}},
	)
	req := testRequest(h.worktree, "delegate work")
	res := runRoundExtra(h, nil, p, req, Knobs{}, task)

	assertStream(t, res, req.RoundID)
	term := terminalOf(t, res)
	if term.Kind != protocol.EventDelivered {
		t.Fatalf("terminal %s (err %v), want delivered", term.Kind, res.err)
	}

	calls := p.recorded()
	if len(calls) != 2 {
		t.Fatalf("%d stream calls, want 2", len(calls))
	}
	// The extra rides after the set's own tools, offered every working turn.
	if len(calls[0].Tool) != 12 || calls[0].Tool[11] != "task" {
		t.Errorf("first request offered %v, want the set plus task appended", calls[0].Tool)
	}
	// Extras are the round's, not the set's: the set itself is untouched.
	if got := setToolNames(h.set); slices.Contains(got, "task") {
		t.Errorf("the extra leaked into the set: %v", got)
	}
	// The stub ran with the model's arguments verbatim.
	if runs := task.recorded(); len(runs) != 1 || runs[0] != `{"name":"scout","prompt":"map it"}` {
		t.Errorf("stub calls %v, want the one call's arguments verbatim", runs)
	}
	// The result rode the tool_result event like any tool's.
	for _, ev := range res.events {
		if p, ok := ev.Payload.(protocol.ToolResultPayload); ok && p.CallID == "c1" && !strings.Contains(p.Text, "child finished: mapped") {
			t.Errorf("tool_result for c1 is %q, want the stub's result", p.Text)
		}
	}
}

func TestRunClosingPhaseDropsExtras(t *testing.T) {
	h := newHarness(t)
	task := &stubTool{name: "task", result: "too late"}
	p := newFakeProvider(0, 0,
		fakeTurn{
			Calls: []protocol.ToolCall{toolCall("c1", "note", `{"text": "progress"}`)},
			Usage: &provider.Usage{InputTokens: 150, CostSource: provider.CostTokensOnly},
		},
		fakeTurn{Calls: []protocol.ToolCall{deliverCall("c2", `{"summary": "wrapped up"}`)}},
	)
	req := testRequest(h.worktree, "work")
	req.Budget.MaxTokens = 100
	res := runRoundExtra(h, nil, p, req, Knobs{}, task)

	term := terminalOf(t, res)
	if term.Kind != protocol.EventPartial {
		t.Fatalf("terminal %s (err %v), want partial from the brake", term.Kind, res.err)
	}
	closing := p.recorded()[1]
	if len(closing.Tool) != 1 || closing.Tool[0] != "deliver" {
		t.Errorf("closing phase offered %v, want the delivery tool only — extras never ride the close", closing.Tool)
	}
	if closing.Force != "deliver" {
		t.Errorf("closing phase force %q, want the delivery tool", closing.Force)
	}
	if runs := task.recorded(); len(runs) != 0 {
		t.Errorf("the stub ran %d times, want 0 — a braked round cannot spawn children", len(runs))
	}
}

// Allow scoping through the loop (spec 002, §6 step 5): a scoped-out tool
// refuses from the closed vocabulary, an unknown name still reads unknown,
// and both are plain result text the round survives.
func TestRunDeniedToolRefusesNotUnknown(t *testing.T) {
	h := newHarness(t)
	h.set.Allow("read")
	p := newFakeProvider(0, 0,
		fakeTurn{Calls: []protocol.ToolCall{
			toolCall("c1", "grep", `{"pattern": "x"}`),
			toolCall("c2", "ghost", `{}`),
		}},
		fakeTurn{Calls: []protocol.ToolCall{deliverCall("c3", `{"summary": "carried on"}`)}},
	)
	req := testRequest(h.worktree, "scoped round")
	res := runRound(h, nil, p, req, Knobs{})

	assertStream(t, res, req.RoundID)
	term := terminalOf(t, res)
	if term.Kind != protocol.EventDelivered {
		t.Fatalf("terminal %s (err %v), want delivered — a refusal is not a program error", term.Kind, res.err)
	}
	if offered := p.recorded()[0].Tool; !slices.Equal(offered, []string{"read", "deliver"}) {
		t.Errorf("scoped round was offered %v, want [read deliver]", offered)
	}
	results := map[string]string{}
	for _, ev := range res.events {
		if p, ok := ev.Payload.(protocol.ToolResultPayload); ok {
			results[p.CallID] = p.Text
		}
	}
	if got := results["c1"]; !strings.HasPrefix(got, "refused (not-allowed):") || !strings.Contains(got, "grep") {
		t.Errorf("scoped-out result %q, want the not-allowed refusal naming grep", got)
	}
	if got := results["c2"]; strings.HasPrefix(got, "refused") || !strings.Contains(got, "unknown tool") {
		t.Errorf("unknown-tool result %q, want plain unknown-tool text — Allow denies, it does not hide", got)
	}
}

func setToolNames(set *tools.Set) []string {
	var names []string
	for _, tool := range set.Tools {
		n, _ := tool.Def()
		names = append(names, n)
	}
	return names
}
