package subagents_test

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/daedalus-garage/hands/internal/provider"
	"github.com/daedalus-garage/hands/internal/session"
	"github.com/daedalus-garage/hands/internal/subagents"
	"github.com/daedalus-garage/hands/internal/tools"
	"github.com/daedalus-garage/hands/protocol"
)

// The subagent runner (spec 002): a parent's task call spawns a child loop
// in its own goroutine — fresh context, own provider stream, own budget —
// and blocks on its typed Result. The tests pin the spec's §6 test surface:
// the round trip through an ordinary linked session row, the recursion bar
// (no task tool in the child's registry), allowlist scoping with the closed
// refusal vocabulary, the cancellation cascade, and the 50 KB result cap
// with the full text kept in the child round.

// childTurn is one scripted provider reply on the child's wire.
type childTurn struct {
	Calls []protocol.ToolCall
	Usage *provider.Usage
	Fail  error // returned by Stream before any channel exists
	Block bool  // the stream emits nothing and closes only on ctx done
}

// maxConcurrent is the parallel fan-out's in-flight bound — pinned here
// as the contract, mirrored by maxConcurrentChildren.
const maxConcurrent = 4

// childReq records one Stream invocation's observable inputs.
type childReq struct {
	Conv  []protocol.Message
	Tools []string
	Force string
}

// fakeChild is the child's provider: it replays one turn per Stream call
// and records every request, so the tests see exactly what the child loop
// offered its model.
type fakeChild struct {
	mu    sync.Mutex
	turns []childTurn
	reqs  []*childReq
}

func (f *fakeChild) Stream(ctx context.Context, conv []protocol.Message, ts []provider.Tool, force string, _ ...provider.CallOption) (<-chan provider.WireEvent, error) {
	f.mu.Lock()
	i := len(f.reqs)
	req := &childReq{Conv: append([]protocol.Message(nil), conv...), Force: force}
	for _, t := range ts {
		req.Tools = append(req.Tools, t.Name)
	}
	f.reqs = append(f.reqs, req)
	turn := f.turns[i] // tests script one turn per Stream call
	f.mu.Unlock()
	ch := make(chan provider.WireEvent, 8)
	if turn.Block {
		go func() {
			<-ctx.Done()
			close(ch)
		}()
		return ch, nil
	}
	if turn.Fail != nil {
		return nil, turn.Fail
	}
	if turn.Usage != nil {
		ch <- provider.WireEvent{Kind: provider.WireUsage, Usage: *turn.Usage}
	}
	for _, c := range turn.Calls {
		ch <- provider.WireEvent{Kind: provider.WireToolCall, Call: c}
	}
	close(ch)
	return ch, nil
}

func (f *fakeChild) Window() (int64, int64) { return 200_000, 16384 }

func (f *fakeChild) recorded() []*childReq {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]*childReq(nil), f.reqs...)
}

// deliverCall is the one call that closes a round.
func deliverCall(summary string) protocol.ToolCall {
	args, _ := json.Marshal(map[string]string{"summary": summary})
	return protocol.ToolCall{ID: "d1", Name: "deliver", Args: args}
}

func childSpec() protocol.DeliverySpec {
	return protocol.DeliverySpec{
		Name:   "deliver",
		Schema: json.RawMessage(`{"type":"object","required":["summary"],"properties":{"summary":{"type":"string"}}}`),
	}
}

// rig is one runner's test bed: a temp worktree, a real store, and the
// child's fake provider behind a registry of the given definitions.
type rig struct {
	t     *testing.T
	root  string
	path  string
	store *session.Store
	p     *fakeChild
	reg   *subagents.Registry
}

func newRig(t *testing.T, defs ...subagents.Definition) *rig {
	t.Helper()
	root := t.TempDir()
	if err := os.WriteFile(filepath.Join(root, "notes.txt"), []byte("alpha line\n"), 0o644); err != nil {
		t.Fatalf("seed worktree: %v", err)
	}
	path := filepath.Join(t.TempDir(), "hands.db")
	store, err := session.Open(path)
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	t.Cleanup(func() { store.Close() })
	reg, err := subagents.NewRegistry(defs...)
	if err != nil {
		t.Fatalf("registry: %v", err)
	}
	return &rig{t: t, root: root, path: path, store: store, p: &fakeChild{turns: []childTurn{{}}}, reg: reg}
}

func (r *rig) runner() *subagents.Runner {
	return &subagents.Runner{
		Reg:      r.reg,
		Provider: r.p,
		Store:    r.store,
		Worktree: r.root,
		Delivery: childSpec(),
	}
}

// childSessions lists the session tokens linked to a parent round — the
// row-level view of the Q3 link, since no store API exposes the column.
func childSessions(t *testing.T, path, parentRound string) []string {
	t.Helper()
	db, err := sql.Open("sqlite", "file:"+path+"?_pragma=busy_timeout(10000)")
	if err != nil {
		t.Fatalf("open db for the parent-link query: %v", err)
	}
	defer db.Close()
	rows, err := db.Query(`SELECT uuid FROM sessions WHERE parent_round_id = ? ORDER BY uuid`, parentRound)
	if err != nil {
		t.Fatalf("query child sessions: %v", err)
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			t.Fatalf("scan child session: %v", err)
		}
		out = append(out, id)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("iterate child sessions: %v", err)
	}
	return out
}

// eventLog is the child-event observer: goroutine-safe, pollable — the
// child routes its own terminal, so events may land after Run returns.
type eventLog struct {
	mu  sync.Mutex
	evs []protocol.Event
}

func (l *eventLog) record(ev protocol.Event) {
	l.mu.Lock()
	l.evs = append(l.evs, ev)
	l.mu.Unlock()
}

func (l *eventLog) sawFailure(class string) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, ev := range l.evs {
		if p, ok := ev.Payload.(protocol.FailedPayload); ok && ev.Kind == protocol.EventFailed && p.Class == class {
			return true
		}
	}
	return false
}

// waitFor spins until cond holds or the 5 s budget dies — the child's
// goroutine outlives Run on the cancellation path by design.
func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

func TestRegistryValidation(t *testing.T) {
	if _, err := subagents.NewRegistry(subagents.Definition{Name: "  "}); err == nil || !strings.Contains(err.Error(), "name") {
		t.Errorf("blank name: err %v, want a name-required error", err)
	}
	if _, err := subagents.NewRegistry(
		subagents.Definition{Name: "a"},
		subagents.Definition{Name: "a"},
	); err == nil || !strings.Contains(err.Error(), "registered twice") {
		t.Errorf("duplicate name: err %v, want a duplicate error", err)
	}
	reg, err := subagents.NewRegistry(
		subagents.Definition{Name: "scout", Description: "maps code", Prompt: "scout rules", Tools: []string{"read"}},
		subagents.Definition{Name: "worker", Description: "writes fixes"},
	)
	if err != nil {
		t.Fatalf("valid roster: %v", err)
	}
	if reg.Len() != 2 {
		t.Errorf("Len is %d, want 2", reg.Len())
	}
	if d := reg.Lookup("scout"); d == nil || d.Description != "maps code" || len(d.Tools) != 1 {
		t.Errorf("Lookup(scout) = %+v, want the definition", d)
	}
	if reg.Lookup("nope") != nil {
		t.Error("Lookup of an unknown name is not nil")
	}
	roster := reg.Roster()
	if len(roster) != 2 || roster[0].Name != "scout" || roster[1].Description != "writes fixes" {
		t.Errorf("roster %+v lost the definitions' names and descriptions", roster)
	}
	// The empty roster is legal — hands core ships none (Q1), and the
	// composition root only offers the task tool when Len() > 0.
	empty, err := subagents.NewRegistry()
	if err != nil || empty.Len() != 0 {
		t.Errorf("empty registry: err %v, len %d, want nil/0", err, empty.Len())
	}
}

// The round trip (§6 test surface): spawn → terminal result → the child
// round is an ordinary attachable session row with parent_round_id set.
// The same run pins the two structural invariants: the child saw a fresh
// context (no parent history), and its registry omits the task tool — the
// omission is the whole recursion bar (Q5).
func TestRunnerSpawnedChildRoundIsOrdinarySession(t *testing.T) {
	r := newRig(t, subagents.Definition{Name: "scout", Description: "maps code", Prompt: "scout rules"})
	r.p.turns = []childTurn{{
		Calls: []protocol.ToolCall{deliverCall("mapped")},
		Usage: &provider.Usage{InputTokens: 10, OutputTokens: 4, CostSource: provider.CostTokensOnly},
	}}
	run := r.runner()

	res := run.Run(context.Background(), "round-parent", "scout", "map the auth flow")
	if res.Err != nil {
		t.Fatalf("child round failed: %v", res.Err)
	}
	// The parent-facing text is the child's delivered payload, verbatim.
	if res.Text != `{"summary":"mapped"}` {
		t.Errorf("result text is %q, want the child's delivered payload", res.Text)
	}
	wantUsage := protocol.UsagePayload{InputTokens: 10, OutputTokens: 4, CostSource: "tokens_only"}
	if !reflect.DeepEqual(res.Usage, wantUsage) {
		t.Errorf("result usage %+v, want %+v — the parent sees what the child cost (Q4)", res.Usage, wantUsage)
	}

	reqs := r.p.recorded()
	if len(reqs) != 1 {
		t.Fatalf("%d child requests, want 1", len(reqs))
	}
	req := reqs[0]
	if len(req.Conv) != 2 {
		t.Fatalf("child request carries %d messages, want exactly system + its own prompt (fresh context)", len(req.Conv))
	}
	if req.Conv[0].Kind != protocol.MessageSystem || !strings.Contains(req.Conv[0].Text, "scout rules") {
		t.Errorf("child system prompt %q lost the definition's additions", req.Conv[0].Text)
	}
	if req.Conv[1].Kind != protocol.MessageUser || req.Conv[1].Text != "map the auth flow" {
		t.Errorf("child opening turn %+v, want the task prompt alone", req.Conv[1])
	}
	// The recursion bar (Q5): no request offers task — an omission, not a check.
	for _, name := range req.Tools {
		if name == "task" {
			t.Errorf("the child's registry offers task: %v — recursion is hard-barred", req.Tools)
		}
	}
	if !reflect.DeepEqual(req.Tools, []string{"list", "read", "grep", "glob", "note", "edit", "write", "mv", "rm", "webfetch", "deliver"}) {
		t.Errorf("child registry is %v, want the full standard set", req.Tools)
	}

	ids := childSessions(t, r.path, "round-parent")
	if len(ids) != 1 {
		t.Fatalf("%d sessions link to round-parent, want the one child row", len(ids))
	}
	replay, err := r.store.Replay(context.Background(), ids[0])
	if err != nil {
		t.Fatalf("replay of the child round: %v", err)
	}
	wantKinds := []protocol.MessageKind{
		protocol.MessageSystem, protocol.MessageUser,
		protocol.MessageToolCall, protocol.MessageToolResult,
	}
	if len(replay) != len(wantKinds) {
		t.Fatalf("child round holds %d rows, want %d", len(replay), len(wantKinds))
	}
	for i := range wantKinds {
		if replay[i].Kind != wantKinds[i] {
			t.Errorf("child row %d is %s, want %s — an ordinary gapless round", i, replay[i].Kind, wantKinds[i])
		}
	}
	if replay[1].Text != "map the auth flow" {
		t.Errorf("child row 1 is %q, want the task prompt", replay[1].Text)
	}
}

// Allowlist scoping (§6 step 5): the child is offered exactly its
// definition's tools (delivery always survives) and a scoped-out call
// refuses from the closed vocabulary instead of reading unknown.
func TestRunnerAllowlistScopesChildTools(t *testing.T) {
	r := newRig(t, subagents.Definition{Name: "scout", Tools: []string{"read"}})
	r.p.turns = []childTurn{
		{Calls: []protocol.ToolCall{{ID: "g1", Name: "grep", Args: json.RawMessage(`{"pattern":"x"}`)}}},
		{Calls: []protocol.ToolCall{deliverCall("gave up on grep")}},
	}
	run := r.runner()

	res := run.Run(context.Background(), "round-parent", "scout", "find things")
	if res.Err != nil {
		t.Fatalf("child round failed: %v", res.Err)
	}
	if res.Text != `{"summary":"gave up on grep"}` {
		t.Errorf("result text is %q, want the child's delivery after the refused call", res.Text)
	}

	reqs := r.p.recorded()
	if len(reqs) != 2 {
		t.Fatalf("%d child requests, want 2", len(reqs))
	}
	if got := reqs[0].Tools; !reflect.DeepEqual(got, []string{"read", "deliver"}) {
		t.Errorf("scoped child was offered %v, want [read deliver]", got)
	}
	conv := reqs[1].Conv
	last := conv[len(conv)-1]
	if last.Kind != protocol.MessageToolResult || !strings.HasPrefix(last.Text, "refused (not-allowed):") || !strings.Contains(last.Text, "grep") {
		t.Errorf("denied call's result %+v, want the not-allowed refusal naming grep", last)
	}
}

// The cancellation cascade (§6 test surface): killing the parent's context
// ends the child declared killed through its own terminal event, and Run
// returns the cancellation instead of a leaked goroutine (§2.8).
func TestRunnerCancellationCascades(t *testing.T) {
	r := newRig(t, subagents.Definition{Name: "scout"})
	r.p.turns = []childTurn{{Block: true}}
	log := &eventLog{}
	run := r.runner()
	run.Emit = log.record

	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		time.Sleep(50 * time.Millisecond)
		cancel()
	}()
	res := run.Run(ctx, "round-parent", "scout", "wander")

	if res.Err == nil {
		t.Fatal("cancelled child returned a nil error, want the cancellation")
	}
	if !strings.Contains(res.Err.Error(), context.Canceled.Error()) {
		t.Errorf("error %v does not carry the cancellation", res.Err)
	}
	// The child routes its own terminal failure event — class killed (§2.8).
	waitFor(t, "the child's killed terminal event", func() bool { return log.sawFailure(protocol.ClassKilled) })
}

// A child that dies on the wire still leaves its ordinary row behind
// (Q3: forensics survive failure), and the failure surfaces as the task
// call's error, never a hang.
func TestRunnerChildFailureSurfaces(t *testing.T) {
	r := newRig(t, subagents.Definition{Name: "scout"})
	r.p.turns = []childTurn{{Fail: &provider.WireError{Class: protocol.ErrTerminal, Kind: "bad_request"}}}
	run := r.runner()

	res := run.Run(context.Background(), "round-parent", "scout", "go")
	if res.Err == nil || !strings.Contains(res.Err.Error(), "bad_request") {
		t.Fatalf("error %v, want the wire's kind surfaced", res.Err)
	}
	ids := childSessions(t, r.path, "round-parent")
	if len(ids) != 1 {
		t.Fatalf("%d sessions link to round-parent, want the failed child's row too", len(ids))
	}
	if _, err := r.store.Replay(context.Background(), ids[0]); err != nil {
		t.Errorf("replay of the failed child round: %v", err)
	}
}

// The model override (Definition.Model): the runner builds the child's
// provider through the factory; without one the definition cannot run.
func TestRunnerModelOverride(t *testing.T) {
	r := newRig(t, subagents.Definition{Name: "big", Model: "sonnet-x"})
	r.p.turns = []childTurn{{}} // never called on the parent's provider
	var gotModel string
	child := &fakeChild{turns: []childTurn{{Calls: []protocol.ToolCall{deliverCall("done on the big model")}}}}
	run := r.runner()
	run.NewProvider = func(model string) (provider.Provider, error) {
		gotModel = model
		return child, nil
	}

	res := run.Run(context.Background(), "round-parent", "big", "work")
	if res.Err != nil {
		t.Fatalf("override child failed: %v", res.Err)
	}
	if gotModel != "sonnet-x" {
		t.Errorf("factory built a provider for %q, want the definition's model", gotModel)
	}
	if got := res.Text; got != `{"summary":"done on the big model"}` {
		t.Errorf("result text %q, want the override provider's delivery", got)
	}

	noFactory := r.runner()
	if res := noFactory.Run(context.Background(), "round-parent", "big", "work"); res.Err == nil || !strings.Contains(res.Err.Error(), "no provider factory") {
		t.Errorf("error %v, want the missing-factory failure", res.Err)
	}
}

// The runner's misuse refusals — a rosterless, storeless, or providerless
// runner fails the task call, never the round.
func TestRunnerRefusesMisuse(t *testing.T) {
	r := newRig(t, subagents.Definition{Name: "scout"})
	ctx := context.Background()

	t.Run("unknown name", func(t *testing.T) {
		res := r.runner().Run(ctx, "round-parent", "ghost", "go")
		if res.Err == nil || !strings.Contains(res.Err.Error(), `no such subagent "ghost"`) {
			t.Errorf("error %v, want the unknown-name failure", res.Err)
		}
	})
	t.Run("no registry", func(t *testing.T) {
		run := r.runner()
		run.Reg = nil
		if res := run.Run(ctx, "round-parent", "scout", "go"); res.Err == nil || !strings.Contains(res.Err.Error(), "registry") {
			t.Errorf("error %v, want the missing-registry failure", res.Err)
		}
	})
	t.Run("no store", func(t *testing.T) {
		run := r.runner()
		run.Store = nil
		if res := run.Run(ctx, "round-parent", "scout", "go"); res.Err == nil || !strings.Contains(res.Err.Error(), "store") {
			t.Errorf("error %v, want the missing-store failure", res.Err)
		}
	})
	t.Run("no provider", func(t *testing.T) {
		run := r.runner()
		run.Provider = nil
		if res := run.Run(ctx, "round-parent", "scout", "go"); res.Err == nil || !strings.Contains(res.Err.Error(), "provider") {
			t.Errorf("error %v, want the missing-provider failure", res.Err)
		}
	})
}

// TaskFunc is the composition root's adapter (§6 step 2): each spec's
// result carries the child's delivered payload plus the one-line usage
// summary, and the child's failure rides its own TaskResult so a parallel
// call's other sections survive (Q4). Each case gets its own rig — one
// provider script per child run.
func TestTaskFuncReportsTextAndUsage(t *testing.T) {
	t.Run("usage line with cache and cost", func(t *testing.T) {
		r := newRig(t, subagents.Definition{Name: "scout"})
		r.p.turns = []childTurn{{
			Calls: []protocol.ToolCall{deliverCall("mapped")},
			Usage: &provider.Usage{InputTokens: 17, OutputTokens: 8, CacheReadTokens: 2, CacheWriteTokens: 1, CostDollars: 0.25, CostSource: provider.CostReported},
		}}
		got, err := r.runner().TaskFunc("round-parent")(context.Background(), []tools.TaskSpec{{Name: "scout", Prompt: "do it"}})
		if err != nil {
			t.Fatalf("task call failed: %v", err)
		}
		if len(got) != 1 {
			t.Fatalf("%d results, want one per spec", len(got))
		}
		if got[0].Text != `{"summary":"mapped"}` {
			t.Errorf("task text is %q, want the child's delivery", got[0].Text)
		}
		want := "17 in / 8 out / 2 cache read / 1 cache write tokens, $0.2500"
		if got[0].Usage != want {
			t.Errorf("usage line is %q, want %q", got[0].Usage, want)
		}
	})
	t.Run("tokens-only usage line", func(t *testing.T) {
		r := newRig(t, subagents.Definition{Name: "scout"})
		r.p.turns = []childTurn{{
			Calls: []protocol.ToolCall{deliverCall("again")},
			Usage: &provider.Usage{InputTokens: 10, OutputTokens: 4, CostSource: provider.CostTokensOnly},
		}}
		got, err := r.runner().TaskFunc("round-parent")(context.Background(), []tools.TaskSpec{{Name: "scout", Prompt: "do it"}})
		if err != nil {
			t.Fatalf("task call failed: %v", err)
		}
		if got[0].Usage != "10 in / 4 out tokens" {
			t.Errorf("usage line is %q, want the tokens-only form", got[0].Usage)
		}
	})
	t.Run("failed child rides its own result with nothing spent", func(t *testing.T) {
		r := newRig(t, subagents.Definition{Name: "scout"})
		r.p.turns = []childTurn{{Fail: &provider.WireError{Class: protocol.ErrTerminal, Kind: "overloaded"}}}
		res, err := r.runner().TaskFunc("round-parent")(context.Background(), []tools.TaskSpec{{Name: "scout", Prompt: "do it"}})
		if err != nil {
			t.Fatalf("the call itself failed: %v — a failed child rides its own TaskResult", err)
		}
		if res[0].Err == nil || !strings.Contains(res[0].Err.Error(), "overloaded") {
			t.Errorf("child error %v, want the wire's kind on the child's own result", res[0].Err)
		}
		if res[0].Usage != "" {
			t.Errorf("usage line %q, want none — nothing was spent", res[0].Usage)
		}
	})
	t.Run("failed child keeps its spent usage line", func(t *testing.T) {
		r := newRig(t, subagents.Definition{Name: "scout"})
		// One spent turn (a tool call with usage), then the wire dies.
		r.p.turns = []childTurn{
			{
				Calls: []protocol.ToolCall{{ID: "g1", Name: "grep", Args: json.RawMessage(`{"pattern":"x"}`)}},
				Usage: &provider.Usage{InputTokens: 6, OutputTokens: 2, CostSource: provider.CostTokensOnly},
			},
			{Fail: &provider.WireError{Class: protocol.ErrTerminal, Kind: "overloaded"}},
		}
		res, err := r.runner().TaskFunc("round-parent")(context.Background(), []tools.TaskSpec{{Name: "scout", Prompt: "do it"}})
		if err != nil {
			t.Fatalf("the call itself failed: %v", err)
		}
		if res[0].Err == nil || !strings.Contains(res[0].Err.Error(), "overloaded") {
			t.Errorf("child error %v, want the wire's kind", res[0].Err)
		}
		if res[0].Usage != "6 in / 2 out tokens" {
			t.Errorf("usage line %q, want what the child spent before dying", res[0].Usage)
		}
	})
}

// The cap end to end (§6 test surface): an oversized child delivery is
// truncated in the tool result, and the full text stays in the child round
// — attachable, never lost (Q6).
func TestTaskResultCapKeepsParentLean(t *testing.T) {
	r := newRig(t, subagents.Definition{Name: "scout", Description: "recites"})
	big := strings.Repeat("x", 60<<10)
	r.p.turns = []childTurn{{
		Calls: []protocol.ToolCall{deliverCall(big)},
		Usage: &provider.Usage{InputTokens: 1, OutputTokens: 1, CostSource: provider.CostTokensOnly},
	}}
	run := r.runner()
	tool := tools.NewTask(run.TaskFunc("round-parent"), r.reg.Roster())

	out := tool.Call(context.Background(), json.RawMessage(`{"name":"scout","prompt":"recite"}`))
	const marker = "[truncated at the result cap"
	idx := strings.Index(out, "\n"+marker)
	if idx == -1 {
		t.Fatalf("oversized result was not truncated (len %d)", len(out))
	}
	if idx != 50<<10 {
		t.Errorf("result was cut at %d bytes, want the 50 KB cap", idx)
	}
	if !strings.HasSuffix(out, "[subagent usage: 1 in / 1 out tokens]") {
		t.Error("truncated result lost the usage line")
	}

	ids := childSessions(t, r.path, "round-parent")
	if len(ids) != 1 {
		t.Fatalf("%d child sessions, want 1", len(ids))
	}
	replay, err := r.store.Replay(context.Background(), ids[0])
	if err != nil {
		t.Fatalf("replay of the child round: %v", err)
	}
	var stored string
	for _, m := range replay {
		if m.Kind == protocol.MessageToolCall && len(m.Calls) > 0 && m.Calls[0].Name == "deliver" {
			stored = string(m.Calls[0].Args)
		}
	}
	if !strings.Contains(stored, big) {
		t.Errorf("the child round lost the full delivery (%d bytes stored)", len(stored))
	}
}

// fanChild is the parallel fan-out's provider: it delivers each child's
// own prompt back as the payload — so every result identifies the spec
// that produced it, independent of scheduling order — and its Stream
// blocks on a gate, so the test can watch how many children are in
// flight at once.
type fanChild struct {
	mu     sync.Mutex
	active int
	peak   int
	gate   chan struct{}
}

func (f *fanChild) Stream(_ context.Context, conv []protocol.Message, _ []provider.Tool, _ string, _ ...provider.CallOption) (<-chan provider.WireEvent, error) {
	f.mu.Lock()
	f.active++
	if f.active > f.peak {
		f.peak = f.active
	}
	f.mu.Unlock()
	defer func() {
		f.mu.Lock()
		f.active--
		f.mu.Unlock()
	}()
	if f.gate != nil {
		<-f.gate
	}
	var prompt string
	for _, m := range conv {
		if m.Kind == protocol.MessageUser {
			prompt = m.Text
		}
	}
	args, _ := json.Marshal(map[string]string{"summary": prompt})
	ch := make(chan provider.WireEvent, 1)
	ch <- provider.WireEvent{Kind: provider.WireToolCall, Call: protocol.ToolCall{ID: "d1", Name: "deliver", Args: args}}
	close(ch)
	return ch, nil
}

func (f *fanChild) Window() (int64, int64) { return 200_000, 16384 }

func (f *fanChild) inFlightPeak() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.peak
}

// RunAll indexes every result to the request's order: each child delivers
// its own prompt back, so result i naming spec i's prompt pins the
// mapping the parent model reads sections against.
func TestRunnerRunAllReturnsRequestOrder(t *testing.T) {
	r := newRig(t, subagents.Definition{Name: "scout"})
	fan := &fanChild{}
	run := r.runner()
	run.Provider = fan

	specs := []tools.TaskSpec{
		{Name: "scout", Prompt: "first"},
		{Name: "scout", Prompt: "second"},
		{Name: "scout", Prompt: "third"},
	}
	results := run.RunAll(context.Background(), "round-parent", specs)
	for i, res := range results {
		if res.Err != nil {
			t.Fatalf("child %d failed: %v", i, res.Err)
		}
		if want := `{"summary":"` + specs[i].Prompt + `"}`; res.Text != want {
			t.Errorf("result %d is %q, want %q — results must ride the request's order", i, res.Text, want)
		}
	}
	ids := childSessions(t, r.path, "round-parent")
	if len(ids) != len(specs) {
		t.Errorf("%d child sessions, want one per spec", len(ids))
	}
}

// The in-flight bound: eight specs fan out but at most four children run
// at once. Every Stream blocks on the gate; the first wave fills exactly
// the bound, and after release the peak stays at four.
func TestRunnerRunAllBoundsConcurrency(t *testing.T) {
	r := newRig(t, subagents.Definition{Name: "scout"})
	gate := make(chan struct{})
	fan := &fanChild{gate: gate}
	run := r.runner()
	run.Provider = fan

	specs := make([]tools.TaskSpec, 8)
	for i := range specs {
		specs[i] = tools.TaskSpec{Name: "scout", Prompt: fmt.Sprintf("task %d", i)}
	}
	done := make(chan []subagents.Result, 1)
	go func() { done <- run.RunAll(context.Background(), "round-parent", specs) }()

	waitFor(t, "the first in-flight wave", func() bool { return fan.inFlightPeak() >= maxConcurrent })
	close(gate)
	results := <-done
	for i, res := range results {
		if res.Err != nil {
			t.Fatalf("child %d failed: %v", i, res.Err)
		}
	}
	if peak := fan.inFlightPeak(); peak != maxConcurrent {
		t.Errorf("peak in-flight children is %d, want exactly the %d bound", peak, maxConcurrent)
	}
}

// A failed child is isolated: an unknown spec name fails its own result
// while its sibling's delivery survives untouched.
func TestRunnerRunAllIsolatesFailedChild(t *testing.T) {
	r := newRig(t, subagents.Definition{Name: "scout"})
	r.p.turns = []childTurn{{Calls: []protocol.ToolCall{deliverCall("mapped")}}}
	run := r.runner()

	results := run.RunAll(context.Background(), "round-parent", []tools.TaskSpec{
		{Name: "scout", Prompt: "go"},
		{Name: "ghost", Prompt: "go"},
	})
	if results[0].Err != nil {
		t.Fatalf("sibling child failed: %v", results[0].Err)
	}
	if results[0].Text != `{"summary":"mapped"}` {
		t.Errorf("sibling result %q, want the delivery", results[0].Text)
	}
	if results[1].Err == nil || !strings.Contains(results[1].Err.Error(), `no such subagent "ghost"`) {
		t.Errorf("failed child error %v, want the unknown-name failure", results[1].Err)
	}
}
