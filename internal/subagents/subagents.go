// Package subagents spawns child agent rounds (spec 002): a parent loop's
// task tool call hands the Runner a name and a prompt, and the Runner
// constructs a child loop — in-process, in its own goroutine, with its own
// context window, its own internal/context assembly, and its own provider
// SSE stream — and blocks on its typed Result (Q2: one in-flight child).
// Subagents are registered in Go by the embedding consumer at the
// composition root (Q1): no config schema, no discovery, no trust surface,
// and no roster ships in hands core. The child is an ordinary loop: its
// rounds are ordinary store rows linked to the spawning round by the
// session's nullable parent_round_id (Q3), its budget resolves from the
// configured defaults independently of the parent's (Q4), and its tool
// registry is built without the task tool — the omission is the whole
// recursion bar (Q5). Cancellation rides the parent round's context: the
// child context derives from it, so cancel(round_id) tears the tree down
// and the child routes its own terminal failure event (§2.8).
package subagents

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"sync"

	"github.com/daedalus-garage/hands/internal/loop"
	"github.com/daedalus-garage/hands/internal/provider"
	"github.com/daedalus-garage/hands/internal/session"
	"github.com/daedalus-garage/hands/internal/tools"
	"github.com/daedalus-garage/hands/protocol"
)

// Definition is one registered subagent (§6 step 1): the task tool's name
// argument, its teaching line, the child's system additions, the child's
// tool allowlist, and an optional model override.
type Definition struct {
	Name        string
	Description string
	Prompt      string   // system additions the child round assembles under
	Tools       []string // allowlist; empty = the full standard tool set
	Model       string   // provider model override; "" = the parent's model
}

// Registry is the ordered set of definitions the embedding consumer
// registers at the composition root. It is built once and read-only after:
// the roster compiles with the code or not at all.
type Registry struct{ defs []Definition }

// NewRegistry validates and registers definitions in order. A duplicate or
// empty name is a registration error — a roster that cannot run must not
// build.
func NewRegistry(defs ...Definition) (*Registry, error) {
	reg := &Registry{defs: make([]Definition, 0, len(defs))}
	for _, d := range defs {
		if strings.TrimSpace(d.Name) == "" {
			return nil, fmt.Errorf("subagents: a definition needs a name")
		}
		if reg.Lookup(d.Name) != nil {
			return nil, fmt.Errorf("subagents: %q is registered twice", d.Name)
		}
		reg.defs = append(reg.defs, d)
	}
	return reg, nil
}

// Lookup returns the named definition, or nil.
func (reg *Registry) Lookup(name string) *Definition {
	for i := range reg.defs {
		if reg.defs[i].Name == name {
			return &reg.defs[i]
		}
	}
	return nil
}

// Len is the roster's size — the composition root's test for whether any
// round should be offered the task tool at all.
func (reg *Registry) Len() int { return len(reg.defs) }

// Roster renders the registry for the task tool's teaching description.
func (reg *Registry) Roster() []tools.Subagent {
	out := make([]tools.Subagent, 0, len(reg.defs))
	for _, d := range reg.defs {
		out = append(out, tools.Subagent{Name: d.Name, Description: d.Description})
	}
	return out
}

// Store is the child rounds' store: the loop's store plus the child-session
// link (Q3). *session.Store satisfies it.
type Store interface {
	loop.Store
	NewChildSession(ctx context.Context, parentRound string, meta json.RawMessage) (string, error)
}

// Runner spawns child rounds (§6 step 1): one instance per composition
// root, constructed by the embedding consumer.
type Runner struct {
	Reg         *Registry
	Provider    provider.Provider                             // the parent's wire face: children on the parent's model
	NewProvider func(model string) (provider.Provider, error) // optional: builds a Definition's model override
	Store       Store
	Knobs       loop.Knobs // the child's own budget resolves from these defaults (Q4)
	Worktree    string
	Delivery    protocol.DeliverySpec
	ReadRoots   []string             // extra read-only roots (the skills directories, §2.9)
	Emit        func(protocol.Event) // child events, for observability; nil discards — child WireEvents never stream into the parent transcript (§3)
}

// Result is a child round's terminal report (§2): the final text, the
// usage the child spent, and the error when the child failed.
type Result struct {
	Text  string
	Usage protocol.UsagePayload
	Err   error
}

// maxConcurrentChildren is the parallel fan-out's in-flight bound: one
// task call may delegate to up to eight children (the task tool's own
// argument bound), at most four of which run at once. A pinned constant,
// not config.
const maxConcurrentChildren = 4

// Run spawns the child round for name in its own goroutine and blocks on
// its result channel; parentRound is the spawning round's id, recorded on
// the child's session row. The parent's ctx — the tool call's exec context
// — is the child's: cancellation cascades and the child routes its own
// terminal failure event, so the abandoned Result rides the buffered
// channel instead of leaking the goroutine.
func (r *Runner) Run(ctx context.Context, parentRound, name, prompt string) Result {
	if r.Reg == nil || r.Store == nil {
		return Result{Err: fmt.Errorf("subagents: the runner needs a registry and a store")}
	}
	def := r.Reg.Lookup(name)
	if def == nil {
		return Result{Err: fmt.Errorf("no such subagent %q — use one the task tool lists", name)}
	}
	ch := make(chan Result, 1)
	go func() { ch <- r.runChild(ctx, *def, parentRound, prompt) }()
	select {
	case res := <-ch:
		return res
	case <-ctx.Done():
		return Result{Err: fmt.Errorf("subagent %s: %w", name, ctx.Err())}
	}
}

// RunAll fans a parallel task call out over Run: at most
// maxConcurrentChildren children in flight (a semaphore over the same
// goroutine-and-channel shape Run uses), every result indexed to the
// request's order — sections the parent model can map back to its own
// call intent. Cancellation rides ctx as in Run: a child still in flight
// when ctx dies reports the cancellation as its own Result.Err, so a
// parallel call's finished siblings survive intact (Q4).
func (r *Runner) RunAll(ctx context.Context, parentRound string, specs []tools.TaskSpec) []Result {
	results := make([]Result, len(specs))
	sem := make(chan struct{}, maxConcurrentChildren)
	var wg sync.WaitGroup
	for i, spec := range specs {
		wg.Add(1)
		go func(i int, spec tools.TaskSpec) {
			defer wg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()
			results[i] = r.Run(ctx, parentRound, spec.Name, spec.Prompt)
		}(i, spec)
	}
	wg.Wait()
	return results
}

// runChild constructs the child loop from the definition and drives it to
// its terminal on the calling goroutine (the Runner's spawned one).
func (r *Runner) runChild(ctx context.Context, def Definition, parentRound, prompt string) Result {
	if r.Provider == nil {
		return Result{Err: fmt.Errorf("subagents: the runner needs a provider")}
	}
	p := r.Provider
	if def.Model != "" {
		if r.NewProvider == nil {
			return Result{Err: fmt.Errorf("subagent %s wants model %q but the runner wires no provider factory", def.Name, def.Model)}
		}
		var err error
		if p, err = r.NewProvider(def.Model); err != nil {
			return Result{Err: fmt.Errorf("subagent %s: %w", def.Name, err)}
		}
	}
	set, err := tools.New(r.Worktree, r.Delivery, r.ReadRoots...)
	if err != nil {
		return Result{Err: err}
	}
	// The child's registry is built without the task tool — the omission
	// above is the recursion bar (§3) — and the allowlist scopes the child
	// to its definition's tools; the delivery tool survives scoping so the
	// child can close.
	set.Allow(def.Tools...)
	req := protocol.Request{
		RoundID:  session.NewUUID(),
		Worktree: r.Worktree,
		Prompt:   prompt,
		System:   []string{def.Prompt},
		Delivery: r.Delivery,
	}
	var next func(protocol.Event)
	if r.Emit != nil {
		next = r.Emit
	}
	track := &usageTrack{next: next}
	// Children are anonymous: the parent's alias knob names the parent's
	// own fresh session and must not leak into the child's.
	knobs := r.Knobs
	knobs.SessionAlias = ""
	term, err := loop.Run(ctx, p, linkingStore{Store: r.Store, parent: parentRound}, set, req, knobs, track.emit)
	if err != nil {
		return Result{Usage: track.total, Err: err}
	}
	return Result{Text: childText(term), Usage: track.total}
}

// childText is the parent-facing answer: the child's delivered payload;
// a braked child's payload with its brake named.
func childText(term protocol.Event) string {
	switch p := term.Payload.(type) {
	case protocol.DeliveredPayload:
		return string(p.Payload)
	case protocol.PartialPayload:
		return string(p.Payload) + "\n(partial: " + p.Reason + ")"
	}
	return ""
}

// TaskFunc adapts the runner to the task tool (§6 step 2): parentRound is
// the spawning round's id for the child-session link (Q3). The composition
// root builds one per round and hands it to tools.NewTask. Each spec's
// result carries the child's delivered payload, the one-line usage summary,
// and its failure when it died — a failed child rides its own TaskResult
// so a parallel call's other sections survive (Q4).
func (r *Runner) TaskFunc(parentRound string) tools.TaskFunc {
	return func(ctx context.Context, specs []tools.TaskSpec) ([]tools.TaskResult, error) {
		results := r.RunAll(ctx, parentRound, specs)
		out := make([]tools.TaskResult, len(results))
		for i, res := range results {
			usage := renderUsage(res.Usage)
			if res.Err != nil && res.Usage == (protocol.UsagePayload{}) {
				usage = "" // nothing spent: no usage line to carry
			}
			out[i] = tools.TaskResult{Text: res.Text, Usage: usage, Err: res.Err}
		}
		return out, nil
	}
}

// renderUsage is the one-line cost summary the task tool result carries
// (Q4): the parent model sees what each child cost and can stop spawning.
func renderUsage(u protocol.UsagePayload) string {
	s := fmt.Sprintf("%d in / %d out", u.InputTokens, u.OutputTokens)
	if u.CacheReadTokens > 0 || u.CacheWriteTokens > 0 {
		s += fmt.Sprintf(" / %d cache read / %d cache write", u.CacheReadTokens, u.CacheWriteTokens)
	}
	s += " tokens"
	if u.CostDollars > 0 {
		s += fmt.Sprintf(", $%.4f", u.CostDollars)
	}
	return s
}

// usageTrack sums a child round's per-request usage events into the one
// figure the parent's tool result reports (Q4: usage-in-result), passing
// every event through to the runner's observer unchanged.
type usageTrack struct {
	total protocol.UsagePayload
	next  func(protocol.Event)
}

func (t *usageTrack) emit(ev protocol.Event) {
	if u, ok := ev.Payload.(protocol.UsagePayload); ok {
		t.total.InputTokens += u.InputTokens
		t.total.OutputTokens += u.OutputTokens
		t.total.CacheReadTokens += u.CacheReadTokens
		t.total.CacheWriteTokens += u.CacheWriteTokens
		t.total.CostDollars += u.CostDollars
		if u.CostSource != "" {
			t.total.CostSource = u.CostSource
		}
	}
	if t.next != nil {
		t.next(ev)
	}
}

// linkingStore routes the child loop's session open through NewChildSession,
// so the child's session row carries parent_round_id (Q3); appends and
// replays ride the underlying store unchanged. The alias argument is
// dropped with the knob: children are anonymous.
type linkingStore struct {
	Store
	parent string
}

func (s linkingStore) NewSession(ctx context.Context, alias string, meta json.RawMessage) (string, error) {
	return s.NewChildSession(ctx, s.parent, meta)
}
