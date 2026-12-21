// Package loop is the conversation loop — the whole agent (§2.4–§2.8,
// step 8): budgets and brakes, the pruning projection, repetition-tail
// cropping, window preflight, auto-compaction at a context fraction,
// livelock, the stalled strike cap, no-tool tolerance, delivery
// validation with alert-only violations, the closing phase on a
// non-cancellable
// context, cooperative cancellation, stream-silence liveness, and the
// typed event stream with exactly one terminal event. It is a plain
// synchronous function driven by the caller's goroutine (§3.3); its only
// outputs are the emit callback and the session store.
package loop

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"time"

	hctx "github.com/daedalus-garage/hands/internal/context"
	"github.com/daedalus-garage/hands/internal/provider"
	"github.com/daedalus-garage/hands/internal/tools"
	"github.com/daedalus-garage/hands/protocol"
)

// Tuning constants: the loop's policy numbers, declared once.
const (
	// streamAttempts bounds the loop's own retries of a mid-stream
	// retriable failure (§3.4): only before any tool of the turn ran,
	// which is always true here — a failed stream never reached the tools.
	streamAttempts = 3

	// retryPause paces the loop's retries; the wire client already backed
	// off its own transport attempts.
	retryPause = time.Second

	// eventTextCap truncates tool_result event payloads; the store keeps
	// the full text (§2.7 "tool_result (truncated)").
	eventTextCap = 2000

	// streamSilence is the liveness interval (§2.8): a round emitting
	// nothing past it is declared stuck. A dead stream and a slow prefill
	// are indistinguishable at this boundary, so the value is a policy for
	// their union: it clears the serving profile's documented healthy TTFT
	// (prefill-bound rounds run 15+ min before the first event) and, with
	// the wire's per-read idle unlimited by default (§2.1), stuck is the
	// only default clock that catches byte-dead silence. ponytail: a
	// fixed policy until a knob is actually needed — no config surface
	// asks for one yet.
	streamSilence = 20 * time.Minute

	// failCap bounds consecutive failed or refused tool calls (§2.6): a
	// model re-issuing a call it is told why it cannot make — regenerated
	// with new args every turn, so the byte-identical livelock brake never
	// sees a run — is the exact shape the wire burns on forever, and N in
	// a row with no intervening success ends the round declared (stalled).
	// ponytail: a fixed policy until a knob is actually needed.
	failCap = 10
)

// closingWindow is the closing phase's delivery window (§2.5), armed at
// the closing turn's first content-bearing stream event — not at
// enterClosing, and bare keep-alive liveness does not arm it — so the
// window covers 60 seconds of actual delivery attempt on every backend,
// however long the closing request's own prefill runs. A var so the test
// suite can shrink it.
var closingWindow = 60 * time.Second

// Knobs carries the round's configured defaults (§4 run block), resolved
// by the caller from config.
type Knobs struct {
	WarnFrac     float64  // budget warning threshold; <=0 → DefaultWarnFrac
	CompactFrac  float64  // context fraction that compacts before a request; >=1 is the off state; <=0 → DefaultCompactFrac
	Imports      []string // context.import names for system assembly
	SessionAlias string   // the fresh session's alias (§2.2); "" = unnamed — children never carry it
}

// Store is the loop's view of the session store (§2.2): open, append, the
// seq-carrying replay the compaction's store spans ride, and the compaction
// row itself. *session.Store satisfies it; the interface lives here, with
// its consumer (R5), so the loop is decoupled from the SQLite
// implementation and store behavior is substitutable.
type Store interface {
	NewSession(ctx context.Context, alias string, meta json.RawMessage) (string, error)
	Append(ctx context.Context, session string, msg protocol.Message) (int64, error)
	ReplaySeq(ctx context.Context, session string) ([]protocol.SeqMessage, error)
	Compact(ctx context.Context, session string, from, to int64, summary protocol.Message) error
}

// Run drives one round (§3.2): the conversation loop over req, emitting
// typed events on emit and persisting every completed message in store.
// It returns the round's one terminal event — Delivered and Partial with a
// nil error, Failed with the classified error. A caller cancellation is
// cooperative: death routes through a terminal event, class killed (§2.8).
//
// emit runs synchronously on this goroutine (§3.3): a blocked emit
// suspends the stream receive and the stream-silence watchdog together —
// that clock arms only while once()'s select waits — so a slow consumer
// never trips stuck: it defers the declaration and queues wire events in
// the provider's buffered channel, and a wedged emit is unbounded by any
// loop-side clock. A consumer that cannot keep up owns the backpressure —
// no buffering here — and per-delta thinking events raise per-round emit
// volume by orders of magnitude over today's ~5.
// extra carries the composition root's optional additions to the working
// phase's tool set — the task tool (spec 002, §6 step 3); the closing
// phase swaps to the delivery tool regardless.
func Run(ctx context.Context, p provider.Provider, store Store, set *tools.Set, req protocol.Request, knobs Knobs, emit func(protocol.Event), extra ...tools.Tool) (protocol.Event, error) {
	r, err := newRunner(ctx, p, store, set, req, knobs, emit, extra)
	if err != nil {
		return protocol.Event{}, err
	}
	defer func() {
		if r.closeCancel != nil {
			r.closeCancel()
		}
	}()
	r.emitStarted()
	term, ferr := r.drive()
	return term, ferr
}

// runner is one round's live state. Owned by the caller's goroutine; the
// only concurrency is the provider's event channel, consumed in once().
type runner struct {
	ctx          context.Context
	p            provider.Provider
	store        Store
	set          *tools.Set
	req          protocol.Request
	knobs        Knobs
	emit         func(protocol.Event)
	offered      []tools.Tool // the working phase's tools: the set plus the caller's extras
	session      string
	sys          string
	conv         []protocol.Message
	seqs         []int64 // conv's store positions, parallel to conv; <0 = no messages row (this round's system prompt, compaction summaries)
	window       int64
	compactFrac  float64 // resolved compaction threshold; >=1 means off
	defOut       int64
	maxOut       int64
	budget       *tracker
	seq          int64
	closing      string // "" until a brake trips; then the brake reason
	closeCtx     context.Context
	closeCancel  context.CancelFunc
	padVersion   int
	padMsg       int // conv index of the live notebook message; -1 when none
	noTool       int // consecutive assistant turns without a tool call
	failRun      int // consecutive failed or refused tool calls (stalled cap)
	lockKey      string
	lockRun      int
	pendingWarn  string
	deliveryUsed bool // the free retry on a refused delivery (§2.6) is spent
	deliverName  string

	// skipToolCheck is the round's opt-out of the no-tool-call
	// tolerance: the first call-free turn is prose-terminal.
	skipToolCheck bool
}

// newRunner validates the request, assembles the system prompt, resolves
// the session, and seeds the conversation. Failures here precede the
// `started` event: the round never began, so they return as plain errors.
func newRunner(ctx context.Context, p provider.Provider, store Store, set *tools.Set, req protocol.Request, knobs Knobs, emit func(protocol.Event), extra []tools.Tool) (*runner, error) {
	if ctx == nil || p == nil || store == nil || set == nil || emit == nil {
		return nil, fmt.Errorf("loop: run needs a context, provider, store, tool set, and emit callback")
	}
	if err := checkReq(req); err != nil {
		return nil, err
	}
	sys, err := hctx.Assemble(hctx.Inputs{
		Worktree: req.Worktree,
		System:   req.System,
		Imports:  knobs.Imports,
		Now:      time.Now(),
	})
	if err != nil {
		return nil, fmt.Errorf("loop: %w", err)
	}
	// The working phase's set is computed once; slices.Concat never
	// aliases the caller's backing array.
	offered := set.Tools
	if len(extra) > 0 {
		offered = slices.Concat(set.Tools, extra)
	}
	r := &runner{
		ctx:           ctx,
		p:             p,
		store:         store,
		set:           set,
		req:           req,
		knobs:         knobs,
		emit:          emit,
		offered:       offered,
		sys:           sys,
		budget:        newTracker(req.Budget, knobs.WarnFrac),
		skipToolCheck: req.SkipToolCheck,
		padMsg:        -1,
		deliverName:   determineDeliverName(set),
	}
	r.window, r.defOut = p.Window()
	// The compaction threshold resolves here once (§5.2): >=1 is the off
	// state — never compact before the refusal; unset or invalid falls to
	// the default, because compaction is on by default.
	switch frac := knobs.CompactFrac; {
	case frac >= 1:
		r.compactFrac = frac
	case frac <= 0 || math.IsNaN(frac):
		r.compactFrac = DefaultCompactFrac
	default:
		r.compactFrac = frac
	}
	if req.Session == "" {
		return r.seedFresh(ctx)
	}
	return r.seedResume(ctx)
}

// checkReq rejects a request the loop cannot run.
func checkReq(req protocol.Request) error {
	switch {
	case req.RoundID == "":
		return fmt.Errorf("loop: request.round_id is required")
	case req.Worktree == "":
		return fmt.Errorf("loop: request.worktree is required")
	case req.Prompt == "":
		return fmt.Errorf("loop: request.prompt is required")
	}
	return nil
}

// seedFresh opens the round's own session and stores the system prompt
// and the opening user turn — the first rows a resume will replay. The
// knob's alias, when set, names the fresh session.
func (r *runner) seedFresh(ctx context.Context) (*runner, error) {
	s, err := r.store.NewSession(ctx, r.knobs.SessionAlias, nil)
	if err != nil {
		return nil, fmt.Errorf("loop: %w", err)
	}
	r.session = s
	if err := r.record(protocol.Message{Kind: protocol.MessageSystem, Text: r.sys}); err != nil {
		return nil, err
	}
	if err := r.record(protocol.Message{Kind: protocol.MessageUser, Text: r.req.Prompt}); err != nil {
		return nil, err
	}
	return r, nil
}

// seedResume replays a stored session and seeds the resuming turn. The
// stored system prompt is round 1's truth; this round re-assembles its
// own (the repo map may have moved) and takes its place. The store is
// not rewritten: history stays what was actually sent. Replayed rows ride
// with their store positions — the compaction's spans are store seqs —
// and projected summaries ride row-less.
func (r *runner) seedResume(ctx context.Context) (*runner, error) {
	r.session = r.req.Session
	rows, err := r.store.ReplaySeq(ctx, r.req.Session)
	if err != nil {
		return nil, fmt.Errorf("loop: %w", err)
	}
	r.conv = append(r.conv, protocol.Message{Kind: protocol.MessageSystem, Text: r.sys})
	r.seqs = append(r.seqs, -1) // this round's own system prompt: no store row
	for _, m := range rows {
		if m.Kind == protocol.MessageSystem {
			continue
		}
		r.conv = append(r.conv, m.Message)
		r.seqs = append(r.seqs, m.Seq)
	}
	// An interrupted turn closes with declared results first: the new
	// prompt must not slip between a tool call and its (synthesized)
	// result — both wires reject that request shape.
	if err := r.repairInterrupted(); err != nil {
		return nil, err
	}
	// The resuming prompt rides as the conversation's next user turn.
	if err := r.record(protocol.Message{Kind: protocol.MessageUser, Text: r.req.Prompt}); err != nil {
		return nil, err
	}
	return r, nil
}

// repairInterrupted closes a turn the previous process died inside (§5.3:
// recovery is replay). The store can legitimately end on an unanswered
// tool-call turn — the calls were recorded before their results — and a
// call without its result is a wire-invalid request on both faces, so
// every call lacking a stored result gets a declared one; the repair is
// itself recorded, durable for the next resume.
func (r *runner) repairInterrupted() error {
	answered := map[string]bool{}
	for _, m := range r.conv {
		if m.Kind == protocol.MessageToolResult {
			answered[m.CallID] = true
		}
	}
	for _, m := range r.conv {
		if m.Kind != protocol.MessageToolCall {
			continue
		}
		for _, c := range m.Calls {
			if answered[c.ID] {
				continue
			}
			answered[c.ID] = true // one repair per call, even across repeats
			msg := protocol.Message{Kind: protocol.MessageToolResult, CallID: c.ID,
				Text: "error: interrupted before this call ran — the session's previous process died mid-turn; re-issue it if it is still needed"}
			if err := r.record(msg); err != nil {
				return err
			}
		}
	}
	return nil
}

// emitStarted announces the round and its session token — the first
// event, always (§5.3).
func (r *runner) emitStarted() {
	r.emit(r.event(protocol.EventStarted, protocol.StartedPayload{Session: r.session}))
}

// event stamps one event with the round id and the next gapless seq.
func (r *runner) event(kind protocol.EventKind, payload any) protocol.Event {
	seq := r.seq
	r.seq++
	return protocol.Event{RoundID: r.req.RoundID, Seq: seq, Kind: kind, Payload: payload}
}

// drive is the turn loop: brake checks between turns, the closing phase
// when a brake trips, and exactly one terminal event at the end. The
// caller's kill switch is watched only while working — the closing phase
// detaches (§2.5) and delivers out its own window.
func (r *runner) drive() (protocol.Event, error) {
	for {
		if r.closing == "" {
			if err := r.ctx.Err(); err != nil {
				ev, ferr := r.fail(protocol.ClassKilled, cancelReason(r.ctx)+": "+err.Error(), fmt.Errorf("%w: %w", errKilled, err))
				return *ev, ferr
			}
			if reason := r.budget.brake(); reason != "" {
				r.enterClosing(reason)
			}
		}
		term, err := r.turn()
		if term != nil {
			return *term, err
		}
	}
}

// enterClosing flips into the closing phase (§2.5): tools swap to the
// delivery tool only, the call is forced, and the phase detaches onto a
// non-cancellable context with no built-in deadline — the closing
// request's own prefill can outrun any fixed window, so the delivery
// window arms later, at the closing turn's first content-bearing stream
// event (bare keep-alive liveness does not arm it). The brake itself is
// announced as a warning event and as a user message the model acts on.
func (r *runner) enterClosing(reason string) {
	r.closing = reason
	r.closeCtx, r.closeCancel = context.WithCancel(context.WithoutCancel(r.ctx))
	r.emit(r.event(protocol.EventWarning, protocol.WarningPayload{Message: "[hands]: " + reason}))
	msg := protocol.Message{Kind: protocol.MessageUser,
		Text: "[hands]: " + reason + ". Stop working and deliver now with the " + r.deliverName + " tool."}
	if err := r.record(msg); err != nil {
		r.pendingWarn = "[hands]: " + storeFail(err) // the turn's failure path reports it
	}
}

// fail emits the round's Failed event and returns it with its error —
// the only path that produces a failed terminal.
func (r *runner) fail(class, reason string, cause error) (*protocol.Event, error) {
	ev := r.event(protocol.EventFailed, protocol.FailedPayload{Class: class, Reason: reason})
	r.emit(ev)
	if cause == nil {
		cause = fmt.Errorf("hands: %s", reason)
	}
	return &ev, fmt.Errorf("hands: %s: %w", reason, cause)
}

// cancelReason names a cooperative kill's trigger: a cause the caller set
// on the context (context.WithCancelCause) becomes the reason verbatim —
// the serve transport labels a cancel request and a server shutdown apart
// — while a plain cancellation is "terminated by signal", the factual
// truth in-process: which signal source sent SIGTERM is unknowable here,
// and claiming a caller canceled would be a guess.
func cancelReason(ctx context.Context) string {
	if cause := context.Cause(ctx); cause != nil && !errors.Is(cause, context.Canceled) {
		return cause.Error()
	}
	return "terminated by signal"
}

// failErr classifies a provider- or store-shaped error and fails with its
// taxonomy class (§2.1).
func (r *runner) failErr(cause error) (*protocol.Event, error) {
	switch {
	case errors.Is(cause, errStuck):
		return r.fail(protocol.ClassStuck, "no stream activity for "+streamSilence.String(), fmt.Errorf("%w: %w", cause, protocol.ErrTerminal))
	case errors.Is(cause, errKilled):
		return r.fail(protocol.ClassKilled, cancelReason(r.ctx), fmt.Errorf("%w: %w", cause, protocol.ErrTerminal))
	case r.closing != "" && errors.Is(cause, context.DeadlineExceeded):
		return r.fail(protocol.ClassBudget, "the closing window expired before a delivery", fmt.Errorf("%s: %w", r.closing, protocol.ErrTerminal))
	}
	return r.fail(protocol.ClassOf(cause), cause.Error(), cause)
}

// delivered emits the terminal Delivered event.
func (r *runner) delivered(payload protocol.DeliveredPayload) *protocol.Event {
	ev := r.event(protocol.EventDelivered, payload)
	r.emit(ev)
	return &ev
}

// partial emits the terminal Partial event: declared value from a braked
// round (§2.5).
func (r *runner) partial(payload protocol.PartialPayload) *protocol.Event {
	ev := r.event(protocol.EventPartial, payload)
	r.emit(ev)
	return &ev
}

// record appends a completed message to the conversation and the store —
// one INSERT on arrival (§5.2). A failed append kills the round: the store
// is the durable truth a resume replays. The store position rides beside
// the message: conv and seqs stay parallel, because the compaction's spans
// are store seqs.
func (r *runner) record(msg protocol.Message) error {
	r.conv = append(r.conv, msg)
	r.seqs = append(r.seqs, -1)
	seq, err := r.store.Append(r.execCtx(), r.session, msg)
	if err != nil {
		return fmt.Errorf("session store: %w", err)
	}
	r.seqs[len(r.seqs)-1] = seq
	return nil
}

// execCtx is the context this round's work runs under: the closing phase
// detaches from the caller's cancellation (§2.5).
func (r *runner) execCtx() context.Context {
	if r.closing != "" && r.closeCtx != nil {
		return r.closeCtx
	}
	return r.ctx
}

// defs maps the phase's tool set onto the wire's tool form (§2.5: closing
// swaps to the delivery tool only).
func (r *runner) defs() []provider.Tool {
	src := r.phaseTools()
	out := make([]provider.Tool, 0, len(src))
	for _, t := range src {
		name, schema := t.Def()
		out = append(out, provider.Tool{Name: name, Schema: schema})
	}
	return out
}

// phaseTools is the tool set the current phase offers: everything until a
// brake trips, then the delivery tool only (§2.5).
func (r *runner) phaseTools() []tools.Tool {
	if r.closing != "" {
		return []tools.Tool{r.set.Delivery}
	}
	return r.offered
}

// force names the tool_choice pin: the delivery tool once closing, else
// the model chooses.
func (r *runner) force() string {
	if r.closing != "" {
		return r.deliverName
	}
	return ""
}

// usage records one request's usage (§2.1), emits the usage event, and
// queues any newly crossed budget warnings onto the next tool result.
func (r *runner) usage(u provider.Usage) {
	payload := protocol.UsagePayload{
		InputTokens:      u.InputTokens,
		OutputTokens:     u.OutputTokens,
		CacheReadTokens:  u.CacheReadTokens,
		CacheWriteTokens: u.CacheWriteTokens,
		CostDollars:      u.CostDollars,
		CostSource:       string(u.CostSource),
	}
	r.emit(r.event(protocol.EventUsage, payload))
	r.queueWarnings(r.budget.addUsage(payload))
}

// queueWarnings stages warnings onto the next tool result (§2.5) and
// emits them as events for the caller's UI.
func (r *runner) queueWarnings(msgs []string) {
	for _, m := range msgs {
		r.pendingWarn = strings.TrimSpace(r.pendingWarn + "\n" + m)
		r.emit(r.event(protocol.EventWarning, protocol.WarningPayload{Message: m}))
	}
}

// storeFail renders a store failure for the failure path.
func storeFail(err error) string { return "session store write failed: " + err.Error() }

// determineDeliverName reads the delivery tool's name from its Def.
func determineDeliverName(set *tools.Set) string {
	name, _ := set.Delivery.Def()
	return name
}
