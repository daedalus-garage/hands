package loop

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"strconv"
	"strings"
	"time"

	"github.com/daedalus-garage/hands/internal/provider"
	"github.com/daedalus-garage/hands/protocol"
)

// errStuck and errKilled mark the two loop-owned deaths inside stream
// consumption; failErr turns them into their declared classes (§2.8).
var (
	errStuck  = errors.New("stream went silent")
	errKilled = errors.New("killed by the caller")
)

// turn is one provider round-trip and everything that rides it (§2.4–
// §2.6). Returns nil, nil to keep the loop going; a terminal event
// otherwise, with the error set exactly when the terminal is Failed.
func (r *runner) turn() (*protocol.Event, error) {
	defs := r.defs()
	if term, err := r.prepare(defs); term != nil || err != nil {
		return term, err
	}
	text, calls, err := r.send(defs)
	if err != nil {
		return r.failErr(err)
	}
	text, calls = r.salvageTurnText(text, calls, defs)
	if err := r.settleAssistant(text, calls); err != nil {
		return r.fail(protocol.ClassTerminal, storeFail(err), err)
	}
	if len(calls) == 0 {
		return r.noToolTurn()
	}
	return r.runCalls(calls)
}

// salvageTurnText runs the turn-end native salvage: when the stream
// carried no structured call, the text may still hold the call in the
// model's native syntax — recovering it keeps the markup out of recorded
// history, where later turns would imitate it. Tool-offering turns only.
// The scanner numbers recovered calls per pass, so the session-unique ids
// are minted here, where the runner can see the conversation: §5.3's
// crash repair keys answeredness by CallID across the whole replayed
// session, and a reused id would suppress a dangling call's repair and
// wedge the session on a wire-invalid request.
func (r *runner) salvageTurnText(text string, calls []protocol.ToolCall, defs []provider.Tool) (string, []protocol.ToolCall) {
	if len(calls) > 0 || len(defs) == 0 {
		return text, calls
	}
	if salvaged, residual := salvageNativeCalls(text, nameIn(defs)); len(salvaged) > 0 {
		base := r.nativeFloor()
		for i := range salvaged {
			salvaged[i].ID = fmt.Sprintf("native_%d", base+i+1)
		}
		return residual, salvaged
	}
	return text, calls
}

// nativeFloor reports the highest native_<n> suffix recorded anywhere in
// the conversation — earlier turns of this round and rows replayed from
// the store alike — so the next salvage numbers its calls past every id
// the session has ever minted, across turns and across a resume.
func (r *runner) nativeFloor() int {
	top := 0
	for _, m := range r.conv {
		for _, c := range m.Calls {
			if n, ok := nativeIDNum(c.ID); ok && n > top {
				top = n
			}
		}
	}
	return top
}

// nativeIDNum parses a synthesized salvage id's number; every other call
// id — provider-minted or the wire's missing-id synthesis — reports false.
func nativeIDNum(id string) (int, bool) {
	num, ok := strings.CutPrefix(id, "native_")
	if !ok {
		return 0, false
	}
	n, err := strconv.Atoi(num)
	return n, err == nil
}

// prepare projects the conversation for the provider (prune §2.4), folds
// the oldest span when the projection still crosses the compaction
// fraction (§5.2 — stub-collapse is the first cure, compaction the
// second), then preflights the window, clamping this request's output
// tokens or refusing an oversized prompt outright (§7). A fold that cannot
// make room leaves the refusal standing: compaction never truncates
// blindly.
func (r *runner) prepare(defs []provider.Tool) (*protocol.Event, error) {
	prune(r.conv, r.window)
	if err := r.maybeCompact(defs); err != nil {
		return r.failErr(fmt.Errorf("compaction: %w", err))
	}
	clamp, reason := preflight(r.window, r.defOut, int64(estimateTokens(r.conv, defs)))
	if reason != "" {
		return r.fail(protocol.ClassContextWindow, reason,
			fmt.Errorf("%s: %w", reason, protocol.ErrContextWindow))
	}
	r.maxOut = clamp
	return nil, nil
}

// send consumes one streamed reply with the loop's bounded retries
// (§3.4): a retriable wire failure before any tool ran retries; the
// closing phase spends its short window on a single attempt instead.
func (r *runner) send(defs []provider.Tool) (string, []protocol.ToolCall, error) {
	attempts := streamAttempts
	if r.closing != "" {
		attempts = 1
	}
	var lastErr error
	for attempt := 0; attempt < attempts; attempt++ {
		if attempt > 0 {
			select {
			case <-r.execCtx().Done():
				return "", nil, fmt.Errorf("%w: %w", errKilled, r.execCtx().Err())
			// Full jitter (R7): the wire client already backed off its own
			// transport attempts; concurrent rounds that failed together
			// must not re-send in lockstep.
			case <-time.After(time.Duration(rand.Int64N(int64(retryPause)))):
			}
		}
		text, calls, usage, err := r.once(defs)
		if err == nil {
			if usage != nil {
				r.usage(*usage)
			}
			return text, calls, nil
		}
		lastErr = err
		if !errors.Is(err, protocol.ErrRetriable) {
			break
		}
	}
	return "", nil, lastErr
}

// once runs one request to channel-close: text and calls accumulated,
// the request's usage when the wire delivered it, and the first failure
// if any. A watchdog declares stream silence (§2.8); the caller's
// cancellation is watched in the working phase only — the closing phase
// detaches (§2.5).
func (r *runner) once(defs []provider.Tool) (string, []protocol.ToolCall, *provider.Usage, error) {
	sctx, cancel := context.WithCancel(r.execCtx())
	defer cancel()
	ch, err := r.p.Stream(sctx, r.conv, defs, r.force(), provider.WithMaxOutput(r.maxOut))
	if err != nil {
		return "", nil, nil, err
	}
	var text strings.Builder
	var calls []protocol.ToolCall
	var usage *provider.Usage
	var kill <-chan struct{}
	if r.closing == "" {
		kill = r.ctx.Done() // nil in the closing phase: blocks forever, by design
	}
	// The closing delivery window (§2.5): armed at the closing turn's
	// first content-bearing stream event — never before, and bare
	// keep-alive liveness does not arm it (one-chunk-then-silence prefill
	// must not start the clock at t≈0) — so the closing request's own
	// prefill waits as long as the backend needs, and the 60s covers
	// delivery attempt only. Nil until armed: blocks forever.
	var closeArm <-chan time.Time
	for {
		select {
		case <-time.After(streamSilence):
			cancel()
			return "", nil, nil, errStuck
		case <-closeArm:
			cancel()
			return "", nil, nil, fmt.Errorf("closing delivery window expired: %w", context.DeadlineExceeded)
		case <-kill:
			cancel()
			return "", nil, nil, fmt.Errorf("%w: %w", errKilled, r.ctx.Err())
		case ev, ok := <-ch:
			if !ok {
				// A cancelled request closes quietly — recognize the kill
				// here so a partial stream never settles as a turn.
				if err := r.killedAtClose(kill); err != nil {
					return "", nil, nil, err
				}
				return text.String(), calls, usage, nil
			}
			if r.closing != "" && closeArm == nil && ev.Kind != provider.WireAlive {
				closeArm = time.After(closingWindow)
			}
			if err := r.absorb(ev, &text, &calls, &usage); err != nil {
				return "", nil, nil, err
			}
		}
	}
}

// absorb folds one wire event into the turn's accumulators; a wire
// failure is the turn's error.
func (r *runner) absorb(ev provider.WireEvent, text *strings.Builder, calls *[]protocol.ToolCall, usage **provider.Usage) error {
	switch ev.Kind {
	case provider.WireText:
		text.WriteString(ev.Text)
	case provider.WireThinking:
		// Thinking deltas are not carried by protocol.Message —
		// open-work.md §1.3 — so they cannot be replayed and are
		// dropped here.
	case provider.WireToolCall:
		*calls = append(*calls, ev.Call)
	case provider.WireUsage:
		u := ev.Usage
		*usage = &u
	case provider.WireFail:
		return ev.Err
	case provider.WireAlive:
		// Keep-alive liveness (§2.8): nothing to fold — the receive in
		// once()'s select is itself what re-arms the stream-silence clock.
	}
	return nil
}

// killedAtClose tells the caller's kill from a quiet stream end.
func (r *runner) killedAtClose(kill <-chan struct{}) error {
	if kill != nil && r.ctx.Err() != nil {
		return fmt.Errorf("%w: %w", errKilled, r.ctx.Err())
	}
	return nil
}

// settleAssistant persists the assistant turn: text and tool calls are
// one message (both wires merge them the same way). An empty turn — no
// text, no calls — records nothing and counts as a no-tool turn.
func (r *runner) settleAssistant(text string, calls []protocol.ToolCall) error {
	if text == "" && len(calls) == 0 {
		return nil
	}
	if text != "" {
		// A degenerate repetition tail is cropped at this one boundary
		// (ruled D1: crop at persist) — the caller's event, the store row,
		// and every later request take the trimmed form from this cut.
		if hit, ok := detectRepeat(text); ok {
			text = cropRepeat(text, hit)
		}
		// The settled reply crosses to the caller here, before the no-tool
		// accounting runs on it — a reply without a tool call is exactly
		// the turn whose output would otherwise strand in the store.
		r.emit(r.event(protocol.EventText, protocol.TextPayload{Text: text}))
	}
	kind := protocol.MessageAssistant
	if len(calls) > 0 {
		kind = protocol.MessageToolCall
	}
	return r.record(protocol.Message{Kind: kind, Text: text, Calls: calls})
}
