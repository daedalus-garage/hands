package loop

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/daedalus-garage/hands/internal/provider"
	"github.com/daedalus-garage/hands/protocol"
)

// Auto-compaction (spec 001 §5.2), the second cure after stub-collapse:
// when the projected prompt still crosses the compaction fraction of the
// window after prune, the oldest span folds into one model-generated
// summary — the session's own model on its own wire (R8 bars a summary
// model knob) — and the conversation continues from summary + recent tail.
// The fold is persist-last: nothing lands until Store.Compact accepts the
// row, so a failed fold leaves the raw rows untouched and the standard
// re-drive restarts from a clean state and re-enters the fold (Q2).

const (
	// DefaultCompactFrac is the built-in compaction threshold (§5.2,
	// maintainer ruling 2026-11-13): compaction is on by default, and 1.0
	// is the off state — never compact before the refusal.
	DefaultCompactFrac = 0.95

	// keepRecentTokens is the token tail the fold always keeps, estimated
	// at the charsPerToken heuristic like every window number here.
	// ponytail: a fixed policy — no knob asks for one, and a
	// window smaller than the tail folds everything but the system prompt.
	keepRecentTokens = 20000

	// summaryToolClip bounds one tool result inside the summary request's
	// conversation: head+tail at the cap with the omitted count named, so
	// a span of huge reads still fits the request. Only the request clips
	// — the stored rows keep full fidelity.
	summaryToolClip = 2000
)

// summaryPrompt is the pinned checkpoint request, sent as one final user
// message after the folded conversation (both reference implementations'
// shape, so the request prefix still matches the normal one). Structure is
// fixed; wording may adjust.
func summaryPrompt() string {
	return `[hands]: This conversation is about to be compacted to stay inside the model's context window. Write a structured checkpoint that another agent will use to resume this work from exactly where it left off. Reply with the checkpoint only — markdown with exactly these sections:

## Goal
## Constraints
## Progress
### Done
### In Progress
### Blocked
## Key Decisions
## Next Steps
## Files
## Critical Context

Rules:
- Terse bullets; write (none) under a section that has nothing in it.
- Preserve exact file paths, commands, function names, and error strings.
- Do not restate what the system prompt already carries.
- List files under Files as "- <path> — <one-line reason it matters>".
- Do not continue the task and do not call tools: produce the checkpoint, nothing else.`
}

// maybeCompact folds when the projected prompt crosses the threshold
// (§5.2): prune ran first — stub-collapse stays the first cure — and the
// estimate is taken on its output. The threshold is the fraction's line,
// lowered where that line sits past the preflight refusal boundary — on a
// window under 102400 tokens, 0.95 of it is already beyond window − margin
// − minimum output — so the fold engages before the refusal instead of
// never (§5.2: the projection exceeds the window after stub-collapse is
// the fold's trigger, the refusal the last resort). Off at compactFrac >= 1
// and at an unset window, where preflight itself no-ops.
func (r *runner) maybeCompact(defs []provider.Tool) error {
	if r.window <= 0 || r.compactFrac >= 1 {
		return nil
	}
	threshold := int64(float64(r.window) * r.compactFrac)
	// The refusal boundary is preflight's own arithmetic; below it nothing
	// fits, so folding cannot cure the round and the refusal stands as-is.
	if refuse := r.window - preflightMarginTokens - minOutputTokens; refuse > 0 && refuse < threshold {
		threshold = refuse
	}
	if int64(estimateTokens(r.conv, defs)) < threshold {
		return nil
	}
	return r.fold()
}

// fold distills the oldest span into one summary, persists the compaction
// row, and rewrites the live conversation to summary + kept tail. conv[0]
// — this round's own system prompt — never folds: the standing
// instructions must ride every request. The summary is a user message:
// both wires merge consecutive same-role turns, so summary + kept tail
// stays request-shaped (the cut rule below keeps kept-side call/result
// pairs intact).
func (r *runner) fold() error {
	cut := chooseCut(r.conv, keepRecentTokens)
	// The store span: first and last real rows in the folded conv span.
	// Compaction chains keep every projected summary at the span head — a
	// replay emits pre-summary rows before the summary — so [from, to] is
	// one contiguous row run that overlaps no existing compaction, and
	// Compact's guard holds.
	from, to := int64(-1), int64(-1)
	for _, seq := range r.seqs[1:cut] {
		if seq < 0 {
			continue
		}
		if from < 0 {
			from = seq
		}
		to = seq
	}
	if from < 0 {
		// The span is all projected summaries: no stored row exists for a
		// compaction to replace, so there is nothing to persist. The
		// request still overflows and preflight refuses as before —
		// compaction never truncates blindly.
		return nil
	}
	text, err := r.summarize(summaryConversation(r.conv[0], r.conv[1:cut]))
	if err != nil {
		return err
	}
	text = strings.TrimSpace(text)
	if text == "" {
		return fmt.Errorf("compaction: the summary request produced no text")
	}
	summary := protocol.Message{Kind: protocol.MessageUser, Text: text}
	// Persist before the rewrite (Q2's write-last ordering): a refused row
	// fails the round with the live conversation untouched, and the raw
	// rows a re-drive replays are exactly what they were.
	if err := r.store.Compact(r.execCtx(), r.session, from, to, summary); err != nil {
		return fmt.Errorf("compaction: %w", err)
	}
	conv := make([]protocol.Message, 0, len(r.conv)-cut+2)
	conv = append(conv, r.conv[0], summary)
	conv = append(conv, r.conv[cut:]...)
	seqs := make([]int64, 0, len(r.seqs)-cut+2)
	seqs = append(seqs, r.seqs[0], -1)
	seqs = append(seqs, r.seqs[cut:]...)
	r.conv, r.seqs = conv, seqs
	switch {
	case r.padMsg < 0:
		// no live notebook message
	case r.padMsg < cut:
		r.padMsg = -1 // the pad folded into the summary; the next bump re-injects
	default:
		r.padMsg -= cut - 2 // [1, cut) collapsed to the one summary message
	}
	return nil
}

// chooseCut picks the kept tail's start: walking backward, the smallest
// boundary whose kept side fits the token budget. Valid boundaries are
// user and assistant turns — never a tool result (a kept-side result whose
// call folded would be a wire-invalid request: calls and their results
// travel together, and hands' wire has the same shape). When no boundary
// fits — even the earliest one overshoots the tail budget — the fallback
// folds everything but the system prompt.
func chooseCut(conv []protocol.Message, keepTokens int) int {
	acc := 0
	cut := len(conv)
	for i := len(conv) - 1; i >= 1; i-- {
		acc += msgTokens(conv[i])
		if acc > keepTokens*charsPerToken {
			break
		}
		if k := conv[i].Kind; k == protocol.MessageUser || k == protocol.MessageAssistant {
			cut = i
		}
	}
	return cut
}

// summaryConversation builds the summary request: the system prompt first
// (the checkpoint must not restate it), then the folded span with huge
// tool results clipped, then the checkpoint request as one user message.
func summaryConversation(sys protocol.Message, span []protocol.Message) []protocol.Message {
	req := make([]protocol.Message, 0, len(span)+2)
	req = append(req, sys)
	for _, m := range span {
		if m.Kind == protocol.MessageToolResult && len(m.Text) > summaryToolClip {
			m.Text = clipHeadTail(m.Text, summaryToolClip/2)
		}
		req = append(req, m)
	}
	req = append(req, protocol.Message{Kind: protocol.MessageUser, Text: summaryPrompt()})
	return req
}

// clipHeadTail keeps s's head and tail with the omitted count named
// between them.
func clipHeadTail(s string, keep int) string {
	return s[:keep] + fmt.Sprintf("\n[... %d characters clipped ...]\n", len(s)-keep*2) + s[len(s)-keep:]
}

// summarize runs the summary request on the session's own wire: no tools
// bound (the checkpoint asks for none), the round's stream-silence
// watchdog and kill switch riding as usual. One attempt — no auto-retry
// (Q2): a failure is the round's death with the provider error surfaced
// as-is, and the standard re-drive restarts from the untouched raw rows.
func (r *runner) summarize(req []protocol.Message) (string, error) {
	sctx, cancel := context.WithCancel(r.execCtx())
	defer cancel()
	ch, err := r.p.Stream(sctx, req, nil, "")
	if err != nil {
		return "", err
	}
	var kill <-chan struct{}
	if r.closing == "" {
		kill = r.ctx.Done() // nil in the closing phase: blocks forever, by design
	}
	var text strings.Builder
	for {
		select {
		case <-time.After(streamSilence):
			cancel()
			return "", errStuck
		case <-kill:
			cancel()
			return "", fmt.Errorf("%w: %w", errKilled, r.ctx.Err())
		case ev, ok := <-ch:
			if !ok {
				// A cancelled request closes quietly — recognize the kill
				// here so a partial summary never settles as one.
				if err := r.killedAtClose(kill); err != nil {
					return "", err
				}
				return text.String(), nil
			}
			switch ev.Kind {
			case provider.WireText:
				text.WriteString(ev.Text)
			case provider.WireUsage:
				u := ev.Usage
				r.usage(u) // the summary's spend is the round's spend
			case provider.WireFail:
				return "", ev.Err
			case provider.WireToolCall:
				// No tools are bound on this request; a wired call is the
				// model ignoring the checkpoint request. Ignored — an empty
				// text beside it is the declared failure below.
			}
		}
	}
}
