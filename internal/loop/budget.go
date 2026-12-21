package loop

import (
	"fmt"
	"sync/atomic"

	"github.com/daedalus-garage/hands/protocol"
)

// DefaultWarnFrac is the §2.5 warning threshold — the one budget policy
// number left. Caps are opt-in (the request's MaxTokens is the only one);
// an unset cap is unlimited, never a hidden default.
const DefaultWarnFrac = 0.70

// warnTokens is the token budget's one warning bit, fired once.
const warnTokens = 1

// tracker is one round's budget (§2.5): the opt-in token cap with its 70%
// warning. Counters are atomics per §3.3; only the loop goroutine writes
// them. With no cap set the round is unbounded — the brake never trips,
// closing is unreachable, and the warnings stay silent.
type tracker struct {
	tokensCap int64 // 0 = unlimited: no brake, no warning
	warnFrac  float64

	tokens atomic.Int64
	warned atomic.Int32
}

// newTracker resolves the effective cap: the request's own MaxTokens or
// unlimited (§2.5 — zero means unset, never a default).
func newTracker(b protocol.BudgetSpec, warnFrac float64) *tracker {
	if warnFrac <= 0 || warnFrac > 1 {
		warnFrac = DefaultWarnFrac
	}
	return &tracker{tokensCap: b.MaxTokens, warnFrac: warnFrac}
}

// addUsage records one request's usage and returns the newly crossed
// warnings (§2.5).
func (t *tracker) addUsage(u protocol.UsagePayload) []string {
	t.tokens.Add(u.InputTokens + u.OutputTokens + u.CacheReadTokens + u.CacheWriteTokens)
	return t.crossings()
}

// brake names the cap whose budget is spent, "" while every set cap holds.
// The token cap is the only brake: with none set, a round runs until it
// finishes or the caller stops it.
func (t *tracker) brake() string {
	if t.tokensCap > 0 && t.tokens.Load() > t.tokensCap {
		return fmt.Sprintf("token budget exhausted (%d of %d tokens)", t.tokens.Load(), t.tokensCap)
	}
	return ""
}

// crossings reports the token cap's 70% line when newly crossed, as the
// warning that rides the next tool result and the event stream. An unset
// cap warns nothing.
func (t *tracker) crossings() []string {
	if t.tokensCap <= 0 {
		return nil
	}
	spent := t.tokens.Load()
	if frac := float64(spent) / float64(t.tokensCap); frac >= t.warnFrac && t.warned.Load()&warnTokens == 0 {
		t.warned.Store(warnTokens)
		return []string{fmt.Sprintf("[hands]: %.0f%% of the budget reached — %d of %d tokens. Start closing.", t.warnFrac*100, spent, t.tokensCap)}
	}
	return nil
}
