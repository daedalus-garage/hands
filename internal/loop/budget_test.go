package loop

import (
	"strings"
	"testing"

	"github.com/daedalus-garage/hands/protocol"
)

// The budget tracker (§2.5, R11): the request's MaxTokens is the one cap,
// opt-in — zero means unlimited, never a hidden default.

func TestNewTrackerResolvesCap(t *testing.T) {
	tests := []struct {
		name     string
		b        protocol.BudgetSpec
		warnFrac float64
		wantCap  int64
		wantFrac float64
	}{
		{"unset cap is unlimited, never a default", protocol.BudgetSpec{}, 0, 0, DefaultWarnFrac},
		{"request cap rides verbatim", protocol.BudgetSpec{MaxTokens: 50}, 0, 50, DefaultWarnFrac},
		{"configured warning fraction is kept", protocol.BudgetSpec{}, 0.5, 0, 0.5},
		{"invalid warn fraction falls back", protocol.BudgetSpec{MaxTokens: 50}, 1.5, 50, DefaultWarnFrac},
		{"negative warn fraction falls back", protocol.BudgetSpec{}, -0.1, 0, DefaultWarnFrac},
		{"warn fraction one is kept", protocol.BudgetSpec{}, 1, 0, 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tr := newTracker(tt.b, tt.warnFrac)
			if tr.tokensCap != tt.wantCap {
				t.Errorf("tokensCap = %d, want %d", tr.tokensCap, tt.wantCap)
			}
			if tr.warnFrac != tt.wantFrac {
				t.Errorf("warnFrac = %v, want %v", tr.warnFrac, tt.wantFrac)
			}
		})
	}
}

// The R11 core: an unset (or negative) cap is unlimited — usage far past
// any built-in default neither warns nor brakes. The round runs until it
// finishes or the caller stops it.
func TestTrackerUnlimitedCapNeverWarnsOrBrakes(t *testing.T) {
	for _, unset := range []int64{0, -5} {
		tr := newTracker(protocol.BudgetSpec{MaxTokens: unset}, 0)
		if msgs := tr.addUsage(protocol.UsagePayload{InputTokens: 3_000_000}); len(msgs) != 0 {
			t.Fatalf("cap %d: warnings %v, want none — zero means unlimited, never a default", unset, msgs)
		}
		if reason := tr.brake(); reason != "" {
			t.Fatalf("cap %d: brake %q, want empty", unset, reason)
		}
	}
}

func TestTrackerTokenWarningFiresOnce(t *testing.T) {
	tr := newTracker(protocol.BudgetSpec{MaxTokens: 100}, 0.70)

	if msgs := tr.addUsage(protocol.UsagePayload{InputTokens: 75}); len(msgs) != 1 || !strings.Contains(msgs[0], "70% of the budget reached") {
		t.Fatalf("first crossing = %v, want one 70%% warning", msgs)
	}
	// Crossing again — even harder — adds nothing: the cap warns once.
	if msgs := tr.addUsage(protocol.UsagePayload{InputTokens: 24}); len(msgs) != 0 {
		t.Fatalf("second crossing = %v, want none", msgs)
	}
	if reason := tr.brake(); reason != "" {
		t.Fatalf("brake = %q below the cap, want empty", reason)
	}

	if msgs := tr.addUsage(protocol.UsagePayload{InputTokens: 2}); len(msgs) != 0 {
		t.Fatalf("post-warning usage = %v, want none", msgs)
	}
	if reason := tr.brake(); !strings.Contains(reason, "token budget exhausted (101 of 100 tokens)") {
		t.Fatalf("brake = %q, want the token brake with both numbers", reason)
	}
}

// The warning fires at the configured fraction of the cap (>=), the brake
// only past it (>): 69 of 100 stays silent, 70 warns, 100 still runs.
func TestTrackerWarningAndBrakeBoundaries(t *testing.T) {
	tr := newTracker(protocol.BudgetSpec{MaxTokens: 100}, 0.70)
	if msgs := tr.addUsage(protocol.UsagePayload{InputTokens: 69}); len(msgs) != 0 {
		t.Fatalf("usage below the fraction warned: %v", msgs)
	}

	tr = newTracker(protocol.BudgetSpec{MaxTokens: 100}, 0.70)
	if msgs := tr.addUsage(protocol.UsagePayload{InputTokens: 70}); len(msgs) != 1 {
		t.Fatalf("usage at the fraction = %v, want the warning", msgs)
	}
	if reason := tr.brake(); reason != "" {
		t.Fatalf("brake at the cap = %q, want empty — only exceeding trips it", reason)
	}

	tr = newTracker(protocol.BudgetSpec{MaxTokens: 100}, 0.70)
	tr.addUsage(protocol.UsagePayload{InputTokens: 101})
	if reason := tr.brake(); reason == "" {
		t.Fatal("usage past the cap did not brake")
	}
}

// Every usage token counts toward the cap: input, output, and both cache
// sides (§2.5 totals).
func TestTrackerCountsAllTokenSides(t *testing.T) {
	tr := newTracker(protocol.BudgetSpec{MaxTokens: 100}, 1) // warn at the cap itself
	msgs := tr.addUsage(protocol.UsagePayload{InputTokens: 40, OutputTokens: 30, CacheReadTokens: 20, CacheWriteTokens: 10})
	if len(msgs) != 1 {
		t.Fatalf("warnings %v, want the cap reached — cache tokens count toward it", msgs)
	}
	if reason := tr.brake(); reason != "" {
		t.Fatalf("brake = %q at the cap, want empty", reason)
	}
	tr.addUsage(protocol.UsagePayload{InputTokens: 1})
	if reason := tr.brake(); !strings.Contains(reason, "101 of 100") {
		t.Fatalf("brake = %q past the cap, want the token brake", reason)
	}
}
