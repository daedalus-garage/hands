package loop

import (
	"strings"
	"testing"

	"github.com/daedalus-garage/hands/internal/provider"
	"github.com/daedalus-garage/hands/protocol"
)

// The request-time projection (§2.4): pruning stubs the oldest intact tool
// results once they pass the char budget, is monotone, and leaves small
// results alone — a stub would be nearly their size.

func bigResult(name string, lines int) protocol.Message {
	return protocol.Message{Kind: protocol.MessageToolResult, CallID: name,
		Text: name + "\n" + strings.Repeat("payload ", lines)}
}

func TestPruneStubsOldestFirst(t *testing.T) {
	conv := []protocol.Message{
		{Kind: protocol.MessageUser, Text: "task"},
		bigResult("r1", 40), // ~320 chars
		bigResult("r2", 40),
		{Kind: protocol.MessageAssistant, Text: "working"},
	}
	prune(conv, 200) // budget 400 chars < the two results' 640

	r1, r2 := conv[1].Text, conv[2].Text
	if !strings.HasPrefix(r1, "r1\n") || !strings.Contains(r1, stubMarker) {
		t.Errorf("oldest result not stubbed in place: %q", r1)
	}
	if strings.Contains(r2, stubMarker) {
		t.Error("newer result stubbed while the budget was already met")
	}
	if strings.Contains(conv[0].Text, stubMarker) || strings.Contains(conv[3].Text, stubMarker) {
		t.Error("non-result messages touched by pruning")
	}
}

// Stubbing is monotone: an already-stubbed result is never touched again,
// so the request prefix the provider's cache sees only grows (§2.4).
func TestPruneIsMonotone(t *testing.T) {
	conv := []protocol.Message{
		{Kind: protocol.MessageUser, Text: "task"},
		bigResult("r1", 40),
		bigResult("r2", 40),
	}
	prune(conv, 200)
	first := conv[1].Text
	prune(conv, 200)
	if conv[1].Text != first {
		t.Errorf("re-pruning changed a stubbed result: %q -> %q", first, conv[1].Text)
	}
	prune(conv, 10_000_000)
	if conv[1].Text != first {
		t.Errorf("a big window un-stubbed a result: %q", conv[1].Text)
	}
}

// Results under the stub floor survive even when they alone overrun the
// budget — compaction, not blind truncation, is the designed cure (§2.4).
func TestPruneKeepsSmallResults(t *testing.T) {
	small := protocol.Message{Kind: protocol.MessageToolResult, CallID: "s", Text: strings.Repeat("x", 150)}
	conv := []protocol.Message{{Kind: protocol.MessageUser, Text: "task"}, small, small}
	prune(conv, 10) // budget 20 chars, far under the two 150-char results
	for i, m := range conv[1:] {
		if strings.Contains(m.Text, stubMarker) {
			t.Errorf("small result %d stubbed; small results stay intact", i)
		}
	}
}

func TestPruneNoopWithoutWindow(t *testing.T) {
	conv := []protocol.Message{bigResult("r1", 100)}
	prune(conv, 0)
	if strings.Contains(conv[0].Text, stubMarker) {
		t.Error("pruning ran without a window")
	}
}

func TestStubToolTextKeepsFirstLine(t *testing.T) {
	stub := stubToolText("summary line\nbody line\nbody line")
	if !strings.HasPrefix(stub, "summary line\n") || !strings.HasSuffix(stub, "]") {
		t.Errorf("stub %q does not keep the first line and close the bracket", stub)
	}
	if !isStubbed(stub) {
		t.Error("the stub does not recognize itself")
	}
}

// estimateTokens sizes the outgoing prompt at the chars-per-token
// heuristic over message texts, call envelopes, and tool schemas.
func TestEstimateTokens(t *testing.T) {
	conv := []protocol.Message{
		{Kind: protocol.MessageUser, Text: strings.Repeat("a", 400)},
		{Kind: protocol.MessageToolCall, Calls: []protocol.ToolCall{{Name: "read", Args: []byte(`{"path":"x"}`)}}},
	}
	base := estimateTokens(conv, nil)
	if base == 0 {
		t.Fatal("estimate of a non-empty conversation is zero")
	}
	bigger := estimateTokens(append(conv, protocol.Message{Kind: protocol.MessageUser, Text: strings.Repeat("b", 400)}), nil)
	if bigger <= base {
		t.Errorf("adding text did not grow the estimate: %d then %d", base, bigger)
	}
	defs := []provider.Tool{{Name: "read", Description: "read files", Schema: []byte(strings.Repeat("s", 400))}}
	withSchema := estimateTokens(conv, defs)
	if withSchema <= base {
		t.Errorf("tool schemas did not grow the estimate: %d then %d", base, withSchema)
	}
}

// preflight clamps the request's output to the room the window leaves and
// refuses a prompt that cannot fit at all (§2.4).
func TestPreflight(t *testing.T) {
	tests := []struct {
		name                string
		window, def, prompt int64
		wantClamp           int64
		wantReason          string
	}{
		{"no window means no opinion", 0, 16384, 1 << 30, 16384, ""},
		{"room to spare keeps the default", 200_000, 16384, 1000, 16384, ""},
		{"tight window clamps to the room", 10_000, 16384, 1000, 10_000 - 1000 - 4096, ""},
		{"prompt that cannot fit is refused", 5000, 16384, 1, 0, "prompt of ~1 tokens cannot fit the 5000-token window"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			clamp, reason := preflight(tt.window, tt.def, tt.prompt)
			if reason != tt.wantReason {
				t.Fatalf("reason %q, want %q", reason, tt.wantReason)
			}
			if clamp != tt.wantClamp {
				t.Fatalf("clamp %d, want %d", clamp, tt.wantClamp)
			}
		})
	}
}

// clipRunes cuts at rune boundaries — a cut never splits a character.
func TestClipRunes(t *testing.T) {
	if got := clipRunes("hello", 10); got != "hello" {
		t.Errorf("short string clipped: %q", got)
	}
	if got := clipRunes("hello", 3); got != "hel…" {
		t.Errorf("clip = %q, want the cut plus the ellipsis", got)
	}
	if got := clipRunes("aé日x", 3); got != "aé日…" {
		t.Errorf("multibyte clip = %q, want no split rune", got)
	}
}

// callSucceeded reads the closed result vocabulary: declared error and
// refusal prefixes are failures, everything else is progress (§2.3).
func TestCallSucceeded(t *testing.T) {
	tests := []struct {
		result string
		want   bool
	}{
		{"note v1 recorded", true},
		{"delivered — 12 bytes of JSON; the round closes", true},
		{"error: open absent.txt: no such file", false},
		{`refused (secret-file): path ".env" names a secret`, false},
	}
	for _, tt := range tests {
		if got := callSucceeded(tt.result); got != tt.want {
			t.Errorf("callSucceeded(%q) = %v, want %v", tt.result, got, tt.want)
		}
	}
}

// callHash is normalized identity: argument key order is spelling, not
// substance; name and values are.
func TestCallHash(t *testing.T) {
	a := callHash(protocol.ToolCall{Name: "read", Args: []byte(`{"path":"x","limit":5}`)})
	b := callHash(protocol.ToolCall{Name: "read", Args: []byte(`{"limit":5,"path":"x"}`)})
	if a != b {
		t.Error("hash changed with argument key order")
	}
	if a == callHash(protocol.ToolCall{Name: "read", Args: []byte(`{"path":"y","limit":5}`)}) {
		t.Error("hash ignored a changed argument value")
	}
	if a == callHash(protocol.ToolCall{Name: "grep", Args: []byte(`{"path":"x","limit":5}`)}) {
		t.Error("hash ignored the tool name")
	}
}
