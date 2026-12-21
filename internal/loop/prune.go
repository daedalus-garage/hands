package loop

import (
	"fmt"
	"strings"

	"github.com/daedalus-garage/hands/internal/provider"
	"github.com/daedalus-garage/hands/protocol"
)

// The request-time projection (§2.4, §5.2): the store keeps everything;
// these functions decide only what goes to the provider. Stubbing is
// monotone — a stubbed result stays stubbed — so the request prefix the
// provider's prompt cache sees only ever grows (§2.4).

const (
	// charsPerToken is the sizing heuristic for estimates: close enough
	// for window arithmetic, never used for money.
	charsPerToken = 4

	// stubFloor: results smaller than this survive pruning — a stub would
	// be nearly their size and the context is worth more intact.
	stubFloor = 200

	// stubMarker names hands's own stub text; a result carrying it is
	// already pruned and is never touched again.
	stubMarker = "[stubbed by hands:"

	// preflightMarginTokens is held back from the window for sizing slop
	// (§2.4: estimate, never exact).
	preflightMarginTokens = 4096

	// minOutputTokens floors the clamped output: a reply squeezed to
	// nothing is its own failure mode (§2.4 "a sane minimum").
	minOutputTokens = 1024
)

// stubToolText is the collapsed form of a pruned tool result: first line
// plus a declared stub, per §2.4.
func stubToolText(text string) string {
	first := text
	if i := strings.IndexByte(text, '\n'); i >= 0 {
		first = text[:i]
	}
	return first + "\n" + stubMarker + " older tool output pruned to stay in the window; re-read the file if you need it again]"
}

// isStubbed reports whether a result is already in collapsed form.
func isStubbed(text string) bool { return strings.Contains(text, stubMarker) }

// prune collapses the oldest intact tool results once they pass the char
// budget (§2.4): walk oldest-first, stub the oversized ones until the
// intact total fits. ponytail: if small results alone still overrun the
// budget they stay — compaction (§5.2) is the designed cure and preflight
// then refuses loudly rather than truncating blindly.
func prune(conv []protocol.Message, window int64) {
	// Half the window in chars (≈ a quarter in tokens) of intact tool
	// results before older ones collapse.
	budget := window * 2
	if budget <= 0 {
		return
	}
	total := 0
	for i := range conv {
		if m := &conv[i]; m.Kind == protocol.MessageToolResult && !isStubbed(m.Text) {
			total += len(m.Text)
		}
	}
	for i := range conv {
		if total <= int(budget) {
			return
		}
		m := &conv[i]
		if m.Kind != protocol.MessageToolResult || isStubbed(m.Text) || len(m.Text) < stubFloor {
			continue
		}
		total -= len(m.Text)
		m.Text = stubToolText(m.Text)
	}
}

// msgTokens is one message's share of the size estimate (§2.4): text and
// envelope overhead, plus each tool call's name and arguments.
func msgTokens(m protocol.Message) int {
	n := len(m.Text) + len(m.CallID) + 8
	for _, c := range m.Calls {
		n += len(c.Name) + len(c.Args) + 16
	}
	return n
}

// estimateTokens is the outgoing prompt's size estimate (§2.4): message
// texts and tool schemas at the chars-per-token heuristic, plus a small
// per-message overhead for the wire envelope.
func estimateTokens(conv []protocol.Message, defs []provider.Tool) int {
	n := 0
	for _, m := range conv {
		n += msgTokens(m)
	}
	for _, d := range defs {
		n += len(d.Name) + len(d.Description) + len(d.Schema)
	}
	return n/charsPerToken + 1
}

// preflight clamps the request's output tokens to the room the window
// leaves (§2.4) and refuses a prompt that cannot fit at all — an
// oversized request would earn a 1-token reply that looks like success
// (§7). Returns the clamp, or a refusal reason.
func preflight(window, defMaxOutput, promptTokens int64) (int64, string) {
	if window <= 0 {
		return defMaxOutput, ""
	}
	room := window - promptTokens - preflightMarginTokens
	if room < minOutputTokens {
		return 0, fmt.Sprintf("prompt of ~%d tokens cannot fit the %d-token window", promptTokens, window)
	}
	if room < defMaxOutput {
		return room, ""
	}
	return defMaxOutput, ""
}
