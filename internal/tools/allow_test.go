package tools_test

import (
	"strings"
	"testing"

	"github.com/daedalus-garage/hands/internal/tools"
	"github.com/daedalus-garage/hands/protocol"
)

// Allow scoping (spec 002, §6 step 5): the offered tools shrink to the
// named ones, a tool the allowlist scoped out refuses from the closed
// vocabulary instead of reading as unknown, the delivery tool is never
// scoped out — a scoped round still closes (§2.5) — and an empty
// allowlist leaves the set untouched.

func setNames(set *tools.Set) []string {
	var names []string
	for _, tool := range set.Tools {
		n, _ := tool.Def()
		names = append(names, n)
	}
	return names
}

func TestAllowScopesSetToNamedTools(t *testing.T) {
	set, err := tools.New(t.TempDir(), protocol.DeliverySpec{})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	set.Allow("read", "grep", "ghost")

	if got, want := setNames(set), []string{"read", "grep", "deliver"}; !equalStrings(got, want) {
		t.Fatalf("offered tools are %v, want %v (original order, delivery kept)", got, want)
	}
	for _, name := range []string{"list", "note", "edit", "write", "webfetch"} {
		if !set.Denies(name) {
			t.Errorf("Denies(%q) is false, want true — it was scoped out", name)
		}
	}
	for _, name := range []string{"read", "grep", "deliver"} {
		if set.Denies(name) {
			t.Errorf("Denies(%q) is true, want false — it is still offered", name)
		}
	}
	// "ghost" is an allow entry absent from the set: it is not offered, but
	// it is also not a denied tool — Denies names known tools only.
	if set.Denies("ghost") {
		t.Error("Denies(ghost) is true, want false — an unknown name denies nothing")
	}
}

func TestAllowKeepsDeliveryUnderAnyName(t *testing.T) {
	set, err := tools.New(t.TempDir(), protocol.DeliverySpec{Name: "report"})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	set.Allow("read")
	if got := setNames(set); !equalStrings(got, []string{"read", "report"}) {
		t.Fatalf("offered tools are %v, want [read report] — a scoped round still closes", got)
	}
	if set.Denies("report") {
		t.Error("Denies(report) is true, want false — the delivery tool is never scoped out")
	}
}

func TestAllowEmptyIsNoOp(t *testing.T) {
	set, err := tools.New(t.TempDir(), protocol.DeliverySpec{})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	before := setNames(set)
	set.Allow()
	if got := setNames(set); !equalStrings(got, before) {
		t.Fatalf("an empty allowlist changed the set to %v, want %v untouched", got, before)
	}
	if set.Denies("write") {
		t.Error("an empty allowlist denied write, want nothing scoped out")
	}
}

// NotAllowed is the model-facing refusal for a scoped-out tool: the closed
// not-allowed vocabulary, naming the tool (§2.3).
func TestNotAllowedSpeaksTheClosedVocabulary(t *testing.T) {
	got := tools.NotAllowed("grep")
	if !strings.HasPrefix(got, "refused (not-allowed): ") {
		t.Fatalf("refusal text %q does not speak the closed vocabulary", got)
	}
	if !strings.Contains(got, "grep") {
		t.Errorf("refusal text %q does not name the denied tool", got)
	}
}

func equalStrings(got, want []string) bool {
	if len(got) != len(want) {
		return false
	}
	for i := range got {
		if got[i] != want[i] {
			return false
		}
	}
	return true
}
