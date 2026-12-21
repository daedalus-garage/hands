package tools_test

import (
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/daedalus-garage/hands/internal/tools"
)

// The notebook (§2.3): a bounded count × length scratchpad. Every successful
// note bumps the version; the loop re-injects Snapshot on every bump, so the
// snapshot format is contract.

func noteToolOf(t *testing.T) (tools.Tool, *tools.Notebook) {
	t.Helper()
	set, err := tools.New(t.TempDir(), deliverySpecForSet)
	if err != nil {
		t.Fatal(err)
	}
	return toolByName(t, set, "note"), set.Notebook
}

func TestNoteRecordsAndBumpsVersion(t *testing.T) {
	note, nb := noteToolOf(t)

	got := call(t, note, `{"text": "root cause is in resolve()"}`)
	if got != "note v1 recorded (1 entries in the pad)" {
		t.Errorf("first note result = %q", got)
	}
	got = call(t, note, `{"text": "second finding"}`)
	if got != "note v2 recorded (2 entries in the pad)" {
		t.Errorf("second note result = %q", got)
	}

	version, text := nb.Snapshot()
	if version != 2 {
		t.Errorf("Snapshot version = %d, want 2", version)
	}
	want := "1. root cause is in resolve()\n\n2. second finding"
	if text != want {
		t.Errorf("Snapshot text = %q, want %q", text, want)
	}
}

func TestNoteEmptySnapshot(t *testing.T) {
	_, nb := noteToolOf(t)
	version, text := nb.Snapshot()
	if version != 0 || text != "" {
		t.Errorf("empty pad Snapshot = (%d, %q), want (0, \"\")", version, text)
	}
}

func TestNoteRefusesEmptyText(t *testing.T) {
	note, nb := noteToolOf(t)
	if got := call(t, note, `{"text": "   "}`); !strings.Contains(got, "an empty note records nothing") {
		t.Errorf("blank note result = %q", got)
	}
	if got := call(t, note, `not json`); !strings.Contains(got, "arguments must be a JSON object") {
		t.Errorf("malformed note args result = %q", got)
	}
	if _, text := nb.Snapshot(); text != "" {
		t.Errorf("refused notes leaked into the pad: %q", text)
	}
}

func TestNoteRefusesOversizedEntry(t *testing.T) {
	note, nb := noteToolOf(t)
	multibyte := strings.Repeat("é", 2000) // 4000 bytes, 2000 runes — at the cap
	if got := call(t, note, `{"text": "`+multibyte+`"}`); !strings.HasPrefix(got, "note v1 recorded") {
		t.Errorf("a 2000-rune note was refused: %q", got)
	}
	over := strings.Repeat("a", 2001)
	want := "refused (oversized): note is 2001 chars — the cap is 2000"
	if got := call(t, note, `{"text": "`+over+`"}`); !strings.HasPrefix(got, want) {
		t.Errorf("over-cap note result = %q, want prefix %q", got, want)
	}
	if _, text := nb.Snapshot(); !strings.Contains(text, "é") {
		t.Errorf("the pad lost its entry after a refusal: %q", text)
	}
}

func TestNoteDropsOldestPastEntryCap(t *testing.T) {
	note, nb := noteToolOf(t)
	if got := call(t, note, `{"text": "first note"}`); !strings.HasPrefix(got, "note v1 recorded") {
		t.Fatalf("first note result = %q", got)
	}
	for i := 2; i <= 41; i++ {
		call(t, note, `{"text": "entry `+strings.Repeat("x", i)+`"}`)
	}
	// The 41st note dropped the oldest and names it in the declaration.
	// (Rely on the drop being declared; the pad contents below prove it.)
	version, text := nb.Snapshot()
	if version != 41 {
		t.Errorf("pad version = %d, want 41", version)
	}
	if strings.Contains(text, "first note") {
		t.Error("the oldest entry survived the bump past the cap")
	}
	wantLast := "40. entry " + strings.Repeat("x", 41) // 40 entries in the pad; the newest is numbered 40
	if !strings.HasSuffix(text, wantLast) {
		t.Errorf("the newest entry is not last in the pad: %q", tail(text))
	}
}

func TestNoteDropDeclaresTheDroppedEntry(t *testing.T) {
	note, _ := noteToolOf(t)
	call(t, note, `{"text": "oldest finding is dropped by name"}`)
	for i := 0; i < 39; i++ {
		call(t, note, `{"text": "filler"}`)
	}
	got := call(t, note, `{"text": "the one that pushes it over"}`)
	// A short entry is named verbatim; the ellipsis is always appended.
	if !strings.Contains(got, "dropped oldest entry (oldest finding is dropped by name…) to stay at 40") {
		t.Errorf("drop declaration missing from %q", got)
	}
}

func TestNoteDropTrimsLongEntryAtWordBoundary(t *testing.T) {
	note, _ := noteToolOf(t)
	call(t, note, `{"text": "a very long first finding that will be trimmed in the declaration"}`)
	for i := 0; i < 39; i++ {
		call(t, note, `{"text": "filler"}`)
	}
	got := call(t, note, `{"text": "over the edge"}`)
	// The name is cut at the last word boundary within 40 chars, not mid-word:
	// s[:40] is "...will be t", so the trim lands after "be".
	if !strings.Contains(got, "dropped oldest entry (a very long first finding that will be…) to stay at 40") {
		t.Errorf("long entry not trimmed at a word boundary in %q", got)
	}
}

func TestNoteDropDeclarationIsRuneSafe(t *testing.T) {
	note, _ := noteToolOf(t)
	// 20 CJK characters = 60 bytes with no space in the first 40, so the
	// declaration hits the byte-count fallthrough with a rune straddling
	// byte 40. The trim must cut on a rune boundary: a byte cut yields a
	// lone continuation byte, which utf8.ValidString rejects.
	cjk := strings.Repeat("中文注释", 5)
	call(t, note, `{"text": "`+cjk+`"}`)
	for i := 0; i < 39; i++ {
		call(t, note, `{"text": "filler"}`)
	}
	got := call(t, note, `{"text": "over the edge"}`)

	marker := "dropped oldest entry ("
	start := strings.Index(got, marker)
	end := strings.Index(got, "…) to stay at 40")
	if start < 0 || end < start {
		t.Fatalf("drop declaration missing from %q", got)
	}
	name := got[start+len(marker) : end]
	if name == "" {
		t.Fatal("the dropped entry is not named in the declaration")
	}
	if !utf8.ValidString(name) {
		t.Errorf("dropped entry name %q is not valid UTF-8 — the declaration cut a rune in half", name)
	}
	if !strings.HasPrefix(cjk, name) {
		t.Errorf("dropped entry name %q is not a whole-rune prefix of the dropped entry", name)
	}
}

// tail returns the text after the last newline — "" for s ending in one.
func tail(s string) string {
	if i := strings.LastIndex(s, "\n"); i >= 0 {
		return s[i+1:]
	}
	return s
}

// lastLine returns the last non-empty line of s: the closing declaration of
// a walk-backed result.
func lastLine(s string) string {
	s = strings.TrimSuffix(s, "\n")
	return tail(s)
}

// Len is the pad's entry count for the note event (§2.7) — counted from
// the entries, not the rendered text.
func TestNotebookLenCountsEntries(t *testing.T) {
	note, nb := noteToolOf(t)
	if nb.Len() != 0 {
		t.Fatalf("fresh pad Len = %d, want 0", nb.Len())
	}
	call(t, note, `{"text": "first"}`)
	call(t, note, `{"text": "second"}`)
	if nb.Len() != 2 {
		t.Errorf("Len = %d after two notes, want 2", nb.Len())
	}
	version, _ := nb.Snapshot()
	if version != 2 {
		t.Errorf("version = %d, want 2", version)
	}
}
