package replay_test

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/daedalus-garage/hands/internal/replay"
	"github.com/daedalus-garage/hands/internal/session"
	"github.com/daedalus-garage/hands/protocol"
)

// The replay surface (hands replay): stored write, edit, mv, and rm calls
// ride verbatim through hands' own tools against an existing empty target —
// byte-exact edit contract and write semantics included. Tool results and
// text are ignored; only calls act; the report's leading status tokens are
// the caller's parse contract, and a zero-recovery run is an error.

// fixture is one replay run's bed: a store seeded with rows and the empty
// target directory the replay runs against.
type fixture struct {
	t      *testing.T
	store  *session.Store
	target string
}

func newFixture(t *testing.T) *fixture {
	t.Helper()
	path := filepath.Join(t.TempDir(), "preserved.db")
	store, err := session.Open(path)
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	t.Cleanup(func() { store.Close() })
	return &fixture{t: t, store: store, target: t.TempDir()}
}

// seedSession mints a session and appends msgs, asserting the gapless
// order on the way in.
func (f *fixture) seedSession(alias string, msgs ...protocol.Message) string {
	f.t.Helper()
	id, err := f.store.NewSession(context.Background(), alias, nil)
	if err != nil {
		f.t.Fatalf("seed session: %v", err)
	}
	for i, m := range msgs {
		if _, err := f.store.Append(context.Background(), id, m); err != nil {
			f.t.Fatalf("seed row %d: %v", i, err)
		}
	}
	return id
}

// run replays tokens into the fixture's target and returns the report.
func (f *fixture) run(tokens ...string) (string, error) {
	f.t.Helper()
	var buf bytes.Buffer
	err := replay.Run(context.Background(), f.store, f.target, tokens, &buf)
	return buf.String(), err
}

func writeCall(id, path, content string) protocol.ToolCall {
	args, _ := json.Marshal(map[string]string{"path": path, "content": content})
	return protocol.ToolCall{ID: id, Name: "write", Args: args}
}

func editCall(id, path, old, new string) protocol.ToolCall {
	args, _ := json.Marshal(map[string]string{"path": path, "old_string": old, "new_string": new})
	return protocol.ToolCall{ID: id, Name: "edit", Args: args}
}

func plainCall(id, name string, args string) protocol.ToolCall {
	return protocol.ToolCall{ID: id, Name: name, Args: json.RawMessage(args)}
}

func callMsg(calls ...protocol.ToolCall) protocol.Message {
	return protocol.Message{Kind: protocol.MessageToolCall, Calls: calls}
}

func (f *fixture) file(path string) string {
	f.t.Helper()
	raw, err := os.ReadFile(filepath.Join(f.target, filepath.FromSlash(path)))
	if err != nil {
		f.t.Fatalf("read replayed %s: %v", path, err)
	}
	return string(raw)
}

// The vertical slice: a write, an edit, and a pile of effectless rows —
// the file lands byte-exact, the report names it recovered, and the run
// succeeds.
func TestReplayReconstructsWriteEditSequence(t *testing.T) {
	f := newFixture(t)
	id := f.seedSession("",
		protocol.Message{Kind: protocol.MessageSystem, Text: "the round's system prompt"},
		protocol.Message{Kind: protocol.MessageUser, Text: "write the greeting"},
		callMsg(writeCall("w1", "greeting.txt", "hello world")),
		protocol.Message{Kind: protocol.MessageAssistant, Text: "drafted"},
		callMsg(editCall("e1", "greeting.txt", "hello", "goodbye")),
		callMsg(plainCall("r1", "read", `{"path": "greeting.txt"}`)),
		protocol.Message{Kind: protocol.MessageToolResult, CallID: "r1", Text: "goodbye world"},
	)

	report, err := f.run(id)
	if err != nil {
		t.Fatalf("replay: %v (report %q)", err, report)
	}
	if got := f.file("greeting.txt"); got != "goodbye world" {
		t.Errorf("replayed content %q, want the edit applied byte-exact over the write", got)
	}
	if !strings.Contains(report, "recovered greeting.txt\n") {
		t.Errorf("report %q lacks the recovered line", report)
	}
	if strings.Contains(report, "gap ") {
		t.Errorf("report %q declares gaps for a clean run", report)
	}
	if !strings.HasSuffix(report, "1 recovered, 0 partial, 0 missing\n") {
		t.Errorf("report %q lacks the summary line", report)
	}
}

// A gap is declared and the run continues: an edit whose needle is absent
// records the gap, and a later write upgrades the file to recovered.
func TestReplayGapThenLaterWriteRecovers(t *testing.T) {
	f := newFixture(t)
	id := f.seedSession("",
		callMsg(writeCall("w1", "greeting.txt", "first draft")),
		callMsg(editCall("e1", "greeting.txt", "absent needle", "nope")),
		callMsg(writeCall("w2", "greeting.txt", "final content")),
	)

	report, err := f.run(id)
	if err != nil {
		t.Fatalf("replay: %v (report %q)", err, report)
	}
	if got := f.file("greeting.txt"); got != "final content" {
		t.Errorf("replayed content %q, want the repairing write", got)
	}
	if !strings.Contains(report, "gap greeting.txt ") {
		t.Errorf("report %q lacks the declared gap", report)
	}
	if !strings.HasSuffix(report, "1 recovered, 0 partial, 0 missing\n") {
		t.Errorf("report %q: the last successful touch should read recovered", report)
	}
}

// The final status reflects the last known outcome: a file whose last
// touch failed still exists, so it is partial — and with nothing recovered
// the run errors, the caller's exit-status parity.
func TestReplayLastTouchDecidesPartial(t *testing.T) {
	f := newFixture(t)
	id := f.seedSession("",
		callMsg(writeCall("w1", "f.txt", "alpha beta")),
		callMsg(editCall("e1", "f.txt", "needle that is gone", "nope")),
	)

	report, err := f.run(id)
	if err == nil {
		t.Fatalf("replay with zero recovered files succeeded, want the parity error (report %q)", report)
	}
	if got := f.file("f.txt"); got != "alpha beta" {
		t.Errorf("replayed content %q, want the file the write created", got)
	}
	if !strings.Contains(report, "gap f.txt ") || !strings.Contains(report, "partial f.txt\n") {
		t.Errorf("report %q lacks the gap and the partial verdict", report)
	}
	if !strings.HasSuffix(report, "0 recovered, 1 partial, 0 missing\n") {
		t.Errorf("report %q lacks the summary line", report)
	}
}

// A file whose path was touched but never created is missing.
func TestReplayNeverCreatedIsMissing(t *testing.T) {
	f := newFixture(t)
	id := f.seedSession("",
		callMsg(editCall("e1", "absent.txt", "anywhere", "nowhere")),
	)

	report, err := f.run(id)
	if err == nil {
		t.Fatalf("replay with zero recovered files succeeded, want the parity error (report %q)", report)
	}
	if _, statErr := os.Stat(filepath.Join(f.target, "absent.txt")); !os.IsNotExist(statErr) {
		t.Errorf("absent.txt exists after replay (stat %v), want it never created", statErr)
	}
	if !strings.Contains(report, "missing absent.txt\n") {
		t.Errorf("report %q lacks the missing verdict", report)
	}
	if !strings.HasSuffix(report, "0 recovered, 0 partial, 1 missing\n") {
		t.Errorf("report %q lacks the summary line", report)
	}
}

// A successful move rewrites the map: the file stands at to only — from is
// gone, so its earlier recovery no longer holds and to carries the
// recovered path. The run still succeeds on to's strength.
func TestReplayMoveEmptiesFromAndFillsTo(t *testing.T) {
	f := newFixture(t)
	id := f.seedSession("",
		callMsg(writeCall("w1", "a.txt", "cargo contents")),
		callMsg(plainCall("m1", "mv", `{"from": "a.txt", "to": "b.txt"}`)),
	)

	report, err := f.run(id)
	if err != nil {
		t.Fatalf("replay: %v (report %q)", err, report)
	}
	if got := f.file("b.txt"); got != "cargo contents" {
		t.Errorf("b.txt holds %q, want the write's content carried by the move", got)
	}
	if _, statErr := os.Stat(filepath.Join(f.target, "a.txt")); !os.IsNotExist(statErr) {
		t.Errorf("a.txt still exists (stat %v), want it emptied by the move", statErr)
	}
	if !strings.Contains(report, "recovered b.txt\n") || !strings.Contains(report, "missing a.txt\n") {
		t.Errorf("report %q lacks to's recovery and from's miss", report)
	}
	if !strings.HasSuffix(report, "1 recovered, 0 partial, 1 missing\n") {
		t.Errorf("report %q lacks the summary line", report)
	}
}

// A successful removal empties the path: the file it wrote is gone, so the
// path reads missing — and with zero recovered the run errors, the
// caller's exit-status parity.
func TestReplayRemoveEmptiesPath(t *testing.T) {
	f := newFixture(t)
	id := f.seedSession("",
		callMsg(writeCall("w1", "f.txt", "ephemeral")),
		callMsg(plainCall("r1", "rm", `{"path": "f.txt"}`)),
	)

	report, err := f.run(id)
	if err == nil {
		t.Fatalf("replay with zero recovered files succeeded, want the parity error (report %q)", report)
	}
	if _, statErr := os.Stat(filepath.Join(f.target, "f.txt")); !os.IsNotExist(statErr) {
		t.Errorf("f.txt still exists (stat %v), want it removed", statErr)
	}
	if !strings.Contains(report, "missing f.txt\n") {
		t.Errorf("report %q lacks the missing verdict", report)
	}
	if strings.Contains(report, "gap ") {
		t.Errorf("report %q declares gaps for a clean run", report)
	}
	if !strings.HasSuffix(report, "0 recovered, 0 partial, 1 missing\n") {
		t.Errorf("report %q lacks the summary line", report)
	}
}

// A failed move is a gap for both named paths, and the final verdicts read
// the filesystem: from still stands — the move changed nothing — while to
// is the directory that took the destination, not a regular file, so
// missing.
func TestReplayFailedMoveGapsBothPaths(t *testing.T) {
	f := newFixture(t)
	id := f.seedSession("",
		callMsg(writeCall("w1", "sub/keep.txt", "kept")),
		callMsg(writeCall("w2", "f.txt", "the mover")),
		callMsg(plainCall("m1", "mv", `{"from": "f.txt", "to": "sub"}`)),
	)

	report, err := f.run(id)
	if err != nil {
		t.Fatalf("replay: %v (report %q)", err, report)
	}
	if got := f.file("f.txt"); got != "the mover" {
		t.Errorf("f.txt holds %q, want it untouched by the failed move", got)
	}
	if got := f.file("sub/keep.txt"); got != "kept" {
		t.Errorf("sub/keep.txt holds %q, want the directory's file intact", got)
	}
	if !strings.Contains(report, "gap f.txt ") || !strings.Contains(report, "gap sub ") {
		t.Errorf("report %q lacks the gap lines for both named paths", report)
	}
	if !strings.Contains(report, "partial f.txt\n") || !strings.Contains(report, "missing sub\n") {
		t.Errorf("report %q: from should read partial and to missing", report)
	}
	if !strings.HasSuffix(report, "1 recovered, 1 partial, 1 missing\n") {
		t.Errorf("report %q lacks the summary line", report)
	}
}

// Stored calls whose arguments decode to no path — a missing to/path —
// report one <no-path> gap per call and claim no file in the final-status
// lines.
func TestReplayMalformedMoveRemoveCallsClaimNoPath(t *testing.T) {
	f := newFixture(t)
	id := f.seedSession("",
		callMsg(plainCall("r1", "rm", `{}`)),
		callMsg(plainCall("m1", "mv", `{"from": "a.txt"}`)),
	)

	report, err := f.run(id)
	if err == nil {
		t.Fatalf("replay with zero recovered files succeeded, want the parity error (report %q)", report)
	}
	if got := strings.Count(report, "gap <no-path> "); got != 2 {
		t.Errorf("report %q declares %d <no-path> gaps, want 2", report, got)
	}
	for _, line := range strings.Split(strings.TrimSuffix(report, "\n"), "\n") {
		if strings.HasPrefix(line, "gap <no-path> ") {
			continue
		}
		if line != "0 recovered, 0 partial, 0 missing" {
			t.Errorf("report line %q claims a file status, want only <no-path> gaps and the summary", line)
		}
	}
	entries, readErr := os.ReadDir(f.target)
	if readErr != nil || len(entries) != 0 {
		t.Errorf("target holds %v (read %v), want it empty", entries, readErr)
	}
}

// The caller guarantees freshness: a missing target refuses and is not
// created; a non-empty one refuses and is not touched; a file target is
// not a directory.
func TestReplayRefusesUnusableTargets(t *testing.T) {
	t.Run("missing target", func(t *testing.T) {
		f := newFixture(t)
		id := f.seedSession("", callMsg(writeCall("w1", "x.txt", "content")))
		absent := filepath.Join(f.target, "not-created")
		var buf bytes.Buffer
		if err := replay.Run(context.Background(), f.store, absent, []string{id}, &buf); err == nil {
			t.Fatal("replay into a missing target succeeded, want refusal")
		} else if !strings.Contains(err.Error(), "must exist and be empty") {
			t.Errorf("refusal %q does not state the contract", err)
		}
		if _, statErr := os.Stat(absent); !os.IsNotExist(statErr) {
			t.Errorf("the missing target was created (stat %v)", statErr)
		}
	})
	t.Run("non-empty target", func(t *testing.T) {
		f := newFixture(t)
		id := f.seedSession("", callMsg(writeCall("w1", "other.txt", "content")))
		keep := filepath.Join(f.target, "keep.txt")
		if err := os.WriteFile(keep, []byte("keep me"), 0o644); err != nil {
			t.Fatal(err)
		}
		if _, err := f.run(id); err == nil {
			t.Fatal("replay into a non-empty target succeeded, want refusal")
		} else if !strings.Contains(err.Error(), "not empty") {
			t.Errorf("refusal %q does not name the mixing guard", err)
		}
		raw, readErr := os.ReadFile(keep)
		if readErr != nil || string(raw) != "keep me" {
			t.Errorf("pre-existing file changed (%q, %v), want it untouched", raw, readErr)
		}
		if _, statErr := os.Stat(filepath.Join(f.target, "other.txt")); !os.IsNotExist(statErr) {
			t.Error("the refusal preceded any applied call, yet other.txt exists")
		}
	})
	t.Run("file target", func(t *testing.T) {
		f := newFixture(t)
		id := f.seedSession("", callMsg(writeCall("w1", "x.txt", "content")))
		plain := filepath.Join(f.target, "plain.txt")
		if err := os.WriteFile(plain, []byte("not a dir"), 0o644); err != nil {
			t.Fatal(err)
		}
		var buf bytes.Buffer
		if err := replay.Run(context.Background(), f.store, plain, []string{id}, &buf); err == nil {
			t.Fatal("replay into a file target succeeded, want refusal")
		} else if !strings.Contains(err.Error(), "not a directory") {
			t.Errorf("refusal %q does not name the shape problem", err)
		}
	})
}

// Sessions apply in command-line order: the same path written by two
// sessions ends at whichever session came last.
func TestReplayAppliesSessionsInCommandLineOrder(t *testing.T) {
	f := newFixture(t)
	a := f.seedSession("alpha", callMsg(writeCall("w1", "shared.txt", "from A")))
	b := f.seedSession("beta", callMsg(writeCall("w2", "shared.txt", "from B")))

	report, err := f.run(a, b)
	if err != nil {
		t.Fatalf("replay [a b]: %v", err)
	}
	if got := f.file("shared.txt"); got != "from B" {
		t.Errorf("[a b] left %q, want the last session's write", got)
	}
	if strings.Count(report, "recovered shared.txt\n") != 1 {
		t.Errorf("report %q names the path more than once — the final status is one line per path", report)
	}

	other := t.TempDir()
	var buf bytes.Buffer
	if err := replay.Run(context.Background(), f.store, other, []string{b, a}, &buf); err != nil {
		t.Fatalf("replay [b a]: %v", err)
	}
	raw, readErr := os.ReadFile(filepath.Join(other, "shared.txt"))
	if readErr != nil || string(raw) != "from A" {
		t.Errorf("[b a] left %q (%v), want the reversed order honored", raw, readErr)
	}
}

// Effectless calls are skipped: read, grep, note, unknown names — and the
// delivery call, whose payload's files_changed surfaces as skipped-call
// lines and nothing more. Zero recovered still errors.
func TestReplaySkipsEffectlessCallsAndSurfacesDeliverPaths(t *testing.T) {
	f := newFixture(t)
	deliverArgs := `{"summary": "done", "files_changed": ["greeting.txt", "notes/other.txt"]}`
	id := f.seedSession("",
		callMsg(plainCall("r1", "read", `{"path": "notes.txt"}`)),
		callMsg(plainCall("g1", "grep", `{"pattern": "x"}`)),
		callMsg(plainCall("n1", "note", `{"text": "a finding"}`)),
		callMsg(plainCall("d1", "deliver", deliverArgs)),
		callMsg(plainCall("u1", "ghost", `{}`)),
	)

	report, err := f.run(id)
	if err == nil {
		t.Fatalf("replay with zero recovered files succeeded, want the parity error (report %q)", report)
	}
	if !strings.Contains(report, "skipped-call deliver greeting.txt\n") ||
		!strings.Contains(report, "skipped-call deliver notes/other.txt\n") {
		t.Errorf("report %q lacks the delivery payload's surfaced paths", report)
	}
	if strings.Contains(report, "gap ") {
		t.Errorf("report %q declares gaps for calls that never touch the filesystem", report)
	}
	entries, readErr := os.ReadDir(f.target)
	if readErr != nil || len(entries) != 0 {
		t.Errorf("target holds %v (read %v), want it empty — only calls act", entries, readErr)
	}
}

// Compaction rows are projections, never deletions: a write folded into a
// summary is still a call to re-apply, so the raw walk rebuilds the file
// the projection no longer shows.
func TestReplayReappliesCallsFoldedByCompaction(t *testing.T) {
	f := newFixture(t)
	id := f.seedSession("",
		callMsg(writeCall("w1", "folded.txt", "one;")),
		callMsg(editCall("e1", "folded.txt", "one;", "one; two;")),
	)
	summary := protocol.Message{Kind: protocol.MessageUser, Text: "checkpoint mentioning the work"}
	if err := f.store.Compact(context.Background(), id, 0, 1, summary); err != nil {
		t.Fatalf("compact [0,1]: %v", err)
	}

	// The projection folds both rows away — replay must not follow it.
	projection, err := f.store.Replay(context.Background(), id)
	if err != nil {
		t.Fatalf("projection: %v", err)
	}
	if len(projection) != 1 || projection[0].Text != "checkpoint mentioning the work" {
		t.Fatalf("projection = %+v, want the summary alone (the fixture folded the calls)", projection)
	}

	report, err := f.run(id)
	if err != nil {
		t.Fatalf("replay over a compacted session: %v (report %q)", err, report)
	}
	if got := f.file("folded.txt"); got != "one; two;" {
		t.Errorf("replayed content %q, want the folded calls re-applied from the raw rows", got)
	}
	if !strings.HasSuffix(report, "1 recovered, 0 partial, 0 missing\n") {
		t.Errorf("report %q: a folded span is not a gap", report)
	}
}

// Stored paths that leave the target refuse through the tools' own jail
// and land as gaps — replay looks nowhere outside the target.
func TestReplayJailHoldsForStoredEscapePaths(t *testing.T) {
	f := newFixture(t)
	id := f.seedSession("",
		callMsg(writeCall("w1", "../escape.txt", "outside")),
		callMsg(writeCall("w2", "/absolutely/external.txt", "outside")),
	)

	report, err := f.run(id)
	if err == nil {
		t.Fatalf("replay that only escaped succeeded, want the parity error (report %q)", report)
	}
	if !strings.Contains(report, "gap ../escape.txt ") || !strings.Contains(report, "gap /absolutely/external.txt ") {
		t.Errorf("report %q lacks the escape gaps", report)
	}
	if !strings.Contains(report, "missing ../escape.txt\n") || !strings.Contains(report, "missing /absolutely/external.txt\n") {
		t.Errorf("report %q: refused escapes are missing, never recovered", report)
	}
	if _, statErr := os.Stat(filepath.Join(filepath.Dir(f.target), "escape.txt")); !os.IsNotExist(statErr) {
		t.Errorf("the parent directory caught an escapee (stat %v), want nothing outside the target", statErr)
	}
	entries, readErr := os.ReadDir(f.target)
	if readErr != nil || len(entries) != 0 {
		t.Errorf("target holds %v (read %v), want it empty", entries, readErr)
	}
}

// Stored removals refuse through the tools' own jail, same as writes: a
// secret name and a dot-dot escape land as refusal gaps and read missing —
// nothing is touched outside the target.
func TestReplayJailHoldsForStoredRemovePaths(t *testing.T) {
	f := newFixture(t)
	id := f.seedSession("",
		callMsg(plainCall("r1", "rm", `{"path": ".env"}`)),
		callMsg(plainCall("r2", "rm", `{"path": "../escape"}`)),
	)

	report, err := f.run(id)
	if err == nil {
		t.Fatalf("replay that only refused succeeded, want the parity error (report %q)", report)
	}
	if !strings.Contains(report, "gap .env refused (secret-file)") || !strings.Contains(report, "gap ../escape refused (dot-dot)") {
		t.Errorf("report %q lacks the jail refusals for the stored removals", report)
	}
	if !strings.Contains(report, "missing .env\n") || !strings.Contains(report, "missing ../escape\n") {
		t.Errorf("report %q: refused removals are missing, never recovered", report)
	}
	if _, statErr := os.Stat(filepath.Join(filepath.Dir(f.target), "escape")); !os.IsNotExist(statErr) {
		t.Errorf("the parent directory caught an escapee (stat %v), want nothing outside the target", statErr)
	}
	entries, readErr := os.ReadDir(f.target)
	if readErr != nil || len(entries) != 0 {
		t.Errorf("target holds %v (read %v), want it empty", entries, readErr)
	}
}
