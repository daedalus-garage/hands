package main

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/daedalus-garage/hands/internal/session"
	"github.com/daedalus-garage/hands/protocol"
)

// The replay verb (hands replay): one or more session tokens — uuid or
// alias — applied in order, a preserved store copy opened read-only, and
// an existing empty target directory. The report's status lines are the
// caller's parse contract.

// seedReplayStore writes a store with one session named alias ("" leaves
// it unnamed) whose round wrote and then edited a file, and returns the db
// path and the session's token.
func seedReplayStore(t *testing.T, alias string) (string, string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "preserved.db")
	st, err := session.Open(path)
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer st.Close()
	ctx := context.Background()
	id, err := st.NewSession(ctx, alias, nil)
	if err != nil {
		t.Fatalf("seed session: %v", err)
	}
	rows := []protocol.Message{
		{Kind: protocol.MessageToolCall, Calls: []protocol.ToolCall{
			{ID: "w1", Name: "write", Args: json.RawMessage(`{"path": "greeting.txt", "content": "hello world"}`)},
		}},
		{Kind: protocol.MessageToolCall, Calls: []protocol.ToolCall{
			{ID: "e1", Name: "edit", Args: json.RawMessage(`{"path": "greeting.txt", "old_string": "hello", "new_string": "goodbye"}`)},
		}},
	}
	for i, m := range rows {
		if _, err := st.Append(ctx, id, m); err != nil {
			t.Fatalf("seed row %d: %v", i, err)
		}
	}
	return path, id
}

func replayedContent(t *testing.T, dir, name string) string {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join(dir, name))
	if err != nil {
		t.Fatalf("read replayed %s: %v", name, err)
	}
	return string(raw)
}

// The alias token rebuilds through a preserved copy: the edit rides the
// write byte-exact, the report names the file recovered, and an unknown
// token dies with the store's declared error before anything is written.
func TestCLIReplayRebuildsFromAPreservedCopy(t *testing.T) {
	e2eHome(t)
	path, id := seedReplayStore(t, "dino")
	target := t.TempDir()

	stdout, _, err := capture(t, func() error {
		return run([]string{"replay", "dino", "--db", path, "--to", target})
	})
	if err != nil {
		t.Fatalf("hands replay: %v", err)
	}
	if got := replayedContent(t, target, "greeting.txt"); got != "goodbye world" {
		t.Errorf("replayed content %q, want the stored write then edit applied", got)
	}
	if !strings.Contains(stdout, "recovered greeting.txt\n") ||
		!strings.HasSuffix(stdout, "1 recovered, 0 partial, 0 missing\n") {
		t.Errorf("report %q lacks the recovered verdict and the summary line", stdout)
	}

	// The uuid works beside the alias.
	target2 := t.TempDir()
	if _, _, err := capture(t, func() error {
		return run([]string{"replay", id, "--db", path, "--to", target2})
	}); err != nil {
		t.Errorf("replay by uuid: %v", err)
	}
	if got := replayedContent(t, target2, "greeting.txt"); got != "goodbye world" {
		t.Errorf("uuid replay content %q, want the same reconstruction", got)
	}

	// An unknown token is a death before any target is touched.
	_, _, err = capture(t, func() error {
		return run([]string{"replay", "ghost-token", "--db", path, "--to", target})
	})
	if err == nil || !errors.Is(err, session.ErrNoSession) {
		t.Fatalf("replay of an unknown token: err %v, want session.ErrNoSession", err)
	}
	if got := replayedContent(t, target, "greeting.txt"); got != "goodbye world" {
		t.Errorf("the refused run changed the target: %q", got)
	}
}

// Without --to the target defaults to ./replay-<alias> of the first token —
// its uuid when the session is unnamed — and must already exist and be
// empty.
func TestCLIReplayDefaultTarget(t *testing.T) {
	e2eHome(t)
	path, _ := seedReplayStore(t, "dino")

	t.Run("alias names the directory", func(t *testing.T) {
		work := t.TempDir()
		t.Chdir(work)
		if err := os.MkdirAll(filepath.Join(work, "replay-dino"), 0o755); err != nil {
			t.Fatal(err)
		}
		stdout, _, err := capture(t, func() error {
			return run([]string{"replay", "dino", "--db", path})
		})
		if err != nil {
			t.Fatalf("hands replay: %v", err)
		}
		if got := replayedContent(t, filepath.Join(work, "replay-dino"), "greeting.txt"); got != "goodbye world" {
			t.Errorf("content %q, want the reconstruction inside ./replay-dino (report %q)", got, stdout)
		}
	})

	t.Run("unnamed sessions fall to the uuid", func(t *testing.T) {
		// A store of its own, so the session is unnamed at creation — the
		// shared dino store keeps its alias for the sibling subtests.
		upath, uid := seedReplayStore(t, "")
		work := t.TempDir()
		t.Chdir(work)
		if err := os.MkdirAll(filepath.Join(work, "replay-"+uid), 0o755); err != nil {
			t.Fatal(err)
		}
		stdout, _, err := capture(t, func() error {
			return run([]string{"replay", uid, "--db", upath})
		})
		if err != nil {
			t.Fatalf("hands replay: %v", err)
		}
		if got := replayedContent(t, filepath.Join(work, "replay-"+uid), "greeting.txt"); got != "goodbye world" {
			t.Errorf("content %q, want the reconstruction inside ./replay-<uuid> (report %q)", got, stdout)
		}
	})

	t.Run("a missing default directory is refused", func(t *testing.T) {
		work := t.TempDir()
		t.Chdir(work)
		_, _, err := capture(t, func() error {
			return run([]string{"replay", "dino", "--db", path})
		})
		if err == nil || !strings.Contains(err.Error(), "must exist and be empty") {
			t.Fatalf("replay into a missing default directory: err %v, want the target-contract refusal", err)
		}
		if _, statErr := os.Stat(filepath.Join(work, "replay-dino")); !os.IsNotExist(statErr) {
			t.Errorf("the missing directory was created (stat %v), want the refusal to leave it absent", statErr)
		}
	})
}
