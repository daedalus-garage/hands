package main

import (
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/daedalus-garage/hands/internal/session"
)

// Session aliasing over the CLI: `-a` names a fresh round's session, and
// every token-accepting verb — resume, export, replay — resolves that
// alias beside the uuid. The uuid stays the canonical handle: renaming
// moves the alias, never the row.

// A round names its fresh session; resume and export take the alias;
// resume -a renames the existing session; the uuid keeps working; the
// listing shows the alias column.
func TestCLIRoundNamesAndResolvesByAlias(t *testing.T) {
	e2eHome(t)

	var mu sync.Mutex
	var secondBody string
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		if hits.Add(1) == 2 {
			mu.Lock()
			secondBody = string(b)
			mu.Unlock()
		}
		w.Header().Set("Content-Type", "text/event-stream")
		io.WriteString(w, sseDeliverReply(`{"summary": "done"}`))
	}))
	defer srv.Close()
	writeE2EConfig(t, srv.URL)

	if _, stderr, err := capture(t, func() error {
		return run([]string{"round", "-a", "dino-dev", "build", "the", "thing"})
	}); err != nil {
		t.Fatalf("hands round -a: %v\nstderr: %s", err, stderr)
	}

	rows := storedSessions(t)
	if len(rows) != 1 {
		t.Fatalf("%d sessions stored, want the named one", len(rows))
	}
	id := rows[0].UUID
	if rows[0].Alias != "dino-dev" {
		t.Errorf("session alias = %q, want the round's -a name", rows[0].Alias)
	}

	// export by alias prints the same rows the uuid would.
	stdout, _, err := capture(t, func() error { return run([]string{"export", "dino-dev"}) })
	if err != nil {
		t.Fatalf("export by alias: %v", err)
	}
	if !strings.Contains(stdout, `"seq":0`) {
		t.Errorf("alias export stdout %q lacks the session's rows", stdout)
	}

	// resume by alias replays the stored conversation; -a renames it.
	stdout, stderr, err := capture(t, func() error {
		return run([]string{"resume", "dino-dev", "-a", "dino-renamed", "continue"})
	})
	if err != nil {
		t.Fatalf("resume by alias: %v\nstderr: %s", err, stderr)
	}
	if !strings.Contains(stdout, `"summary"`) {
		t.Errorf("resume stdout %q lost the payload", stdout)
	}
	mu.Lock()
	if !strings.Contains(secondBody, "build the thing") || !strings.Contains(secondBody, "continue") {
		t.Errorf("resumed request %q lacks the replayed history and the new prompt", secondBody)
	}
	mu.Unlock()
	rows = storedSessions(t)
	if rows[0].UUID != id || rows[0].Alias != "dino-renamed" {
		t.Errorf("after the rename the row is (%s, alias %q), want the same uuid renamed", rows[0].UUID, rows[0].Alias)
	}

	// The old alias stops resolving; the uuid never does.
	_, _, err = capture(t, func() error { return run([]string{"export", "dino-dev"}) })
	if err == nil || !errors.Is(err, session.ErrNoSession) {
		t.Errorf("export of the dropped alias: err %v, want session.ErrNoSession", err)
	}
	if _, _, err := capture(t, func() error { return run([]string{"export", id}) }); err != nil {
		t.Errorf("export by uuid after the rename: %v", err)
	}

	// The renamed alias still resolves, with the compaction knob riding.
	if _, _, err := capture(t, func() error {
		return run([]string{"resume", "dino-renamed", "--compact-frac", "1.0", "wrap up"})
	}); err != nil {
		t.Errorf("resume by the renamed alias with --compact-frac: %v", err)
	}

	// The listing carries the alias column for named sessions.
	stdout, _, err = capture(t, func() error { return run([]string{"sessions"}) })
	if err != nil {
		t.Fatalf("sessions: %v", err)
	}
	if !strings.Contains(stdout, "dino-renamed") || !strings.Contains(stdout, id) {
		t.Errorf("sessions output %q lacks the alias and the uuid", stdout)
	}
}
