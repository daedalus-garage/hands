package subagents_test

import (
	"context"
	"errors"
	"testing"

	"github.com/daedalus-garage/hands/internal/loop"
	"github.com/daedalus-garage/hands/internal/session"
	"github.com/daedalus-garage/hands/internal/subagents"
	"github.com/daedalus-garage/hands/protocol"
)

// Children are anonymous (§2.2, Q3): an alias names a top-level round's
// session, so the parent's alias knob must not leak into the child's
// session row — the child loop runs with the knob cleared.
func TestRunnerChildSessionsAreAnonymous(t *testing.T) {
	r := newRig(t, subagents.Definition{Name: "scout", Description: "maps code", Prompt: "scout rules"})
	r.p.turns = []childTurn{{Calls: []protocol.ToolCall{deliverCall("mapped")}}}
	run := r.runner()
	run.Knobs = loop.Knobs{SessionAlias: "parent-alias"}

	res := run.Run(context.Background(), "round-parent", "scout", "map the auth flow")
	if res.Err != nil {
		t.Fatalf("child round failed: %v", res.Err)
	}

	ids := childSessions(t, r.path, "round-parent")
	if len(ids) != 1 {
		t.Fatalf("%d sessions link to round-parent, want the one child row", len(ids))
	}
	rows, err := r.store.List(context.Background())
	if err != nil {
		t.Fatalf("list: %v", err)
	}
	for _, row := range rows {
		if row.UUID == ids[0] && row.Alias != "" {
			t.Errorf("child session carries alias %q, want anonymous — children never carry the parent's knob", row.Alias)
		}
	}
	if _, alias, err := r.store.Resolve(context.Background(), ids[0]); err != nil || alias != "" {
		t.Errorf("resolve of the child session gives alias %q (err %v), want empty", alias, err)
	}
	if _, _, err := r.store.Resolve(context.Background(), "parent-alias"); !errors.Is(err, session.ErrNoSession) {
		t.Errorf("resolve of %q returned %v, want ErrNoSession — no session ever took the parent's name", "parent-alias", err)
	}
}
