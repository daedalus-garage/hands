// Package tools is the model's only hands (§2.3): the jailed tool surface —
// list, read, grep, glob, note, edit, write, mv, rm, webfetch, and the
// delivery tool — over the worktree, the only filesystem the model may touch. Every
// outcome the model can act on, refusals included, is plain-language text on
// the tool result; the harness's control flow never depends on model
// misbehavior. The model never executes anything: there is no run tool and
// no exec anywhere (R7).
package tools

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"

	"github.com/daedalus-garage/hands/protocol"
)

// Tool is one capability offered to the model (§3.2). Def names the tool and
// carries its JSON Schema (the tool's teaching description rides the schema's
// own description field). Call returns the result text only — refusals are
// plain-language text on the result (§2.3), never program errors.
type Tool interface {
	Def() (name string, schema json.RawMessage)
	Call(ctx context.Context, args json.RawMessage) (result string)
}

// Set is one round's tool set: the tools offered to the model plus the
// handles the loop needs — the notebook for bump re-injection (§2.3) and the
// delivery tool for payload extraction (§2.5).
type Set struct {
	Tools    []Tool
	Notebook *Notebook
	Delivery *Delivery

	denied map[string]bool // names Allow scoped out; they refuse instead of reading as unknown
}

// New builds the standard tool set for a worktree. Worktree resolution
// happened caller-side (§2.3) — in the CLI flag parsing or the caller,
// never inside the loop — so worktree here is the jail root verbatim.
// readRoots are extra read-only roots (the skills directories, §2.9);
// only the read path may enter them.
func New(worktree string, delivery protocol.DeliverySpec, readRoots ...string) (*Set, error) {
	res, err := NewResolver(worktree)
	if err != nil {
		return nil, err
	}
	for _, dir := range readRoots {
		res.AddReadRoot(dir)
	}
	nb := newNotebook()
	del := newDelivery(delivery)
	return &Set{
		Tools: []Tool{
			newList(res),
			newRead(res),
			newGrep(res),
			newGlob(res),
			nb.tool(),
			newEdit(res),
			newWrite(res),
			newMv(res),
			newRm(res),
			newWebFetch(),
			del,
		},
		Notebook: nb,
		Delivery: del,
	}, nil
}

// Allow scopes the set to the named tools (spec 002, §6 step 5): the
// offered tools become exactly the named ones, and a call to any other
// tool this set knows refuses as not-allowed instead of reading as
// unknown. The delivery tool is never scoped out — a scoped round still
// closes (§2.5). An empty allowlist leaves the set untouched.
func (s *Set) Allow(names ...string) {
	if len(names) == 0 {
		return
	}
	allow := make(map[string]bool, len(names)+1)
	for _, n := range names {
		allow[n] = true
	}
	if s.Delivery != nil {
		if name, _ := s.Delivery.Def(); name != "" {
			allow[name] = true
		}
	}
	var offered []Tool
	denied := map[string]bool{}
	for _, t := range s.Tools {
		name, _ := t.Def()
		if allow[name] {
			offered = append(offered, t)
		} else {
			denied[name] = true
		}
	}
	s.Tools = offered
	s.denied = denied
}

// Denies reports whether Allow scoped name out of the set.
func (s *Set) Denies(name string) bool { return s.denied[name] }

// NotAllowed is the model-facing result text for a call to a tool the
// round's allowlist scoped out: the closed refusal vocabulary, so refusal
// coverage stays mechanically auditable (§2.3).
func NotAllowed(name string) string {
	return toolText(refuse(RefuseNotAllowed, "", "tool %q is not in this round's tool set — use one of the tools offered this turn", name))
}

// decodeArgs unmarshals call arguments into a typed args struct; empty
// arguments decode as the zero struct, so argument-free calls stay simple.
// The bool is false when the model sent malformed JSON — plain-language text
// on the result, never a program error.
func decodeArgs[T any](args json.RawMessage) (T, bool) {
	var a T
	if len(bytes.TrimSpace(args)) == 0 {
		return a, true
	}
	if err := json.Unmarshal(args, &a); err != nil {
		return a, false
	}
	return a, true
}

// toolText renders any outcome of a call as the model-facing result text.
// Refusals name their kind from the closed vocabulary (§2.3) so callers can
// audit coverage mechanically; ordinary misses (a missing path, a bad
// pattern) stay plain language the model can correct course on.
func toolText(err error) string {
	if err == nil {
		return ""
	}
	var r *Refusal
	if errors.As(err, &r) {
		return "refused (" + string(r.Kind) + "): " + r.Reason
	}
	return "error: " + err.Error()
}
