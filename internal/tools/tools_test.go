package tools_test

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/daedalus-garage/hands/internal/tools"
	"github.com/daedalus-garage/hands/protocol"
)

// Shared fixtures for the tool-surface tests: every tool is exercised
// through its exported face — Def, Call, and the Set handles — over a fresh
// temp worktree, the only filesystem the tools may touch.

// newResolver jails a fresh temp worktree and returns the resolver and its
// root path.
func newResolver(t *testing.T) (*tools.Resolver, string) {
	t.Helper()
	root := t.TempDir()
	res, err := tools.NewResolver(root)
	if err != nil {
		t.Fatalf("NewResolver(%s): %v", root, err)
	}
	return res, root
}

// mustWrite creates root/rel with content, making parent directories.
func mustWrite(t *testing.T, root, rel, content string) {
	t.Helper()
	path := filepath.Join(root, rel)
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
}

// mustSymlink points root/linkname at target. A relative target is
// worktree-relative; an absolute target is used verbatim (for escape cases).
func mustSymlink(t *testing.T, root, target, linkname string) {
	t.Helper()
	tgt := target
	if !filepath.IsAbs(target) {
		tgt = filepath.Join(root, target)
	}
	if err := os.Symlink(tgt, filepath.Join(root, linkname)); err != nil {
		t.Fatal(err)
	}
}

// call invokes one tool with a JSON argument string on a background context.
func call(t *testing.T, tool tools.Tool, args string) string {
	t.Helper()
	return tool.Call(context.Background(), json.RawMessage(args))
}

// fixture is one tool over a fresh temp worktree, with file helpers.
type fixture struct {
	t    *testing.T
	root string
	tool tools.Tool
}

// newTool builds the standard set over a fresh worktree and picks one tool
// by name.
func newTool(t *testing.T, name string) *fixture {
	t.Helper()
	root := t.TempDir()
	set, err := tools.New(root, protocol.DeliverySpec{})
	if err != nil {
		t.Fatal(err)
	}
	return &fixture{t: t, root: root, tool: toolByName(t, set, name)}
}

func (f *fixture) call(args string) string {
	f.t.Helper()
	return call(f.t, f.tool, args)
}

func (f *fixture) write(rel, content string) {
	f.t.Helper()
	mustWrite(f.t, f.root, rel, content)
}

func (f *fixture) dir(rel string) {
	f.t.Helper()
	if err := os.MkdirAll(filepath.Join(f.root, rel), 0o755); err != nil {
		f.t.Fatal(err)
	}
}

// toolByName finds a tool in the set by its declared name.
func toolByName(t *testing.T, set *tools.Set, name string) tools.Tool {
	t.Helper()
	for _, tool := range set.Tools {
		if n, _ := tool.Def(); n == name {
			return tool
		}
	}
	t.Fatalf("tool %q not in the set", name)
	return nil
}

func TestNewBuildsStandardToolSet(t *testing.T) {
	set, err := tools.New(t.TempDir(), protocol.DeliverySpec{})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	var names []string
	for _, tool := range set.Tools {
		n, _ := tool.Def()
		names = append(names, n)
	}
	want := []string{"list", "read", "grep", "glob", "note", "edit", "write", "mv", "rm", "webfetch", "deliver"}
	if len(names) != len(want) {
		t.Fatalf("tool set is %v, want %v", names, want)
	}
	for i, n := range want {
		if names[i] != n {
			t.Errorf("tool %d is %q, want %q", i, names[i], n)
		}
	}
	if set.Notebook == nil {
		t.Error("Set.Notebook is nil — the loop has no pad to re-inject")
	}
	if set.Delivery == nil {
		t.Error("Set.Delivery is nil — the loop has no close tool")
	}
}

func TestNewCarriesDeliverySpec(t *testing.T) {
	schema := json.RawMessage(`{"type":"object","properties":{"answer":{"type":"string"}}}`)
	set, err := tools.New(t.TempDir(), protocol.DeliverySpec{Name: "report", Schema: schema})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	name, got := toolByName(t, set, "report").Def()
	if name != "report" {
		t.Errorf("delivery tool name is %q, want %q", name, "report")
	}
	if string(got) != string(schema) {
		t.Errorf("delivery schema is %s, want the spec's %s verbatim", got, schema)
	}
}

func TestNewRejectsMissingWorktree(t *testing.T) {
	root := t.TempDir()
	if _, err := tools.New(filepath.Join(root, "missing"), protocol.DeliverySpec{}); err == nil {
		t.Error("New over a missing worktree: got nil error, want one")
	}
}
