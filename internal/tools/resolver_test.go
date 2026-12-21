package tools_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/daedalus-garage/hands/internal/tools"
)

// The path jail (§2.3): every refusal names exactly one kind from the
// closed vocabulary, rendered as "refused (<kind>): <reason>" on the tool
// result. These tests pin the vocabulary strings — callers audit coverage
// against them mechanically.

func TestResolverRefusalVocabulary(t *testing.T) {
	res, root := newResolver(t)

	mustWrite(t, root, "sub/.env", "SECRET=1")
	mustWrite(t, root, "go.sum", "checksums")
	mustWrite(t, root, ".env.example", "FINE=1")
	mustWrite(t, root, "plain.txt", "text")
	if err := os.Mkdir(filepath.Join(root, ".git"), 0o755); err != nil {
		t.Fatal(err)
	}
	mustSymlink(t, root, "plain.txt", "filelink")

	outside := filepath.Join(t.TempDir(), "outside")
	if err := os.WriteFile(outside, []byte("outside"), 0o644); err != nil {
		t.Fatal(err)
	}
	mustSymlink(t, root, outside, "escape") // link points outside the worktree
	mustSymlink(t, root, ".git", "dirlink") // link resolves into an ignored dir

	tests := []struct {
		name string
		path string
		kind tools.RefusalKind // "" means: resolves, no refusal
	}{
		{"absolute path", "/etc/passwd", tools.RefuseAbsolute},
		{"dot-dot escape", "../outside", tools.RefuseDotDot},
		{"dot-dot buried", "sub/../../outside", tools.RefuseDotDot},
		{"dot-dot as whole path", "..", tools.RefuseDotDot},
		{"ignored dir lexical", ".git/config", tools.RefuseIgnoredDir},
		{"ignored dir mid-path", "sub/.git/x", tools.RefuseIgnoredDir},
		{"ignored dir after resolution", "dirlink", tools.RefuseIgnoredDir},
		{"env file", "sub/.env", tools.RefuseSecret},
		{"env file by prefix", ".env.production", tools.RefuseSecret},
		{"lock file", "go.sum", tools.RefuseSecret},
		{"lock file mid-path", "sub/go.sum", tools.RefuseSecret},
		{"symlink escape", "escape", tools.RefuseEscape},
		{"env example is addressable", ".env.example", ""},
		{"plain file resolves", "plain.txt", ""},
		{"symlink into the worktree resolves", "filelink", ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := res.Resolve(tt.path)
			if tt.kind == "" {
				if err != nil {
					t.Fatalf("Resolve(%q): unexpected refusal %v", tt.path, err)
				}
				if !strings.HasPrefix(got, res.Root()+"/") {
					t.Errorf("Resolve(%q) = %q, want a path under root %s", tt.path, got, res.Root())
				}
				return
			}
			ref, ok := err.(*tools.Refusal)
			if !ok {
				t.Fatalf("Resolve(%q): got %v, want a refusal", tt.path, err)
			}
			if ref.Kind != tt.kind {
				t.Errorf("Resolve(%q): refusal kind is %q, want %q", tt.path, ref.Kind, tt.kind)
			}
		})
	}
}

func TestResolverRootIsCanonical(t *testing.T) {
	res, root := newResolver(t)
	resolved, err := filepath.EvalSymlinks(root)
	if err != nil {
		t.Fatal(err)
	}
	if res.Root() != resolved {
		t.Errorf("Root() = %q, want the symlink-resolved %q", res.Root(), resolved)
	}
}

func TestNewResolverRejectsNonDirectory(t *testing.T) {
	root := t.TempDir()
	file := filepath.Join(root, "file")
	if err := os.WriteFile(file, []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := tools.NewResolver(file); err == nil {
		t.Error("NewResolver on a file: got nil error, want one")
	}
	if _, err := tools.NewResolver(filepath.Join(root, "missing")); err == nil {
		t.Error("NewResolver on a missing path: got nil error, want one")
	}
}

func TestResolverResolveCreate(t *testing.T) {
	res, root := newResolver(t)
	mustWrite(t, root, "existing/old.txt", "x")
	if err := os.Mkdir(filepath.Join(root, "dir"), 0o755); err != nil {
		t.Fatal(err)
	}

	t.Run("existing file resolves like Resolve", func(t *testing.T) {
		got, err := res.ResolveCreate("existing/old.txt")
		if err != nil {
			t.Fatalf("ResolveCreate: %v", err)
		}
		want, _ := res.Resolve("existing/old.txt")
		if got != want {
			t.Errorf("ResolveCreate = %q, want %q", got, want)
		}
	})

	t.Run("new file with existing parent lands under root", func(t *testing.T) {
		got, err := res.ResolveCreate("existing/new.txt")
		if err != nil {
			t.Fatalf("ResolveCreate: %v", err)
		}
		if !strings.HasPrefix(got, res.Root()+"/") {
			t.Errorf("ResolveCreate = %q, want a path under root", got)
		}
	})

	t.Run("missing parents resolve — write creates them", func(t *testing.T) {
		got, err := res.ResolveCreate("no/such/dir/new.txt")
		if err != nil {
			t.Fatalf("ResolveCreate under missing parents: %v", err)
		}
		if want := res.Root() + "/no/such/dir/new.txt"; got != want {
			t.Errorf("ResolveCreate = %q, want the full suffix kept under root: %q", got, want)
		}
	})

	t.Run("lexical refusals still apply", func(t *testing.T) {
		if _, err := res.ResolveCreate("../x"); err == nil {
			t.Fatal("ResolveCreate(..): got nil error, want one")
		}
	})

	t.Run("lexical refusals reach paths nothing backs yet", func(t *testing.T) {
		// The components do not exist, so only the lexical rules can catch
		// these: creation may not smuggle an ignored dir or a secret into
		// directories that do not exist yet.
		if _, err := res.ResolveCreate(".git/new.txt"); err == nil {
			t.Error("ResolveCreate(.git/new.txt): got nil error, want an ignored-dir refusal")
		} else if ref, ok := err.(*tools.Refusal); !ok || ref.Kind != tools.RefuseIgnoredDir {
			t.Errorf("ResolveCreate(.git/new.txt): got %v, want a %q refusal", err, tools.RefuseIgnoredDir)
		}
		if _, err := res.ResolveCreate("fresh/.env"); err == nil {
			t.Error("ResolveCreate(fresh/.env): got nil error, want a secret-file refusal")
		} else if ref, ok := err.(*tools.Refusal); !ok || ref.Kind != tools.RefuseSecret {
			t.Errorf("ResolveCreate(fresh/.env): got %v, want a %q refusal", err, tools.RefuseSecret)
		}
	})

	t.Run("missing components under a symlinked ancestor stay jailed", func(t *testing.T) {
		// The deepest existing ancestor is the only place a symlink can
		// turn the path, so the walk must jail it whatever the missing
		// components below it look like.
		outside := t.TempDir()
		mustSymlink(t, root, outside, "deepout")
		_, err := res.ResolveCreate("deepout/sub/new.txt")
		ref, ok := err.(*tools.Refusal)
		if !ok || ref.Kind != tools.RefuseEscape {
			t.Fatalf("ResolveCreate through an escaping symlink with missing components: got %v, want a %q refusal", err, tools.RefuseEscape)
		}
	})

	t.Run("symlinked parent is jailed after resolution", func(t *testing.T) {
		outside := t.TempDir()
		mustSymlink(t, root, outside, "outlink")
		_, err := res.ResolveCreate("outlink/new.txt")
		ref, ok := err.(*tools.Refusal)
		if !ok || ref.Kind != tools.RefuseEscape {
			t.Fatalf("ResolveCreate through an escaping symlink: got %v, want a %q refusal", err, tools.RefuseEscape)
		}
	})
}

// Extra read roots (§2.9): the skills directories join the read path and
// only the read path — an absolute path is accepted under them and
// refused everywhere else, and no write path ever sees them.
func TestResolveReadExtraRoots(t *testing.T) {
	res, root := newResolver(t)
	skills := t.TempDir()
	skillPath := filepath.Join(skills, "alpha.md")
	mustWrite(t, skills, "alpha.md", "skill body")
	outside := t.TempDir()
	outsidePath := filepath.Join(outside, "secret.md")
	mustWrite(t, outside, "secret.md", "outside")

	// Before a root is granted, an absolute path refuses as absolute.
	if _, err := res.ResolveRead(skillPath); err == nil {
		t.Fatal("absolute path accepted before any read root was granted")
	}

	res.AddReadRoot(skills)
	res.AddReadRoot(filepath.Join(skills, "missing")) // a dir that does not exist grants nothing

	got, err := res.ResolveRead(skillPath)
	if err != nil {
		t.Fatalf("ResolveRead(skills/alpha.md): %v", err)
	}
	if got != skillPath {
		t.Errorf("ResolveRead = %q, want the skill file itself", got)
	}

	// The exception stays narrow: absolute paths elsewhere still refuse.
	_, err = res.ResolveRead(outsidePath)
	ref, ok := err.(*tools.Refusal)
	if !ok || ref.Kind != tools.RefuseAbsolute {
		t.Fatalf("ResolveRead outside every root: got %v, want a %q refusal", err, tools.RefuseAbsolute)
	}

	// A symlink inside the read root cannot widen it: whatever it resolves
	// to, an absolute path outside every granted root refuses as absolute
	// (the read-root contract keeps one refusal kind for that case).
	if err := os.Symlink(outsidePath, filepath.Join(skills, "escape.md")); err != nil {
		t.Fatal(err)
	}
	_, err = res.ResolveRead(filepath.Join(skills, "escape.md"))
	ref, ok = err.(*tools.Refusal)
	if !ok || ref.Kind != tools.RefuseAbsolute {
		t.Fatalf("ResolveRead through an escaping symlink: got %v, want a %q refusal", err, tools.RefuseAbsolute)
	}

	// Worktree-relative reads are unchanged by the extra roots.
	mustWrite(t, root, "local.txt", "hi")
	if _, err := res.ResolveRead("local.txt"); err != nil {
		t.Errorf("ResolveRead(local.txt): %v", err)
	}

	// Write paths never see the roots: resolve and create stay jailed to
	// the worktree.
	if _, err := res.Resolve(skillPath); err == nil {
		t.Error("Resolve accepted an absolute path; only the read path gained the exception")
	}
	if _, err := res.ResolveCreate(filepath.Join(skills, "new.md")); err == nil {
		t.Error("ResolveCreate accepted an absolute path under a read root")
	}
}

// The read tool fetches skills by their absolute path; the write tool
// cannot — the wiring, not just the resolver, keeps the roots read-only.
func TestToolsHonourReadRoots(t *testing.T) {
	root := t.TempDir()
	skills := t.TempDir()
	skillPath := filepath.Join(skills, "alpha.md")
	mustWrite(t, skills, "alpha.md", "skill body text")

	set, err := tools.New(root, deliverySpecForSet, skills)
	if err != nil {
		t.Fatalf("tool set: %v", err)
	}
	read := toolByName(t, set, "read")
	got := call(t, read, `{"path": "`+skillPath+`"}`)
	if !strings.Contains(got, "skill body text") {
		t.Errorf("read of a skill file returned %q, want its body", got)
	}

	write := toolByName(t, set, "write")
	out := call(t, write, `{"path": "`+skillPath+`", "content": "clobbered"}`)
	if !strings.HasPrefix(out, "refused (absolute-path):") {
		t.Errorf("write into a read root returned %q, want an absolute-path refusal", out)
	}
	if body, err := os.ReadFile(skillPath); err != nil || string(body) != "skill body text" {
		t.Errorf("skill file changed: %q (err %v)", body, err)
	}
}
