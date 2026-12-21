package config_test

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/daedalus-garage/hands/internal/config"
)

// writeConfig writes content to a config.yaml in a fresh temp dir and
// returns its path.
func writeConfig(t *testing.T, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatalf("write config: %v", err)
	}
	return path
}

func TestLoadMinimalAppliesDefaults(t *testing.T) {
	c, err := config.Load(writeConfig(t, "provider:\n  type: anthropic\n"))
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if c.Provider.Type != "anthropic" {
		t.Errorf("provider.type = %q, want anthropic", c.Provider.Type)
	}
	// §4: warn_frac 0.70 is the built-in warning threshold when unset.
	if c.Run.WarnFrac != 0.70 {
		t.Errorf("run.warn_frac = %v, want default 0.70", c.Run.WarnFrac)
	}
	// §5.2: compaction is on by default — compact_frac 0.95, with 1.0 the
	// off state.
	if c.Run.CompactFrac != config.DefaultCompactFrac {
		t.Errorf("run.compact_frac = %v, want default %v", c.Run.CompactFrac, config.DefaultCompactFrac)
	}
	// thinking unset stays the provider-default empty string, never "off".
	if c.Provider.Thinking != "" {
		t.Errorf("provider.thinking = %q, want empty", c.Provider.Thinking)
	}
}

func TestLoadFullKeepsValues(t *testing.T) {
	content := `
provider:
  type: openai
  url: https://api.openai.com/v1
  key: sk-test
  model: gpt-test
  timeout_ms: 480000
  context_tokens: 200000
  max_output_tokens: 16384
  thinking: "off"
  reasoning_effort: high
  enable_thinking: false
  chat_template_kwargs:
    enable_thinking: false
    num_beams: 5
context:
  import: [claude, agents]
run:
  warn_frac: 0.5
  compact_frac: 0.6
`
	c, err := config.Load(writeConfig(t, content))
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	f := false
	want := config.Config{
		Provider: config.Provider{
			Type:            "openai",
			URL:             "https://api.openai.com/v1",
			Key:             "sk-test",
			Model:           "gpt-test",
			TimeoutMS:       480000,
			ContextTokens:   200000,
			MaxOutputTokens: 16384,
			Thinking:        "off",
			ReasoningEffort: "high",
			EnableThinking:  &f,
			ChatTemplateKwargs: map[string]any{
				"enable_thinking": false,
				"num_beams":       5,
			},
		},
		Context: config.Context{Import: []string{"claude", "agents"}},
		Run:     config.Run{WarnFrac: 0.5, CompactFrac: 0.6},
	}
	if !reflect.DeepEqual(c, want) {
		t.Errorf("loaded config:\n got %+v\nwant %+v", c, want)
	}
}

// header_timeout_ms round-trips pointer-carried: unset stays nil (the
// 300s default posture), a positive value rides verbatim, and an explicit
// 0 is a set value — the provider reads it as the unlimited posture, and
// the pointer exists precisely so 0 stays distinguishable from unset.
func TestLoadHeaderTimeoutMS(t *testing.T) {
	tests := []struct {
		name    string
		content string
		want    *int64
	}{
		{"unset stays nil", "provider:\n  type: anthropic\n", nil},
		{"positive rides verbatim", "provider:\n  type: anthropic\n  header_timeout_ms: 60000\n", ptrInt64(60000)},
		{"explicit zero is a set value", "provider:\n  type: anthropic\n  header_timeout_ms: 0\n", ptrInt64(0)},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c, err := config.Load(writeConfig(t, tt.content))
			if err != nil {
				t.Fatalf("load: %v", err)
			}
			got := c.Provider.HeaderTimeoutMS
			if (got == nil) != (tt.want == nil) || (got != nil && *got != *tt.want) {
				t.Errorf("header_timeout_ms = %v, want %v", got, tt.want)
			}
		})
	}
}

// ptrInt64 is a pointer helper for expected *int64 values.
func ptrInt64(v int64) *int64 { return &v }

// The openai-face thinking knobs load regardless of provider.type: the
// per-wire-knob rule for them is upheld at provider.New (§4), not at load —
// so config carries them verbatim, values and all, even on the anthropic
// face that will refuse them later.
func TestLoadOpenAIFaceKnobsOnAnyType(t *testing.T) {
	content := `
provider:
  type: anthropic
  enable_thinking: true
  chat_template_kwargs:
    stop: [END, HALT]
`
	c, err := config.Load(writeConfig(t, content))
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	tr := true
	if c.Provider.EnableThinking == nil || *c.Provider.EnableThinking != tr {
		t.Errorf("enable_thinking = %v, want a pointer to true", c.Provider.EnableThinking)
	}
	kw := c.Provider.ChatTemplateKwargs["stop"]
	list, ok := kw.([]any)
	if !ok || len(list) != 2 || list[0] != "END" || list[1] != "HALT" {
		t.Errorf("chat_template_kwargs.stop = %#v, want the [END HALT] list", kw)
	}
}

// An explicit warn_frac of 0 is indistinguishable from an unset one and
// takes the default (§2.5: zero means "use the configured default", never
// unlimited).
func TestLoadExplicitZeroWarnFracUsesDefault(t *testing.T) {
	c, err := config.Load(writeConfig(t, "provider:\n  type: anthropic\nrun:\n  warn_frac: 0\n"))
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if c.Run.WarnFrac != 0.70 {
		t.Errorf("run.warn_frac = %v, want default 0.70", c.Run.WarnFrac)
	}
}

// Boundary values are valid: warn_frac 1 is kept (not defaulted away),
// compact_frac 1 is kept as the declared off state, and thinking "on"
// loads.
func TestLoadBoundaryValues(t *testing.T) {
	c, err := config.Load(writeConfig(t, "provider:\n  type: anthropic\n  thinking: on\nrun:\n  warn_frac: 1\n  compact_frac: 1\n"))
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if c.Provider.Thinking != "on" {
		t.Errorf("provider.thinking = %q, want on", c.Provider.Thinking)
	}
	if c.Run.WarnFrac != 1 {
		t.Errorf("run.warn_frac = %v, want 1", c.Run.WarnFrac)
	}
	if c.Run.CompactFrac != 1 {
		t.Errorf("run.compact_frac = %v, want 1 — the off state is a set value, never defaulted away", c.Run.CompactFrac)
	}
}

// Validation errors name the offending knob (§4: load errors per the
// per-wire-knob rule). wantErr is a substring of hands's own error text.
func TestLoadValidationErrors(t *testing.T) {
	tests := []struct {
		name    string
		content string
		wantErr string
	}{
		{"empty file", "", "provider.type"},
		{"missing type", "provider:\n  url: https://x\n", "provider.type"},
		{"unknown type", "provider:\n  type: gemini\n", "provider.type"},
		{"unknown thinking", "provider:\n  type: anthropic\n  thinking: maybe\n", "provider.thinking"},
		{"negative warn_frac", "provider:\n  type: anthropic\nrun:\n  warn_frac: -0.1\n", "run.warn_frac"},
		{"warn_frac above one", "provider:\n  type: anthropic\nrun:\n  warn_frac: 1.5\n", "run.warn_frac"},
		{"negative compact_frac", "provider:\n  type: anthropic\nrun:\n  compact_frac: -0.1\n", "run.compact_frac"},
		{"compact_frac above one", "provider:\n  type: anthropic\nrun:\n  compact_frac: 1.5\n", "run.compact_frac"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c, err := config.Load(writeConfig(t, tt.content))
			if err == nil {
				t.Fatalf("load succeeded with %+v, want error naming %q", c, tt.wantErr)
			}
			if !strings.Contains(err.Error(), tt.wantErr) {
				t.Errorf("error %q does not name %q", err, tt.wantErr)
			}
		})
	}
}

// Strict decoding is the per-wire-knob rule: a knob outside the provider
// struct — a one-wire knob, a typo, a pruned block — is a load error, and
// the file loads whole or not at all (zero config on failure).
func TestLoadRejectsUnknownFields(t *testing.T) {
	tests := []struct {
		name    string
		content string
	}{
		{"unknown top-level field", "provider:\n  type: anthropic\nroles:\n  dev: x\n"},
		{"unknown provider knob", "provider:\n  type: anthropic\n  known_goats: 1\n"},
		{"misspelled header knob", "provider:\n  type: anthropic\n  header_timeut_ms: 1000\n"},
		{"sampler block", "provider:\n  type: openai\n  sampler:\n    temperature: 0.7\n"},
		{"unknown run knob", "provider:\n  type: anthropic\nrun:\n  parallel: 4\n"},
		{"unknown context knob", "provider:\n  type: anthropic\ncontext:\n  depth: 3\n"},
		{"pruned serve block", "provider:\n  type: anthropic\nserve:\n  addr: :8080\n"},
		{"pruned budget knob", "provider:\n  type: anthropic\nrun:\n  budget_usd_cents: 500\n"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c, err := config.Load(writeConfig(t, tt.content))
			if err == nil {
				t.Fatalf("load succeeded with %+v, want unknown-field error", c)
			}
			if !reflect.DeepEqual(c, config.Config{}) {
				t.Errorf("failed load must return the zero config, got %+v", c)
			}
		})
	}
}

// Anything after the first document is rejected, never silently ignored.
func TestLoadRejectsMultiDocument(t *testing.T) {
	content := "provider:\n  type: anthropic\n---\nprovider:\n  type: openai\n"
	if _, err := config.Load(writeConfig(t, content)); err == nil {
		t.Fatal("load succeeded for a multi-document file, want error")
	}
}

func TestLoadRejectsMalformedYAML(t *testing.T) {
	if _, err := config.Load(writeConfig(t, "{{{\n")); err == nil {
		t.Fatal("load succeeded for malformed YAML, want error")
	}
}

// A malformed document after the first is still a load error — the second
// Decode must surface it, not swallow it.
func TestLoadRejectsMalformedSecondDocument(t *testing.T) {
	content := "provider:\n  type: anthropic\n---\n{{{"
	if _, err := config.Load(writeConfig(t, content)); err == nil {
		t.Fatal("load succeeded with a malformed second document, want error")
	}
}

// Trailing comments and blank lines are stream end, not a second document.
func TestLoadAcceptsTrailingComments(t *testing.T) {
	content := "provider:\n  type: anthropic  # inline comment\n\n# trailing comment\n\n"
	if _, err := config.Load(writeConfig(t, content)); err != nil {
		t.Fatalf("load: %v", err)
	}
}

// A missing file is a not-exist failure the caller can classify.
func TestLoadMissingFile(t *testing.T) {
	_, err := config.Load(filepath.Join(t.TempDir(), "absent.yaml"))
	if err == nil {
		t.Fatal("load succeeded for a missing file, want error")
	}
	if !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("missing-file error %v must match fs.ErrNotExist", err)
	}
}

// DefaultPath is the config file's fixed home (§4) — under the operator's
// .config, beside the store and the context directories.
func TestDefaultPath(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	path, err := config.DefaultPath()
	if err != nil {
		t.Fatalf("default path: %v", err)
	}
	if want := filepath.Join(home, ".config", "hands", "config.yaml"); path != want {
		t.Errorf("default path = %q, want %q", path, want)
	}
}
