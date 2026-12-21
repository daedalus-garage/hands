package main

import (
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/daedalus-garage/hands/internal/version"
)

// Verb dispatch: unknown and incomplete invocations fail with the usage
// line; help exits cleanly.
func TestRunDispatch(t *testing.T) {
	tests := []struct {
		name    string
		args    []string
		wantErr string
	}{
		{"no verb", nil, "a verb is required"},
		{"unknown verb", []string{"transmogrify"}, `unknown verb "transmogrify"`},
		{"config needs a subcommand", []string{"config"}, "only init is a verb"},
		{"config rejects other subcommands", []string{"config", "set"}, "only init is a verb"},
		{"resume needs a token", []string{"resume"}, "usage: hands resume"},
		{"replay needs a token", []string{"replay"}, "usage: hands replay"},
		{"export needs a token", []string{"export"}, "usage: hands export"},
		{"export takes one token", []string{"export", "a", "b"}, "usage: hands export"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, _, err := capture(t, func() error { return run(tt.args) })
			if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
				t.Fatalf("run(%v): err %v, want it to mention %q", tt.args, err, tt.wantErr)
			}
		})
	}

	for _, help := range [][]string{{"help"}, {"-h"}, {"--help"}} {
		out, _, err := capture(t, func() error { return run(help) })
		if err != nil {
			t.Errorf("run(%v): %v", help, err)
		}
		if !strings.Contains(out, "hands round") {
			t.Errorf("run(%v) usage lacks the verbs: %q", help, out)
		}
	}
}

// The round verb's flags: the prompt comes from exactly one channel — the
// remaining words, -f, or piped stdin — --format is a closed set, and the
// thinking-knob flags ride as overrides, carried verbatim for
// applyOverrides to fold over the config (§4).
func TestParseRound(t *testing.T) {
	promptFile := filepath.Join(t.TempDir(), "prompt.md")
	if err := os.WriteFile(promptFile, []byte("do the task\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	tests := []struct {
		name       string
		args       []string
		wantPrompt string
		wantFormat string
		wantErr    string
		wantOv     roundOverrides
	}{
		{"words are the prompt", []string{"fix", "the", "bug"}, "fix the bug", "text", "", roundOverrides{}},
		{"file alone", []string{"-f", promptFile}, "do the task\n", "text", "", roundOverrides{}},
		{"words and file together", []string{"-f", promptFile, "ignored words"}, "", "", "one channel", roundOverrides{}},
		{"json format", []string{"--format", "json", "go"}, "go", "json", "", roundOverrides{}},
		{"unknown format", []string{"--format", "yaml", "go"}, "", "", "--format must be text or json", roundOverrides{}},
		{"no prompt at all", nil, "", "", "a prompt is required", roundOverrides{}},
		{"missing prompt file", []string{"-f", filepath.Join(t.TempDir(), "absent.md")}, "", "", "no such file", roundOverrides{}},
		{"thinking knobs ride as overrides", []string{
			"--reasoning-effort", "high", "--enable-thinking", "false",
			"--chat-template-kwarg", "num_beams=5", "--chat-template-kwarg", "stop=END", "go",
		}, "go", "text", "", roundOverrides{
			reasoningEffort: "high",
			enableThinking:  "false",
			templateKwargs:  kwargArgs{"num_beams=5", "stop=END"},
		}},
		{"alias short flag", []string{"-a", "dino-dev", "go"}, "go", "text", "", roundOverrides{alias: "dino-dev"}},
		{"alias long flag", []string{"--alias", "dino-dev", "go"}, "go", "text", "", roundOverrides{alias: "dino-dev"}},
		{"compaction override", []string{"--compact-frac", "0.8", "go"}, "go", "text", "", roundOverrides{compactFrac: 0.8}},
		{"compaction off state rides through", []string{"--compact-frac", "1.0", "go"}, "go", "text", "", roundOverrides{compactFrac: 1}},
		{"compaction override and alias together", []string{"--compact-frac", "0.5", "-a", "dino-dev", "go"}, "go", "text", "", roundOverrides{alias: "dino-dev", compactFrac: 0.5}},
		{"compaction above one refused", []string{"--compact-frac", "1.5", "go"}, "", "", "must be within (0, 1]", roundOverrides{}},
		{"compaction below the open interval refused", []string{"--compact-frac=-0.5", "go"}, "", "", "must be within (0, 1]", roundOverrides{}},
		{"compaction NaN refused", []string{"--compact-frac", "NaN", "go"}, "", "", "must be within (0, 1]", roundOverrides{}},
		{"compaction zero refused", []string{"--compact-frac", "0", "go"}, "", "", "must be within (0, 1]", roundOverrides{}},
		// The pinned caller contract: the flag must be defined so the
		// caller's argv parses instead of dying at flag parsing; it rides
		// into the overrides verbatim for the round task to wire.
		{"skip-tool-check rides as a parsed override", []string{"--skip-tool-check", "go"}, "go", "text", "", roundOverrides{skipToolCheck: true}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			prompt, format, ov, err := parseRound(tt.args)
			if tt.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
					t.Fatalf("parseRound(%v): err %v, want it to mention %q", tt.args, err, tt.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("parseRound(%v): %v", tt.args, err)
			}
			if prompt != tt.wantPrompt {
				t.Errorf("prompt = %q, want %q", prompt, tt.wantPrompt)
			}
			if format != tt.wantFormat {
				t.Errorf("format = %q, want %q", format, tt.wantFormat)
			}
			if ov.reasoningEffort != tt.wantOv.reasoningEffort {
				t.Errorf("reasoning-effort override = %q, want %q", ov.reasoningEffort, tt.wantOv.reasoningEffort)
			}
			if ov.enableThinking != tt.wantOv.enableThinking {
				t.Errorf("enable-thinking override = %q, want %q", ov.enableThinking, tt.wantOv.enableThinking)
			}
			if ov.alias != tt.wantOv.alias {
				t.Errorf("alias override = %q, want %q", ov.alias, tt.wantOv.alias)
			}
			if ov.compactFrac != tt.wantOv.compactFrac {
				t.Errorf("compact-frac override = %v, want %v", ov.compactFrac, tt.wantOv.compactFrac)
			}
			if ov.skipToolCheck != tt.wantOv.skipToolCheck {
				t.Errorf("skip-tool-check override = %v, want %v", ov.skipToolCheck, tt.wantOv.skipToolCheck)
			}
			if !slices.Equal(ov.templateKwargs, tt.wantOv.templateKwargs) {
				t.Errorf("chat-template-kwarg overrides = %v, want %v", ov.templateKwargs, tt.wantOv.templateKwargs)
			}
		})
	}
}

func TestReadPromptJoinsAndTrimsWords(t *testing.T) {
	// Words join with single spaces; only the joined whole is trimmed, so
	// a word's own edge spacing survives (§2.3: the prompt rides verbatim).
	got, err := readPrompt("", []string{"fix", "the", "bug"})
	if err != nil {
		t.Fatalf("readPrompt: %v", err)
	}
	if got != "fix the bug" {
		t.Errorf("prompt = %q, want the words joined with spaces", got)
	}
	got, err = readPrompt("", []string{"  spaced words  "})
	if err != nil {
		t.Fatalf("readPrompt: %v", err)
	}
	if got != "spaced words" {
		t.Errorf("prompt = %q, want the outer whitespace trimmed", got)
	}
}

// swapStdin points the process's stdin at f for the test's duration.
func swapStdin(t *testing.T, f *os.File) {
	t.Helper()
	old := os.Stdin
	os.Stdin = f
	t.Cleanup(func() { os.Stdin = old })
}

// Piped stdin is the third channel: its content becomes the prompt,
// trimmed like the words are (§5).
func TestReadPromptPipedStdin(t *testing.T) {
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := io.WriteString(w, "  do the task\n"); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	swapStdin(t, r)
	t.Cleanup(func() { r.Close() })

	got, err := readPrompt("", nil)
	if err != nil {
		t.Fatalf("readPrompt: %v", err)
	}
	if got != "do the task" {
		t.Errorf("prompt = %q, want the piped content trimmed", got)
	}
}

// stdin counts only when piped, never a TTY: a whitespace-only pipe falls
// through to the prompt-required error, and a character device — the shape
// a terminal presents — yields that same error. Gate-skip and empty read
// are indistinguishable here (both land on the fall-through); the hang a
// live TTY would produce is what the gate prevents in the field, and the
// piped legs above are what pin the read side.
func TestReadPromptStdinGate(t *testing.T) {
	r, w, _ := os.Pipe()
	if _, err := io.WriteString(w, "  \n"); err != nil {
		t.Fatal(err)
	}
	w.Close()
	swapStdin(t, r)
	t.Cleanup(func() { r.Close() })
	_, err := readPrompt("", nil)
	if err == nil || !strings.Contains(err.Error(), "a prompt is required") {
		t.Fatalf("whitespace-only pipe: err %v, want a prompt-required error", err)
	}

	devNull, err := os.Open("/dev/null")
	if err != nil {
		t.Fatal(err)
	}
	defer devNull.Close()
	swapStdin(t, devNull)
	_, err = readPrompt("", nil)
	if err == nil || !strings.Contains(err.Error(), "a prompt is required") {
		t.Fatalf("char-device stdin: err %v, want a prompt-required error", err)
	}
}

// The version verb: the build version on stdout, a clean exit, and a
// usage line that advertises the verb.
func TestRunVersion(t *testing.T) {
	out, _, err := capture(t, func() error { return run([]string{"version"}) })
	if err != nil {
		t.Fatalf("run(version): %v", err)
	}
	if want := version.String() + "\n"; out != want {
		t.Errorf("run(version) stdout = %q, want %q", out, want)
	}

	out, _, err = capture(t, func() error { return run([]string{"--help"}) })
	if err != nil {
		t.Fatalf("run(--help): %v", err)
	}
	if !strings.Contains(out, "hands version") {
		t.Errorf("usage does not list the version verb: %q", out)
	}
}

func TestCLIDeliveryShape(t *testing.T) {
	spec := cliDelivery()
	if spec.Name != "deliver" {
		t.Errorf("delivery name %q, want deliver", spec.Name)
	}
	var schema struct {
		Required   []string `json:"required"`
		Properties map[string]struct {
			Type string `json:"type"`
		} `json:"properties"`
	}
	if err := json.Unmarshal(spec.Schema, &schema); err != nil {
		t.Fatalf("delivery schema: %v", err)
	}
	if len(schema.Required) != 1 || schema.Required[0] != "summary" {
		t.Errorf("schema required %v, want [summary]", schema.Required)
	}
	if schema.Properties["summary"].Type != "string" {
		t.Errorf("summary property %q, want string", schema.Properties["summary"].Type)
	}
}

func TestViewerHelpers(t *testing.T) {
	if got := firstLine("one\ntwo"); got != "one" {
		t.Errorf("firstLine = %q, want one", got)
	}
	if got := firstLine("solo"); got != "solo" {
		t.Errorf("firstLine = %q, want solo", got)
	}
	if got := moneyText(0); got != "—" {
		t.Errorf("moneyText(0) = %q, want the dash of a tokens-only round", got)
	}
	if got := moneyText(0.25); got != "$0.2500" {
		t.Errorf("moneyText = %q, want $0.2500", got)
	}
	if got := clipRunes("abcdefg", 3); got != "abc…" {
		t.Errorf("clipRunes = %q", got)
	}
	if got := clipRunes("aé日x", 3); got != "aé日…" {
		t.Errorf("clipRunes split a rune: %q", got)
	}
}
