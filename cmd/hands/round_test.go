package main

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/daedalus-garage/hands/internal/config"
	"github.com/daedalus-garage/hands/internal/session"
)

// capture runs fn with the process's stdout and stderr redirected, so the
// CLI's output faces can be asserted. The loop runs inside fn, so the
// pipes are drained after it returns.
func capture(t *testing.T, fn func() error) (string, string, error) {
	t.Helper()
	outR, outW, _ := os.Pipe()
	errR, errW, _ := os.Pipe()
	oldOut, oldErr := os.Stdout, os.Stderr
	os.Stdout, os.Stderr = outW, errW
	err := fn()
	os.Stdout, os.Stderr = oldOut, oldErr
	outW.Close()
	errW.Close()
	out, _ := io.ReadAll(outR)
	errText, _ := io.ReadAll(errR)
	return string(out), string(errText), err
}

// sseDeliverReply is the smallest Anthropic stream that closes a round:
// one usage-carrying reply whose only act is a valid delivery call.
func sseDeliverReply(payload string) string {
	ev := func(name, data string) string { return "event: " + name + "\ndata: " + data + "\n\n" }
	return ev("message_start", `{"message":{"usage":{"input_tokens":12,"output_tokens":1}}}`) +
		ev("content_block_start", `{"index":0,"content_block":{"type":"tool_use","id":"t1","name":"deliver"}}`) +
		ev("content_block_delta", `{"index":0,"delta":{"type":"input_json_delta","partial_json":`+jsonString(payload)+`}}`) +
		ev("content_block_stop", `{"index":0}`) +
		ev("message_delta", `{"usage":{"output_tokens":5}}`) +
		ev("message_stop", `{}`)
}

func jsonString(s string) string {
	b, _ := json.Marshal(s)
	return string(b)
}

// sseTextReply is the smallest Anthropic stream that settles a turn with
// prose and no tool call: one text block, its deltas, and the stop — the
// shape a prose-first seat's round ends on.
func sseTextReply(text string) string {
	ev := func(name, data string) string { return "event: " + name + "\ndata: " + data + "\n\n" }
	return ev("content_block_start", `{"index":0,"content_block":{"type":"text"}}`) +
		ev("content_block_delta", `{"index":0,"delta":{"type":"text_delta","text":`+jsonString(text)+`}}`) +
		ev("message_delta", `{"usage":{"output_tokens":5}}`) +
		ev("message_stop", `{}`)
}

// e2eHome points HOME at a fresh dir so config and the session store live
// inside the test; it returns that dir.
func e2eHome(t *testing.T) string {
	t.Helper()
	home := t.TempDir()
	t.Setenv("HOME", home)
	return home
}

func writeE2EConfig(t *testing.T, url string) {
	t.Helper()
	writeE2EProviderConfig(t, "anthropic", url)
}

// writeE2EProviderConfig writes the config file for one wire face.
func writeE2EProviderConfig(t *testing.T, face, url string) {
	t.Helper()
	home, _ := os.UserHomeDir()
	dir := filepath.Join(home, ".config", "hands")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	cfg := "provider:\n  type: " + face + "\n  url: " + url + "\n  key: k-test\n  model: m-test\n"
	if err := os.WriteFile(filepath.Join(dir, "config.yaml"), []byte(cfg), 0o600); err != nil {
		t.Fatal(err)
	}
}

// sseOpenAIDeliverReply is the smallest openai-face stream that closes a
// round: one complete deliver call, the finish, usage, and [DONE].
func sseOpenAIDeliverReply() string {
	ev := func(data string) string { return "data: " + data + "\n\n" }
	return ev(`{"choices":[{"delta":{"tool_calls":[{"index":0,"id":"t1","function":{"name":"deliver","arguments":"{\"summary\": \"done\"}"}}]}}]}`) +
		ev(`{"choices":[{"delta":{},"finish_reason":"tool_calls"}]}`) +
		ev(`{"usage":{"prompt_tokens":6,"completion_tokens":2}}`) +
		ev("[DONE]")
}

func storedSessions(t *testing.T) []session.SessionRow {
	t.Helper()
	home, _ := os.UserHomeDir()
	store, err := session.Open(filepath.Join(home, ".config", "hands", "hands.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer store.Close()
	rows, err := store.List(t.Context())
	if err != nil {
		t.Fatalf("list: %v", err)
	}
	return rows
}

// The CLI end-to-end: round and resume drive the same loop over the real
// wire face (against a local SSE server), the store keeps the rows, and
// export and sessions read them back (§5.2, D9).
func TestCLIEndToEnd(t *testing.T) {
	e2eHome(t)

	var hits atomic.Int32
	var mu sync.Mutex
	var secondBody string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		mu.Lock()
		if hits.Add(1) == 2 {
			secondBody = string(b)
		}
		mu.Unlock()
		w.Header().Set("Content-Type", "text/event-stream")
		io.WriteString(w, sseDeliverReply(`{"summary": "done"}`))
	}))
	defer srv.Close()
	writeE2EConfig(t, srv.URL)

	// round: text mode puts readable progress on stderr and the payload
	// alone on stdout.
	stdout, stderr, err := capture(t, func() error { return run([]string{"round", "build", "the", "thing"}) })
	if err != nil {
		t.Fatalf("hands round: %v\nstderr: %s", err, stderr)
	}
	var payload struct {
		Summary string `json:"summary"`
	}
	if err := json.Unmarshal([]byte(stdout), &payload); err != nil {
		t.Fatalf("stdout %q is not the delivery payload: %v", stdout, err)
	}
	if payload.Summary != "done" {
		t.Errorf("payload summary %q, want done", payload.Summary)
	}
	for _, want := range []string{"session ", "▸ deliver", "· tokens in 12"} {
		if !strings.Contains(stderr, want) {
			t.Errorf("stderr %q lacks %q", stderr, want)
		}
	}

	// The store holds the round; its token is the resume handle.
	rows := storedSessions(t)
	if len(rows) != 1 {
		t.Fatalf("%d sessions stored, want 1", len(rows))
	}
	id := rows[0].UUID

	// resume: a new round replays the stored conversation under a fresh
	// system prompt and appends the new turn.
	stdout, stderr, err = capture(t, func() error { return run([]string{"resume", id, "continue"}) })
	if err != nil {
		t.Fatalf("hands resume: %v\nstderr: %s", err, stderr)
	}
	if !strings.Contains(stdout, `"summary"`) {
		t.Errorf("resume stdout %q lost the payload", stdout)
	}
	mu.Lock()
	if !strings.Contains(secondBody, "continue") || !strings.Contains(secondBody, "build the thing") {
		t.Errorf("resume request %q lacks the replayed history and the new prompt", secondBody)
	}
	mu.Unlock()

	// export: the JSONL lens over the store rows.
	stdout, _, err = capture(t, func() error { return run([]string{"export", id}) })
	if err != nil {
		t.Fatalf("hands export: %v", err)
	}
	lines := strings.Split(strings.TrimSuffix(stdout, "\n"), "\n")
	if len(lines) < 6 {
		t.Fatalf("export wrote %d lines, want the session's rows", len(lines))
	}
	for i, line := range lines {
		var row struct {
			Seq  int64  `json:"seq"`
			Kind string `json:"kind"`
		}
		if err := json.Unmarshal([]byte(line), &row); err != nil {
			t.Fatalf("export line %d is not JSONL: %v", i, err)
		}
		if row.Seq != int64(i) {
			t.Errorf("export line %d has seq %d", i, row.Seq)
		}
	}

	// sessions: one line per session, newest first.
	stdout, _, err = capture(t, func() error { return run([]string{"sessions"}) })
	if err != nil {
		t.Fatalf("hands sessions: %v", err)
	}
	if !strings.Contains(stdout, id) || !strings.Contains(stdout, "msgs") {
		t.Errorf("sessions output %q lacks the token and count", stdout)
	}
}

// A resume of a token the store never saw fails before anything is sent.
func TestCLIResumeUnknownSessionFails(t *testing.T) {
	e2eHome(t)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Error("unknown session reached the wire")
	}))
	defer srv.Close()
	writeE2EConfig(t, srv.URL)

	_, _, err := capture(t, func() error { return run([]string{"resume", "no-such-token", "hi"}) })
	if err == nil || !errors.Is(err, session.ErrNoSession) {
		t.Fatalf("resume of an unknown token: err %v, want session.ErrNoSession", err)
	}
}

// config init writes the documented default and never overwrites it.
func TestCLIConfigInit(t *testing.T) {
	home := e2eHome(t)

	stdout, _, err := capture(t, func() error { return run([]string{"config", "init"}) })
	if err != nil {
		t.Fatalf("config init: %v", err)
	}
	if !strings.Contains(stdout, "config.yaml") {
		t.Errorf("init output %q does not name the file", stdout)
	}
	path := filepath.Join(home, ".config", "hands", "config.yaml")
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("config file: %v", err)
	}
	if !strings.Contains(string(raw), "provider:") || !strings.Contains(string(raw), "type: anthropic") {
		t.Errorf("written config %q lacks the provider block", raw)
	}
	if !strings.Contains(string(raw), "compact_frac: 0.95") {
		t.Errorf("written config %q lacks the compaction default (§5.2: on by default)", raw)
	}

	_, _, err = capture(t, func() error { return run([]string{"config", "init"}) })
	if err == nil || !strings.Contains(err.Error(), "already exists") {
		t.Fatalf("second init: err %v, want the overwrite refusal", err)
	}
}

// sessions on an empty store says so instead of printing nothing.
func TestCLISessionsEmptyStore(t *testing.T) {
	e2eHome(t)
	stdout, _, err := capture(t, func() error { return run([]string{"sessions"}) })
	if err != nil {
		t.Fatalf("sessions: %v", err)
	}
	if !strings.Contains(stdout, "no sessions yet") {
		t.Errorf("empty-store output %q", stdout)
	}
}

// export of an unknown token fails with the store's declared error.
func TestCLIExportUnknownSessionFails(t *testing.T) {
	e2eHome(t)
	_, _, err := capture(t, func() error { return run([]string{"export", "no-such-token"}) })
	if err == nil || !errors.Is(err, session.ErrNoSession) {
		t.Fatalf("export of an unknown token: err %v, want session.ErrNoSession", err)
	}
}

// The override fold (§4): CLI set-flags win over the config file, absent
// flags leave it untouched, and kwarg values ride as JSON when they parse —
// templates compare booleans, so enable_thinking=false must not land as
// "false". The openai-face rule for a mismatched wire is provider.New's.
func TestApplyOverrides(t *testing.T) {
	base := func() *config.Provider {
		tr := true
		return &config.Provider{
			Type:               "openai",
			ReasoningEffort:    "medium",
			EnableThinking:     &tr,
			ChatTemplateKwargs: map[string]any{"num_beams": 4},
		}
	}

	t.Run("set flags win over config", func(t *testing.T) {
		p := base()
		ov := roundOverrides{reasoningEffort: "high", enableThinking: "false"}
		if err := applyOverrides(p, ov); err != nil {
			t.Fatalf("applyOverrides: %v", err)
		}
		if p.ReasoningEffort != "high" {
			t.Errorf("reasoning_effort = %q, want the flag's high", p.ReasoningEffort)
		}
		if p.EnableThinking == nil || *p.EnableThinking {
			t.Errorf("enable_thinking = %v, want the flag's false", p.EnableThinking)
		}
	})

	t.Run("absent flags leave the config values", func(t *testing.T) {
		p := base()
		if err := applyOverrides(p, roundOverrides{}); err != nil {
			t.Fatalf("applyOverrides: %v", err)
		}
		if p.ReasoningEffort != "medium" {
			t.Errorf("reasoning_effort = %q, want the config's medium", p.ReasoningEffort)
		}
		if p.EnableThinking == nil || !*p.EnableThinking {
			t.Errorf("enable_thinking = %v, want the config's true", p.EnableThinking)
		}
		if got := p.ChatTemplateKwargs["num_beams"]; got != 4 {
			t.Errorf("num_beams = %#v, want the config's untouched 4", got)
		}
		if !reflect.DeepEqual(p.Sampler, config.Sampler{}) {
			t.Errorf("sampler = %+v, want the zero set with no --sampler flags", p.Sampler)
		}
	})

	t.Run("kwarg values decode as JSON when they parse", func(t *testing.T) {
		p := base()
		ov := roundOverrides{templateKwargs: kwargArgs{
			"enable_thinking=false", "num_beams=512", `stop=["END"]`, `sampling={"top_p":0.9}`, "label=plain",
		}}
		if err := applyOverrides(p, ov); err != nil {
			t.Fatalf("applyOverrides: %v", err)
		}
		if got := p.ChatTemplateKwargs["enable_thinking"]; got != false {
			t.Errorf("enable_thinking = %#v, want the boolean false", got)
		}
		if got := p.ChatTemplateKwargs["num_beams"]; got != float64(512) {
			t.Errorf("num_beams = %#v, want the JSON number", got)
		}
		if got := p.ChatTemplateKwargs["stop"]; !reflect.DeepEqual(got, []any{"END"}) {
			t.Errorf("stop = %#v, want the JSON array", got)
		}
		if got := p.ChatTemplateKwargs["sampling"]; !reflect.DeepEqual(got, map[string]any{"top_p": 0.9}) {
			t.Errorf("sampling = %#v, want the JSON object", got)
		}
		if got := p.ChatTemplateKwargs["label"]; got != "plain" {
			t.Errorf("label = %#v, want the bare string", got)
		}
	})

	t.Run("duplicate kwarg keys: last flag wins", func(t *testing.T) {
		p := base()
		ov := roundOverrides{templateKwargs: kwargArgs{"num_beams=1", "num_beams=9"}}
		if err := applyOverrides(p, ov); err != nil {
			t.Fatalf("applyOverrides: %v", err)
		}
		if got := p.ChatTemplateKwargs["num_beams"]; got != float64(9) {
			t.Errorf("num_beams = %#v, want the last flag's 9", got)
		}
	})

	t.Run("malformed kwargs are refused", func(t *testing.T) {
		for _, kv := range []string{"novalue", "=x"} {
			p := base()
			err := applyOverrides(p, roundOverrides{templateKwargs: kwargArgs{kv}})
			if err == nil || !strings.Contains(err.Error(), kv) {
				t.Errorf("kwarg %q: err %v, want a k=v refusal naming it", kv, err)
			}
		}
	})

	t.Run("an invalid enable-thinking value is refused", func(t *testing.T) {
		p := base()
		err := applyOverrides(p, roundOverrides{enableThinking: "maybe"})
		if err == nil || !strings.Contains(err.Error(), "must be true or false") {
			t.Errorf("enable-thinking maybe: err %v, want the true/false refusal", err)
		}
	})

	// The sampler knobs (§4, D1): the key set is closed and each key folds
	// into its own typed slot — a one-field want doubles as the misroute
	// guard, since any sibling slot set means the switch crossed wires.
	t.Run("sampler flags fold into the typed knobs", func(t *testing.T) {
		tests := []struct {
			flag string
			want config.Sampler
		}{
			{"temperature=0.7", config.Sampler{Temperature: f64(0.7)}},
			{"top_p=0.95", config.Sampler{TopP: f64(0.95)}},
			{"top_k=40", config.Sampler{TopK: i64(40)}},
			{"min_p=0.05", config.Sampler{MinP: f64(0.05)}},
			{"seed=42", config.Sampler{Seed: i64(42)}},
			{"frequency_penalty=0.5", config.Sampler{FrequencyPenalty: f64(0.5)}},
			{"presence_penalty=0.2", config.Sampler{PresencePenalty: f64(0.2)}},
			{"repetition_penalty=1.1", config.Sampler{RepetitionPenalty: f64(1.1)}},
			{"repetition_context_size=512", config.Sampler{RepetitionContextSize: i64(512)}},
			{"no_repeat_ngram_size=8", config.Sampler{NoRepeatNgramSize: i64(8)}},
			{"ngram_window=128", config.Sampler{NgramWindow: i64(128)}},
			{"xtc_probability=0.3", config.Sampler{XTCProbability: f64(0.3)}},
			{"xtc_threshold=0.1", config.Sampler{XTCThreshold: f64(0.1)}},
		}
		for _, tt := range tests {
			p := &config.Provider{Type: "openai"}
			if err := applyOverrides(p, roundOverrides{sampler: kwargArgs{tt.flag}}); err != nil {
				t.Fatalf("--sampler %s: %v", tt.flag, err)
			}
			if !reflect.DeepEqual(p.Sampler, tt.want) {
				t.Errorf("--sampler %s folded to %+v, want %+v", tt.flag, p.Sampler, tt.want)
			}
		}
	})

	t.Run("repeated sampler keys: last flag wins", func(t *testing.T) {
		p := &config.Provider{Type: "openai"}
		if err := applyOverrides(p, roundOverrides{sampler: kwargArgs{"temperature=1", "temperature=0.3"}}); err != nil {
			t.Fatalf("applyOverrides: %v", err)
		}
		if p.Sampler.Temperature == nil || *p.Sampler.Temperature != 0.3 {
			t.Errorf("temperature = %v, want the last flag's 0.3", p.Sampler.Temperature)
		}
	})

	// A knob set to an explicit zero is a set knob (§4): the pointer stays
	// non-nil so the request carries temperature=0, never the provider's
	// baked default.
	t.Run("an explicit zero stays set", func(t *testing.T) {
		p := &config.Provider{Type: "openai"}
		if err := applyOverrides(p, roundOverrides{sampler: kwargArgs{"temperature=0", "seed=0"}}); err != nil {
			t.Fatalf("applyOverrides: %v", err)
		}
		if p.Sampler.Temperature == nil || *p.Sampler.Temperature != 0 {
			t.Errorf("temperature = %v, want a set explicit zero", p.Sampler.Temperature)
		}
		if p.Sampler.Seed == nil || *p.Sampler.Seed != 0 {
			t.Errorf("seed = %v, want a set explicit zero", p.Sampler.Seed)
		}
	})

	// Malformed sampler args fail the launch (D2): an unknown key, a value
	// outside the knob's number type, and a non-finite float all name the
	// knob in the error.
	t.Run("malformed sampler args are refused", func(t *testing.T) {
		tests := []struct{ name, kv, want string }{
			{"unknown knob", "top_p_pool=1", `top_p_pool`},
			{"float knob given a non-number", "temperature=hot", "temperature"},
			{"int knob given a non-integer", "seed=42.5", "seed"},
			{"NaN", "temperature=NaN", "temperature"},
			{"Inf", "temperature=-Inf", "temperature"},
			{"missing value", "temperature", "temperature"},
			{"empty key", "=0.7", "=0.7"},
		}
		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				p := &config.Provider{Type: "openai"}
				err := applyOverrides(p, roundOverrides{sampler: kwargArgs{tt.kv}})
				if err == nil || !strings.Contains(err.Error(), tt.want) {
					t.Errorf("--sampler %s: err %v, want a launch refusal naming %q", tt.kv, err, tt.want)
				}
			})
		}
	})
}

func f64(v float64) *float64 { return &v }

func i64(v int) *int { return &v }

// The sampler knobs ride from the round flags through the fold into the
// openai request body (§4, D1): the recorded wire request carries the set
// knobs under the serving stack's own names, and the round completes.
func TestCLIRoundSamplerKnobsReachTheWire(t *testing.T) {
	e2eHome(t)
	var mu sync.Mutex
	var body string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		mu.Lock()
		body = string(b)
		mu.Unlock()
		w.Header().Set("Content-Type", "text/event-stream")
		io.WriteString(w, sseOpenAIDeliverReply())
	}))
	defer srv.Close()
	writeE2EProviderConfig(t, "openai", srv.URL)

	stdout, stderr, err := capture(t, func() error {
		return run([]string{"round", "--sampler", "temperature=0.7", "--sampler", "top_k=40", "--sampler", "seed=42", "build", "the", "thing"})
	})
	if err != nil {
		t.Fatalf("hands round: %v\nstderr: %s", err, stderr)
	}
	if !strings.Contains(stdout, `"summary"`) {
		t.Errorf("stdout %q lost the delivery payload", stdout)
	}
	mu.Lock()
	defer mu.Unlock()
	var req map[string]any
	if err := json.Unmarshal([]byte(body), &req); err != nil {
		t.Fatalf("request body is not JSON: %v\n%s", err, body)
	}
	for key, want := range map[string]any{"temperature": 0.7, "top_k": float64(40), "seed": float64(42)} {
		if got := req[key]; got != want {
			t.Errorf("request %s = %#v, want %v", key, got, want)
		}
	}
}

// A sampler flag on the anthropic face refuses to start (§4): the launch
// fails where every path meets — provider.New — before anything reaches
// the wire.
func TestCLIRoundSamplerOnAnthropicRefuses(t *testing.T) {
	e2eHome(t)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Error("a sampler-flagged anthropic round reached the wire")
	}))
	defer srv.Close()
	writeE2EConfig(t, srv.URL)

	_, _, err := capture(t, func() error {
		return run([]string{"round", "--sampler", "temperature=0.7", "build", "the", "thing"})
	})
	if err == nil || !strings.Contains(err.Error(), "openai-face") {
		t.Fatalf("sampler flag on the anthropic face: err %v, want the openai-face refusal", err)
	}
}

// The pinned caller contract: --skip-tool-check is a defined flag on the
// round argv — resume shares the set — so a caller appending it parses
// and runs wired. This script delivers, so it pins argv acceptance on
// both verbs plus the flag being inert for tool-calling rounds; the
// call-free behavior it names is pinned end-to-end by
// TestCLIRoundSkipToolCheckProseTerminals below.
func TestCLIRoundSkipToolCheckAccepted(t *testing.T) {
	e2eHome(t)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		io.WriteString(w, sseDeliverReply(`{"summary": "done"}`))
	}))
	defer srv.Close()
	writeE2EConfig(t, srv.URL)

	stdout, stderr, err := capture(t, func() error {
		return run([]string{"round", "--skip-tool-check", "build", "the", "thing"})
	})
	if err != nil {
		t.Fatalf("hands round --skip-tool-check: %v\nstderr: %s", err, stderr)
	}
	if !strings.Contains(stdout, `"summary"`) {
		t.Errorf("round stdout %q lost the delivery payload", stdout)
	}

	rows := storedSessions(t)
	if len(rows) != 1 {
		t.Fatalf("%d sessions stored, want 1", len(rows))
	}

	stdout, stderr, err = capture(t, func() error {
		return run([]string{"resume", rows[0].UUID, "--skip-tool-check", "continue"})
	})
	if err != nil {
		t.Fatalf("hands resume --skip-tool-check: %v\nstderr: %s", err, stderr)
	}
	if !strings.Contains(stdout, `"summary"`) {
		t.Errorf("resume stdout %q lost the delivery payload", stdout)
	}
}

// The flag rides the argv through cmdRound into the loop (§4, §2.6): a
// round run with --skip-tool-check ends on its first call-free turn —
// failed, class no-delivery, naming the flag, exit 1 via the viewer —
// and its store rows stay clean of the tolerance's nudge. The same leg
// runs again through resume over the failed round's session, so the
// wired field is witnessed on both verbs that share cmdRound. The
// default round without the flag still earns the reminder instead (the
// neighbor assertion keeps the pair honest).
func TestCLIRoundSkipToolCheckProseTerminals(t *testing.T) {
	e2eHome(t)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		io.WriteString(w, sseTextReply("the answer, in prose"))
	}))
	defer srv.Close()
	writeE2EConfig(t, srv.URL)

	_, stderr, err := capture(t, func() error {
		return run([]string{"round", "--skip-tool-check", "answer in prose"})
	})
	if err == nil {
		t.Fatal("a flagged prose round exited clean, want the declared failure")
	}
	// loop.Run's error rides the reason verbatim (hands: <reason>: …); the
	// class no-delivery rides the failed event and is pinned in the loop
	// tests.
	for _, want := range []string{"prose-terminal", "skip-tool-check"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("failure %q does not name %q", err.Error(), want)
		}
	}
	if strings.Contains(stderr, "made no tool call") {
		t.Errorf("stderr %q echoed the nudge a flagged round must never produce", stderr)
	}

	rows := storedSessions(t)
	if len(rows) != 1 {
		t.Fatalf("%d sessions stored, want 1", len(rows))
	}
	stdout, _, err := capture(t, func() error { return run([]string{"export", rows[0].UUID}) })
	if err != nil {
		t.Fatalf("hands export: %v", err)
	}
	if !strings.Contains(stdout, "the answer, in prose") {
		t.Errorf("export %q lost the stranded prose — it crossed as text and must persist", stdout)
	}
	if strings.Contains(stdout, "made no tool call") {
		t.Errorf("export %q carries the nudge row a flagged round must never record", stdout)
	}

	// The same leg through resume — the other verb sharing cmdRound: the
	// failed round's session (no dangling calls, so no repair rows)
	// resumes with the flag and prose-terminals on its own first
	// call-free turn, leaving the nudge out of the rows again.
	stdout, _, err = capture(t, func() error {
		return run([]string{"resume", rows[0].UUID, "--skip-tool-check", "go on, in prose"})
	})
	if err == nil {
		t.Fatal("a flagged prose resume exited clean, want the declared failure")
	}
	for _, want := range []string{"prose-terminal", "skip-tool-check"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("resume failure %q does not name %q", err.Error(), want)
		}
	}
	stdout, _, err = capture(t, func() error { return run([]string{"export", rows[0].UUID}) })
	if err != nil {
		t.Fatalf("hands export: %v", err)
	}
	if strings.Contains(stdout, "made no tool call") {
		t.Errorf("post-resume export %q carries the nudge row a flagged resume must never record", stdout)
	}

	// The unflagged neighbor: the same wire, no flag — the tolerance's
	// reminder is recorded instead, before the round hits its wire script
	// end (this server answers every turn with prose).
	e2eHome(t)
	srv2 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		io.WriteString(w, sseTextReply("prose again"))
	}))
	defer srv2.Close()
	writeE2EConfig(t, srv2.URL)

	_, _, err = capture(t, func() error { return run([]string{"round", "answer in prose"}) })
	if err == nil || !strings.Contains(err.Error(), "no tool call in 2 consecutive turns") {
		t.Fatalf("unflagged round: err %v, want the tolerance's 2-strike terminal", err)
	}
	neighRows := storedSessions(t)
	if len(neighRows) != 1 {
		t.Fatalf("neighbor run stored %d sessions, want 1 (the fresh e2eHome discarded the first)", len(neighRows))
	}
	stdout, _, err = capture(t, func() error { return run([]string{"export", neighRows[0].UUID}) })
	if err != nil {
		t.Fatalf("hands export: %v", err)
	}
	if !strings.Contains(stdout, "made no tool call") {
		t.Errorf("unflagged export %q lacks the tolerance reminder row", stdout)
	}
}
