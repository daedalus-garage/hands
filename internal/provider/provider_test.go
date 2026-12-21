package provider

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/daedalus-garage/hands/internal/config"
	"github.com/daedalus-garage/hands/protocol"
)

// New validates the knobs it re-checks per request (§4): a model and a
// known type are required, with no silent default.
func TestNewValidation(t *testing.T) {
	tests := []struct {
		name string
		cfg  config.Provider
		want string
	}{
		{"model required", config.Provider{Type: "anthropic"}, "model is required"},
		{"type required", config.Provider{Model: "m"}, "type is required"},
		{"type must be a known wire", config.Provider{Model: "m", Type: "gemini"}, "unknown type"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := New(tt.cfg, nil)
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("New(%+v): err %v, want it to mention %q", tt.cfg, err, tt.want)
			}
		})
	}
}

// Each wire face targets its provider's endpoint: the documented default
// when no URL is set, the caller's base (trailing slash trimmed) otherwise.
// The openai default itself carries the version root — the SDK-convention
// fallback is https://api.openai.com/v1 + /chat/completions — while the
// anthropic face keeps its bare-origin default + /v1/messages append.
func TestNewEndpointDefaults(t *testing.T) {
	p, err := New(config.Provider{Type: "anthropic", Model: "m"}, nil)
	if err != nil {
		t.Fatalf("New anthropic: %v", err)
	}
	if got := p.(*anthropicWire).url; got != "https://api.anthropic.com/v1/messages" {
		t.Errorf("anthropic default url %q", got)
	}

	p, err = New(config.Provider{Type: "openai", Model: "m"}, nil)
	if err != nil {
		t.Fatalf("New openai: %v", err)
	}
	if got := p.(*openaiWire).url; got != "https://api.openai.com/v1/chat/completions" {
		t.Errorf("openai default url %q", got)
	}

	p, err = New(config.Provider{Type: "anthropic", Model: "m", URL: "http://proxy.local/"}, nil)
	if err != nil {
		t.Fatalf("New custom: %v", err)
	}
	if got := p.(*anthropicWire).url; got != "http://proxy.local/v1/messages" {
		t.Errorf("custom url %q, want trimmed base + wire path", got)
	}
}

// headerMs is a pointer helper for header_timeout_ms literals: the knob
// is unset-aware (nil = default, explicit 0 = unlimited), so tests need
// set pointers.
func headerMs(v int64) *int64 { return &v }

// The wire's clocks resolve per R11: timeout_ms is the body idle verbatim
// — unset (or negative) means unlimited, the token wait the loop's
// stream-silence watchdog owns — and header_timeout_ms is the header-phase
// clock: unset rides the 300s default, a positive value verbatim, and an
// explicit <= 0 drops the bound (the unlimited posture reaches the header
// wait). No whole-request client timeout survives (R3).
func TestNewResolvesClocks(t *testing.T) {
	p, err := New(config.Provider{Type: "anthropic", Model: "m"}, nil)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	w := p.(*anthropicWire)
	if w.idle != 0 {
		t.Errorf("body idle %s with timeout_ms unset, want unlimited (<= 0)", w.idle)
	}
	// The unset-config default is the stamped cold-load posture (issue
	// cold-load): 300s, pinned here as a literal — a symbolic comparison
	// against defaultHeaderTimeout would pass even if the constant
	// reverted to the old 30s wall that killed every attempt of a cold
	// model load. The resolved value feeds both faces of the header
	// phase: the transport field asserted below and the attempt clock
	// sendAttempt arms (AfterFunc on wire.header, armed only when > 0 —
	// TestHeaderClockBoundsHeaderWait proves the arming reads this
	// field), so asserting the value here covers both wirings without
	// wall-clocking a minutes-long header stall.
	const wantHeaderDefault = 300 * time.Second
	if defaultHeaderTimeout != wantHeaderDefault {
		t.Errorf("defaultHeaderTimeout = %s, want the stamped %s cold-load default", defaultHeaderTimeout, wantHeaderDefault)
	}
	if w.header != wantHeaderDefault {
		t.Errorf("header clock %s with header_timeout_ms unset, want the %s default", w.header, wantHeaderDefault)
	}
	if w.client.Timeout != 0 {
		t.Errorf("client timeout %s, want none — a whole-request ceiling kills long streams (R3)", w.client.Timeout)
	}
	tr, ok := w.client.Transport.(*http.Transport)
	if !ok {
		t.Fatalf("transport is %T, want *http.Transport", w.client.Transport)
	}
	if tr.ResponseHeaderTimeout != wantHeaderDefault {
		t.Errorf("header timeout %s, want the resolved %s default", tr.ResponseHeaderTimeout, wantHeaderDefault)
	}

	// The resolved header clock feeds all three arms: the transport field
	// above, the attempt clock in do (AfterFunc armed only when > 0), and
	// the non-streaming drains — each reads wire.header.
	for _, tt := range []struct {
		name string
		ms   int64
		want time.Duration
	}{
		{"positive rides verbatim", 60000, 60 * time.Second},
		{"explicit zero is unlimited", 0, 0},
		{"negative clamps to unlimited", -7, 0},
	} {
		t.Run(tt.name, func(t *testing.T) {
			p, err := New(config.Provider{Type: "anthropic", Model: "m", HeaderTimeoutMS: headerMs(tt.ms)}, nil)
			if err != nil {
				t.Fatalf("New: %v", err)
			}
			w := p.(*anthropicWire)
			if w.header != tt.want {
				t.Errorf("header clock %s from header_timeout_ms %d, want %s", w.header, tt.ms, tt.want)
			}
			tr, ok := w.client.Transport.(*http.Transport)
			if !ok {
				t.Fatalf("transport is %T, want *http.Transport", w.client.Transport)
			}
			if tr.ResponseHeaderTimeout != tt.want {
				t.Errorf("ResponseHeaderTimeout %s from header_timeout_ms %d, want %s (0 = none)", tr.ResponseHeaderTimeout, tt.ms, tt.want)
			}
		})
	}

	p, err = New(config.Provider{Type: "openai", Model: "m", TimeoutMS: 250}, nil)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if got := p.(*openaiWire).idle; got != 250*time.Millisecond {
		t.Errorf("body idle %s, want the configured 250ms verbatim", got)
	}
	p, err = New(config.Provider{Type: "openai", Model: "m", TimeoutMS: -5}, nil)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if got := p.(*openaiWire).idle; got > 0 {
		t.Errorf("body idle %s with a negative timeout_ms, want unlimited", got)
	}

	zero := wire{cfg: config.Provider{}}
	if got := zero.maxOutput(); got != 16384 {
		t.Errorf("maxOutput() zero config = %d, want the 16384 default", got)
	}
	capped := wire{cfg: config.Provider{MaxOutputTokens: 2048}}
	if got := capped.maxOutput(); got != 2048 {
		t.Errorf("maxOutput() = %d, want 2048", got)
	}
}

// The one-wire-knob rule for the thinking fields (§4): set on the
// anthropic face they refuse to build a wire; the openai face takes them.
func TestNewRefusesOpenAIFaceKnobsOnAnthropic(t *testing.T) {
	f := false
	tests := []struct {
		name string
		mut  func(*config.Provider)
	}{
		{"reasoning_effort", func(c *config.Provider) { c.ReasoningEffort = "high" }},
		{"enable_thinking", func(c *config.Provider) { c.EnableThinking = &f }},
		{"chat_template_kwargs", func(c *config.Provider) { c.ChatTemplateKwargs = map[string]any{"k": "v"} }},
		{"sampler knobs", func(c *config.Provider) { v := 0.7; c.Sampler = config.Sampler{Temperature: &v} }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := New(anthropicCfg(tt.mut), nil)
			if err == nil || !strings.Contains(err.Error(), "openai-face") {
				t.Fatalf("New(anthropic + %s): err %v, want the openai-face refusal", tt.name, err)
			}
			if _, err := New(openaiCfg(tt.mut), nil); err != nil {
				t.Fatalf("New(openai + %s): %v, want the knobs accepted", tt.name, err)
			}
		})
	}
}

// Stream's preconditions reject before any request leaves: an empty
// conversation, or a forced tool that was never offered.
func TestStreamPreconditions(t *testing.T) {
	var hits int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&hits, 1)
		w.Header().Set("Content-Type", "text/event-stream")
		io.WriteString(w, sseEvent("message_stop", `{}`))
	}))
	defer srv.Close()

	p, err := New(anthropicCfg(nil), nil)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	setURL(t, p, srv.URL)

	conv := []protocol.Message{{Kind: protocol.MessageUser, Text: "hi"}}
	tools := []Tool{{Name: "deliver"}}

	if _, err := p.Stream(context.Background(), nil, tools, ""); err == nil {
		t.Error("empty conversation accepted, want an error")
	}
	if _, err := p.Stream(context.Background(), conv, tools, "absent"); err == nil {
		t.Error("forced tool outside the offered set accepted, want an error")
	}
	if got := atomic.LoadInt32(&hits); got != 0 {
		t.Fatalf("precondition failures hit the server %d times, want 0", got)
	}

	ch, err := p.Stream(context.Background(), conv, tools, "deliver")
	if err != nil {
		t.Fatalf("Stream with a valid force: %v", err)
	}
	collect(t, ch)
	if got := atomic.LoadInt32(&hits); got != 1 {
		t.Fatalf("server hits after a valid Stream: %d, want 1", got)
	}
}

// A retriable transport failure retries: the first connection dies, the
// second attempt completes the round (§2.1).
func TestRetryRecoversFromTransportError(t *testing.T) {
	var hits int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if atomic.AddInt32(&hits, 1) == 1 {
			conn, _, err := w.(http.Hijacker).Hijack()
			if err != nil {
				t.Errorf("hijack: %v", err)
				return
			}
			conn.Close() // kill the connection mid-request
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		io.WriteString(w, sseEvent("message_stop", `{}`))
	}))
	defer srv.Close()

	p, err := New(anthropicCfg(nil), nil)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	setURL(t, p, srv.URL)

	ch, err := p.Stream(context.Background(), []protocol.Message{{Kind: protocol.MessageUser, Text: "hi"}}, nil, "")
	if err != nil {
		t.Fatalf("Stream after a killed first attempt: %v", err)
	}
	collect(t, ch)
	if got := atomic.LoadInt32(&hits); got != 2 {
		t.Fatalf("hits %d, want 2 (one failed attempt, one recovery)", got)
	}
}

// Retries are bounded at 4 attempts, and the last retriable failure —
// with its stated Retry-After — is what surfaces (§2.1).
func TestRetryExhaustionIsBounded(t *testing.T) {
	var hits int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&hits, 1)
		w.Header().Set("Retry-After", "1")
		w.WriteHeader(http.StatusTooManyRequests)
		io.WriteString(w, `{"error":{"type":"rate_limit_error","message":"slow down"}}`)
	}))
	defer srv.Close()

	p, err := New(anthropicCfg(nil), nil)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	setURL(t, p, srv.URL)

	_, err = p.Stream(context.Background(), []protocol.Message{{Kind: protocol.MessageUser, Text: "hi"}}, nil, "")
	if err == nil {
		t.Fatal("Stream succeeded against a wire that always rate-limits")
	}
	if got := atomic.LoadInt32(&hits); got != 4 {
		t.Fatalf("hits %d, want exactly 4 attempts", got)
	}
	assertClass(t, err, protocol.ErrRetriable)
	var we *WireError
	if !errors.As(err, &we) {
		t.Fatalf("error %v is not a *WireError", err)
	}
	if we.Status != 429 || we.Kind != "rate_limit_error" || we.After != time.Second {
		t.Fatalf("failure detail: status %d kind %q after %s, want 429/rate_limit_error/1s", we.Status, we.Kind, we.After)
	}
}

// A terminal status fails at once — no retries on a request the provider
// will answer the same way every time — with its class decided by status
// or body type (§2.1).
func TestTerminalStatusesFailAtOnce(t *testing.T) {
	tests := []struct {
		name    string
		status  int
		body    string
		want    error
		wantStr string
	}{
		{"oversized prompt by status", http.StatusRequestEntityTooLarge, `too large`, protocol.ErrContextWindow, ""},
		{"billing by status", http.StatusPaymentRequired, `pay up`, protocol.ErrAPIExhausted, ""},
		{"bad request classified by body type", http.StatusBadRequest,
			`{"error":{"type":"invalid_request_error","message":"bad role order"}}`,
			protocol.ErrTerminal, "invalid_request_error"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var hits int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				atomic.AddInt32(&hits, 1)
				w.WriteHeader(tt.status)
				io.WriteString(w, tt.body)
			}))
			defer srv.Close()

			p, err := New(anthropicCfg(nil), nil)
			if err != nil {
				t.Fatalf("New: %v", err)
			}
			setURL(t, p, srv.URL)

			_, err = p.Stream(context.Background(), []protocol.Message{{Kind: protocol.MessageUser, Text: "hi"}}, nil, "")
			if err == nil {
				t.Fatalf("status %d accepted", tt.status)
			}
			assertClass(t, err, tt.want)
			var we *WireError
			if !errors.As(err, &we) || we.Status != tt.status {
				t.Fatalf("failure %v does not carry status %d", err, tt.status)
			}
			if tt.wantStr != "" && we.Kind != tt.wantStr {
				t.Errorf("kind %q, want %q from the body", we.Kind, tt.wantStr)
			}
			if got := atomic.LoadInt32(&hits); got != 1 {
				t.Errorf("hits %d, want exactly 1 (no retries)", got)
			}
		})
	}
}

// A stated Retry-After is honored up to the ceiling, and canceling during
// that wait ends promptly as a terminal error carrying the cancellation —
// a dead caller cannot hang out a 60-second wait (§2.1, §2.8).
func TestRetryWaitHonorsCancel(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Retry-After", "60")
		w.WriteHeader(http.StatusTooManyRequests)
		io.WriteString(w, `{"error":{"type":"rate_limit_error","message":"come back later"}}`)
	}))
	defer srv.Close()

	p, err := New(anthropicCfg(nil), nil)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	setURL(t, p, srv.URL)

	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		time.Sleep(100 * time.Millisecond)
		cancel()
	}()
	start := time.Now()
	_, err = p.Stream(ctx, []protocol.Message{{Kind: protocol.MessageUser, Text: "hi"}}, nil, "")
	if err == nil {
		t.Fatal("Stream returned after cancellation with no error")
	}
	if elapsed := time.Since(start); elapsed > 5*time.Second {
		t.Fatalf("cancellation took %s to surface, want promptly", elapsed)
	}
	assertClass(t, err, protocol.ErrTerminal)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("error %v does not carry context.Canceled", err)
	}
}
