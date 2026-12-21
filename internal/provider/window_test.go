package provider

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

	"github.com/daedalus-garage/hands/internal/config"
	"github.com/daedalus-garage/hands/protocol"
)

// Window exposes the loop's preflight inputs (§2.4): the context window
// and the configured output ceiling, each defaulted when config left it
// unset — a preflight without a window would refuse nothing.
func TestWindowDefaults(t *testing.T) {
	tests := []struct {
		name       string
		cfg        config.Provider
		wantWindow int64
		wantMaxOut int64
	}{
		{"zero config takes the declared defaults", config.Provider{}, 200_000, 16384},
		{"configured values pass through", config.Provider{ContextTokens: 128_000, MaxOutputTokens: 4096}, 128_000, 4096},
		{"negative window still defaults", config.Provider{ContextTokens: -1}, 200_000, 16384},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			w := wire{cfg: tt.cfg}
			window, maxOut := w.Window()
			if window != tt.wantWindow {
				t.Errorf("window = %d, want %d", window, tt.wantWindow)
			}
			if maxOut != tt.wantMaxOut {
				t.Errorf("maxOutput = %d, want %d", maxOut, tt.wantMaxOut)
			}
		})
	}
}

// A CallOption clamps the request's output ceiling without touching the
// provider's config, on each wire's own parameter (§2.4).
func TestWithMaxOutputClampsRequest(t *testing.T) {
	tests := []struct {
		name     string
		cfg      config.Provider
		stopBody string
		field    string
	}{
		{"anthropic max_tokens", anthropicCfg(nil), sseEvent("message_stop", `{}`), "max_tokens"},
		{"openai max_completion_tokens", openaiCfg(nil),
			"data: {\"choices\":[{\"delta\":{},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n", "max_completion_tokens"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var mu sync.Mutex
			var bodies []map[string]any
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				b, _ := io.ReadAll(r.Body)
				var m map[string]any
				_ = json.Unmarshal(b, &m)
				mu.Lock()
				bodies = append(bodies, m)
				mu.Unlock()
				w.Header().Set("Content-Type", "text/event-stream")
				io.WriteString(w, tt.stopBody)
			}))
			defer srv.Close()

			p, err := New(tt.cfg, nil)
			if err != nil {
				t.Fatalf("New: %v", err)
			}
			setURL(t, p, srv.URL)
			conv := []protocol.Message{{Kind: protocol.MessageUser, Text: "hi"}}

			ch, err := p.Stream(context.Background(), conv, nil, "", WithMaxOutput(512))
			if err != nil {
				t.Fatalf("Stream with clamp: %v", err)
			}
			collect(t, ch)
			ch, err = p.Stream(context.Background(), conv, nil, "")
			if err != nil {
				t.Fatalf("Stream without clamp: %v", err)
			}
			collect(t, ch)

			mu.Lock()
			defer mu.Unlock()
			if len(bodies) != 2 {
				t.Fatalf("%d requests reached the server, want 2", len(bodies))
			}
			if got := bodies[0][tt.field]; got != float64(512) {
				t.Errorf("clamped %s = %v, want 512", tt.field, got)
			}
			if got := bodies[1][tt.field]; got != float64(16384) {
				t.Errorf("unclamped %s = %v, want the configured default 16384", tt.field, got)
			}
		})
	}
}

// A base URL that already spells the endpoint's tail is used verbatim —
// a fully-spelled endpoint URL means exactly that, not a prefix to append
// to (§4). Otherwise each face follows its own convention: the openai
// face follows the OpenAI SDK — the base carries the version root and
// hands appends only /chat/completions (version roots in the wild are
// multi-segment, e.g. Z.AI's /api/coding/paas/v4, or compatibility-named,
// e.g. Cohere's /compatibility/v1) — while the anthropic face keeps its
// bare-origin convention and appends /v1/messages.
func TestEndpointVerbatimTail(t *testing.T) {
	tests := []struct {
		name string
		base string
		path string
		want string
	}{
		{"default when unset", "", "/v1/messages", "https://default.example/v1/messages"},
		{"plain base gets the path", "https://gw.example", "/v1/messages", "https://gw.example/v1/messages"},
		{"version-root base gets the method path", "https://gw.example/v1", "/chat/completions", "https://gw.example/v1/chat/completions"},
		{"z.ai multi-segment version root gets the method path", "https://api.z.ai/api/coding/paas/v4", "/chat/completions", "https://api.z.ai/api/coding/paas/v4/chat/completions"},
		{"cohere compatibility version root gets the method path", "https://api.cohere.com/compatibility/v1", "/chat/completions", "https://api.cohere.com/compatibility/v1/chat/completions"},
		{"fully spelled openai endpoint verbatim", "https://gw.example/v4/chat/completions", "/chat/completions", "https://gw.example/v4/chat/completions"},
		{"fully spelled endpoint with trailing slash", "https://gw.example/v4/chat/completions/", "/chat/completions", "https://gw.example/v4/chat/completions"},
		{"fully spelled anthropic endpoint verbatim", "https://gw.example/v1/messages", "/v1/messages", "https://gw.example/v1/messages"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := endpoint(tt.base, "https://default.example", tt.path); got != tt.want {
				t.Errorf("endpoint(%q, _, %q) = %q, want %q", tt.base, tt.path, got, tt.want)
			}
		})
	}
}

func TestWireTail(t *testing.T) {
	tests := map[string]string{
		"/chat/completions":    "/completions",
		"/v1/chat/completions": "/chat/completions",
		"/v1/messages":         "/messages",
		"/messages":            "",
	}
	for path, want := range tests {
		if got := wireTail(path); got != want {
			t.Errorf("wireTail(%q) = %q, want %q", path, got, want)
		}
	}
}

// New resolves each face's configured URL per its face's convention (§4):
// on the openai face the OpenAI SDK convention rules — a version-root base
// gets only /chat/completions appended (no version rescue: a bare-origin
// base dials the origin root and must be re-spelled, the documented
// breaking change) and a fully-spelled endpoint is kept verbatim; the
// anthropic face keeps its bare-origin convention, a fully-spelled
// endpoint verbatim.
func TestNewKeepsVerbatimEndpoint(t *testing.T) {
	tests := []struct {
		name string
		typ  string
		url  string
		want string
	}{
		{"openai version-root base gets the method path", "openai", "https://gw.example/v4", "https://gw.example/v4/chat/completions"},
		{"openai z.ai multi-segment version root", "openai", "https://api.z.ai/api/coding/paas/v4", "https://api.z.ai/api/coding/paas/v4/chat/completions"},
		{"openai cohere compatibility version root", "openai", "https://api.cohere.com/compatibility/v1", "https://api.cohere.com/compatibility/v1/chat/completions"},
		{"openai bare origin is not rescued — re-spell the version root", "openai", "https://api.openai.com", "https://api.openai.com/chat/completions"},
		{"openai fully-spelled endpoint verbatim", "openai", "https://gw.example/v4/chat/completions", "https://gw.example/v4/chat/completions"},
		{"anthropic fully-spelled endpoint verbatim", "anthropic", "https://gw.example/v1/messages", "https://gw.example/v1/messages"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			p, err := New(config.Provider{Type: tt.typ, Model: "m", URL: tt.url}, nil)
			if err != nil {
				t.Fatalf("New %s: %v", tt.typ, err)
			}
			var got string
			switch w := p.(type) {
			case *openaiWire:
				got = w.url
			case *anthropicWire:
				got = w.url
			}
			if got != tt.want {
				t.Errorf("%s url %q, want %q", tt.typ, got, tt.want)
			}
		})
	}
}

// A mid-stream read failure's cause rides the wrap, so a closing window's
// expiry stays classifiable by errors.Is instead of dissolving into the
// message text (§3.4).
func TestStreamErrCarriesCause(t *testing.T) {
	cause := io.ErrUnexpectedEOF
	got := streamErr(cause)
	if !errors.Is(got, cause) {
		t.Fatalf("streamErr(%v) does not wrap its cause", cause)
	}
	assertClass(t, got, protocol.ErrRetriable)
	var we *WireError
	if !errors.As(got, &we) || we.Err == nil {
		t.Fatalf("streamErr(%v) lost the WireError form or its cause", cause)
	}
}
