package provider

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/daedalus-garage/hands/internal/config"
	"github.com/daedalus-garage/hands/protocol"
)

// The timeout bounds the wait for response headers, never the streamed
// exchange (R3): a generation streaming steadily well past timeout_ms —
// slow tokens, a reasoning model — completes on the one send instead of
// dying mid-stream into a double-billed re-send.
func TestStreamOutlivesHeaderTimeout(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		fl := w.(http.Flusher)
		io.WriteString(w, sseEvent("message_start", `{"message":{}}`))
		io.WriteString(w, sseEvent("content_block_start", `{"index":0,"content_block":{"type":"text"}}`))
		fl.Flush()
		for i := 0; i < 15; i++ { // ~750ms of steady liveness, far past the 200ms ceiling
			time.Sleep(50 * time.Millisecond)
			io.WriteString(w, sseEvent("content_block_delta", `{"index":0,"delta":{"type":"text_delta","text":"x"}}`))
			fl.Flush()
		}
		io.WriteString(w, sseEvent("content_block_stop", `{"index":0}`))
		io.WriteString(w, sseEvent("message_delta", `{"usage":{"output_tokens":15}}`))
		io.WriteString(w, sseEvent("message_stop", `{}`))
	}))
	defer srv.Close()

	p, err := New(anthropicCfg(func(c *config.Provider) { c.TimeoutMS = 200 }), nil)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	setURL(t, p, srv.URL)

	ch, err := p.Stream(context.Background(), []protocol.Message{{Kind: protocol.MessageUser, Text: "hi"}}, nil, "")
	if err != nil {
		t.Fatalf("Stream: %v", err)
	}
	evs := collect(t, ch)
	for _, ev := range evs {
		if ev.Kind == WireFail {
			t.Fatalf("steady stream died past the header timeout: %v", ev.Err)
		}
	}
	if len(evs) == 0 || evs[len(evs)-1].Kind != WireUsage {
		t.Fatalf("stream ended with %v, want it run through to the trailing usage", evs)
	}
}

// A stream gone silent trips the idle ceiling (R3): the read unblocks as
// an ordinary retriable stream failure the loop can re-send (§3.4) —
// never a caller kill, and the caller's context is left untouched.
func TestIdleStreamSurfacesRetriable(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		io.WriteString(w, sseEvent("message_start", `{"message":{}}`))
		io.WriteString(w, sseEvent("content_block_start", `{"index":0,"content_block":{"type":"text"}}`))
		io.WriteString(w, sseEvent("content_block_delta", `{"index":0,"delta":{"type":"text_delta","text":"hi"}}`))
		w.(http.Flusher).Flush()
		<-r.Context().Done() // silent from here; the idle trip closes the connection
	}))
	defer srv.Close()

	p, err := New(anthropicCfg(func(c *config.Provider) { c.TimeoutMS = 200 }), nil)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	setURL(t, p, srv.URL)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ch, err := p.Stream(ctx, []protocol.Message{{Kind: protocol.MessageUser, Text: "hi"}}, nil, "")
	if err != nil {
		t.Fatalf("Stream: %v", err)
	}
	evs := collect(t, ch) // a hang here is the bug: the idle ceiling must trip
	var fails []*WireError
	for _, ev := range evs {
		if ev.Kind != WireFail {
			continue
		}
		var we *WireError
		if !errors.As(ev.Err, &we) {
			t.Fatalf("idle failure %v is not a *WireError", ev.Err)
		}
		fails = append(fails, we)
	}
	if len(fails) != 1 {
		t.Fatalf("stream produced %d failures (%v), want exactly one", len(fails), evs)
	}
	assertClass(t, fails[0], protocol.ErrRetriable)
	if fails[0].Kind != "stream" {
		t.Fatalf("failure kind %q, want the retriable stream class", fails[0].Kind)
	}
	if ctx.Err() != nil {
		t.Fatal("the idle trip canceled the caller's context — only the request context may die (R3)")
	}
}

// The idle ceiling is wired per wire face; the OpenAI face answers a
// silent stream with the same retriable failure and an untouched caller
// context.
func TestIdleStreamSurfacesRetriableOpenAI(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		io.WriteString(w, `data: {"choices":[{"delta":{"role":"assistant","content":"hi"}}]}`+"\n\n")
		w.(http.Flusher).Flush()
		<-r.Context().Done() // silent from here; the idle trip closes the connection
	}))
	defer srv.Close()

	p, err := New(openaiCfg(func(c *config.Provider) { c.TimeoutMS = 200 }), nil)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	setURL(t, p, srv.URL)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ch, err := p.Stream(ctx, []protocol.Message{{Kind: protocol.MessageUser, Text: "hi"}}, nil, "")
	if err != nil {
		t.Fatalf("Stream: %v", err)
	}
	evs := collect(t, ch) // a hang here is the bug: the idle ceiling must trip
	var fails []*WireError
	for _, ev := range evs {
		if ev.Kind != WireFail {
			continue
		}
		var we *WireError
		if !errors.As(ev.Err, &we) {
			t.Fatalf("idle failure %v is not a *WireError", ev.Err)
		}
		fails = append(fails, we)
	}
	if len(fails) != 1 {
		t.Fatalf("stream produced %d failures (%v), want exactly one", len(fails), evs)
	}
	assertClass(t, fails[0], protocol.ErrRetriable)
	if fails[0].Kind != "stream" {
		t.Fatalf("failure kind %q, want the retriable stream class", fails[0].Kind)
	}
	if ctx.Err() != nil {
		t.Fatal("the idle trip canceled the caller's context — only the request context may die (R3)")
	}
}

// The header clock bounds the attempt's header wait (§2.1): a backend
// that accepts the connection but stalls before any response header dies
// at the configured header_timeout_ms — not at the old hardcoded 30s —
// and the failure surfaces as the ordinary retriable transport error the
// retry budgets own (a slow backend must not read as a caller kill).
func TestHeaderClockBoundsHeaderWait(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.Copy(io.Discard, r.Body) // consume the body so the server arms its disconnect read
		<-r.Context().Done()        // hold before any header; the header clock must break the wait
	}))
	defer srv.Close()

	p, err := New(anthropicCfg(func(c *config.Provider) { c.HeaderTimeoutMS = headerMs(100) }), nil)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	setURL(t, p, srv.URL)

	start := time.Now()
	_, err = p.Stream(context.Background(), []protocol.Message{{Kind: protocol.MessageUser, Text: "hi"}}, nil, "")
	if err == nil {
		t.Fatal("Stream succeeded against a server that never sends headers")
	}
	// Four attempts at ~100ms each plus the bounded backoffs land well
	// under 15s; anything longer means the attempts are dying at some
	// clock other than the knob.
	if elapsed := time.Since(start); elapsed > 15*time.Second {
		t.Fatalf("header-stalled attempts took %s to fail, want the 100ms clock plus bounded backoffs", elapsed)
	}
	assertClass(t, err, protocol.ErrRetriable)
}

// header_timeout_ms explicit 0 drops the header bound (R11's unlimited
// posture reaches the header wait): a backend whose headers land late —
// the crawling self-host the knob exists for — is waited out, not killed.
func TestHeaderClockUnlimitedSurvivesSlowHeaders(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(400 * time.Millisecond) // headers land past where the killed case above dies
		w.Header().Set("Content-Type", "text/event-stream")
		io.WriteString(w, sseEvent("message_stop", `{}`))
	}))
	defer srv.Close()

	p, err := New(anthropicCfg(func(c *config.Provider) { c.HeaderTimeoutMS = headerMs(0) }), nil)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	setURL(t, p, srv.URL)

	start := time.Now()
	ch, err := p.Stream(context.Background(), []protocol.Message{{Kind: protocol.MessageUser, Text: "hi"}}, nil, "")
	if err != nil {
		t.Fatalf("Stream against a slow-header backend with an unlimited header clock: %v", err)
	}
	evs := collect(t, ch)
	if elapsed := time.Since(start); elapsed < 400*time.Millisecond {
		t.Fatalf("stream returned after %s, want the ~400ms header wait actually ridden out", elapsed)
	}
	for _, ev := range evs {
		if ev.Kind == WireFail {
			t.Fatalf("unlimited header clock killed a slow-header attempt: %v", ev.Err)
		}
	}
	if len(evs) == 0 || evs[len(evs)-1].Kind != WireUsage {
		t.Fatalf("stream ended with %v, want it run through to the trailing usage", evs)
	}
}

// The deviant-200 drain rides the same header clock (§2.1): a non-SSE 200
// whose body stalls is drained under header_timeout_ms — the classified
// prose error surfaces promptly, not at the old hardcoded 30s. Both faces
// pass their own wire's value, so both drain sites are pinned.
func TestHeaderClockBoundsDrain(t *testing.T) {
	for _, face := range []string{"anthropic", "openai"} {
		t.Run(face, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "text/plain")
				io.WriteString(w, "<html>gateway mush")
				w.(http.Flusher).Flush()
				<-r.Context().Done() // stalled body: only the drain clock may end the read
			}))
			defer srv.Close()

			cfg := anthropicCfg(func(c *config.Provider) { c.HeaderTimeoutMS = headerMs(200) })
			if face == "openai" {
				cfg = openaiCfg(func(c *config.Provider) { c.HeaderTimeoutMS = headerMs(200) })
			}
			p, err := New(cfg, nil)
			if err != nil {
				t.Fatalf("New: %v", err)
			}
			setURL(t, p, srv.URL)

			start := time.Now()
			_, err = p.Stream(context.Background(), []protocol.Message{{Kind: protocol.MessageUser, Text: "hi"}}, nil, "")
			if err == nil {
				t.Fatal("Stream succeeded on a non-SSE 200 with a stalled body")
			}
			if elapsed := time.Since(start); elapsed > 5*time.Second {
				t.Fatalf("drain took %s to trip, want the 200ms clock, not the old 30s constant", elapsed)
			}
			assertClass(t, err, protocol.ErrTerminal)
		})
	}
}

// header_timeout_ms <= 0 drops the drain bound too: a stalled non-SSE 200
// body is read until the caller's own supervision ends it. The drain arms
// no clock of its own — an armed zero would kill the read instantly — and
// the caller's cancellation is what the read surfaces.
func TestHeaderClockUnlimitedDrainRidesCaller(t *testing.T) {
	for _, face := range []string{"anthropic", "openai"} {
		t.Run(face, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "text/plain")
				io.WriteString(w, "<html>gateway mush")
				w.(http.Flusher).Flush()
				<-r.Context().Done() // stalled body; no drain clock armed to break it
			}))
			defer srv.Close()

			cfg := anthropicCfg(func(c *config.Provider) { c.HeaderTimeoutMS = headerMs(0) })
			if face == "openai" {
				cfg = openaiCfg(func(c *config.Provider) { c.HeaderTimeoutMS = headerMs(0) })
			}
			p, err := New(cfg, nil)
			if err != nil {
				t.Fatalf("New: %v", err)
			}
			setURL(t, p, srv.URL)

			ctx, cancel := context.WithCancel(context.Background())
			go func() {
				time.Sleep(500 * time.Millisecond)
				cancel()
			}()
			start := time.Now()
			_, err = p.Stream(ctx, []protocol.Message{{Kind: protocol.MessageUser, Text: "hi"}}, nil, "")
			if err == nil {
				t.Fatal("Stream succeeded on a stalled deviant-200 body")
			}
			// No clock of the drain's own may end the read: only the
			// caller's cancel at ~500ms may — an armed zero timer would
			// surface the error long before it.
			if elapsed := time.Since(start); elapsed < 400*time.Millisecond {
				t.Fatalf("unlimited drain ended after %s, want it outlast the ~500ms caller cancel", elapsed)
			}
			if elapsed := time.Since(start); elapsed > 5*time.Second {
				t.Fatalf("unlimited drain outlived the caller cancel by %s", elapsed)
			}
			assertClass(t, err, protocol.ErrTerminal)
		})
	}
}

// R3 re-asserted with the knob raised: header_timeout_ms bounds the wait
// for headers, never the streamed exchange. Once headers land, the body
// streams steadily far past the header clock and completes on the one
// send — the knob arms no clock that reaches the SSE body.
func TestStreamOutlivesRaisedHeaderClock(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		fl := w.(http.Flusher)
		io.WriteString(w, sseEvent("message_start", `{"message":{}}`))
		io.WriteString(w, sseEvent("content_block_start", `{"index":0,"content_block":{"type":"text"}}`))
		fl.Flush()
		for i := 0; i < 15; i++ { // ~750ms of steady liveness, ~5x past the 150ms header clock
			time.Sleep(50 * time.Millisecond)
			io.WriteString(w, sseEvent("content_block_delta", `{"index":0,"delta":{"type":"text_delta","text":"x"}}`))
			fl.Flush()
		}
		io.WriteString(w, sseEvent("content_block_stop", `{"index":0}`))
		io.WriteString(w, sseEvent("message_delta", `{"usage":{"output_tokens":15}}`))
		io.WriteString(w, sseEvent("message_stop", `{}`))
	}))
	defer srv.Close()

	p, err := New(anthropicCfg(func(c *config.Provider) { c.HeaderTimeoutMS = headerMs(150) }), nil)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	setURL(t, p, srv.URL)

	ch, err := p.Stream(context.Background(), []protocol.Message{{Kind: protocol.MessageUser, Text: "hi"}}, nil, "")
	if err != nil {
		t.Fatalf("Stream: %v", err)
	}
	evs := collect(t, ch)
	for _, ev := range evs {
		if ev.Kind == WireFail {
			t.Fatalf("steady stream died past the raised header clock: %v", ev.Err)
		}
	}
	if len(evs) == 0 || evs[len(evs)-1].Kind != WireUsage {
		t.Fatalf("stream ended with %v, want it run through to the trailing usage", evs)
	}
}
