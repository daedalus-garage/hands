package provider

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/daedalus-garage/hands/protocol"
)

// The taxonomy is the contract callers decide on (§2.1): 429/5xx retriable,
// 413 its own context-window class, 402 its own billing class, everything
// else terminal.
func TestClassifyStatus(t *testing.T) {
	tests := []struct {
		status int
		want   error
	}{
		{429, protocol.ErrRetriable},
		{500, protocol.ErrRetriable},
		{503, protocol.ErrRetriable},
		{599, protocol.ErrRetriable},
		{413, protocol.ErrContextWindow},
		{402, protocol.ErrAPIExhausted},
		{400, protocol.ErrTerminal},
		{401, protocol.ErrTerminal},
		{404, protocol.ErrTerminal},
		{422, protocol.ErrTerminal},
	}
	for _, tt := range tests {
		if got := classifyStatus(tt.status); got != tt.want {
			t.Errorf("classifyStatus(%d) = %v, want %v", tt.status, got, tt.want)
		}
	}
}

// Anthropic classification is decided on the wire's own error type, with
// the status as fallback only — never on message text (§2.1).
func TestClassifyAnthropic(t *testing.T) {
	tests := []struct {
		status int
		kind   string
		want   error
	}{
		{413, "request_too_large", protocol.ErrContextWindow},
		{402, "billing_error", protocol.ErrAPIExhausted},
		{429, "rate_limit_error", protocol.ErrRetriable},
		{529, "overloaded_error", protocol.ErrRetriable},
		{500, "api_error", protocol.ErrRetriable},
		{504, "timeout_error", protocol.ErrRetriable},
		{400, "invalid_request_error", protocol.ErrTerminal},
		// unknown type: the status decides
		{429, "something_new", protocol.ErrRetriable},
		{400, "something_new", protocol.ErrTerminal},
	}
	for _, tt := range tests {
		if got := classifyAnthropic(tt.status, tt.kind); got != tt.want {
			t.Errorf("classifyAnthropic(%d, %q) = %v, want %v", tt.status, tt.kind, got, tt.want)
		}
	}
}

// OpenAI classification goes by code or type, falling back to status; a
// numeric code decodes to "" and falls through (§2.1).
func TestClassifyOpenAI(t *testing.T) {
	tests := []struct {
		status int
		code   string
		kind   string
		want   error
	}{
		{401, "insufficient_quota", "", protocol.ErrAPIExhausted},
		{0, "", "insufficient_quota", protocol.ErrAPIExhausted},
		{400, "context_length_exceeded", "", protocol.ErrContextWindow},
		{0, "", "context_length_exceeded", protocol.ErrContextWindow},
		{500, "", "server_error", protocol.ErrRetriable},
		{400, "", "invalid_request_error", protocol.ErrTerminal},
		{400, "model_not_found", "invalid_request_error", protocol.ErrTerminal},
		// no code/type signals: the status decides
		{429, "", "", protocol.ErrRetriable},
		{502, "", "", protocol.ErrRetriable},
	}
	for _, tt := range tests {
		if got := classifyOpenAI(tt.status, tt.code, tt.kind); got != tt.want {
			t.Errorf("classifyOpenAI(%d, %q, %q) = %v, want %v", tt.status, tt.code, tt.kind, got, tt.want)
		}
	}
}

// Callers decide with errors.Is/As on the class and the transport error,
// never by string matching (§2.1).
func TestWireErrorClasses(t *testing.T) {
	transport := errors.New("connection reset")
	we := &WireError{Class: protocol.ErrRetriable, Status: 503, Kind: "api_error", Msg: "overloaded", Err: transport}
	if !errors.Is(we, protocol.ErrRetriable) {
		t.Error("errors.Is: class sentinel not matched")
	}
	if !errors.Is(we, transport) {
		t.Error("errors.Is: transport error not matched")
	}
	if !errors.As(we, new(*WireError)) || we.Status != 503 || we.Kind != "api_error" {
		t.Error("errors.As: wire error fields not reachable")
	}

	withoutTransport := wireErr(protocol.ErrContextWindow, 413, "request_too_large", "too big")
	if !errors.Is(withoutTransport, protocol.ErrContextWindow) {
		t.Error("errors.Is: context-window class not matched")
	}
	if errors.Is(withoutTransport, protocol.ErrRetriable) {
		t.Error("errors.Is: unrelated sentinel matched")
	}
}

// The Error string is what humans read in logs: class, status, provider
// kind, message, and the stated wait, each only when present.
func TestWireErrorMessage(t *testing.T) {
	full := wireErr(protocol.ErrRetriable, 429, "rate_limit_error", "slow down")
	full.After = time.Second
	for _, tt := range []struct {
		name string
		err  *WireError
		want []string
	}{
		{"full detail", full, []string{"retriable", "(status 429 rate_limit_error)", "slow down", "retry after 1s"}},
		{"kind without status", wireErr(protocol.ErrRetriable, 0, "overloaded_error", "busy"), []string{"retriable (overloaded_error)", "busy"}},
		{"bare class", wireErr(protocol.ErrTerminal, 0, "", ""), []string{"terminal"}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			got := tt.err.Error()
			for _, sub := range tt.want {
				if !strings.Contains(got, sub) {
					t.Errorf("Error() = %q, missing %q", got, sub)
				}
			}
		})
	}
	if s := wireErr(protocol.ErrTerminal, 0, "", "").Error(); strings.Contains(s, "(status") {
		t.Errorf("Error() = %q, mentions a status that never arrived", s)
	}
}

// Canceling the context during backoff must surface promptly as a
// terminal error carrying the cancellation — a dead caller cannot hang a
// retry loop (§2.8).
func TestWaitRetryCanceled(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	err := waitRetry(ctx, time.Second, time.Second)
	if !errors.Is(err, protocol.ErrTerminal) {
		t.Fatalf("class: %v, want terminal", err)
	}
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("cause: %v, want context.Canceled reachable", err)
	}
}

// retryAfter parses delta-seconds and HTTP-date forms; absent or malformed
// values mean no stated wait (§2.1).
func TestRetryAfter(t *testing.T) {
	future := time.Now().Add(90 * time.Second).UTC().Format("Mon, 02 Jan 2006 15:04:05 GMT")
	tests := []struct {
		name string
		vals []string
		want time.Duration
	}{
		{"absent", nil, 0},
		{"empty", []string{""}, 0},
		{"delta seconds", []string{"12"}, 12 * time.Second},
		{"padded delta", []string{" 7 "}, 7 * time.Second},
		{"zero delta means unstated", []string{"0"}, 0},
		{"negative delta means unstated", []string{"-3"}, 0},
		{"garbage means unstated", []string{"soon"}, 0},
		{"http date in the future", []string{future}, 89 * time.Second},
		{"http date in the past means unstated", []string{"Mon, 02 Jan 2006 15:04:05 GMT"}, 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h := map[string][]string{}
			if tt.vals != nil {
				h["Retry-After"] = tt.vals
			}
			got := retryAfter(h)
			if got < tt.want || got > tt.want+2*time.Second {
				t.Fatalf("retryAfter = %s, want ~%s", got, tt.want)
			}
		})
	}
}

// The wait before attempt n doubles from 500ms; attempt 1 waits nothing.
func TestBackoffDelay(t *testing.T) {
	tests := []struct {
		attempt int
		want    time.Duration
	}{
		{1, 0},
		{2, 500 * time.Millisecond},
		{3, 1 * time.Second},
		{4, 2 * time.Second},
	}
	for _, tt := range tests {
		if got := backoffDelay(tt.attempt); got != tt.want {
			t.Errorf("backoffDelay(%d) = %s, want %s", tt.attempt, got, tt.want)
		}
	}
}

// The backoff is fully jittered (R7): one 429 landing on many concurrent
// rounds must not become a synchronized retry herd. The window is [0, d) —
// never negative, never past the window, and empty windows wait nothing.
func TestFullJitterStaysInWindow(t *testing.T) {
	if got := fullJitter(0); got != 0 {
		t.Fatalf("fullJitter(0) = %s, want 0", got)
	}
	if got := fullJitter(-time.Second); got != 0 {
		t.Fatalf("fullJitter(-1s) = %s, want 0", got)
	}
	for _, d := range []time.Duration{time.Nanosecond, time.Millisecond, 50 * time.Millisecond} {
		for i := 0; i < 200; i++ {
			if got := fullJitter(d); got < 0 || got >= d {
				t.Fatalf("fullJitter(%s) = %s, outside [0, %s)", d, got, d)
			}
		}
	}
}

// A stated Retry-After stays authoritative (R7): the jitter spreads the
// computed backoff only — an instructed wait is never shortened below
// what the provider asked for (§2.1).
func TestWaitRetryKeepsStatedWait(t *testing.T) {
	start := time.Now()
	if err := waitRetry(context.Background(), time.Second, 0); err != nil {
		t.Fatalf("waitRetry: %v", err)
	}
	if elapsed := time.Since(start); elapsed < time.Second {
		t.Fatalf("waitRetry returned after %s, want the stated 1s honored in full", elapsed)
	}
}
