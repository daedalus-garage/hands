// Package provider is hands's wire client (§2.1, D12): the native
// Anthropic Messages face and the OpenAI-compatible /chat/completions
// face, both with function calling, selected by provider.type. Stdlib
// net/http + encoding/json only — the wire formats are fully owned (§6).
// Both faces stream SSE into one WireEvent vocabulary and hide per-wire
// chunking: tool-call argument fragments accumulate before a call is ever
// emitted, so the loop never sees a shard (§3.4).
package provider

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/daedalus-garage/hands/internal/config"
	"github.com/daedalus-garage/hands/internal/logging"
"github.com/daedalus-garage/hands/protocol"
)

// Version is the hands self-identifier sent as User-Agent on every provider request.
// Defaults to "dev"; overridable at build time via:
//   -X internal/provider.Version=...
var Version = "dev"

// OpenRouter attribution headers (sent unconditionally on both faces):
// appReferer identifies the app on openrouter.ai, appTitle is its
// displayed title, appCategories assigns the marketplace categories.
const (
	appReferer    = "https://github.com/daedalus-garage/hands"
	appTitle      = "hands"
	appCategories = "coding-agent"
)

// Tool is one function offered to the model; Schema is its JSON Schema,
// passed through to the wire as-is (empty degrades to a bare object).
type Tool struct {
	Name        string
	Description string
	Schema      json.RawMessage
}

// WireEventKind enumerates the one internal event vocabulary both wires
// stream into (§2.1): text delta, thinking block, complete tool call,
// per-request usage, typed failure, wire liveness.
type WireEventKind int

const (
	WireText     WireEventKind = iota // Text: an incremental text delta
	WireThinking                      // Text: an incremental thinking delta
	WireToolCall                      // Call: a complete call — arguments accumulated across chunks
	WireUsage                         // Usage: the request's final token totals
	WireFail                          // Err: a typed failure; the stream closes right after
	WireAlive                         // no payload: the stream is byte-alive — a keep-alive comment or a line the face drops; receiving it resets the loop's stream-silence clock (§2.8)
)

// WireEvent is one fact of a streaming completion; the fields beyond Kind
// stay zero.
type WireEvent struct {
	Kind  WireEventKind
	Text  string            // WireText, WireThinking
	Call  protocol.ToolCall // WireToolCall
	Usage Usage             // WireUsage
	Err   error             // WireError
}

// Provider is one wire face (§3.2). force names the tool that tool_choice
// pins to ("" = the model chooses). opts carries the loop's per-request
// overrides — the window preflight's output clamp (§2.4) rides there, not
// in config. The returned error covers request setup and pre-stream
// failures after retries; once the channel exists, failures arrive as
// WireError events and the channel always closes.
type Provider interface {
	Stream(ctx context.Context, conv []protocol.Message, tools []Tool, force string, opts ...CallOption) (<-chan WireEvent, error)
	// Window returns the provider's context-window size and configured
	// output ceiling — the loop's preflight inputs (§2.4). The window
	// defaults when config leaves it unset, because preflight without a
	// window would silently refuse nothing.
	Window() (contextTokens, maxOutput int64)
}

// callOpts is the per-request override set applied by CallOptions.
type callOpts struct {
	maxOutput int64 // 0 = the configured default
}

// CallOption overrides one request without touching the provider's config.
type CallOption func(*callOpts)

// WithMaxOutput clamps this request's output ceiling — the loop's window
// preflight (§2.4) uses it so an outgoing prompt always leaves room for
// the reply.
func WithMaxOutput(n int64) CallOption {
	return func(o *callOpts) { o.maxOutput = n }
}

// applyOpts folds options over the defaults.
func applyOpts(opts []CallOption) callOpts {
	var o callOpts
	for _, opt := range opts {
		opt(&o)
	}
	return o
}

// The bounded retry posture (§2.1): few attempts, exponential backoff, and
// a Retry-After honored only up to the same ceiling.
const (
	maxAttempts = 4
	backoffBase = 500 * time.Millisecond
	waitCeiling = 30 * time.Second

	// defaultHeaderTimeout is the header-phase clock when config leaves
	// header_timeout_ms unset: one attempt's connect, request write, and
	// header wait — the phases where "dead" is the only explanation and
	// no token is being waited on. The body read is the token wait: it
	// goes unlimited when timeout_ms is unset (R11 — all defaults
	// unlimited; a slow self-host prefill runs minutes before its first
	// byte), so this clock, not the body idle, bounds the attempt timer
	// in do and every non-streaming drain. A set positive
	// header_timeout_ms rides verbatim; an explicit <= 0 drops even this
	// bound — the unlimited posture reaches the header wait.
	defaultHeaderTimeout = 300 * time.Second
)

// wire is the plumbing both faces share: resolved knobs, one HTTP client
// with fine-grained transport timeouts and the per-read idle ceiling
// (§2.1), and the price table.
type wire struct {
	cfg    config.Provider
	client *http.Client
	idle   time.Duration // per-read silence ceiling on the SSE body; <= 0 = unlimited (timeout_ms unset)
	header time.Duration // header-phase clock (connect, request write, header wait); <= 0 = unlimited (header_timeout_ms explicit 0)
	prices Prices
}

// New builds the wire face cfg.Type names (D12). cfg carries resolved
// values — it need not have come from config.Load, so the model and type
// rules are re-checked here; enum knobs like thinking stay config.Load's
// job. prices is the caller's optional cost table (§3.4); nil means
// report-or-tokens-only.
func New(cfg config.Provider, prices Prices) (Provider, error) {
	if cfg.Model == "" {
		return nil, fmt.Errorf("provider: model is required")
	}
	if cfg.Type == "anthropic" && (cfg.ReasoningEffort != "" || cfg.EnableThinking != nil || len(cfg.ChatTemplateKwargs) > 0 || cfg.Sampler != (config.Sampler{})) {
		return nil, fmt.Errorf("provider: reasoning_effort, enable_thinking, chat_template_kwargs, and the sampler knobs are openai-face knobs — unset them or switch type to openai")
	}
	header := headerClock(cfg.HeaderTimeoutMS)
	w := wire{
		cfg:    cfg,
		client: newClient(header),
		idle:   time.Duration(cfg.TimeoutMS) * time.Millisecond,
		header: header,
		prices: prices,
	}
	switch cfg.Type {
	case "anthropic":
		return &anthropicWire{wire: w, url: endpoint(cfg.URL, "https://api.anthropic.com", "/v1/messages")}, nil
	case "openai":
		return &openaiWire{wire: w, url: endpoint(cfg.URL, "https://api.openai.com/v1", "/chat/completions")}, nil
	case "":
		return nil, fmt.Errorf("provider: type is required (anthropic or openai)")
	default:
		return nil, fmt.Errorf("provider: unknown type %q (want anthropic or openai)", cfg.Type)
	}
}

// headerClock resolves the header-phase clock from header_timeout_ms,
// the same three-way posture as the body idle: unset rides the default,
// a positive value verbatim, and an explicit <= 0 lands as 0 — the value
// net/http and the drains read as unlimited.
func headerClock(ms *int64) time.Duration {
	if ms == nil {
		return defaultHeaderTimeout
	}
	d := time.Duration(*ms) * time.Millisecond
	if d < 0 {
		return 0
	}
	return d
}

// newClient builds the shared HTTP client. Fine-grained transport
// timeouts replace the whole-request client timeout (R3): a client-level
// Timeout covers reading the streamed body too, so a long generation —
// slow tokens, a reasoning model streaming past the ceiling — dies
// mid-stream as a transport-shaped error the loop classifies retriable
// and dutifully re-sends, paying for the tokens twice. The attempt itself
// — dial, the request-body write, and the wait for response headers — is
// bounded per attempt in do at the header-phase clock; the SSE body's
// reads carry the configured idle ceiling (unlimited when unset, R11);
// every non-streaming drain carries its own one-shot deadline
// (drainBody). A custom dialer disables HTTP/2 unless it is asked for,
// and concurrent rounds share this client — so the attempt flag stays
// on, keeping the default client's h2 when the endpoint speaks it.
// ponytail: with the body idle unlimited by default (R11), a server
// emitting bytes forever without progress — drips re-arm every liveness
// clock — is bounded by nothing in hands; the caller's supervision owns
// it. The accepted residual of the unlimited-default program.
func newClient(headerTimeout time.Duration) *http.Client {
	return &http.Client{
		Transport: &http.Transport{
			Proxy:                 http.ProxyFromEnvironment,
			DialContext:           (&net.Dialer{Timeout: 30 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
			ForceAttemptHTTP2:     true,
			TLSHandshakeTimeout:   10 * time.Second,
			ResponseHeaderTimeout: headerTimeout,
			IdleConnTimeout:       90 * time.Second,
		},
	}
}

// endpoint joins a base URL (defaulting when unset) with the wire's path,
// following the OpenAI SDK convention: the base carries the version root
// (e.g. …/v1, …/v4) and the client appends only the method path
// (/chat/completions). A base that already spells the endpoint's tail is
// used verbatim — a fully-spelled endpoint URL means exactly that, not a
// prefix to append to.
func endpoint(base, fallback, path string) string {
	if base == "" {
		base = fallback
	}
	base = strings.TrimSuffix(base, "/")
	if tail := wireTail(path); tail != "" && strings.HasSuffix(base, tail) {
		return base
	}
	return base + path
}

// wireTail is the part of the wire path a fully-spelled endpoint URL ends
// with ("/completions" for "/chat/completions", "/messages" for
// "/v1/messages").
func wireTail(path string) string {
	rest := path[1:]
	if i := strings.Index(rest, "/"); i >= 0 {
		return rest[i:]
	}
	return ""
}

// defaultWindowTokens is the preflight window when config leaves
// context_tokens unset: refuse-nothing preflight would be worse than a
// declared default (§2.4).
const defaultWindowTokens = 200_000

// maxOutput defaults the output ceiling both wires require.
func (w *wire) maxOutput() int64 {
	if w.cfg.MaxOutputTokens <= 0 {
		return 16384
	}
	return w.cfg.MaxOutputTokens
}

// Window implements Provider: the sizing knobs the loop's preflight reads
// (§2.4), each defaulted when config left it at zero.
func (w *wire) Window() (int64, int64) {
	ct := w.cfg.ContextTokens
	if ct <= 0 {
		ct = defaultWindowTokens
	}
	return ct, w.maxOutput()
}

// do issues the request with bounded exponential backoff (§2.1):
// retriable failures — transport and classified statuses — retry,
// honoring Retry-After up to waitCeiling; everything else returns typed
// at once. newReq builds a fresh request per attempt, since an attempt
// consumes its body reader; sendAttempt rides one attempt out under its
// own clock. parseErr classifies a non-2xx body.
func (w *wire) do(ctx context.Context, newReq func() (*http.Request, error), parseErr func(status int, body []byte) *WireError) (*http.Response, error) {
	var last *WireError
	for attempt := 1; attempt <= maxAttempts; attempt++ {
		if last != nil {
			logging.Debug("provider: retrying after failure", "attempt", attempt, "last", last.Msg)
			if err := waitRetry(ctx, last.After, backoffDelay(attempt)); err != nil {
				return nil, err
			}
		}
		req, err := newReq()
		if err != nil {
			return nil, wireErr(protocol.ErrTerminal, 0, "request", err.Error())
		}
		resp, acancel, err := w.sendAttempt(ctx, req)
		if err != nil {
			last = &WireError{Class: protocol.ErrRetriable, Msg: err.Error(), Err: err}
			continue
		}
		if resp.StatusCode >= 200 && resp.StatusCode < 300 {
			// The body outlives this call, so the attempt context's
			// release rides its Close: the SSE face wraps it in the idle
			// body, the deviant-200 drain closes it — either way the
			// attempt's context dies with the body that owns it.
			resp.Body = attemptBody{ReadCloser: resp.Body, release: acancel}
			return resp, nil
		}
		last = classifyResponse(resp, acancel, w.header, parseErr)
		if last.Class != protocol.ErrRetriable {
			return nil, last
		}
	}
	return nil, last
}

// sendAttempt issues one request under its own attempt context, bounded
// at the wire's header-phase clock: dial, the request-body write, and
// the wait for response headers all sit inside client.Do, and
// ResponseHeaderTimeout starts only once the body is fully written — an
// endpoint (or an environment proxy) that accepts the connection and
// never reads a large request would stall the write forever, the one
// phase the old client.Timeout owned that no timer below reaches.
// Tripping the shared wire context instead would poison the remaining
// attempts and read to waitRetry as a caller kill, so every trip here —
// this bound and the non-streaming drain's deadline alike — cancels this
// attempt only. A <= 0 clock (header_timeout_ms explicit 0) arms no
// bound: the header wait was configured unlimited. The returned cancel
// belongs to the caller — it releases the attempt context with the
// response body (attemptBody) or the error drain; a transport error
// releases here.
func (w *wire) sendAttempt(ctx context.Context, req *http.Request) (*http.Response, context.CancelFunc, error) {
	actx, acancel := context.WithCancel(ctx)
	if w.header > 0 {
		t := time.AfterFunc(w.header, acancel)
		defer t.Stop()
	}
	resp, err := w.client.Do(req.WithContext(actx))
	if err != nil {
		acancel()
		return nil, nil, err
	}
	return resp, acancel, nil
}

// classifyResponse drains and closes a non-2xx response into a typed
// error carrying its Retry-After, if the provider stated one. The drain
// is deadline-bounded (drainBody): a stuck error body fails the read,
// never the round.
func classifyResponse(resp *http.Response, cancel context.CancelFunc, within time.Duration, parseErr func(status int, body []byte) *WireError) *WireError {
	we := parseErr(resp.StatusCode, drainBody(resp, cancel, within))
	we.After = retryAfter(resp.Header)
	return we
}

// drainBody reads one non-streaming body — a non-2xx error body or a
// non-SSE 200 — under a one-shot deadline (§2.1): the attempt bound in do
// ends at the response headers, the idle ceiling rides only the SSE body,
// and the loop's watchdog starts only once Stream returns, so this drain
// owns its clock. At the deadline, cancel trips and the read fails,
// keeping whatever arrived — an uninformative error body, never a hung
// round (the phase client.Timeout owned; the fine-grained transport must
// not lose it). A clock of <= 0 arms no deadline: the header phase was
// configured unlimited, and the caller's supervision owns a stuck body,
// as with the unlimited body idle (R11).
func drainBody(resp *http.Response, cancel context.CancelFunc, within time.Duration) []byte {
	if within > 0 {
		t := time.AfterFunc(within, cancel)
		defer t.Stop()
	}
	b := readErrorBody(resp.Body)
	resp.Body.Close()
	return b
}

// backoffDelay is the wait before attempt n (2-based): 500ms doubling,
// capped at waitCeiling.
func backoffDelay(attempt int) time.Duration {
	if attempt <= 1 {
		return 0
	}
	if d := backoffBase << uint(attempt-2); d > 0 && d <= waitCeiling {
		return d
	}
	return waitCeiling
}

// waitRetry sleeps out one retry: full jitter over the exponential
// backoff — concurrent rounds that failed together retry spread across
// the window, not in lockstep (R7) — or the provider's Retry-After when
// stated, which stays authoritative (no jitter below the instructed wait)
// up to waitCeiling (§2.1).
func waitRetry(ctx context.Context, after, backoff time.Duration) error {
	d := fullJitter(backoff)
	if after > d {
		d = after
	}
	if d > waitCeiling {
		d = waitCeiling
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return &WireError{Class: protocol.ErrTerminal, Err: ctx.Err(), Msg: "canceled during retry backoff"}
	case <-t.C:
		return nil
	}
}

// fullJitter is the full-jitter wait for a backoff window: uniform over
// [0, d). One 429 landing on many concurrent rounds must not become a
// synchronized retry herd (R7).
func fullJitter(d time.Duration) time.Duration {
	if d <= 0 {
		return 0
	}
	return time.Duration(rand.Int64N(int64(d)))
}

// retryAfter parses the Retry-After header (delta-seconds or HTTP-date);
// 0 when absent or malformed. waitRetry applies the ceiling.
func retryAfter(h http.Header) time.Duration {
	v := strings.TrimSpace(h.Get("Retry-After"))
	if secs, err := strconv.Atoi(v); err == nil && secs > 0 {
		return time.Duration(secs) * time.Second
	}
	if t, err := http.ParseTime(v); err == nil {
		if d := time.Until(t); d > 0 {
			return d
		}
	}
	return 0
}

// readErrorBody drains a non-2xx body, capped, for classification.
func readErrorBody(r io.Reader) []byte {
	b, _ := io.ReadAll(io.LimitReader(r, 64<<10))
	return b
}

// checkStream enforces the shared Stream preconditions: a conversation to
// send, and a forced tool that was actually offered.
func checkStream(conv []protocol.Message, tools []Tool, force string) error {
	if len(conv) == 0 {
		return fmt.Errorf("provider: empty conversation")
	}
	if force == "" {
		return nil
	}
	for _, t := range tools {
		if t.Name == force {
			return nil
		}
	}
	return fmt.Errorf("provider: forced tool %q is not among the offered tools", force)
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if v != "" {
			return v
		}
	}
	return ""
}
