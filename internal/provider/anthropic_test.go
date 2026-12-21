package provider

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"sync"
	"testing"

	"github.com/daedalus-garage/hands/internal/config"
	"github.com/daedalus-garage/hands/protocol"
)

type recorded struct {
	req  *http.Request
	body []byte
}

// roundTrip runs one Stream against a fresh test server answering with
// body, drains the event channel to its close, and returns the recorded
// request.
func roundTrip(t *testing.T, cfg config.Provider, body string, conv []protocol.Message, tools []Tool, force string) recorded {
	t.Helper()
	var mu sync.Mutex
	var rec recorded
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		mu.Lock()
		rec = recorded{req: r, body: b}
		mu.Unlock()
		w.Header().Set("Content-Type", "text/event-stream")
		io.WriteString(w, body)
	}))
	t.Cleanup(srv.Close)
	cfg.URL = srv.URL
	p, err := New(cfg, nil)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	ch, err := p.Stream(context.Background(), conv, tools, force)
	if err != nil {
		t.Fatalf("Stream: %v", err)
	}
	collect(t, ch)
	mu.Lock()
	defer mu.Unlock()
	return rec
}

func anthropicCfg(mutate func(*config.Provider)) config.Provider {
	cfg := config.Provider{Type: "anthropic", Model: "hands-test", Key: "k-test"}
	if mutate != nil {
		mutate(&cfg)
	}
	return cfg
}

func openaiCfg(mutate func(*config.Provider)) config.Provider {
	cfg := config.Provider{Type: "openai", Model: "hands-test", Key: "k-test"}
	if mutate != nil {
		mutate(&cfg)
	}
	return cfg
}

func mustDecode(t *testing.T, body []byte, out any) {
	t.Helper()
	if err := json.Unmarshal(body, out); err != nil {
		t.Fatalf("request body is not JSON: %v\n%s", err, body)
	}
}

// The request is the wire's own shape (§4, D12): headers, knobs, the
// forced tool_choice, and the folded conversation, keyed field-for-field.
func TestAnthropicRequestShape(t *testing.T) {
	rec := roundTrip(t, anthropicCfg(nil), sseEvent("message_stop", `{}`),
		[]protocol.Message{
			{Kind: protocol.MessageSystem, Text: "be brief"},
			{Kind: protocol.MessageUser, Text: "hello"},
			{Kind: protocol.MessageAssistant, Text: "working", Calls: []protocol.ToolCall{
				{ID: "c1", Name: "deliver", Args: json.RawMessage(`{"a":1}`)},
			}},
			{Kind: protocol.MessageToolResult, CallID: "c1", Text: "done"},
			{Kind: protocol.MessageUser, Text: "close it out"},
		},
		[]Tool{{Name: "deliver", Description: "finish", Schema: json.RawMessage(`{"type":"object","properties":{"a":{"type":"number"}}}`)}},
		"deliver")

	r := rec.req
	if r.URL.Path != "/v1/messages" {
		t.Errorf("path %q, want /v1/messages", r.URL.Path)
	}
	if got := r.Header.Get("content-type"); got != "application/json" {
		t.Errorf("content-type %q, want application/json", got)
	}
	if got := r.Header.Get("anthropic-version"); got != "2023-06-01" {
		t.Errorf("anthropic-version %q, want 2023-06-01", got)
	}
	if got := r.Header.Get("accept"); got != "text/event-stream" {
		t.Errorf("accept %q, want text/event-stream", got)
	}
	if got := r.Header.Get("x-api-key"); got != "k-test" {
		t.Errorf("x-api-key %q, want k-test", got)
	}
	if got := r.Header.Get("user-agent"); got != "hands/dev" {
		t.Errorf("user-agent %q, want hands/dev", got)
	}
	if got := r.Header.Get("http-referer"); got != "https://github.com/daedalus-garage/hands" {
		t.Errorf("http-referer %q, want https://github.com/daedalus-garage/hands", got)
	}
	if got := r.Header.Get("x-openrouter-title"); got != "hands" {
		t.Errorf("x-openrouter-title %q, want hands", got)
	}
	if got := r.Header.Get("x-openrouter-categories"); got != "coding-agent" {
		t.Errorf("x-openrouter-categories %q, want coding-agent", got)
	}

	var req struct {
		Model      string           `json:"model"`
		MaxTokens  int64            `json:"max_tokens"`
		Stream     bool             `json:"stream"`
		Thinking   map[string]any   `json:"thinking"`
		ToolChoice map[string]any   `json:"tool_choice"`
		Tools      []map[string]any `json:"tools"`
	}
	mustDecode(t, rec.body, &req)
	if req.Model != "hands-test" {
		t.Errorf("model %q, want hands-test", req.Model)
	}
	if req.MaxTokens != 16384 {
		t.Errorf("max_tokens %d, want the 16384 default", req.MaxTokens)
	}
	if !req.Stream {
		t.Error("stream false, want true")
	}
	if req.Thinking != nil {
		t.Errorf("thinking %v sent with the knob unset, want omitted", req.Thinking)
	}
	if got, want := req.ToolChoice, map[string]any{"type": "tool", "name": "deliver"}; !reflect.DeepEqual(got, want) {
		t.Errorf("tool_choice %v, want %v", got, want)
	}
	if len(req.Tools) != 1 {
		t.Fatalf("tools: got %d, want 1", len(req.Tools))
	}
	tool := req.Tools[0]
	if tool["name"] != "deliver" || tool["description"] != "finish" {
		t.Errorf("tool identity %v, want name deliver + description finish", tool)
	}
	if tool["input_schema"] == nil {
		t.Fatal("input_schema missing, want the tool's schema passed through")
	}
	if got, want := tool["input_schema"], map[string]any{
		"type": "object", "properties": map[string]any{"a": map[string]any{"type": "number"}},
	}; !reflect.DeepEqual(got, want) {
		t.Errorf("input_schema %v, want %v", got, want)
	}
}

// The folded conversation: system texts join the top-level system with the
// cache breakpoint on its last block; same-side runs merge; tool results
// ride the user side; anything carrying a call id is a tool result.
func TestAnthropicFoldsMessages(t *testing.T) {
	tests := []struct {
		name string
		conv []protocol.Message
		sys  []anthropicBlock
		want []anthropicMessage
	}{
		{
			name: "same-side runs merge into one message per role",
			conv: []protocol.Message{
				{Kind: protocol.MessageUser, Text: "one"},
				{Kind: protocol.MessageUser, Text: "two"},
				{Kind: protocol.MessageAssistant, Text: "reply"},
				{Kind: protocol.MessageAssistant, Text: "more"},
			},
			want: []anthropicMessage{
				{Role: "user", Content: []anthropicBlock{{Type: "text", Text: "one"}, {Type: "text", Text: "two"}}},
				{Role: "assistant", Content: []anthropicBlock{{Type: "text", Text: "reply"}, {Type: "text", Text: "more"}}},
			},
		},
		{
			name: "empty-text user turn vanishes, never an empty block",
			conv: []protocol.Message{
				{Kind: protocol.MessageUser, Text: "one"},
				{Kind: protocol.MessageUser, Text: ""},
				{Kind: protocol.MessageAssistant, Text: "reply"},
			},
			want: []anthropicMessage{
				{Role: "user", Content: []anthropicBlock{{Type: "text", Text: "one"}}},
				{Role: "assistant", Content: []anthropicBlock{{Type: "text", Text: "reply"}}},
			},
		},
		{
			name: "mid-conversation system text joins the system field without splitting the run",
			conv: []protocol.Message{
				{Kind: protocol.MessageSystem, Text: "s1"},
				{Kind: protocol.MessageUser, Text: "u1"},
				{Kind: protocol.MessageSystem, Text: "s2"},
				{Kind: protocol.MessageUser, Text: "u2"},
			},
			sys: []anthropicBlock{{Type: "text", Text: "s1"}, {Type: "text", Text: "s2", CacheControl: &anthropicCache{Type: "ephemeral"}}},
			want: []anthropicMessage{
				{Role: "user", Content: []anthropicBlock{{Type: "text", Text: "u1"}, {Type: "text", Text: "u2"}}},
			},
		},
		{
			name: "assistant text and tool_use share one message; tool results answer on the user side",
			conv: []protocol.Message{
				{Kind: protocol.MessageAssistant, Text: "calling", Calls: []protocol.ToolCall{
					{ID: "c1", Name: "read", Args: json.RawMessage(`{"path":"a.go"}`)},
					{ID: "c2", Name: "list"},
				}},
				{Kind: protocol.MessageToolResult, CallID: "c1", Text: "file body"},
				{Kind: protocol.MessageToolResult, CallID: "c2", Text: "dir listing"},
			},
			want: []anthropicMessage{
				{Role: "assistant", Content: []anthropicBlock{
					{Type: "text", Text: "calling"},
					{Type: "tool_use", ID: "c1", Name: "read", Input: json.RawMessage(`{"path":"a.go"}`)},
					{Type: "tool_use", ID: "c2", Name: "list", Input: json.RawMessage(`{}`)},
				}},
				{Role: "user", Content: []anthropicBlock{
					{Type: "tool_result", ToolUseID: "c1", Content: "file body"},
					{Type: "tool_result", ToolUseID: "c2", Content: "dir listing"},
				}},
			},
		},
		{
			name: "missing call ids are synthesized in order",
			conv: []protocol.Message{
				{Kind: protocol.MessageAssistant, Calls: []protocol.ToolCall{
					{Name: "a"},
					{ID: "kept", Name: "b"},
					{Name: "c"},
				}},
			},
			want: []anthropicMessage{
				{Role: "assistant", Content: []anthropicBlock{
					{Type: "tool_use", ID: "synth_0", Name: "a", Input: json.RawMessage(`{}`)},
					{Type: "tool_use", ID: "kept", Name: "b", Input: json.RawMessage(`{}`)},
					{Type: "tool_use", ID: "synth_1", Name: "c", Input: json.RawMessage(`{}`)},
				}},
			},
		},
		{
			name: "anything carrying a call id is a tool result, whatever kind rode on it",
			conv: []protocol.Message{
				{Kind: protocol.MessageAssistant, Calls: []protocol.ToolCall{{ID: "c1", Name: "read"}}},
				{Kind: protocol.MessageUser, CallID: "c1", Text: "the result"},
			},
			want: []anthropicMessage{
				{Role: "assistant", Content: []anthropicBlock{
					{Type: "tool_use", ID: "c1", Name: "read", Input: json.RawMessage(`{}`)},
				}},
				{Role: "user", Content: []anthropicBlock{
					{Type: "tool_result", ToolUseID: "c1", Content: "the result"},
				}},
			},
		},
		{
			name: "deviant tool arguments degrade to an empty object",
			conv: []protocol.Message{
				{Kind: protocol.MessageAssistant, Calls: []protocol.ToolCall{
					{ID: "c1", Name: "x", Args: json.RawMessage(`not json`)},
				}},
			},
			want: []anthropicMessage{
				{Role: "assistant", Content: []anthropicBlock{
					{Type: "tool_use", ID: "c1", Name: "x", Input: json.RawMessage(`{}`)},
				}},
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			rec := roundTrip(t, anthropicCfg(nil), sseEvent("message_stop", `{}`), tt.conv, nil, "")
			var req anthropicRequest
			mustDecode(t, rec.body, &req)
			if !reflect.DeepEqual(req.System, tt.sys) {
				t.Errorf("system:\n got %#v\nwant %#v", req.System, tt.sys)
			}
			if !reflect.DeepEqual(req.Messages, tt.want) {
				t.Errorf("messages:\n got %#v\nwant %#v", req.Messages, tt.want)
			}
		})
	}
}

// Wire knobs map per wire: thinking on is adaptive, a configured output
// ceiling rides max_tokens, and no key means no credential header.
func TestAnthropicKnobs(t *testing.T) {
	t.Run("thinking on maps to adaptive", func(t *testing.T) {
		rec := roundTrip(t, anthropicCfg(func(c *config.Provider) { c.Thinking = "on" }), sseEvent("message_stop", `{}`),
			[]protocol.Message{{Kind: protocol.MessageUser, Text: "hi"}}, nil, "")
		var req struct {
			Thinking *struct {
				Type string `json:"type"`
			} `json:"thinking"`
		}
		mustDecode(t, rec.body, &req)
		if req.Thinking == nil || req.Thinking.Type != "adaptive" {
			t.Errorf("thinking %v, want type adaptive", req.Thinking)
		}
	})

	t.Run("configured output ceiling is honored", func(t *testing.T) {
		rec := roundTrip(t, anthropicCfg(func(c *config.Provider) { c.MaxOutputTokens = 512 }), sseEvent("message_stop", `{}`),
			[]protocol.Message{{Kind: protocol.MessageUser, Text: "hi"}}, nil, "")
		var req struct {
			MaxTokens int64 `json:"max_tokens"`
		}
		mustDecode(t, rec.body, &req)
		if req.MaxTokens != 512 {
			t.Errorf("max_tokens %d, want 512", req.MaxTokens)
		}
	})

	t.Run("no key means no credential header", func(t *testing.T) {
		rec := roundTrip(t, anthropicCfg(func(c *config.Provider) { c.Key = "" }), sseEvent("message_stop", `{}`),
			[]protocol.Message{{Kind: protocol.MessageUser, Text: "hi"}}, nil, "")
		if got := rec.req.Header.Get("x-api-key"); got != "" {
			t.Errorf("x-api-key %q sent with no key configured", got)
		}
	})

	t.Run("empty or invalid tool schema degrades to a bare object", func(t *testing.T) {
		rec := roundTrip(t, anthropicCfg(nil), sseEvent("message_stop", `{}`),
			[]protocol.Message{{Kind: protocol.MessageUser, Text: "hi"}}, []Tool{
				{Name: "no_schema"},
				{Name: "bad_schema", Schema: json.RawMessage(`not json`)},
			}, "")
		var req struct {
			Tools []map[string]any `json:"tools"`
		}
		mustDecode(t, rec.body, &req)
		want := map[string]any{"type": "object"}
		if len(req.Tools) != 2 {
			t.Fatalf("tools: got %d, want 2", len(req.Tools))
		}
		for i, tool := range req.Tools {
			if !reflect.DeepEqual(tool["input_schema"], want) {
				t.Errorf("tool %d input_schema %v, want %v", i, tool["input_schema"], want)
			}
		}
	})
}

// The happy stream: every event kind in wire order, shard accumulation
// hidden from the caller, usage last, channel closed. Deviations in the
// body degrade (§2.1): a malformed bare line is ignored, and every parsed
// event that dispatches nothing hands streams — the ping, a
// signature_delta, block bookkeeping, the usage-carrying bookends — rides
// as wire liveness (§2.8), the shape a slow prefill drips.
func TestAnthropicStreamHappyPath(t *testing.T) {
	body := sseEvent("message_start", `{"message":{"usage":{"input_tokens":10,"cache_read_input_tokens":2,"cache_creation_input_tokens":3}}}`) +
		sseEvent("ping", `{"type":"ping"}`) +
		"{ not json }\n\n" +
		sseEvent("content_block_start", `{"index":0,"content_block":{"type":"thinking","thinking":""}}`) +
		sseEvent("content_block_delta", `{"index":0,"delta":{"type":"thinking_delta","thinking":"hmm"}}`) +
		sseEvent("content_block_delta", `{"index":0,"delta":{"type":"signature_delta","signature":"sig"}}`) +
		sseEvent("content_block_stop", `{"index":0}`) +
		sseEvent("content_block_start", `{"index":1,"content_block":{"type":"text"}}`) +
		sseEvent("content_block_delta", `{"index":1,"delta":{"type":"text_delta","text":"Hel"}}`) +
		sseEvent("content_block_delta", `{"index":1,"delta":{"type":"text_delta","text":"lo"}}`) +
		sseEvent("content_block_stop", `{"index":1}`) +
		sseEvent("content_block_start", `{"index":2,"content_block":{"type":"tool_use","id":"tu_1","name":"deliver","input":{}}}`) +
		sseEvent("content_block_delta", `{"index":2,"delta":{"type":"input_json_delta","partial_json":"{\"a\":1"}}`) +
		sseEvent("content_block_delta", `{"index":2,"delta":{"type":"input_json_delta","partial_json":",\"b\":2}"}}`) +
		sseEvent("content_block_stop", `{"index":2}`) +
		sseEvent("message_delta", `{"usage":{"output_tokens":25,"input_tokens":11}}`) +
		sseEvent("message_stop", `{}`)

	p, err := New(anthropicCfg(nil), nil)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		io.WriteString(w, body)
	}))
	defer srv.Close()
	setURL(t, p, srv.URL)

	ch, err := p.Stream(context.Background(), []protocol.Message{{Kind: protocol.MessageUser, Text: "hi"}}, nil, "")
	if err != nil {
		t.Fatalf("Stream: %v", err)
	}
	evs := collect(t, ch)

	want := []WireEvent{
		{Kind: WireAlive}, // message_start: its usage is stored, nothing streamed
		{Kind: WireAlive}, // the ping: an unknown event name
		{Kind: WireAlive}, // content_block_start (thinking): bookkeeping, nothing streamed
		{Kind: WireThinking, Text: "hmm"},
		{Kind: WireAlive}, // signature_delta: nothing hands streams
		{Kind: WireAlive}, // content_block_stop (thinking)
		{Kind: WireAlive}, // content_block_start (text)
		{Kind: WireText, Text: "Hel"},
		{Kind: WireText, Text: "lo"},
		{Kind: WireAlive}, // content_block_stop (text)
		{Kind: WireAlive}, // content_block_start (tool_use)
		{Kind: WireAlive}, // input_json_delta shards: they accumulate (§3.4)
		{Kind: WireAlive},
		{Kind: WireToolCall, Call: protocol.ToolCall{ID: "tu_1", Name: "deliver", Args: json.RawMessage(`{"a":1,"b":2}`)}},
		{Kind: WireAlive}, // message_delta: its usage is cumulative, stored for the finish
		{Kind: WireUsage, Usage: Usage{InputTokens: 11, OutputTokens: 25, CacheReadTokens: 2, CacheWriteTokens: 3, CostSource: CostTokensOnly}},
	}
	if len(evs) != len(want) {
		t.Fatalf("got %d events, want %d:\n%+v", len(evs), len(want), evs)
	}
	for i := range want {
		if !reflect.DeepEqual(evs[i], want[i]) {
			t.Errorf("event %d:\n got %#v\nwant %#v", i, evs[i], want[i])
		}
	}
}

// A stream ending without message_stop is a truncation and retriable —
// the loop can retry a round no tool ran for (§3.4).
func TestAnthropicStreamTruncated(t *testing.T) {
	p, err := New(anthropicCfg(nil), nil)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		io.WriteString(w, sseEvent("content_block_start", `{"index":0,"content_block":{"type":"text"}}`))
	}))
	defer srv.Close()
	setURL(t, p, srv.URL)

	ch, err := p.Stream(context.Background(), []protocol.Message{{Kind: protocol.MessageUser, Text: "hi"}}, nil, "")
	if err != nil {
		t.Fatalf("Stream: %v", err)
	}
	evs := collect(t, ch)
	// The block-start bookkeeping rides as liveness (§2.8) before the
	// truncation surfaces.
	if len(evs) != 2 || evs[0].Kind != WireAlive || evs[1].Kind != WireFail {
		t.Fatalf("got %+v, want the block-start liveness then one WireFail", evs)
	}
	assertClass(t, evs[1].Err, protocol.ErrRetriable)
	var we *WireError
	if !errors.As(evs[1].Err, &we) || we.Kind != "truncated" {
		t.Fatalf("kind: %v, want truncated", evs[0].Err)
	}
}

// Keep-alives are wire liveness, not silence (§2.8): SSE comments, ping
// events, and unparseable payloads all reach the loop as WireAlive, so the
// stream-silence watchdog resets on a byte-alive stream instead of killing
// it as stuck — the live-probe shape of
// backlog/bugs/silence-watchdog-blind-to-keepalives.md at suite speed.
func TestAnthropicStreamSurfacesKeepalives(t *testing.T) {
	body := ": keep-alive\n\n" +
		sseEvent("ping", `{"type":"ping"}`) +
		sseEvent("ping", "") + // an event with no data: an unparseable payload
		": keep-alive\n\n" +
		sseEvent("message_stop", `{}`)

	p, err := New(anthropicCfg(nil), nil)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		io.WriteString(w, body)
	}))
	defer srv.Close()
	setURL(t, p, srv.URL)

	ch, err := p.Stream(context.Background(), []protocol.Message{{Kind: protocol.MessageUser, Text: "hi"}}, nil, "")
	if err != nil {
		t.Fatalf("Stream: %v", err)
	}
	evs := collect(t, ch)
	want := []WireEvent{
		{Kind: WireAlive},
		{Kind: WireAlive}, // ping with a payload: an unknown event name
		{Kind: WireAlive}, // ping without a payload: an unparseable one
		{Kind: WireAlive},
		{Kind: WireUsage, Usage: Usage{CostSource: CostTokensOnly}},
	}
	if !reflect.DeepEqual(evs, want) {
		t.Errorf("events:\n got %+v\nwant %+v", evs, want)
	}
}

// The wire's own error event surfaces as one typed WireFail; class decided
// on the error type, never the message (§2.1).
func TestAnthropicStreamErrorEvent(t *testing.T) {
	p, err := New(anthropicCfg(nil), nil)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		io.WriteString(w, sseEvent("content_block_start", `{"index":0,"content_block":{"type":"text"}}`))
		io.WriteString(w, sseEvent("content_block_delta", `{"index":0,"delta":{"type":"text_delta","text":"partial"}}`))
		io.WriteString(w, sseEvent("error", `{"error":{"type":"overloaded_error","message":"try later"}}`))
	}))
	defer srv.Close()
	setURL(t, p, srv.URL)

	ch, err := p.Stream(context.Background(), []protocol.Message{{Kind: protocol.MessageUser, Text: "hi"}}, nil, "")
	if err != nil {
		t.Fatalf("Stream: %v", err)
	}
	evs := collect(t, ch)
	// The block-start bookkeeping rides as liveness (§2.8) ahead of the
	// partial text and the failure.
	if len(evs) != 3 {
		t.Fatalf("got %+v, want the block-start liveness, the text delta, then WireFail", evs)
	}
	if evs[0].Kind != WireAlive {
		t.Errorf("event 0: %+v, want the block-start liveness", evs[0])
	}
	if evs[1].Kind != WireText || evs[1].Text != "partial" {
		t.Errorf("event 1: %+v, want text delta", evs[1])
	}
	if evs[2].Kind != WireFail {
		t.Fatalf("event 2 kind: %+v, want WireFail", evs[2])
	}
	assertClass(t, evs[2].Err, protocol.ErrRetriable)
	var we *WireError
	if !errors.As(evs[2].Err, &we) || we.Kind != "overloaded_error" || we.Msg != "try later" {
		t.Fatalf("error detail: %#v, want kind overloaded_error with the provider message", evs[1].Err)
	}
}

// An error event with no error object is a dropped shape: it degrades to
// wire liveness (§2.8) instead of failing the round — the stream carries
// on to its message_stop (§2.1).
func TestAnthropicStreamEmptyErrorEventIsLiveness(t *testing.T) {
	p, err := New(anthropicCfg(nil), nil)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		io.WriteString(w, sseEvent("error", `{}`)+sseEvent("message_stop", `{}`))
	}))
	defer srv.Close()
	setURL(t, p, srv.URL)

	ch, err := p.Stream(context.Background(), []protocol.Message{{Kind: protocol.MessageUser, Text: "hi"}}, nil, "")
	if err != nil {
		t.Fatalf("Stream: %v", err)
	}
	evs := collect(t, ch)
	want := []WireEvent{
		{Kind: WireAlive},
		{Kind: WireUsage, Usage: Usage{CostSource: CostTokensOnly}},
	}
	if !reflect.DeepEqual(evs, want) {
		t.Errorf("events:\n got %+v\nwant %+v", evs, want)
	}
}

// A deviant provider may deliver a tool's whole input up front instead of
// shards; a missing id is synthesized (§2.1).
func TestAnthropicStreamWholeToolInput(t *testing.T) {
	p, err := New(anthropicCfg(nil), nil)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		io.WriteString(w,
			sseEvent("content_block_start", `{"index":0,"content_block":{"type":"tool_use","name":"deliver","input":{"x":9}}}`)+
				sseEvent("content_block_stop", `{"index":0}`)+
				sseEvent("message_stop", `{}`))
	}))
	defer srv.Close()
	setURL(t, p, srv.URL)

	ch, err := p.Stream(context.Background(), []protocol.Message{{Kind: protocol.MessageUser, Text: "hi"}}, nil, "")
	if err != nil {
		t.Fatalf("Stream: %v", err)
	}
	evs := collect(t, ch)
	var call *WireEvent
	var usage *WireEvent
	for i := range evs {
		switch evs[i].Kind {
		case WireToolCall:
			call = &evs[i]
		case WireUsage:
			usage = &evs[i]
		case WireAlive: // block bookkeeping rides as liveness (§2.8)
		default:
			t.Errorf("unexpected event %+v", evs[i])
		}
	}
	if call == nil {
		t.Fatal("no WireToolCall emitted")
	}
	if call.Call.ID != "synth_0" {
		t.Errorf("call id %q, want synth_0", call.Call.ID)
	}
	if call.Call.Name != "deliver" || string(call.Call.Args) != `{"x":9}` {
		t.Errorf("call %s/%s, want deliver with the whole input", call.Call.Name, call.Call.Args)
	}
	if usage == nil {
		t.Error("no WireUsage emitted after message_stop")
	}
}

// Cancellation ends quietly: no trailing WireFail after the caller pulled
// the plug (§2.8).
func TestAnthropicStreamCanceledQuietly(t *testing.T) {
	p, err := New(anthropicCfg(nil), nil)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		io.WriteString(w, sseEvent("content_block_start", `{"index":0,"content_block":{"type":"text"}}`))
		io.WriteString(w, sseEvent("content_block_delta", `{"index":0,"delta":{"type":"text_delta","text":"first"}}`))
		w.(http.Flusher).Flush()
		<-r.Context().Done() // hold the stream open until the caller cancels
	}))
	defer srv.Close()
	setURL(t, p, srv.URL)

	ctx, cancel := context.WithCancel(context.Background())
	ch, err := p.Stream(ctx, []protocol.Message{{Kind: protocol.MessageUser, Text: "hi"}}, nil, "")
	if err != nil {
		t.Fatalf("Stream: %v", err)
	}
	ev := <-ch
	// The block-start bookkeeping rides as liveness (§2.8) ahead of the
	// text delta; cancel only after the delta so the quiet close is
	// observed mid-stream.
	if ev.Kind != WireAlive {
		t.Fatalf("first event %+v, want the block-start liveness", ev)
	}
	ev = <-ch
	if ev.Kind != WireText || ev.Text != "first" {
		t.Fatalf("first content event %+v, want the text delta", ev)
	}
	cancel()
	for ev := range ch {
		if ev.Kind == WireFail {
			t.Fatalf("cancellation surfaced as %+v, want a quiet close", ev)
		}
	}
}

// A 200 that is not SSE is a deviant gateway answering in prose: its body
// is classified instead of parsing garbage (§2.1).
func TestAnthropicNonSSE200(t *testing.T) {
	tests := []struct {
		name string
		body string
		want error
	}{
		{"JSON error body classifies by type", `{"error":{"type":"overloaded_error","message":"busy"}}`, protocol.ErrRetriable},
		{"prose body falls back to the status", `<html>gateway mush</html>`, protocol.ErrTerminal},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			p, err := New(anthropicCfg(nil), nil)
			if err != nil {
				t.Fatalf("New: %v", err)
			}
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "text/plain")
				io.WriteString(w, tt.body)
			}))
			defer srv.Close()
			setURL(t, p, srv.URL)

			_, err = p.Stream(context.Background(), []protocol.Message{{Kind: protocol.MessageUser, Text: "hi"}}, nil, "")
			if err == nil {
				t.Fatal("Stream succeeded on a non-SSE 200, want a typed error")
			}
			assertClass(t, err, tt.want)
		})
	}
}

func setURL(t *testing.T, p Provider, url string) {
	t.Helper()
	switch w := p.(type) {
	case *anthropicWire:
		w.url = url
	case *openaiWire:
		w.url = url
	default:
		t.Fatalf("unexpected provider type %T", p)
	}
}

func assertClass(t *testing.T, err, want error) {
	t.Helper()
	if !errors.Is(err, want) {
		t.Fatalf("error %v class, want %v", err, want)
	}
}
