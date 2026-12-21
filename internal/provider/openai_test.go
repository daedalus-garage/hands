package provider

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"reflect"
	"testing"

	"github.com/daedalus-garage/hands/internal/config"
	"github.com/daedalus-garage/hands/protocol"
)

// The chat request is the wire's own shape (§4, D12): Bearer credential,
// streaming knobs, the forced tool_choice, and the folded conversation.
func TestOpenAIRequestShape(t *testing.T) {
	rec := roundTrip(t, openaiCfg(nil), "data: [DONE]\n\n",
		[]protocol.Message{
			{Kind: protocol.MessageSystem, Text: "be brief"},
			{Kind: protocol.MessageUser, Text: "hello"},
			{Kind: protocol.MessageAssistant, Text: "working", Calls: []protocol.ToolCall{
				{ID: "c1", Name: "deliver", Args: json.RawMessage(`{"a":1}`)},
			}},
			{Kind: protocol.MessageToolResult, CallID: "c1", Text: ""},
			{Kind: protocol.MessageUser, Text: "close it out"},
		},
		[]Tool{{Name: "deliver", Description: "finish", Schema: json.RawMessage(`{"type":"object","properties":{"a":{"type":"number"}}}`)}},
		"deliver")

	r := rec.req
	if r.URL.Path != "/chat/completions" {
		t.Errorf("path %q, want /chat/completions", r.URL.Path)
	}
	if got := r.Header.Get("authorization"); got != "Bearer k-test" {
		t.Errorf("authorization %q, want Bearer k-test", got)
	}
	if got := r.Header.Get("content-type"); got != "application/json" {
		t.Errorf("content-type %q, want application/json", got)
	}
	if got := r.Header.Get("accept"); got != "text/event-stream" {
		t.Errorf("accept %q, want text/event-stream", got)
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
		Model         string `json:"model"`
		Stream        bool   `json:"stream"`
		StreamOptions *struct {
			IncludeUsage bool `json:"include_usage"`
		} `json:"stream_options"`
		MaxCompletionTokens int64            `json:"max_completion_tokens"`
		ReasoningEffort     string           `json:"reasoning_effort"`
		ToolChoice          map[string]any   `json:"tool_choice"`
		Tools               []map[string]any `json:"tools"`
		Messages            []map[string]any `json:"messages"`
	}
	mustDecode(t, rec.body, &req)
	if req.Model != "hands-test" {
		t.Errorf("model %q, want hands-test", req.Model)
	}
	if !req.Stream {
		t.Error("stream false, want true")
	}
	if req.StreamOptions == nil || !req.StreamOptions.IncludeUsage {
		t.Errorf("stream_options %+v, want include_usage", req.StreamOptions)
	}
	if req.MaxCompletionTokens != 16384 {
		t.Errorf("max_completion_tokens %d, want the 16384 default", req.MaxCompletionTokens)
	}
	if req.ReasoningEffort != "" {
		t.Errorf("reasoning_effort %q sent with the knob unset, want omitted", req.ReasoningEffort)
	}
	if got, want := req.ToolChoice, map[string]any{
		"type":     "function",
		"function": map[string]any{"name": "deliver"},
	}; !reflect.DeepEqual(got, want) {
		t.Errorf("tool_choice %v, want %v", got, want)
	}
	if len(req.Tools) != 1 {
		t.Fatalf("tools: got %d, want 1", len(req.Tools))
	}
	tool := req.Tools[0]
	if tool["type"] != "function" {
		t.Errorf("tool type %v, want function", tool["type"])
	}
	fn, want := tool["function"].(map[string]any), map[string]any{
		"name":        "deliver",
		"description": "finish",
		"parameters": map[string]any{
			"type":       "object",
			"properties": map[string]any{"a": map[string]any{"type": "number"}},
		},
	}
	if !reflect.DeepEqual(fn, want) {
		t.Errorf("function spec %v, want %v", fn, want)
	}

	// The chat schema requires content on role:"tool" messages even when
	// the result text is empty: the key is never omitted (unlike its
	// siblings' omitempty).
	var raw struct {
		Messages []map[string]json.RawMessage `json:"messages"`
	}
	mustDecode(t, rec.body, &raw)
	if len(raw.Messages) != 5 {
		t.Fatalf("messages: got %d, want 5", len(raw.Messages))
	}
	toolMsg := raw.Messages[3]
	if string(toolMsg["role"]) != `"tool"` {
		t.Fatalf("message 3 role %s, want tool", toolMsg["role"])
	}
	if _, ok := toolMsg["content"]; !ok {
		t.Error("role:\"tool\" message omits the content key with empty result text, want the key present")
	}
}

// The folded conversation: system rides role:"system", same-side runs
// merge, each tool result is its own role:"tool" message.
func TestOpenAIFoldsMessages(t *testing.T) {
	tests := []struct {
		name string
		conv []protocol.Message
		want []openaiMessage
	}{
		{
			name: "consecutive user texts merge with a blank line",
			conv: []protocol.Message{
				{Kind: protocol.MessageUser, Text: "one"},
				{Kind: protocol.MessageUser, Text: "two"},
			},
			want: []openaiMessage{{Role: "user", Content: "one\n\ntwo"}},
		},
		{
			name: "assistant text and tool_calls share one message",
			conv: []protocol.Message{
				{Kind: protocol.MessageAssistant, Text: "calling", Calls: []protocol.ToolCall{
					{ID: "c1", Name: "read", Args: json.RawMessage(`{"path":"a.go"}`)},
				}},
				{Kind: protocol.MessageAssistant, Text: "and again", Calls: []protocol.ToolCall{
					{ID: "c2", Name: "list"},
				}},
			},
			want: []openaiMessage{{
				Role:    "assistant",
				Content: "calling\n\nand again",
				ToolCalls: []openaiCallOut{
					{ID: "c1", Type: "function", Function: openaiFnCall{Name: "read", Arguments: `{"path":"a.go"}`}},
					{ID: "c2", Type: "function", Function: openaiFnCall{Name: "list", Arguments: "{}"}},
				},
			}},
		},
		{
			name: "each tool result is its own message keyed by call id",
			conv: []protocol.Message{
				{Kind: protocol.MessageAssistant, Calls: []protocol.ToolCall{{ID: "c1", Name: "read"}}},
				{Kind: protocol.MessageToolResult, CallID: "c1", Text: "file body"},
				{Kind: protocol.MessageToolResult, CallID: "c1", Text: "second look"},
			},
			want: []openaiMessage{
				{Role: "assistant", ToolCalls: []openaiCallOut{
					{ID: "c1", Type: "function", Function: openaiFnCall{Name: "read", Arguments: "{}"}},
				}},
				{Role: "tool", ToolCallID: "c1", Content: "file body"},
				{Role: "tool", ToolCallID: "c1", Content: "second look"},
			},
		},
		{
			name: "mid-conversation system splits the run",
			conv: []protocol.Message{
				{Kind: protocol.MessageUser, Text: "u1"},
				{Kind: protocol.MessageSystem, Text: "s1"},
				{Kind: protocol.MessageUser, Text: "u2"},
			},
			want: []openaiMessage{
				{Role: "user", Content: "u1"},
				{Role: "system", Content: "s1"},
				{Role: "user", Content: "u2"},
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
			want: []openaiMessage{{
				Role: "assistant",
				ToolCalls: []openaiCallOut{
					{ID: "synth_0", Type: "function", Function: openaiFnCall{Name: "a", Arguments: "{}"}},
					{ID: "kept", Type: "function", Function: openaiFnCall{Name: "b", Arguments: "{}"}},
					{ID: "synth_1", Type: "function", Function: openaiFnCall{Name: "c", Arguments: "{}"}},
				},
			}},
		},
		{
			name: "deviant tool arguments degrade to an empty object",
			conv: []protocol.Message{
				{Kind: protocol.MessageAssistant, Calls: []protocol.ToolCall{
					{ID: "c1", Name: "x", Args: json.RawMessage(`not json`)},
				}},
			},
			want: []openaiMessage{{
				Role: "assistant",
				ToolCalls: []openaiCallOut{
					{ID: "c1", Type: "function", Function: openaiFnCall{Name: "x", Arguments: "{}"}},
				},
			}},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			rec := roundTrip(t, openaiCfg(nil), "data: [DONE]\n\n", tt.conv, nil, "")
			var req openaiRequest
			mustDecode(t, rec.body, &req)
			if !reflect.DeepEqual(req.Messages, tt.want) {
				t.Errorf("messages:\n got %#v\nwant %#v", req.Messages, tt.want)
			}
		})
	}
}

// Wire knobs map per wire: thinking on is the effort dial at its middle
// step, a directly set dial overrides the derivation, the per-format
// thinking fields ride as-is, and no key means no credential header.
func TestOpenAIKnobs(t *testing.T) {
	t.Run("thinking on maps to medium effort", func(t *testing.T) {
		rec := roundTrip(t, openaiCfg(func(c *config.Provider) { c.Thinking = "on" }), "data: [DONE]\n\n",
			[]protocol.Message{{Kind: protocol.MessageUser, Text: "hi"}}, nil, "")
		var req struct {
			ReasoningEffort string `json:"reasoning_effort"`
		}
		mustDecode(t, rec.body, &req)
		if req.ReasoningEffort != "medium" {
			t.Errorf("reasoning_effort %q, want medium", req.ReasoningEffort)
		}
	})

	t.Run("reasoning_effort rides verbatim over the thinking derivation", func(t *testing.T) {
		rec := roundTrip(t, openaiCfg(func(c *config.Provider) { c.Thinking = "on"; c.ReasoningEffort = "low" }), "data: [DONE]\n\n",
			[]protocol.Message{{Kind: protocol.MessageUser, Text: "hi"}}, nil, "")
		var req struct {
			ReasoningEffort string `json:"reasoning_effort"`
		}
		mustDecode(t, rec.body, &req)
		if req.ReasoningEffort != "low" {
			t.Errorf("reasoning_effort %q, want the set low, not the derivation", req.ReasoningEffort)
		}
	})

	t.Run("enable_thinking reaches the wire as a boolean", func(t *testing.T) {
		for _, v := range []bool{false, true} {
			rec := roundTrip(t, openaiCfg(func(c *config.Provider) { c.EnableThinking = &v }), "data: [DONE]\n\n",
				[]protocol.Message{{Kind: protocol.MessageUser, Text: "hi"}}, nil, "")
			var req struct {
				EnableThinking *bool `json:"enable_thinking"`
			}
			mustDecode(t, rec.body, &req)
			// The key must be present and a real boolean: templates compare
			// booleans, so a stringified "false" would break them.
			if req.EnableThinking == nil || *req.EnableThinking != v {
				t.Errorf("enable_thinking %v, want the key present as %v", req.EnableThinking, v)
			}
		}
	})

	t.Run("chat_template_kwargs merged verbatim", func(t *testing.T) {
		kw := map[string]any{"enable_thinking": false, "num_beams": 5, "stop": []any{"END"}}
		rec := roundTrip(t, openaiCfg(func(c *config.Provider) { c.ChatTemplateKwargs = kw }), "data: [DONE]\n\n",
			[]protocol.Message{{Kind: protocol.MessageUser, Text: "hi"}}, nil, "")
		var req struct {
			ChatTemplateKwargs map[string]any `json:"chat_template_kwargs"`
		}
		mustDecode(t, rec.body, &req)
		want := map[string]any{"enable_thinking": false, "num_beams": float64(5), "stop": []any{"END"}}
		if !reflect.DeepEqual(req.ChatTemplateKwargs, want) {
			t.Errorf("chat_template_kwargs %v, want %v", req.ChatTemplateKwargs, want)
		}
	})

	t.Run("defaults omit the thinking keys", func(t *testing.T) {
		rec := roundTrip(t, openaiCfg(nil), "data: [DONE]\n\n",
			[]protocol.Message{{Kind: protocol.MessageUser, Text: "hi"}}, nil, "")
		var raw map[string]json.RawMessage
		mustDecode(t, rec.body, &raw)
		for _, key := range []string{"reasoning_effort", "enable_thinking", "chat_template_kwargs"} {
			if _, ok := raw[key]; ok {
				t.Errorf("key %q sent with the knob unset, want the default request unchanged", key)
			}
		}
	})

	t.Run("configured output ceiling is honored", func(t *testing.T) {
		rec := roundTrip(t, openaiCfg(func(c *config.Provider) { c.MaxOutputTokens = 512 }), "data: [DONE]\n\n",
			[]protocol.Message{{Kind: protocol.MessageUser, Text: "hi"}}, nil, "")
		var req struct {
			MaxCompletionTokens int64 `json:"max_completion_tokens"`
		}
		mustDecode(t, rec.body, &req)
		if req.MaxCompletionTokens != 512 {
			t.Errorf("max_completion_tokens %d, want 512", req.MaxCompletionTokens)
		}
	})

	t.Run("no key means no credential header", func(t *testing.T) {
		rec := roundTrip(t, openaiCfg(func(c *config.Provider) { c.Key = "" }), "data: [DONE]\n\n",
			[]protocol.Message{{Kind: protocol.MessageUser, Text: "hi"}}, nil, "")
		if got := rec.req.Header.Get("authorization"); got != "" {
			t.Errorf("authorization %q sent with no key configured", got)
		}
	})

	t.Run("empty or invalid tool schema degrades to a bare object", func(t *testing.T) {
		rec := roundTrip(t, openaiCfg(nil), "data: [DONE]\n\n",
			[]protocol.Message{{Kind: protocol.MessageUser, Text: "hi"}}, []Tool{
				{Name: "no_schema"},
				{Name: "bad_schema", Schema: json.RawMessage(`not json`)},
			}, "")
		var req struct {
			Tools []struct {
				Function openaiFnSpec `json:"function"`
			} `json:"tools"`
		}
		mustDecode(t, rec.body, &req)
		if len(req.Tools) != 2 {
			t.Fatalf("tools: got %d, want 2", len(req.Tools))
		}
		for i, tool := range req.Tools {
			if string(tool.Function.Parameters) != `{"type":"object"}` {
				t.Errorf("tool %d parameters %s, want the bare object", i, tool.Function.Parameters)
			}
		}
	})
}

// The happy stream: text and thinking deltas as they arrive, tool-call
// shards accumulated into one complete call, usage from the usage chunk,
// [DONE] closing it out. A malformed chunk degrades silently (§2.1), and
// every valid chunk that dispatches nothing hands streams rides as wire
// liveness (§2.8) — the shape a slow engine's prefill drips.
func TestOpenAIStreamHappyPath(t *testing.T) {
	body := `data: {"choices":[{"delta":{"role":"assistant","content":"Hel"}}]}` + "\n\n" +
		`data: {"choices":[{"delta":{"content":"lo"}}]}` + "\n\n" +
		`data: {"choices":[{"delta":{"reasoning_content":"hmm"}}]}` + "\n\n" +
		"{ not json }\n\n" +
		`data: {"choices":[{"delta":{"tool_calls":[{"index":0,"id":"call_1","function":{"name":"deliver","arguments":"{\"a\":"}}]}}]}` + "\n\n" +
		`data: {"choices":[{"delta":{"tool_calls":[{"index":0,"function":{"arguments":"1}"}}]}}]}` + "\n\n" +
		`data: {"choices":[{"delta":{},"finish_reason":"tool_calls"}]}` + "\n\n" +
		`data: {"usage":{"prompt_tokens":10,"completion_tokens":5}}` + "\n\n" +
		"data: [DONE]\n\n"

	p, srv := startOpenAI(t, body)
	defer srv.Close()
	setURL(t, p, srv.URL)

	ch, err := p.Stream(context.Background(), []protocol.Message{{Kind: protocol.MessageUser, Text: "hi"}}, nil, "")
	if err != nil {
		t.Fatalf("Stream: %v", err)
	}
	evs := collect(t, ch)

	want := []WireEvent{
		{Kind: WireText, Text: "Hel"},
		{Kind: WireText, Text: "lo"},
		{Kind: WireThinking, Text: "hmm"},
		{Kind: WireAlive}, // tool-call shards: they accumulate before the call exists (§3.4)
		{Kind: WireAlive},
		{Kind: WireAlive}, // the finish_reason chunk: valid, streams nothing
		{Kind: WireAlive}, // the usage-only chunk: stored for the finish
		{Kind: WireToolCall, Call: protocol.ToolCall{ID: "call_1", Name: "deliver", Args: json.RawMessage(`{"a":1}`)}},
		{Kind: WireUsage, Usage: Usage{InputTokens: 10, OutputTokens: 5, CostSource: CostTokensOnly}},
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

// Keep-alives are wire liveness, not silence (§2.8): SSE comments and
// non-JSON data lines reach the loop as WireAlive, so the stream-silence
// watchdog resets on a byte-alive stream instead of killing it as stuck —
// the live probe's fake server (": keep-alive" every few seconds) at suite
// speed, backlog/bugs/silence-watchdog-blind-to-keepalives.md.
func TestOpenAIStreamSurfacesKeepalives(t *testing.T) {
	body := ": keep-alive\n\n" +
		": keep-alive\n\n" +
		"data: { not json }\n\n" +
		"data: [DONE]\n\n"

	p, srv := startOpenAI(t, body)
	defer srv.Close()
	setURL(t, p, srv.URL)

	ch, err := p.Stream(context.Background(), []protocol.Message{{Kind: protocol.MessageUser, Text: "hi"}}, nil, "")
	if err != nil {
		t.Fatalf("Stream: %v", err)
	}
	evs := collect(t, ch)
	want := []WireEvent{
		{Kind: WireAlive},
		{Kind: WireAlive},
		{Kind: WireAlive}, // the non-JSON data line: dropped (§2.1), alive (§2.8)
	}
	if !reflect.DeepEqual(evs, want) {
		t.Errorf("events:\n got %+v\nwant %+v", evs, want)
	}
}

// Many compatible providers omit the [DONE] sentinel: a stream that ends
// without it still finishes — calls and usage emitted, channel closed. The
// usage-only chunk before the end is liveness (§2.8), not the finish.
func TestOpenAIStreamWithoutDoneSentinel(t *testing.T) {
	body := `data: {"choices":[{"delta":{"content":"answer"}}]}` + "\n\n" +
		`data: {"usage":{"prompt_tokens":3,"completion_tokens":2}}` + "\n\n"

	p, srv := startOpenAI(t, body)
	defer srv.Close()
	setURL(t, p, srv.URL)

	ch, err := p.Stream(context.Background(), []protocol.Message{{Kind: protocol.MessageUser, Text: "hi"}}, nil, "")
	if err != nil {
		t.Fatalf("Stream: %v", err)
	}
	evs := collect(t, ch)
	want := []WireEvent{
		{Kind: WireText, Text: "answer"},
		{Kind: WireAlive}, // the usage chunk stores its payload; finish emits it
		{Kind: WireUsage, Usage: Usage{InputTokens: 3, OutputTokens: 2, CostSource: CostTokensOnly}},
	}
	if !reflect.DeepEqual(evs, want) {
		t.Errorf("events:\n got %+v\nwant %+v", evs, want)
	}
}

// The usage chunk's variants: provider-reported cost wins over the price
// table (§3.4); cached tokens ride prompt_tokens_details; a table computes
// when nothing is reported.
func TestOpenAIStreamUsageSources(t *testing.T) {
	prices := Prices{"hands-test": {Input: 3, Output: 15}}

	t.Run("reported cost and cached tokens", func(t *testing.T) {
		body := `data: {"usage":{"prompt_tokens":100,"completion_tokens":20,"cost":0.07,` +
			`"prompt_tokens_details":{"cached_tokens":40}}}` + "\n\ndata: [DONE]\n\n"
		u := streamUsage(t, body, prices)
		if u.CostSource != CostReported || u.CostDollars != 0.07 {
			t.Errorf("cost %.4f/%s, want 0.0700/reported", u.CostDollars, u.CostSource)
		}
		if u.CacheReadTokens != 40 {
			t.Errorf("cache read %d, want 40", u.CacheReadTokens)
		}
		if u.InputTokens != 100 || u.OutputTokens != 20 {
			t.Errorf("tokens %d/%d, want 100/20", u.InputTokens, u.OutputTokens)
		}
	})

	t.Run("price table when nothing reported", func(t *testing.T) {
		body := `data: {"usage":{"prompt_tokens":100,"completion_tokens":20}}` + "\n\ndata: [DONE]\n\n"
		u := streamUsage(t, body, prices)
		if u.CostSource != CostPriceTable {
			t.Fatalf("cost source %s, want price_table", u.CostSource)
		}
		// (100*3 + 20*15) / 1e6 = 0.0006
		if u.CostDollars != 0.0006 {
			t.Errorf("cost %.9f, want 0.0006", u.CostDollars)
		}
	})

	t.Run("price table bills cached tokens disjointly, totals stay raw", func(t *testing.T) {
		// prompt_tokens includes the cached subset on this wire, so the
		// table bills (prompt−cached) at the input rate plus cached at the
		// read rate — while the emitted event keeps the raw totals.
		body := `data: {"usage":{"prompt_tokens":100,"completion_tokens":30,` +
			`"prompt_tokens_details":{"cached_tokens":40}}}` + "\n\ndata: [DONE]\n\n"
		u := streamUsage(t, body, Prices{"hands-test": {Input: 3, Output: 10, CacheRead: 0.3}})
		if u.CostSource != CostPriceTable {
			t.Fatalf("cost source %s, want price_table", u.CostSource)
		}
		// (100−40)*3 + 30*10 + 40*0.3, per 1e6 = 0.000492
		if math.Abs(u.CostDollars-0.000492) > 1e-9 {
			t.Errorf("cost %.9f, want 0.000492", u.CostDollars)
		}
		if u.InputTokens != 100 || u.OutputTokens != 30 || u.CacheReadTokens != 40 {
			t.Errorf("raw totals %d/%d/cached %d, want 100/30/40 untouched by the cost math", u.InputTokens, u.OutputTokens, u.CacheReadTokens)
		}
	})

	t.Run("cached exceeding prompt clamps the basis, never negative money", func(t *testing.T) {
		body := `data: {"usage":{"prompt_tokens":100,"completion_tokens":30,` +
			`"prompt_tokens_details":{"cached_tokens":150}}}` + "\n\ndata: [DONE]\n\n"
		u := streamUsage(t, body, Prices{"hands-test": {Input: 3, Output: 10, CacheRead: 0.3}})
		if u.CostSource != CostPriceTable {
			t.Fatalf("cost source %s, want price_table", u.CostSource)
		}
		// basis input clamps to 0: 0*3 + 30*10 + 150*0.3, per 1e6 = 0.000345
		if math.Abs(u.CostDollars-0.000345) > 1e-9 {
			t.Errorf("cost %.9f, want 0.000345", u.CostDollars)
		}
		if u.InputTokens != 100 || u.CacheReadTokens != 150 {
			t.Errorf("raw totals input %d/cached %d, want 100/150 untouched by the clamp", u.InputTokens, u.CacheReadTokens)
		}
	})
}

// An in-stream error chunk surfaces as one typed WireFail; quota
// exhaustion is its own class (§2.1), and a numeric code falls back to
// the error type.
func TestOpenAIStreamErrorChunk(t *testing.T) {
	tests := []struct {
		name    string
		chunk   string
		want    error
		wantStr string
	}{
		{
			name:    "quota exhaustion by code",
			chunk:   `{"error":{"message":"out of quota","type":"insufficient_quota","code":"insufficient_quota"}}`,
			want:    protocol.ErrAPIExhausted,
			wantStr: "insufficient_quota",
		},
		{
			name:    "numeric code falls back to type",
			chunk:   `{"error":{"message":"bad","type":"invalid_request_error","code":123}}`,
			want:    protocol.ErrTerminal,
			wantStr: "invalid_request_error",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			body := `data: {"choices":[{"delta":{"content":"partial"}}]}` + "\n\n" +
				"data: " + tt.chunk + "\n\n"
			p, srv := startOpenAI(t, body)
			defer srv.Close()
			setURL(t, p, srv.URL)

			ch, err := p.Stream(context.Background(), []protocol.Message{{Kind: protocol.MessageUser, Text: "hi"}}, nil, "")
			if err != nil {
				t.Fatalf("Stream: %v", err)
			}
			evs := collect(t, ch)
			if len(evs) != 2 || evs[0].Kind != WireText || evs[1].Kind != WireFail {
				t.Fatalf("got %+v, want the text delta then WireFail", evs)
			}
			assertClass(t, evs[1].Err, tt.want)
			var we *WireError
			if !errors.As(evs[1].Err, &we) || we.Kind != tt.wantStr {
				t.Fatalf("error detail: %#v, want kind %q", evs[1].Err, tt.wantStr)
			}
		})
	}
}

// Deviant content shapes degrade, never crash (§2.1): a parts list joins,
// null carries nothing (a valid chunk that streams nothing — liveness,
// §2.8), and tool arguments may arrive as a whole object.
func TestOpenAIStreamDeviantShapes(t *testing.T) {
	body := `data: {"choices":[{"delta":{"content":[{"text":"a"},{"text":"b"}]}}]}` + "\n\n" +
		`data: {"choices":[{"delta":{"content":null}}]}` + "\n\n" +
		`data: {"choices":[{"delta":{"tool_calls":[{"index":0,"id":"c1","function":{"name":"deliver","arguments":{"x":1}}}]}}]}` + "\n\n" +
		"data: [DONE]\n\n"

	p, srv := startOpenAI(t, body)
	defer srv.Close()
	setURL(t, p, srv.URL)

	ch, err := p.Stream(context.Background(), []protocol.Message{{Kind: protocol.MessageUser, Text: "hi"}}, nil, "")
	if err != nil {
		t.Fatalf("Stream: %v", err)
	}
	evs := collect(t, ch)
	want := []WireEvent{
		{Kind: WireText, Text: "ab"},
		{Kind: WireAlive}, // content null: valid, dispatches nothing
		{Kind: WireAlive}, // the whole-object argument accumulates (§3.4)
		{Kind: WireToolCall, Call: protocol.ToolCall{ID: "c1", Name: "deliver", Args: json.RawMessage(`{"x":1}`)}},
	}
	if !reflect.DeepEqual(evs, want) {
		t.Errorf("events:\n got %+v\nwant %+v", evs, want)
	}
}

// Calls are keyed by index while streaming and emitted in index order at
// finish, whatever order the shards rode in. The shards themselves stay
// liveness until the finish assembles them (§3.4, §2.8).
func TestOpenAIStreamCallsSortedByIndex(t *testing.T) {
	body := `data: {"choices":[{"delta":{"tool_calls":[{"index":1,"id":"call_2","function":{"name":"second","arguments":"{}"}}]}}]}` + "\n\n" +
		`data: {"choices":[{"delta":{"tool_calls":[{"index":0,"id":"call_1","function":{"name":"first","arguments":"{}"}}]}}]}` + "\n\n" +
		"data: [DONE]\n\n"

	p, srv := startOpenAI(t, body)
	defer srv.Close()
	setURL(t, p, srv.URL)

	ch, err := p.Stream(context.Background(), []protocol.Message{{Kind: protocol.MessageUser, Text: "hi"}}, nil, "")
	if err != nil {
		t.Fatalf("Stream: %v", err)
	}
	var calls []protocol.ToolCall
	for _, ev := range collect(t, ch) {
		switch ev.Kind {
		case WireAlive:
		case WireToolCall:
			calls = append(calls, ev.Call)
		default:
			t.Fatalf("unexpected event %+v, want only liveness and complete calls", ev)
		}
	}
	if len(calls) != 2 {
		t.Fatalf("got %d calls (%v), want 2", len(calls), calls)
	}
	if calls[0].ID != "call_1" || calls[1].ID != "call_2" {
		t.Errorf("call order %s then %s, want index order call_1 then call_2", calls[0].ID, calls[1].ID)
	}
}

// A provider that never sends a usage chunk yields no usage event; the
// calls still arrive. The shard chunk is liveness until the finish (§2.8).
func TestOpenAIStreamNoUsageChunk(t *testing.T) {
	body := `data: {"choices":[{"delta":{"tool_calls":[{"index":0,"id":"call_1","function":{"name":"deliver","arguments":"{}"}}]}}]}` + "\n\n" +
		"data: [DONE]\n\n"

	p, srv := startOpenAI(t, body)
	defer srv.Close()
	setURL(t, p, srv.URL)

	ch, err := p.Stream(context.Background(), []protocol.Message{{Kind: protocol.MessageUser, Text: "hi"}}, nil, "")
	if err != nil {
		t.Fatalf("Stream: %v", err)
	}
	evs := collect(t, ch)
	if len(evs) != 2 || evs[0].Kind != WireAlive || evs[1].Kind != WireToolCall {
		t.Fatalf("got %+v, want the shard's liveness then the tool call and no usage", evs)
	}
}

// A 200 that is not SSE is a deviant gateway answering in prose: its body
// is classified instead of parsing garbage (§2.1).
func TestOpenAINonSSE200(t *testing.T) {
	tests := []struct {
		name string
		body string
		want error
	}{
		{"quota error classified by code", `{"error":{"message":"no funds","type":"insufficient_quota","code":"insufficient_quota"}}`, protocol.ErrAPIExhausted},
		{"prose body falls back to the status", `<html>gateway mush</html>`, protocol.ErrTerminal},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			p, err := New(openaiCfg(nil), nil)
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

// The sampler knobs ride the request under the serving stack's own field
// names (§4, D1): set ones appear even at an explicit zero, and unset ones
// keep the default request free of every sampler key.
func TestOpenAISamplerKnobs(t *testing.T) {
	t.Run("set knobs ride, explicit zeros included", func(t *testing.T) {
		rec := roundTrip(t, openaiCfg(func(c *config.Provider) {
			c.Sampler = config.Sampler{
				Temperature:           fptr(0),
				TopP:                  fptr(0.95),
				TopK:                  iptr(40),
				MinP:                  fptr(0.05),
				Seed:                  iptr(0),
				FrequencyPenalty:      fptr(0.5),
				PresencePenalty:       fptr(0.2),
				RepetitionPenalty:     fptr(1.1),
				RepetitionContextSize: iptr(512),
				NoRepeatNgramSize:     iptr(8),
				NgramWindow:           iptr(128),
				XTCProbability:        fptr(0.3),
				XTCThreshold:          fptr(0.1),
			}
		}), "data: [DONE]\n\n", []protocol.Message{{Kind: protocol.MessageUser, Text: "hi"}}, nil, "")
		var req map[string]any
		mustDecode(t, rec.body, &req)
		want := map[string]any{
			"temperature":             float64(0), // an explicit zero still sends
			"top_p":                   0.95,
			"top_k":                   float64(40),
			"min_p":                   0.05,
			"seed":                    float64(0),
			"frequency_penalty":       0.5,
			"presence_penalty":        0.2,
			"repetition_penalty":      1.1,
			"repetition_context_size": float64(512),
			"no_repeat_ngram_size":    float64(8),
			"ngram_window":            float64(128),
			"xtc_probability":         0.3,
			"xtc_threshold":           0.1,
		}
		for key, wantVal := range want {
			got, ok := req[key]
			if !ok {
				t.Errorf("set knob %q is missing from the request body", key)
				continue
			}
			if got != wantVal {
				t.Errorf("knob %q = %#v, want %#v", key, got, wantVal)
			}
		}
	})

	t.Run("defaults omit every sampler key", func(t *testing.T) {
		rec := roundTrip(t, openaiCfg(nil), "data: [DONE]\n\n",
			[]protocol.Message{{Kind: protocol.MessageUser, Text: "hi"}}, nil, "")
		var raw map[string]json.RawMessage
		mustDecode(t, rec.body, &raw)
		for _, key := range []string{
			"temperature", "top_p", "top_k", "min_p", "seed", "frequency_penalty",
			"presence_penalty", "repetition_penalty", "repetition_context_size",
			"no_repeat_ngram_size", "ngram_window", "xtc_probability", "xtc_threshold",
		} {
			if _, ok := raw[key]; ok {
				t.Errorf("key %q sent with the knob unset, want the provider's baked default to apply", key)
			}
		}
	})
}

func fptr(v float64) *float64 { return &v }

func iptr(v int) *int { return &v }

// startOpenAI builds an openai Provider whose server answers every request
// with body as SSE.
func startOpenAI(t *testing.T, body string) (Provider, *httptest.Server) {
	t.Helper()
	p, err := New(openaiCfg(nil), nil)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		io.WriteString(w, body)
	}))
	t.Cleanup(srv.Close)
	return p, srv
}

// streamUsage runs one stream and returns its usage event.
func streamUsage(t *testing.T, body string, prices Prices) Usage {
	t.Helper()
	p, err := New(openaiCfg(nil), prices)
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
	var got *Usage
	for _, ev := range collect(t, ch) {
		if ev.Kind == WireUsage {
			if got != nil {
				t.Fatal("two usage events in one stream")
			}
			u := ev.Usage
			got = &u
		}
	}
	if got == nil {
		t.Fatal("no usage event in the stream")
	}
	return *got
}
