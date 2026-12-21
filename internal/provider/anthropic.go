package provider

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"

	"github.com/daedalus-garage/hands/protocol"
)

// anthropicWire is the native Messages face (§2.1, D12).
type anthropicWire struct {
	wire
	url string
}

// Stream sends conv and streams the reply as WireEvents (§3.2). opts may
// clamp the request's output ceiling (the loop's preflight, §2.4).
func (a *anthropicWire) Stream(ctx context.Context, conv []protocol.Message, tools []Tool, force string, opts ...CallOption) (<-chan WireEvent, error) {
	if err := checkStream(conv, tools, force); err != nil {
		return nil, err
	}
	body, err := json.Marshal(a.buildRequest(conv, tools, force, applyOpts(opts).maxOutput))
	if err != nil {
		return nil, wireErr(protocol.ErrTerminal, 0, "encode", err.Error())
	}
	// The request rides its own derived context (R3): the idle body's
	// timer cancels it to break a silent read without touching ctx, so
	// the trip surfaces as a retriable stream failure, never a kill.
	// stream still sees ctx — the caller's — so a caller cancellation
	// ends the stream quietly, as before.
	rctx, cancel := context.WithCancel(ctx)
	resp, err := a.do(rctx, func() (*http.Request, error) {
		req, err := http.NewRequestWithContext(rctx, http.MethodPost, a.url, bytes.NewReader(body))
		if err != nil {
			return nil, err
		}
		req.Header.Set("content-type", "application/json")
		req.Header.Set("anthropic-version", "2023-06-01")
		req.Header.Set("accept", "text/event-stream")
		if a.cfg.Key != "" {
			req.Header.Set("x-api-key", a.cfg.Key)
		}
		req.Header.Set("user-agent", "hands/"+Version)
		req.Header.Set("http-referer", appReferer)
		req.Header.Set("x-openrouter-title", appTitle)
		req.Header.Set("x-openrouter-categories", appCategories)
		return req, nil
	}, a.parseError)
	if err != nil {
		cancel()
		return nil, err
	}
	if ct := resp.Header.Get("Content-Type"); !strings.Contains(ct, "text/event-stream") {
		// A 200 that is not SSE is a deviant gateway answering in prose:
		// classify its body instead of parsing garbage (§2.1). The drain
		// is deadline-bounded like every non-streaming read (§2.1);
		// tripping the wire context on its deadline is safe here — the
		// path never retries, and the body's close already released its
		// own attempt context.
		b := drainBody(resp, cancel, a.header)
		cancel()
		return nil, a.parseError(resp.StatusCode, b)
	}
	out := make(chan WireEvent, 64)
	go a.stream(ctx, &idleBody{r: resp.Body, idle: a.idle, cancel: cancel}, out)
	return out, nil
}

// buildRequest assembles the Messages payload: the §4 knobs mapped per
// wire, the tools, and the forced tool_choice when one is named. maxOut
// overrides the configured output ceiling when positive (§2.4).
func (a *anthropicWire) buildRequest(conv []protocol.Message, tools []Tool, force string, maxOut int64) *anthropicRequest {
	req := &anthropicRequest{
		Model:     a.cfg.Model,
		MaxTokens: a.maxOutput(),
		Stream:    true,
	}
	if maxOut > 0 {
		req.MaxTokens = maxOut
	}
	// ponytail: thinking "on" maps to adaptive — the only on-mode current
	// Anthropic models accept (budget_tokens 400s on 4.6+). "off" and ""
	// omit the param, i.e. the provider default; per-model reality (§7)
	// means some models think anyway.
	if a.cfg.Thinking == "on" {
		req.Thinking = &anthropicThinking{Type: "adaptive"}
	}
	// ponytail: forced tool_choice is the spec'd closing mechanism (§2.5),
	// but the newest Anthropic models (Fable 5.1, Opus 5.5, Sonnet 5.5)
	// reject it with a 400 — such a round fails terminal, and degrading
	// to auto + prompt steering is the caller's move.
	if force != "" {
		req.ToolChoice = &anthropicToolChoice{Type: "tool", Name: force}
	}
	for _, t := range tools {
		schema := t.Schema
		if len(schema) == 0 || !json.Valid(schema) {
			schema = json.RawMessage(`{"type":"object"}`)
		}
		req.Tools = append(req.Tools, anthropicTool{Name: t.Name, Description: t.Description, InputSchema: schema})
	}
	folder := &anthropicMsgs{}
	for i := range conv {
		folder.add(conv[i])
	}
	folder.flush()
	req.Messages = folder.msgs
	for i, s := range folder.sys {
		b := anthropicBlock{Type: "text", Text: s}
		if i == len(folder.sys)-1 {
			// The loop keeps the request prefix byte-stable (§2.4); the
			// cache breakpoint rides the system's last block — the stable
			// prefix's tail — so the provider's prompt cache can catch it.
			b.CacheControl = &anthropicCache{Type: "ephemeral"}
		}
		req.System = append(req.System, b)
	}
	return req
}

// anthropicMsgs folds internal messages into Messages wire form: system
// texts join the top-level system field, and runs of same-side messages
// merge into one — the API rejects consecutive same-role turns.
type anthropicMsgs struct {
	msgs  []anthropicMessage
	sys   []string
	cur   anthropicMessage
	open  bool
	synth int
}

func (b *anthropicMsgs) start(role string) {
	if !b.open || b.cur.Role != role {
		b.flush()
		b.cur = anthropicMessage{Role: role}
		b.open = true
	}
}

func (b *anthropicMsgs) flush() {
	if b.open && len(b.cur.Content) > 0 {
		b.msgs = append(b.msgs, b.cur)
	}
	b.open = false
	b.cur = anthropicMessage{}
}

func (b *anthropicMsgs) add(m protocol.Message) {
	switch {
	case m.Kind == protocol.MessageSystem:
		if m.Text != "" {
			b.sys = append(b.sys, m.Text)
		}
	case m.CallID != "" || m.Kind == protocol.MessageToolResult:
		// tolerant (§2.1): anything carrying a call id is a tool result,
		// whatever kind label rode on it
		b.start("user")
		b.cur.Content = append(b.cur.Content, anthropicBlock{Type: "tool_result", ToolUseID: m.CallID, Content: m.Text})
	case m.Kind == protocol.MessageUser:
		b.start("user")
		if m.Text != "" {
			b.cur.Content = append(b.cur.Content, anthropicBlock{Type: "text", Text: m.Text})
		}
	default: // assistant text and tool-call turns share the assistant side
		b.addAssistant(m)
	}
}

func (b *anthropicMsgs) addAssistant(m protocol.Message) {
	b.start("assistant")
	if m.Text != "" {
		b.cur.Content = append(b.cur.Content, anthropicBlock{Type: "text", Text: m.Text})
	}
	for _, c := range m.Calls {
		id := c.ID
		if id == "" {
			id = fmt.Sprintf("synth_%d", b.synth) // §2.1: missing ids synthesized
			b.synth++
		}
		b.cur.Content = append(b.cur.Content, anthropicBlock{
			Type:  "tool_use",
			ID:    id,
			Name:  c.Name,
			Input: objectArgs(c.Args),
		})
	}
}

// objectArgs coerces stored tool arguments to the JSON object tool_use
// input requires: empty or deviant payloads degrade to an empty object
// (§2.1) — the tool refuses in plain language rather than the round dying.
func objectArgs(args json.RawMessage) json.RawMessage {
	if len(args) > 0 && json.Valid(args) {
		return args
	}
	return json.RawMessage(`{}`)
}

// The Messages request: field-for-field the wire's own shape.
type anthropicRequest struct {
	Model      string               `json:"model"`
	MaxTokens  int64                `json:"max_tokens"`
	Messages   []anthropicMessage   `json:"messages"`
	System     []anthropicBlock     `json:"system,omitempty"`
	Tools      []anthropicTool      `json:"tools,omitempty"`
	ToolChoice *anthropicToolChoice `json:"tool_choice,omitempty"`
	Stream     bool                 `json:"stream"`
	Thinking   *anthropicThinking   `json:"thinking,omitempty"`
}

type anthropicMessage struct {
	Role    string           `json:"role"`
	Content []anthropicBlock `json:"content"`
}

// anthropicBlock is the content-block union: only the fields its Type
// names carry values.
type anthropicBlock struct {
	Type         string          `json:"type"`
	Text         string          `json:"text,omitempty"`
	ID           string          `json:"id,omitempty"`
	Name         string          `json:"name,omitempty"`
	Input        json.RawMessage `json:"input,omitempty"`
	ToolUseID    string          `json:"tool_use_id,omitempty"`
	Content      string          `json:"content,omitempty"`
	CacheControl *anthropicCache `json:"cache_control,omitempty"`
}

type anthropicTool struct {
	Name        string          `json:"name"`
	Description string          `json:"description,omitempty"`
	InputSchema json.RawMessage `json:"input_schema"`
}

type anthropicToolChoice struct {
	Type string `json:"type"`
	Name string `json:"name,omitempty"`
}

type anthropicThinking struct {
	Type string `json:"type"`
}

type anthropicCache struct {
	Type string `json:"type"`
}

// stream parses the SSE body into out, which it always closes. A caller
// cancellation ends quietly; any other failure surfaces as one typed
// WireError; a stream that ends without message_stop is a truncation and
// retriable (§3.4).
func (a *anthropicWire) stream(ctx context.Context, body io.ReadCloser, out chan<- WireEvent) {
	defer close(out)
	defer body.Close()
	st := newAnthropicStream(out, ctx.Done(), a.cfg.Model, a.prices)
	err := scanSSE(body, st.alive, st.event)
	if err != nil && !errors.Is(err, errSSEStop) {
		if ctx.Err() == nil {
			out <- WireEvent{Kind: WireFail, Err: streamErr(err)}
		}
		return
	}
	if !st.sawStop && ctx.Err() == nil {
		out <- WireEvent{Kind: WireFail, Err: wireErr(protocol.ErrRetriable, 0, "truncated", "stream ended before message_stop")}
	}
}

// anthropicStream accumulates one streamed reply: per-index block state
// and usage totals gathered across message_start/message_delta.
type anthropicStream struct {
	out     chan<- WireEvent
	done    <-chan struct{}
	model   string
	prices  Prices
	usage   anthropicUsage
	blocks  map[int]*anthropicBlockAcc
	synth   int
	sawStop bool
	emitted int // WireEvents delivered, the dispatch-per-event liveness baseline
}

// anthropicBlockAcc is one in-flight content block: tool input via the
// input_json_delta shards; text and thinking deltas stream out as they
// arrive and are never replayed.
type anthropicBlockAcc struct {
	typ    string
	id     string
	name   string
	shards strings.Builder
	input  json.RawMessage
}

func newAnthropicStream(out chan<- WireEvent, done <-chan struct{}, model string, prices Prices) *anthropicStream {
	return &anthropicStream{out: out, done: done, model: model, prices: prices, blocks: map[int]*anthropicBlockAcc{}}
}

// emit delivers one event, or reports that the consumer stopped caring.
func (s *anthropicStream) emit(ev WireEvent) bool {
	select {
	case s.out <- ev:
		s.emitted++
		return true
	case <-s.done:
		return false
	}
}

// alive reports wire liveness the face carries no payload for: an SSE
// keep-alive comment, an unparseable payload, or a parsed event that
// dispatches nothing hands streams — an unknown name (the real wire's
// ping among them), a signature_delta, a dropped error shape. Reaching
// the loop, it resets the stream-silence clock (§2.8) without touching
// the turn.
func (s *anthropicStream) alive() {
	s.emit(WireEvent{Kind: WireAlive})
}

// event handles one SSE event. Tolerant (§2.1): malformed JSON and
// unknown event names drop as wire liveness (§2.8) — a deviant provider
// degrades the round, never crashes it. A parsed event that dispatches
// nothing hands streams — a signature_delta, a usage-less message_delta,
// an unknown name — is liveness too (§2.8): receiving it re-arms the
// loop's clocks.
func (s *anthropicStream) event(name, data string) error {
	var ev anthropicSSE
	if err := json.Unmarshal([]byte(data), &ev); err != nil {
		s.alive()
		return nil
	}
	n := s.emitted
	switch name {
	case "message_start":
		s.messageStart(&ev)
	case "content_block_start":
		s.blockStart(&ev)
	case "content_block_delta":
		s.blockDelta(&ev)
	case "content_block_stop":
		s.blockStop(&ev)
	case "message_delta":
		s.messageDelta(&ev)
	default:
		if err := s.terminal(name, &ev); err != nil {
			return err
		}
	}
	if s.emitted == n {
		s.alive()
	}
	return nil
}

// terminal handles the events that can end the stream: message_stop and
// the wire's own error event. Events that dispatch nothing stay liveness
// by event()'s dispatch check.
func (s *anthropicStream) terminal(name string, ev *anthropicSSE) error {
	switch name {
	case "message_stop":
		if s.sawStop {
			return errSSEStop
		}
		s.sawStop = true
		return s.finish()
	case "error":
		if ev.Error == nil {
			return nil
		}
		return wireErr(classifyAnthropic(0, ev.Error.Type), 0, ev.Error.Type, ev.Error.Message)
	}
	return nil
}

func (s *anthropicStream) messageStart(ev *anthropicSSE) {
	if ev.Message != nil {
		s.usage = ev.Message.Usage
	}
}

func (s *anthropicStream) blockStart(ev *anthropicSSE) {
	if ev.ContentBlock == nil {
		return
	}
	cb := ev.ContentBlock
	acc := &anthropicBlockAcc{typ: cb.Type, id: cb.ID, name: cb.Name}
	if len(cb.Input) > 0 && !bytes.Equal(cb.Input, []byte("null")) {
		acc.input = cb.Input // a deviant provider delivering whole input up front (§2.1)
	}
	s.blocks[ev.Index] = acc
}

func (s *anthropicStream) blockDelta(ev *anthropicSSE) {
	acc := s.blocks[ev.Index]
	if acc == nil || ev.Delta == nil {
		return
	}
	switch ev.Delta.Type {
	case "text_delta":
		s.emit(WireEvent{Kind: WireText, Text: ev.Delta.Text})
	case "thinking_delta":
		s.emit(WireEvent{Kind: WireThinking, Text: ev.Delta.Thinking})
	case "input_json_delta":
		acc.shards.WriteString(ev.Delta.PartialJSON)
	}
	// signature_delta and novel delta types carry nothing hands streams.
}

// blockStop finalizes a content block: only tool_use blocks emit, as one
// complete WireToolCall with arguments accumulated across the
// input_json_delta shards (§3.4).
func (s *anthropicStream) blockStop(ev *anthropicSSE) {
	acc := s.blocks[ev.Index]
	delete(s.blocks, ev.Index)
	if acc == nil || acc.typ != "tool_use" {
		return
	}
	id := acc.id
	if id == "" {
		id = fmt.Sprintf("synth_%d", s.synth) // §2.1: missing ids synthesized
		s.synth++
	}
	s.emit(WireEvent{Kind: WireToolCall, Call: protocol.ToolCall{
		ID:   id,
		Name: acc.name,
		Args: tolerantArgs(acc.input, acc.shards.String()),
	}})
}

func (s *anthropicStream) messageDelta(ev *anthropicSSE) {
	if ev.Usage == nil {
		return
	}
	// message_delta's usage is cumulative; some proxies restate more of
	// it than the reference wire does — take whatever it states.
	apply := func(stated int64, have *int64) {
		if stated > 0 {
			*have = stated
		}
	}
	apply(ev.Usage.OutputTokens, &s.usage.OutputTokens)
	apply(ev.Usage.InputTokens, &s.usage.InputTokens)
	apply(ev.Usage.CacheReadInputTokens, &s.usage.CacheReadInputTokens)
	apply(ev.Usage.CacheCreationInputTokens, &s.usage.CacheCreationInputTokens)
}

// finish emits the request's usage event (§2.1): raw totals with cache at
// its real rates. The Messages wire never states cost, so the §3.4 chain
// falls to the price table or tokens-only.
func (s *anthropicStream) finish() error {
	u := Usage{
		InputTokens:      s.usage.InputTokens,
		OutputTokens:     s.usage.OutputTokens,
		CacheReadTokens:  s.usage.CacheReadInputTokens,
		CacheWriteTokens: s.usage.CacheCreationInputTokens,
	}.withCost(s.model, s.prices, nil)
	if !s.emit(WireEvent{Kind: WireUsage, Usage: u}) {
		return errSSEStop
	}
	return nil
}

// anthropicSSE is the union of every Messages stream event, decoded
// tolerantly: absent fields stay zero and unknown ones are ignored.
type anthropicSSE struct {
	Index   int `json:"index"`
	Message *struct {
		Usage anthropicUsage `json:"usage"`
	} `json:"message"`
	ContentBlock *anthropicBlockStart `json:"content_block"`
	Delta        *struct {
		Type        string `json:"type"`
		Text        string `json:"text"`
		Thinking    string `json:"thinking"`
		PartialJSON string `json:"partial_json"`
	} `json:"delta"`
	Usage *anthropicUsage     `json:"usage"`
	Error *anthropicErrorBody `json:"error"`
}

type anthropicBlockStart struct {
	Type  string          `json:"type"`
	ID    string          `json:"id"`
	Name  string          `json:"name"`
	Input json.RawMessage `json:"input"`
}

type anthropicUsage struct {
	InputTokens              int64 `json:"input_tokens"`
	OutputTokens             int64 `json:"output_tokens"`
	CacheCreationInputTokens int64 `json:"cache_creation_input_tokens"`
	CacheReadInputTokens     int64 `json:"cache_read_input_tokens"`
}

type anthropicErrorBody struct {
	Type    string `json:"type"`
	Message string `json:"message"`
}

// parseError classifies a non-2xx Messages response (§2.1).
func (a *anthropicWire) parseError(status int, body []byte) *WireError {
	var e struct {
		Error *anthropicErrorBody `json:"error"`
	}
	kind, msg := "", string(body)
	if json.Unmarshal(body, &e) == nil && e.Error != nil {
		kind, msg = e.Error.Type, e.Error.Message
	}
	return &WireError{Class: classifyAnthropic(status, kind), Status: status, Kind: kind, Msg: msg}
}

// classifyAnthropic maps Anthropic error types onto the taxonomy, with
// the status as fallback — decided on type, never message text (§2.1).
func classifyAnthropic(status int, kind string) error {
	switch kind {
	case "request_too_large":
		return protocol.ErrContextWindow
	case "billing_error":
		return protocol.ErrAPIExhausted
	case "rate_limit_error", "overloaded_error", "api_error", "timeout_error":
		return protocol.ErrRetriable
	}
	return classifyStatus(status)
}
