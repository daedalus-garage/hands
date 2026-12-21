package provider

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sort"
	"strings"

	"github.com/daedalus-garage/hands/protocol"
)

// openaiWire is the OpenAI-compatible /chat/completions face (§2.1, D12).
type openaiWire struct {
	wire
	url string
}

// Stream sends conv and streams the reply as WireEvents (§3.2). opts may
// clamp the request's output ceiling (the loop's preflight, §2.4).
func (o *openaiWire) Stream(ctx context.Context, conv []protocol.Message, tools []Tool, force string, opts ...CallOption) (<-chan WireEvent, error) {
	if err := checkStream(conv, tools, force); err != nil {
		return nil, err
	}
	body, err := json.Marshal(o.buildRequest(conv, tools, force, applyOpts(opts).maxOutput))
	if err != nil {
		return nil, wireErr(protocol.ErrTerminal, 0, "encode", err.Error())
	}
	// The request rides its own derived context (R3): the idle body's
	// timer cancels it to break a silent read without touching ctx, so
	// the trip surfaces as a retriable stream failure, never a kill.
	// stream still sees ctx — the caller's — so a caller cancellation
	// ends the stream quietly, as before.
	rctx, cancel := context.WithCancel(ctx)
	resp, err := o.do(rctx, func() (*http.Request, error) {
		req, err := http.NewRequestWithContext(rctx, http.MethodPost, o.url, bytes.NewReader(body))
		if err != nil {
			return nil, err
		}
		req.Header.Set("content-type", "application/json")
		req.Header.Set("accept", "text/event-stream")
		if o.cfg.Key != "" {
			req.Header.Set("authorization", "Bearer "+o.cfg.Key)
		}
		req.Header.Set("user-agent", "hands/"+Version)
		req.Header.Set("http-referer", appReferer)
		req.Header.Set("x-openrouter-title", appTitle)
		req.Header.Set("x-openrouter-categories", appCategories)
		return req, nil
	}, o.parseError)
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
		b := drainBody(resp, cancel, o.header)
		cancel()
		return nil, o.parseError(resp.StatusCode, b)
	}
	out := make(chan WireEvent, 64)
	go o.stream(ctx, &idleBody{r: resp.Body, idle: o.idle, cancel: cancel}, out)
	return out, nil
}

// buildRequest assembles the chat payload: the §4 knobs mapped per wire,
// the tools, and the forced tool_choice when one is named. maxOut
// overrides the configured output ceiling when positive (§2.4).
func (o *openaiWire) buildRequest(conv []protocol.Message, tools []Tool, force string, maxOut int64) *openaiRequest {
	out := o.maxOutput()
	if maxOut > 0 {
		out = maxOut
	}
	req := &openaiRequest{
		Model:               o.cfg.Model,
		Messages:            openaiMessages(conv),
		Stream:              true,
		MaxCompletionTokens: out,
		// ponytail: stream_options is how this wire carries streaming
		// usage; a deviant strict proxy that rejects it turns the round
		// terminal rather than token-blind.
		StreamOptions: &openaiStreamOptions{IncludeUsage: true},
	}
	// The thinking knobs (§4): the semantic dial derives the wire's effort
	// setting, a directly set dial overrides the derivation, and the
	// per-format fields ride as-is. Empty/absent = omit — default requests
	// stay byte-identical; a server that rejects a set field 400s
	// operator-owned, the same class as stream_options.
	// ponytail: "on" maps to the effort dial at its middle step; "off" and
	// "" omit it — the chat wire has no general off. ponytail #2:
	// max_completion_tokens is the current parameter name; servers old
	// enough to only know max_tokens fail terminal with a clear body.
	switch {
	case o.cfg.ReasoningEffort != "":
		req.ReasoningEffort = o.cfg.ReasoningEffort
	case o.cfg.Thinking == "on":
		req.ReasoningEffort = "medium"
	}
	req.EnableThinking = o.cfg.EnableThinking
	req.ChatTemplateKwargs = o.cfg.ChatTemplateKwargs
	// The sampler knobs: set ones ride under the serving stack's own field
	// names, unset ones stay nil and out of the body — the provider's
	// baked defaults apply, and default requests stay byte-identical. The
	// anthropic-face mismatch is refused where every path meets,
	// provider.New, like the thinking knobs.
	s := o.cfg.Sampler
	req.Temperature, req.TopP, req.TopK, req.MinP, req.Seed =
		s.Temperature, s.TopP, s.TopK, s.MinP, s.Seed
	req.FrequencyPenalty, req.PresencePenalty, req.RepetitionPenalty =
		s.FrequencyPenalty, s.PresencePenalty, s.RepetitionPenalty
	req.RepetitionContextSize, req.NoRepeatNgramSize, req.NgramWindow =
		s.RepetitionContextSize, s.NoRepeatNgramSize, s.NgramWindow
	req.XTCProbability, req.XTCThreshold = s.XTCProbability, s.XTCThreshold
	if force != "" {
		req.ToolChoice = &openaiToolChoice{Type: "function"}
		req.ToolChoice.Function.Name = force
	}
	for _, t := range tools {
		schema := t.Schema
		if len(schema) == 0 || !json.Valid(schema) {
			schema = json.RawMessage(`{"type":"object"}`)
		}
		req.Tools = append(req.Tools, openaiTool{
			Type:     "function",
			Function: openaiFnSpec{Name: t.Name, Description: t.Description, Parameters: schema},
		})
	}
	return req
}

func openaiMessages(conv []protocol.Message) []openaiMessage {
	b := &openaiMsgs{}
	for i := range conv {
		b.add(conv[i])
	}
	b.flush()
	return b.msgs
}

// openaiMsgs folds internal messages into chat form: assistant runs merge
// (text + tool_calls in one message), consecutive user texts merge, and
// each tool result is its own role:"tool" message keyed by call id.
type openaiMsgs struct {
	msgs  []openaiMessage
	cur   openaiMessage
	open  bool
	synth int
}

func (b *openaiMsgs) start(role string) {
	if !b.open || b.cur.Role != role {
		b.flush()
		b.cur = openaiMessage{Role: role}
		b.open = true
	}
}

func (b *openaiMsgs) flush() {
	if b.open && (b.cur.Content != "" || len(b.cur.ToolCalls) > 0) {
		b.msgs = append(b.msgs, b.cur)
	}
	b.open = false
	b.cur = openaiMessage{}
}

func (b *openaiMsgs) add(m protocol.Message) {
	switch {
	case m.Kind == protocol.MessageSystem:
		b.flush()
		if m.Text != "" {
			b.msgs = append(b.msgs, openaiMessage{Role: "system", Content: m.Text})
		}
	case m.CallID != "" || m.Kind == protocol.MessageToolResult:
		// tolerant (§2.1): anything carrying a call id is a tool result,
		// whatever kind label rode on it
		b.flush()
		b.msgs = append(b.msgs, openaiMessage{Role: "tool", ToolCallID: m.CallID, Content: m.Text})
	case m.Kind == protocol.MessageUser:
		b.start("user")
		b.cur.Content = joinText(b.cur.Content, m.Text)
	default: // assistant text and tool-call turns share the assistant side
		b.addAssistant(m)
	}
}

func (b *openaiMsgs) addAssistant(m protocol.Message) {
	b.start("assistant")
	b.cur.Content = joinText(b.cur.Content, m.Text)
	for _, c := range m.Calls {
		id := c.ID
		if id == "" {
			id = fmt.Sprintf("synth_%d", b.synth) // §2.1: missing ids synthesized
			b.synth++
		}
		b.cur.ToolCalls = append(b.cur.ToolCalls, openaiCallOut{
			ID:       id,
			Type:     "function",
			Function: openaiFnCall{Name: c.Name, Arguments: stringArgs(c.Args)},
		})
	}
}

// joinText merges two message texts the way runs merge: newline between,
// empty sides skipped.
func joinText(a, b string) string {
	switch {
	case a == "":
		return b
	case b == "":
		return a
	}
	return a + "\n\n" + b
}

// stringArgs renders stored tool arguments as the JSON text this wire
// carries: empty or deviant payloads degrade to an empty object (§2.1).
func stringArgs(args json.RawMessage) string {
	if len(args) > 0 && json.Valid(args) {
		return string(args)
	}
	return "{}"
}

// The chat request: field-for-field the wire's own shape.
type openaiRequest struct {
	Model               string               `json:"model"`
	Messages            []openaiMessage      `json:"messages"`
	Tools               []openaiTool         `json:"tools,omitempty"`
	ToolChoice          *openaiToolChoice    `json:"tool_choice,omitempty"`
	Stream              bool                 `json:"stream"`
	StreamOptions       *openaiStreamOptions `json:"stream_options,omitempty"`
	MaxCompletionTokens int64                `json:"max_completion_tokens,omitempty"`
	ReasoningEffort     string               `json:"reasoning_effort,omitempty"`
	EnableThinking      *bool                `json:"enable_thinking,omitempty"`
	ChatTemplateKwargs  map[string]any       `json:"chat_template_kwargs,omitempty"`
	// The sampler knobs: serving-stack field names verbatim, and pointers
	// with omitempty so only set knobs appear — an explicit zero still
	// sends, an unset one never becomes 0.
	Temperature           *float64 `json:"temperature,omitempty"`
	TopP                  *float64 `json:"top_p,omitempty"`
	TopK                  *int     `json:"top_k,omitempty"`
	MinP                  *float64 `json:"min_p,omitempty"`
	Seed                  *int     `json:"seed,omitempty"`
	FrequencyPenalty      *float64 `json:"frequency_penalty,omitempty"`
	PresencePenalty       *float64 `json:"presence_penalty,omitempty"`
	RepetitionPenalty     *float64 `json:"repetition_penalty,omitempty"`
	RepetitionContextSize *int     `json:"repetition_context_size,omitempty"`
	NoRepeatNgramSize     *int     `json:"no_repeat_ngram_size,omitempty"`
	NgramWindow           *int     `json:"ngram_window,omitempty"`
	XTCProbability        *float64 `json:"xtc_probability,omitempty"`
	XTCThreshold          *float64 `json:"xtc_threshold,omitempty"`
}

type openaiStreamOptions struct {
	IncludeUsage bool `json:"include_usage"`
}

type openaiMessage struct {
	Role string `json:"role"`
	// Content never omits the key: the chat schema requires content on
	// role:"tool" messages even when the result text is empty, and every
	// other flushed message has text or tool_calls by construction.
	Content    string          `json:"content"`
	ToolCalls  []openaiCallOut `json:"tool_calls,omitempty"`
	ToolCallID string          `json:"tool_call_id,omitempty"`
}

type openaiCallOut struct {
	ID       string       `json:"id"`
	Type     string       `json:"type"`
	Function openaiFnCall `json:"function"`
}

type openaiFnCall struct {
	Name      string `json:"name"`
	Arguments string `json:"arguments"`
}

type openaiTool struct {
	Type     string       `json:"type"`
	Function openaiFnSpec `json:"function"`
}

type openaiFnSpec struct {
	Name        string          `json:"name"`
	Description string          `json:"description,omitempty"`
	Parameters  json.RawMessage `json:"parameters"`
}

type openaiToolChoice struct {
	Type     string `json:"type"`
	Function struct {
		Name string `json:"name"`
	} `json:"function"`
}

// stream parses the SSE body into out, which it always closes. A caller
// cancellation ends quietly; any other failure surfaces as one typed
// WireError. A stream that ends without [DONE] still finishes: many
// compatible providers omit the sentinel (§2.1).
func (o *openaiWire) stream(ctx context.Context, body io.ReadCloser, out chan<- WireEvent) {
	defer close(out)
	defer body.Close()
	st := &openaiStream{out: out, done: ctx.Done(), model: o.cfg.Model, prices: o.prices, calls: map[int]*openaiCallAcc{}}
	err := scanSSE(body, st.alive, st.event)
	if err != nil && !errors.Is(err, errSSEStop) {
		if ctx.Err() == nil {
			out <- WireEvent{Kind: WireFail, Err: streamErr(err)}
		}
		return
	}
	if ctx.Err() == nil {
		st.finish()
	}
}

// openaiStream accumulates one streamed reply: tool-call shards per index
// until the stream ends, plus the usage chunk (stream_options.include_usage).
type openaiStream struct {
	out      chan<- WireEvent
	done     <-chan struct{}
	model    string
	prices   Prices
	calls    map[int]*openaiCallAcc
	usage    *openaiUsage
	synth    int
	finished bool
	emitted  int // WireEvents delivered, the dispatch-per-chunk liveness baseline
}

// openaiCallAcc is one in-flight tool call: OpenAI shards calls by index,
// id and name riding the first fragment, argument text across the rest.
type openaiCallAcc struct {
	id   string
	name string
	args strings.Builder
}

func (s *openaiStream) emit(ev WireEvent) bool {
	select {
	case s.out <- ev:
		s.emitted++
		return true
	case <-s.done:
		return false
	}
}

// alive reports wire liveness the face carries no payload for: an SSE
// keep-alive comment or a non-JSON data line. Reaching the loop, it
// resets the stream-silence clock (§2.8) without touching the turn.
func (s *openaiStream) alive() {
	s.emit(WireEvent{Kind: WireAlive})
}

// event handles one SSE chunk. Tolerant (§2.1): a non-JSON data line
// drops as wire liveness (§2.8) — a deviant provider degrades the round,
// never crashes it. A valid chunk that dispatches nothing hands streams —
// an empty-but-valid delta, a finish_reason, usage-only — is liveness too
// (§2.8): slow engines drip those during long prefills, and receiving
// them must re-arm the loop's clocks.
func (s *openaiStream) event(name, data string) error {
	if data == "[DONE]" {
		s.finish()
		return errSSEStop
	}
	var ch openaiChunk
	if err := json.Unmarshal([]byte(data), &ch); err != nil {
		s.alive()
		return nil
	}
	if ch.Error != nil {
		return s.wireFail(ch.Error)
	}
	n := s.emitted
	for _, c := range ch.Choices {
		s.delta(&c.Delta)
		for _, tc := range c.Delta.ToolCalls {
			s.shard(tc)
		}
	}
	if ch.Usage != nil {
		s.usage = ch.Usage
	}
	if s.emitted == n {
		s.alive()
	}
	return nil
}

func (s *openaiStream) delta(d *openaiDelta) {
	if text := string(d.Content); text != "" {
		s.emit(WireEvent{Kind: WireText, Text: text})
	}
	if thinking := firstNonEmpty(string(d.Reasoning), string(d.ReasoningAlt)); thinking != "" {
		s.emit(WireEvent{Kind: WireThinking, Text: thinking})
	}
}

// shard accumulates one tool-call fragment; the loop never sees it (§3.4).
func (s *openaiStream) shard(tc openaiShard) {
	acc := s.calls[tc.Index]
	if acc == nil {
		acc = &openaiCallAcc{}
		s.calls[tc.Index] = acc
	}
	if acc.id == "" {
		acc.id = tc.ID
	}
	if acc.name == "" {
		acc.name = tc.Function.Name
	}
	acc.args.WriteString(string(tc.Function.Arguments))
}

// finish emits the accumulated tool calls — arguments accumulated across
// shards, complete calls only (§3.4) — and the usage event, exactly once.
func (s *openaiStream) finish() {
	if s.finished {
		return
	}
	s.finished = true
	s.emitCalls()
	s.emitUsage()
}

func (s *openaiStream) emitCalls() {
	idxs := make([]int, 0, len(s.calls))
	for i := range s.calls {
		idxs = append(idxs, i)
	}
	sort.Ints(idxs)
	for _, i := range idxs {
		acc := s.calls[i]
		id := acc.id
		if id == "" {
			id = fmt.Sprintf("synth_%d", s.synth) // §2.1: missing ids synthesized
			s.synth++
		}
		s.emit(WireEvent{Kind: WireToolCall, Call: protocol.ToolCall{
			ID:   id,
			Name: acc.name,
			Args: tolerantArgs(nil, acc.args.String()),
		}})
	}
}

func (s *openaiStream) emitUsage() {
	if s.usage == nil {
		return
	}
	u := Usage{
		InputTokens:  s.usage.PromptTokens, // raw total, per the raw-totals contract
		OutputTokens: s.usage.CompletionTokens,
	}
	if s.usage.PromptDetails != nil {
		u.CacheReadTokens = s.usage.PromptDetails.CachedTokens
	}
	// prompt_tokens includes the cached subset on this wire, so the §3.4
	// chain bills the disjoint basis; the emitted Usage keeps raw totals.
	// ponytail: a reported cost is taken whenever the provider sends one
	// (OpenRouter-class). hands does not send their nonstandard
	// usage.include ask — vanilla OpenAI 400s on unknown arguments — so
	// the price table and tokens-only carry the rest of the §3.4 chain.
	cost := openaiCostBasis(u).withCost(s.model, s.prices, s.usage.Cost)
	u.CostDollars, u.CostSource = cost.CostDollars, cost.CostSource
	s.emit(WireEvent{Kind: WireUsage, Usage: u})
}

// openaiCostBasis returns u with cached tokens excluded from the
// input-rate bucket: prompt_tokens contains the cached subset on this
// wire (Anthropic's input_tokens excludes it), while withCost bills
// disjoint buckets (§2.1).
func openaiCostBasis(u Usage) Usage {
	u.InputTokens -= u.CacheReadTokens
	if u.InputTokens < 0 {
		u.InputTokens = 0 // deviant provider: cached exceeds the total
	}
	return u
}

// wireFail types an in-stream error chunk (§2.1): no status rides it, so
// classification goes by the provider's own type/code.
func (s *openaiStream) wireFail(e *openaiErrorBody) error {
	code := string(e.Code)
	return wireErr(classifyOpenAI(0, code, e.Type), 0, firstNonEmpty(code, e.Type), e.Message)
}

// openaiChunk is the union of every chat stream chunk, decoded tolerantly:
// absent fields stay zero and unknown ones are ignored.
type openaiChunk struct {
	Choices []openaiChoice   `json:"choices"`
	Usage   *openaiUsage     `json:"usage"`
	Error   *openaiErrorBody `json:"error"`
}

type openaiChoice struct {
	Delta        openaiDelta `json:"delta"`
	FinishReason string      `json:"finish_reason"`
}

type openaiDelta struct {
	Content      flexText      `json:"content"`
	Reasoning    flexText      `json:"reasoning_content"` // the effort dial's common delta name
	ReasoningAlt flexText      `json:"reasoning"`         // OpenRouter-class deviation
	ToolCalls    []openaiShard `json:"tool_calls"`
}

type openaiShard struct {
	Index    int    `json:"index"`
	ID       string `json:"id"`
	Function struct {
		Name      string   `json:"name"`
		Arguments flexArgs `json:"arguments"`
	} `json:"function"`
}

type openaiUsage struct {
	PromptTokens     int64 `json:"prompt_tokens"`
	CompletionTokens int64 `json:"completion_tokens"`
	TotalTokens      int64 `json:"total_tokens"`
	PromptDetails    *struct {
		CachedTokens int64 `json:"cached_tokens"`
	} `json:"prompt_tokens_details"`
	Cost *float64 `json:"cost"` // provider-reported cost (§3.4)
}

type openaiErrorBody struct {
	Message string `json:"message"`
	Type    string `json:"type"`
	// flexText is deliberate here: codes ride as string or number, and a
	// numeric one reads as "" — classification then falls back to
	// type/status, which carries it.
	Code flexText `json:"code"`
}

// flexText decodes the content shapes real providers send (§2.1): string,
// null, or a list of {text} parts. Anything else degrades to empty.
type flexText string

func (f *flexText) UnmarshalJSON(b []byte) error {
	switch {
	case len(b) == 0 || string(b) == "null":
		*f = ""
	case b[0] == '"':
		var s string
		if err := json.Unmarshal(b, &s); err != nil {
			return err
		}
		*f = flexText(s)
	case b[0] == '[':
		*f = flexParts(b)
	default:
		*f = ""
	}
	return nil
}

// flexParts concatenates a parts-list content shape; a deviant parts
// shape degrades to empty, never a crash (§2.1).
func flexParts(b []byte) flexText {
	var parts []struct {
		Text string `json:"text"`
	}
	if err := json.Unmarshal(b, &parts); err != nil {
		return ""
	}
	var sb strings.Builder
	for _, p := range parts {
		sb.WriteString(p.Text)
	}
	return flexText(sb.String())
}

// flexArgs decodes tool-call arguments arriving as a JSON string (the wire
// shape) or as a raw JSON value — usually a whole object (§2.1): both
// become argument text to accumulate.
type flexArgs string

func (f *flexArgs) UnmarshalJSON(b []byte) error {
	switch {
	case len(b) == 0 || string(b) == "null":
		*f = ""
	case b[0] == '"':
		var s string
		if err := json.Unmarshal(b, &s); err != nil {
			return err
		}
		*f = flexArgs(s)
	default:
		*f = flexArgs(b) // any JSON value is its own serialized text
	}
	return nil
}

// parseError classifies a non-2xx chat response (§2.1).
func (o *openaiWire) parseError(status int, body []byte) *WireError {
	var e struct {
		Error *openaiErrorBody `json:"error"`
	}
	code, kind, msg := "", "", string(body)
	if json.Unmarshal(body, &e) == nil && e.Error != nil {
		code, kind, msg = string(e.Error.Code), e.Error.Type, e.Error.Message
	}
	return &WireError{Class: classifyOpenAI(status, code, kind), Status: status, Kind: firstNonEmpty(code, kind), Msg: msg}
}

// classifyOpenAI maps OpenAI error codes and types onto the taxonomy;
// quota exhaustion and context overflow are classes of their own (§2.1).
func classifyOpenAI(status int, code, kind string) error {
	switch {
	case code == "insufficient_quota" || kind == "insufficient_quota":
		return protocol.ErrAPIExhausted
	case code == "context_length_exceeded" || kind == "context_length_exceeded":
		return protocol.ErrContextWindow
	case kind == "server_error":
		return protocol.ErrRetriable
	}
	return classifyStatus(status)
}
