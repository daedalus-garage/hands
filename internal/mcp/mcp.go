// Package mcp is the tools-only MCP client (spec 002 §7): tools/list and
// tools/call over JSON-RPC 2.0, on the two wires servers speak — the
// consumer-owned stdio pipes and streamable HTTP. An MCP tool is just
// another hands tool (§7.2): Tools renders a server's tool list as
// ordinary tools.Tool implementations under the mcp_<server>_<tool>
// prefix, and the composition root registers them into the standard set.
// hands never execs (R7): a stdio server's process is the consumer's — it
// execs the server, hands hands the pipes, drains the server's stderr as
// its log stream, and owns the process lifetime. A server that fails to
// connect or initialize yields no tools — absence, never stubs.
package mcp

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/daedalus-garage/hands/internal/tools"
)

// The client's policy numbers (§7.4): the call timeout is a 30 s default
// become a ctx deadline; the handshake gets its own window.
// ponytail: fixed policies — no knob has been asked for.
const (
	callTimeout = 30 * time.Second
	initTimeout = 30 * time.Second

	// protocolVersion is the MCP revision this client speaks; the server's
	// negotiated answer is accepted as spoken — the tools-only surface has
	// no version-dependent behavior.
	protocolVersion = "2025-06-18"
)

// Transport is the wire one server speaks MCP over (§7.4): a JSON-RPC
// message out, the session's next message back. Send must be safe for
// concurrent use — calls and decline replies may overlap from any number
// of goroutines; Recv is called from one — the client's reader. ctx ends
// the caller's send; Recv blocks until the next message or Close,
// whichever the wire allows.
type Transport interface {
	Send(ctx context.Context, msg []byte) error
	Recv(ctx context.Context) ([]byte, error)
	Close() error
}

// rpcMsg is one JSON-RPC 2.0 message in the loose shape the client needs:
// a response has ID and Result or Error; a server-initiated request has
// Method and ID; a notification only Method.
type rpcMsg struct {
	ID     json.RawMessage `json:"id,omitempty"`
	Result json.RawMessage `json:"result,omitempty"`
	Error  *rpcError       `json:"error,omitempty"`
	Method string          `json:"method,omitempty"`
	Params json.RawMessage `json:"params,omitempty"`
}

// rpcError is the JSON-RPC error object.
type rpcError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

func (e *rpcError) Error() string { return "json-rpc " + strconv.Itoa(e.Code) + ": " + e.Message }

// idKey normalizes a message id for matching: the client sends numbers and
// matches the reply's raw form, whitespace and quotes trimmed.
func idKey(id json.RawMessage) string { return string(bytes.Trim(id, "\" \t\r\n")) }

// Client is one connected MCP server, tools-only (§7.2): a reader
// goroutine runs for the client's life, matching responses to pending
// calls over channels (§7.4); server-initiated requests — sampling,
// elicitation, roots, all out of scope — are declined method-not-found,
// notifications dropped.
type Client struct {
	t   Transport
	ctx context.Context // the client's lifetime: call selects and decline sends

	mu     sync.Mutex
	nextID int64
	pend   map[string]chan rpcMsg
	done   chan struct{} // closed when the reader exits
}

// NewClient starts the reader and runs the initialize handshake. A server
// that cannot initialize returns an error and a closed transport.
func NewClient(ctx context.Context, t Transport) (*Client, error) {
	if ctx == nil || t == nil {
		return nil, fmt.Errorf("mcp: a client needs a context and a transport")
	}
	c := &Client{t: t, ctx: ctx, pend: map[string]chan rpcMsg{}, done: make(chan struct{})}
	go c.read()
	if err := c.initialize(); err != nil {
		_ = c.Close() // teardown on the failure path; the handshake error is the answer
		return nil, err
	}
	return c, nil
}

// initialize runs the MCP handshake: the initialize request, then the
// initialized notification that opens normal operation.
func (c *Client) initialize() error {
	ctx, cancel := context.WithTimeout(c.ctx, initTimeout)
	defer cancel()
	if _, err := c.call(ctx, "initialize", map[string]any{
		"protocolVersion": protocolVersion,
		"capabilities":    map[string]any{},
		"clientInfo":      map[string]any{"name": "hands", "version": "1"},
	}); err != nil {
		return fmt.Errorf("mcp: initialize: %w", err)
	}
	if err := c.t.Send(c.ctx, mustJSON(rpcMsg{Method: "notifications/initialized"})); err != nil {
		return fmt.Errorf("mcp: initialized notification: %w", err)
	}
	return nil
}

// ListTools returns the server's tool list, following pagination cursors
// until the list ends — a silently truncated list would register tools
// that are absent the moment the model reaches for one.
func (c *Client) ListTools(ctx context.Context) ([]Tool, error) {
	var out []Tool
	var cursor string
	for {
		params := map[string]any{}
		if cursor != "" {
			params["cursor"] = cursor
		}
		res, err := c.call(ctx, "tools/list", params)
		if err != nil {
			return nil, fmt.Errorf("mcp: tools/list: %w", err)
		}
		var page struct {
			Tools      []Tool `json:"tools"`
			NextCursor string `json:"nextCursor"`
		}
		if err := json.Unmarshal(res, &page); err != nil {
			return nil, fmt.Errorf("mcp: tools/list: %w", err)
		}
		out = append(out, page.Tools...)
		if page.NextCursor == "" {
			return out, nil
		}
		cursor = page.NextCursor
	}
}

// Tool is one entry of a server's tool list.
type Tool struct {
	Name        string          `json:"name"`
	Description string          `json:"description"`
	InputSchema json.RawMessage `json:"inputSchema"`
}

// CallTool proxies one tool call to the server (§7.4): the ctx deadline is
// the call's clock. The result is the text content joined; a result the
// server flagged isError is an error, as is a JSON-RPC error.
func (c *Client) CallTool(ctx context.Context, name string, args json.RawMessage) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, callTimeout)
	defer cancel()
	params := map[string]any{"name": name}
	if len(bytes.TrimSpace(args)) > 0 {
		params["arguments"] = args
	}
	res, err := c.call(ctx, "tools/call", params)
	if err != nil {
		return "", fmt.Errorf("mcp: tools/call %s: %w", name, err)
	}
	var out struct {
		Content []struct {
			Type string `json:"type"`
			Text string `json:"text"`
		} `json:"content"`
		IsError bool `json:"isError"`
	}
	if err := json.Unmarshal(res, &out); err != nil {
		return "", fmt.Errorf("mcp: tools/call %s: %w", name, err)
	}
	var texts []string
	for _, part := range out.Content {
		if part.Type == "text" {
			texts = append(texts, part.Text)
		}
	}
	text := strings.Join(texts, "\n")
	if out.IsError {
		return "", errors.New("the tool reported failure: " + text)
	}
	return text, nil
}

// Tools renders the server's tool list as ordinary hands tools (§7.2),
// prefixed mcp_<server>_<tool>; the composition root appends them to the
// standard set's Tools. allow names the server-side tools to register —
// mandatory by construction: a server whose every description rides into
// the context is a documented context-bloat failure, so there is no
// register-all default. Two allowed tools whose names sanitize to the same
// registered name refuse here: ambiguity never registers. Cross-server
// uniqueness rides the server names, which are the consumer's own
// registration arguments — distinct servers need distinct names.
func (c *Client) Tools(ctx context.Context, server string, allow ...string) ([]tools.Tool, error) {
	want := make(map[string]bool, len(allow))
	for _, a := range allow {
		want[a] = true
	}
	list, err := c.ListTools(ctx)
	if err != nil {
		return nil, err
	}
	prefix := "mcp_" + sanitize(server) + "_"
	var out []tools.Tool
	seen := map[string]string{} // registered name → the server-side tool that claimed it
	for _, d := range list {
		if !want[d.Name] {
			continue
		}
		name := prefix + sanitize(d.Name)
		if prev, dup := seen[name]; dup {
			return nil, fmt.Errorf("mcp %s: tools %q and %q both register as %s — rename one server-side", server, prev, d.Name, name)
		}
		seen[name] = d.Name
		out = append(out, mcpTool{c: c, remote: d.Name, name: name, desc: d.Description, schema: d.InputSchema})
	}
	return out, nil
}

// Close tears the transport down; the reader exits and pending calls fail.
func (c *Client) Close() error { return c.t.Close() }

// call sends one request and waits for the matching response: the id is
// matched over the pending channel the reader feeds (§7.4). The caller's
// ctx bounds the wait; an abandoned call leaves its id unclaimed.
func (c *Client) call(ctx context.Context, method string, params any) (json.RawMessage, error) {
	c.mu.Lock()
	c.nextID++
	id := strconv.FormatInt(c.nextID, 10)
	ch := make(chan rpcMsg, 1)
	c.pend[id] = ch
	c.mu.Unlock()
	defer func() {
		c.mu.Lock()
		delete(c.pend, id)
		c.mu.Unlock()
	}()
	if err := c.t.Send(ctx, mustJSON(rpcMsg{ID: json.RawMessage(id), Method: method, Params: mustJSON(params)})); err != nil {
		return nil, err
	}
	select {
	case res := <-ch:
		if res.Error != nil {
			return nil, res.Error
		}
		return res.Result, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-c.done:
		return nil, errors.New("mcp: server connection closed")
	}
}

// read is the per-server reader goroutine (§7.4): every message the server
// sends is matched — a response wakes its pending call's channel,
// a server-initiated request is declined, a notification is dropped. It
// lives until the transport fails or Close ends it.
func (c *Client) read() {
	defer close(c.done)
	defer c.failPending()
	for {
		raw, err := c.t.Recv(c.ctx)
		if err != nil {
			return
		}
		var msg rpcMsg
		if err := json.Unmarshal(raw, &msg); err != nil {
			continue // not a JSON-RPC message: skip
		}
		switch {
		case msg.Method != "" && len(msg.ID) > 0:
			// Off the read path: a decline is a write, and on an
			// unbuffered full-duplex wire the peer may be parked writing
			// the very response this reader must consume next — a
			// synchronous decline here deadlocks both sides.
			go c.decline(msg.ID)
		case msg.Method != "":
			// A notification: nothing in the tools-only surface needs one.
		default:
			if ch := c.take(idKey(msg.ID)); ch != nil {
				ch <- msg
			}
		}
	}
}

// take claims the pending channel for id, if a call still waits on it.
func (c *Client) take(id string) chan rpcMsg {
	c.mu.Lock()
	defer c.mu.Unlock()
	ch := c.pend[id]
	delete(c.pend, id)
	return ch
}

// decline answers a server-initiated request with method-not-found: a
// server awaiting a reply must never stall the wire.
func (c *Client) decline(id json.RawMessage) {
	msg := rpcMsg{ID: id, Error: &rpcError{Code: -32601, Message: "hands speaks tools/list and tools/call only"}}
	_ = c.t.Send(c.ctx, mustJSON(msg))
}

// failPending releases every call still waiting when the reader exits.
func (c *Client) failPending() {
	c.mu.Lock()
	defer c.mu.Unlock()
	for id, ch := range c.pend {
		ch <- rpcMsg{Error: &rpcError{Code: -32000, Message: "connection closed"}}
		delete(c.pend, id)
	}
}

// mustJSON marshals v — always a value this package built — and panics on
// the impossible failure rather than threading an error through every call.
func mustJSON(v any) []byte {
	raw, err := json.Marshal(v)
	if err != nil {
		panic(fmt.Sprintf("mcp: %v", err))
	}
	return raw
}

// sanitize maps a name onto the tool-name alphabet both wires accept
// ([a-zA-Z0-9_-]); every other rune becomes '_'.
func sanitize(s string) string {
	return strings.Map(func(r rune) rune {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9', r == '_', r == '-':
			return r
		}
		return '_'
	}, s)
}

// mcpTool is one server tool as an ordinary tools.Tool (§7.2): the schema
// teaches the arguments, the call is a proxied tools/call, and failures
// speak the existing error-prefix vocabulary — no new taxonomy.
type mcpTool struct {
	c      *Client
	remote string // the server's own tool name
	name   string // the registered, prefixed name
	desc   string
	schema json.RawMessage
}

func (t mcpTool) Def() (string, json.RawMessage) {
	// The teaching description rides the schema's description field, the
	// house convention for tool schemas.
	var schema map[string]any
	if err := json.Unmarshal(t.schema, &schema); err != nil || schema == nil {
		schema = map[string]any{"type": "object"}
	}
	if t.desc != "" {
		schema["description"] = t.desc
	}
	raw, err := json.Marshal(schema)
	if err != nil {
		raw = []byte(`{"type": "object"}`)
	}
	return t.name, raw
}

func (t mcpTool) Call(ctx context.Context, args json.RawMessage) string {
	text, err := t.c.CallTool(ctx, t.remote, args)
	if err != nil {
		return "error: " + err.Error()
	}
	return text
}

// PipeTransport speaks MCP over a connected server's stdio pipes (§7.4):
// one JSON-RPC message per line, the framing the MCP stdio transport
// defines. ponytail: the write carries no ctx deadline — a live server
// consumes small JSON frames from the pipe buffer, a dead one fails the
// write immediately, and a wedged server is the consumer's process to
// manage.
type PipeTransport struct {
	mu      sync.Mutex
	w       io.Writer
	br      *bufio.Reader
	closers []io.Closer
}

// NewPipe wraps a server's stdin (w) and stdout (r) as a Transport.
func NewPipe(w io.Writer, r io.Reader) *PipeTransport {
	t := &PipeTransport{w: w, br: bufio.NewReader(r)}
	if c, ok := w.(io.Closer); ok {
		t.closers = append(t.closers, c)
	}
	if c, ok := r.(io.Closer); ok {
		t.closers = append(t.closers, c)
	}
	return t
}

// Send writes one message as one line; writes are serialized because the
// reader's decline replies share the wire.
func (t *PipeTransport) Send(_ context.Context, msg []byte) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	_, err := t.w.Write(append(bytes.TrimSpace(msg), '\n'))
	return err
}

// Recv reads the next line-framed message, blocking until one arrives or
// Close ends the pipe.
func (t *PipeTransport) Recv(_ context.Context) ([]byte, error) {
	line, err := t.br.ReadBytes('\n')
	if err != nil {
		return nil, err
	}
	return bytes.TrimSpace(line), nil
}

// Close closes the pipes handed to it that are closable — a stdio server
// treats stdin EOF as its shutdown. Idempotent.
func (t *PipeTransport) Close() error {
	t.mu.Lock()
	defer t.mu.Unlock()
	var first error
	for _, c := range t.closers {
		if err := c.Close(); err != nil && first == nil {
			first = err
		}
	}
	t.closers = nil
	return first
}

// HTTPTransport speaks MCP over streamable HTTP (§7.4): each message is
// one POST to the server URL; the answer comes back on the POST's own
// response — a JSON body staged directly, or a server-side event stream a
// pump stages until the server closes it. The session id the server
// assigns rides every later request. Auth is the consumer-supplied
// headers (§7.2 — no OAuth in core).
type HTTPTransport struct {
	url     string
	headers map[string]string
	client  *http.Client

	mu      sync.Mutex
	session string
	bodies  []io.ReadCloser // open event streams, closed on Close
	staged  chan []byte
	closed  chan struct{}
	once    sync.Once
}

// NewHTTP speaks streamable HTTP to the server at url; headers ride every
// request (credentials, or the Mcp-Session-Id of a session resumed
// consumer-side).
func NewHTTP(url string, headers map[string]string) *HTTPTransport {
	return &HTTPTransport{
		url:     url,
		headers: headers,
		client:  &http.Client{},
		staged:  make(chan []byte, 64),
		closed:  make(chan struct{}),
	}
}

// Send POSTs one message. A JSON answer is staged for the next Recv; an
// event stream gets a pump goroutine staging its messages until the
// server closes it. A 202 (an accepted notification) stages nothing.
func (t *HTTPTransport) Send(ctx context.Context, msg []byte) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, t.url, bytes.NewReader(msg))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json, text/event-stream")
	for k, v := range t.headers {
		req.Header.Set(k, v)
	}
	t.mu.Lock()
	if t.session != "" {
		req.Header.Set("Mcp-Session-Id", t.session)
	}
	t.mu.Unlock()
	resp, err := t.client.Do(req)
	if err != nil {
		return err
	}
	if s := resp.Header.Get("Mcp-Session-Id"); s != "" {
		t.mu.Lock()
		t.session = s
		t.mu.Unlock()
	}
	switch {
	case resp.StatusCode == http.StatusAccepted:
		resp.Body.Close()
		return nil
	case resp.StatusCode >= 300:
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		resp.Body.Close()
		return fmt.Errorf("mcp: http %d: %s", resp.StatusCode, body)
	}
	ctype, _, _ := mime.ParseMediaType(resp.Header.Get("Content-Type"))
	if ctype != "text/event-stream" {
		body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
		resp.Body.Close()
		if err != nil {
			return err
		}
		t.stage(body)
		return nil
	}
	t.mu.Lock()
	t.bodies = append(t.bodies, resp.Body)
	t.mu.Unlock()
	go t.pump(resp.Body)
	return nil
}

// pump stages one event stream's messages until the server closes it: the
// data lines of an event joined are the JSON-RPC message.
func (t *HTTPTransport) pump(body io.ReadCloser) {
	defer func() {
		t.mu.Lock()
		t.bodies = slices.DeleteFunc(t.bodies, func(c io.ReadCloser) bool { return c == body })
		t.mu.Unlock()
		body.Close()
	}()
	var data []string
	flush := func() {
		if len(data) == 0 {
			return
		}
		msg := strings.Join(data, "\n")
		data = nil
		if strings.TrimSpace(msg) != "" {
			t.stage([]byte(msg))
		}
	}
	br := bufio.NewReader(body)
	for {
		line, err := br.ReadString('\n')
		trimmed := strings.TrimRight(line, "\r\n")
		switch {
		case trimmed == "":
			flush()
		case strings.HasPrefix(trimmed, "data:"):
			data = append(data, strings.TrimSpace(strings.TrimPrefix(trimmed, "data:")))
		}
		if err != nil {
			flush()
			return
		}
	}
}

// stage queues one message for Recv; after Close it drops them.
func (t *HTTPTransport) stage(msg []byte) {
	select {
	case t.staged <- msg:
	case <-t.closed:
	}
}

// Recv returns the next staged message, blocking until one arrives or
// Close ends the transport.
func (t *HTTPTransport) Recv(_ context.Context) ([]byte, error) {
	select {
	case msg := <-t.staged:
		return msg, nil
	case <-t.closed:
		return nil, errors.New("mcp: http transport closed")
	}
}

// Close ends the transport: open event streams close (their pumps exit),
// pending stages drop. Idempotent.
func (t *HTTPTransport) Close() error {
	t.once.Do(func() { close(t.closed) })
	t.mu.Lock()
	bodies := t.bodies
	t.bodies = nil
	t.mu.Unlock()
	var first error
	for _, b := range bodies {
		if err := b.Close(); err != nil && first == nil {
			first = err
		}
	}
	return first
}
