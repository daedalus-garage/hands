package mcp_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/daedalus-garage/hands/internal/mcp"
)

// The tools-only MCP client (spec 002 §7): tools/list and tools/call over
// JSON-RPC 2.0 on the two wires — consumer-owned stdio pipes and streamable
// HTTP. An MCP tool is just another hands tool under the mcp_<server>_<tool>
// prefix; a dead server yields absence, never stubs; server-initiated
// requests are declined; hands never execs (R7), so transports are fed
// pipes and URLs, never process launches.

// fakeTransport is a scripted wire: Send records each message and (for
// requests — messages carrying an id and no error) hands it to serve; the
// reply, if any, is staged for Recv. Messages pushed directly land in the
// same queue, which is how tests play the server side.
type fakeTransport struct {
	mu    sync.Mutex
	sent  []map[string]any
	serve func(req map[string]any) []byte

	inbox chan []byte
	done  chan struct{}
	once  sync.Once
}

func newFakeTransport() *fakeTransport {
	return &fakeTransport{inbox: make(chan []byte, 32), done: make(chan struct{})}
}

func (t *fakeTransport) Send(_ context.Context, msg []byte) error {
	var m map[string]any
	if err := json.Unmarshal(msg, &m); err != nil {
		m = nil
	}
	t.mu.Lock()
	t.sent = append(t.sent, m)
	serve := t.serve
	t.mu.Unlock()
	if serve != nil && m != nil {
		if _, hasID := m["id"]; hasID {
			if _, hasErr := m["error"]; !hasErr {
				if out := serve(m); out != nil {
					t.inbox <- out
				}
			}
		}
	}
	return nil
}

func (t *fakeTransport) Recv(_ context.Context) ([]byte, error) {
	select {
	case m := <-t.inbox:
		return m, nil
	case <-t.done:
		return nil, errors.New("transport closed")
	}
}

func (t *fakeTransport) Close() error {
	t.once.Do(func() { close(t.done) })
	return nil
}

func (t *fakeTransport) push(msg string) { t.inbox <- []byte(msg) }

func (t *fakeTransport) record() []map[string]any {
	t.mu.Lock()
	defer t.mu.Unlock()
	return append([]map[string]any(nil), t.sent...)
}

func rpcResult(req map[string]any, result any) []byte {
	b, _ := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": req["id"], "result": result})
	return b
}

func rpcError(req map[string]any, code int, message string) []byte {
	b, _ := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": req["id"],
		"error": map[string]any{"code": code, "message": message}})
	return b
}

func initServe(req map[string]any) []byte {
	if req["method"] == "initialize" {
		return rpcResult(req, map[string]any{"protocolVersion": "2025-06-18"})
	}
	return nil
}

func newTestClient(t *testing.T, serve func(map[string]any) []byte) (*mcp.Client, *fakeTransport) {
	t.Helper()
	tr := newFakeTransport()
	tr.serve = serve
	c, err := mcp.NewClient(context.Background(), tr)
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	t.Cleanup(func() { c.Close() })
	return c, tr
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

// The handshake: the initialize request carries the client's identity and
// the protocol revision, and the initialized notification opens normal
// operation without an id.
func TestNewClientHandshake(t *testing.T) {
	_, tr := newTestClient(t, initServe)

	sent := tr.record()
	if len(sent) != 2 {
		t.Fatalf("%d messages sent, want initialize + initialized", len(sent))
	}
	if sent[0]["method"] != "initialize" {
		t.Fatalf("first message is %v, want the initialize request", sent[0]["method"])
	}
	params, _ := sent[0]["params"].(map[string]any)
	if params["protocolVersion"] != "2025-06-18" {
		t.Errorf("initialize speaks %v, want the pinned revision", params["protocolVersion"])
	}
	info, _ := params["clientInfo"].(map[string]any)
	if info["name"] != "hands" {
		t.Errorf("clientInfo is %v, want the hands identity", params["clientInfo"])
	}
	if sent[1]["method"] != "notifications/initialized" {
		t.Errorf("second message is %v, want the initialized notification", sent[1]["method"])
	}
	if _, hasID := sent[1]["id"]; hasID {
		t.Error("the initialized notification carries an id, want none")
	}
}

// A server that cannot initialize yields a client error and a closed
// transport — no tools ride a broken handshake.
func TestNewClientInitFailureClosesTransport(t *testing.T) {
	tr := newFakeTransport()
	tr.serve = func(req map[string]any) []byte { return rpcError(req, -32601, "version refused") }
	if _, err := mcp.NewClient(context.Background(), tr); err == nil {
		t.Fatal("NewClient over a refusing server succeeded, want an error")
	}
	select {
	case <-tr.done:
	default:
		t.Error("the transport was not closed after the failed handshake")
	}
}

// tools/list follows pagination cursors to the end — a silently truncated
// list would register tools that vanish the moment the model reaches for one.
func TestListToolsFollowsPagination(t *testing.T) {
	c, tr := newTestClient(t, func(req map[string]any) []byte {
		if req["method"] != "tools/list" {
			return initServe(req)
		}
		params, _ := req["params"].(map[string]any)
		if _, more := params["cursor"]; !more {
			return rpcResult(req, map[string]any{
				"tools":      []map[string]any{{"name": "alpha"}, {"name": "beta"}},
				"nextCursor": "c1",
			})
		}
		return rpcResult(req, map[string]any{"tools": []map[string]any{{"name": "gamma"}}})
	})

	got, err := c.ListTools(context.Background())
	if err != nil {
		t.Fatalf("ListTools: %v", err)
	}
	var names []string
	for _, tool := range got {
		names = append(names, tool.Name)
	}
	if strings.Join(names, ",") != "alpha,beta,gamma" {
		t.Errorf("tool list is %v, want the pages joined in order", names)
	}
	lists := 0
	for _, m := range tr.record() {
		if m["method"] == "tools/list" {
			lists++
		}
	}
	if lists != 2 {
		t.Errorf("%d tools/list requests, want one per page", lists)
	}
}

func TestListToolsMapsWireError(t *testing.T) {
	c, _ := newTestClient(t, func(req map[string]any) []byte {
		if req["method"] == "tools/list" {
			return rpcError(req, -32000, "server broke")
		}
		return initServe(req)
	})
	if _, err := c.ListTools(context.Background()); err == nil || !strings.Contains(err.Error(), "server broke") {
		t.Fatalf("error %v, want the server's message surfaced", err)
	}
}

// tools/call: text content joins, non-text content drops, the server's
// isError flag and JSON-RPC errors are errors, and empty arguments send no
// arguments key at all.
func TestCallTool(t *testing.T) {
	serve := func(req map[string]any) []byte {
		if req["method"] == "tools/call" {
			return rpcResult(req, map[string]any{"content": []map[string]any{
				{"type": "text", "text": "alpha"},
				{"type": "image", "data": "zzz"},
				{"type": "text", "text": "omega"},
			}})
		}
		return initServe(req)
	}
	c, tr := newTestClient(t, serve)

	text, err := c.CallTool(context.Background(), "probe", json.RawMessage(`{"x":1}`))
	if err != nil {
		t.Fatalf("CallTool: %v", err)
	}
	if text != "alpha\nomega" {
		t.Errorf("result text is %q, want the text parts joined", text)
	}
	var last map[string]any
	for _, m := range tr.record() {
		if m["method"] == "tools/call" {
			last = m
		}
	}
	params, _ := last["params"].(map[string]any)
	if params["name"] != "probe" {
		t.Errorf("call params name is %v, want the remote tool name", params["name"])
	}
	if args, ok := params["arguments"].(map[string]any); !ok || args["x"] != float64(1) {
		t.Errorf("call params arguments is %v, want the call's args passed through", params["arguments"])
	}

	if text, err := c.CallTool(context.Background(), "probe", nil); err != nil || text != "alpha\nomega" {
		t.Errorf("call with empty args: (%q, %v), want success", text, err)
	}
	for _, m := range tr.record() {
		if m["method"] == "tools/call" {
			if params, _ := m["params"].(map[string]any); len(params) == 1 {
				if _, has := params["arguments"]; has {
					t.Error("empty arguments still sent an arguments key")
				}
			}
		}
	}
}

func TestCallToolReportsIsError(t *testing.T) {
	c, _ := newTestClient(t, func(req map[string]any) []byte {
		if req["method"] == "tools/call" {
			return rpcResult(req, map[string]any{
				"isError": true,
				"content": []map[string]any{{"type": "text", "text": "the file is gone"}},
			})
		}
		return initServe(req)
	})
	_, err := c.CallTool(context.Background(), "probe", nil)
	if err == nil || !strings.Contains(err.Error(), "the file is gone") {
		t.Fatalf("error %v, want the flagged failure's text", err)
	}
}

func TestCallToolMapsWireError(t *testing.T) {
	c, _ := newTestClient(t, func(req map[string]any) []byte {
		if req["method"] == "tools/call" {
			return rpcError(req, -32000, "tool not found")
		}
		return initServe(req)
	})
	if _, err := c.CallTool(context.Background(), "probe", nil); err == nil || !strings.Contains(err.Error(), "tool not found") {
		t.Fatalf("error %v, want the JSON-RPC error surfaced", err)
	}
}

// The ctx deadline is the call's clock: an unresponsive server fails the
// call instead of wedging the round (§7.4).
func TestCallToolBoundedByCallerDeadline(t *testing.T) {
	c, _ := newTestClient(t, func(req map[string]any) []byte {
		if req["method"] == "tools/call" {
			return nil // never answers
		}
		return initServe(req)
	})
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if _, err := c.CallTool(ctx, "slow", nil); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("error %v, want the deadline exceeded", err)
	}
}

// Tools renders only the allowed server tools under the mcp_<server>_<tool>
// prefix; the allowlist is mandatory — there is no register-all default —
// and a call proxies under the server's own tool name.
func TestToolsRegistersOnlyAllowedUnderPrefix(t *testing.T) {
	var lastCall string
	c, _ := newTestClient(t, func(req map[string]any) []byte {
		switch req["method"] {
		case "tools/list":
			return rpcResult(req, map[string]any{"tools": []map[string]any{
				{"name": "alpha", "description": "d1", "inputSchema": json.RawMessage(`{"type":"object","properties":{}}`)},
				{"name": "beta"},
				{"name": "we ird"},
			}})
		case "tools/call":
			params, _ := req["params"].(map[string]any)
			lastCall, _ = params["name"].(string)
			return rpcResult(req, map[string]any{"content": []map[string]any{{"type": "text", "text": "called"}}})
		}
		return initServe(req)
	})

	got, err := c.Tools(context.Background(), "srv", "alpha", "we ird")
	if err != nil {
		t.Fatalf("Tools: %v", err)
	}
	if len(got) != 2 {
		t.Fatalf("%d tools registered, want alpha and we ird — beta is not allowed", len(got))
	}
	name, schema := got[0].Def()
	if name != "mcp_srv_alpha" {
		t.Errorf("first tool is %q, want the prefixed mcp_srv_alpha", name)
	}
	var decoded map[string]any
	if err := json.Unmarshal(schema, &decoded); err != nil {
		t.Fatalf("schema is not JSON: %v", err)
	}
	if decoded["description"] != "d1" {
		t.Errorf("schema description is %v, want the server's teaching line", decoded["description"])
	}
	if second, _ := got[1].Def(); second != "mcp_srv_we_ird" {
		t.Errorf("second tool is %q, want the sanitized mcp_srv_we_ird", second)
	}

	// The call proxies to the remote name, not the registered prefix.
	if out := got[0].Call(context.Background(), json.RawMessage(`{"x":1}`)); out != "called" {
		t.Errorf("tool call returned %q, want the server's text", out)
	}
	if lastCall != "alpha" {
		t.Errorf("proxy called %q, want the server's own tool name", lastCall)
	}
}

// An MCP tool's failure is plain-language error text in the house
// vocabulary — no new taxonomy (§7.2).
func TestMCPToolFailureIsErrorText(t *testing.T) {
	c, _ := newTestClient(t, func(req map[string]any) []byte {
		switch req["method"] {
		case "tools/list":
			return rpcResult(req, map[string]any{"tools": []map[string]any{{"name": "alpha"}}})
		case "tools/call":
			return rpcError(req, -32000, "the server refused")
		}
		return initServe(req)
	})
	got, err := c.Tools(context.Background(), "srv", "alpha")
	if err != nil {
		t.Fatalf("Tools: %v", err)
	}
	if out := got[0].Call(context.Background(), nil); !strings.HasPrefix(out, "error: ") || !strings.Contains(out, "the server refused") {
		t.Errorf("tool call returned %q, want the error-prefix text", out)
	}
}

// A server that fails its tool listing leaves no tools behind — absence,
// never stubs (§7.2).
func TestToolsOfDeadServerAreAbsent(t *testing.T) {
	c, _ := newTestClient(t, func(req map[string]any) []byte {
		if req["method"] == "tools/list" {
			return rpcError(req, -32000, "connection refused")
		}
		return initServe(req)
	})
	got, err := c.Tools(context.Background(), "srv", "alpha")
	if err == nil {
		t.Fatal("Tools over a dead server succeeded, want an error")
	}
	if len(got) != 0 {
		t.Errorf("%d tools came back from a dead server, want none", len(got))
	}
}

// The empty allowlist registers nothing: description bloat is bounded by
// construction (§7.2).
func TestToolsWithEmptyAllowlistRegistersNothing(t *testing.T) {
	c, _ := newTestClient(t, func(req map[string]any) []byte {
		if req["method"] == "tools/list" {
			return rpcResult(req, map[string]any{"tools": []map[string]any{{"name": "alpha"}}})
		}
		return initServe(req)
	})
	got, err := c.Tools(context.Background(), "srv")
	if err != nil || len(got) != 0 {
		t.Errorf("Tools with no allowlist = (%v, %v), want no tools and no error", got, err)
	}
}

// Server-initiated requests — sampling, elicitation, roots, all out of
// scope — are declined method-not-found, so a waiting server never stalls
// the wire (§7.2).
func TestServerRequestsAreDeclined(t *testing.T) {
	c, tr := newTestClient(t, initServe)
	defer c.Close()

	tr.push(`{"jsonrpc":"2.0","id":9,"method":"sampling/createMessage","params":{}}`)
	waitFor(t, "the method-not-found decline", func() bool {
		for _, m := range tr.record() {
			if e, ok := m["error"].(map[string]any); ok && m["id"] == float64(9) && e["code"] == float64(-32601) {
				return true
			}
		}
		return false
	})
}

// Notifications are dropped without disturbing response-id matching.
func TestNotificationsDoNotDisturbCallMatching(t *testing.T) {
	c, tr := newTestClient(t, func(req map[string]any) []byte {
		if req["method"] == "tools/list" {
			return rpcResult(req, map[string]any{"tools": []map[string]any{{"name": "alpha"}}})
		}
		return initServe(req)
	})
	tr.push(`{"jsonrpc":"2.0","method":"notifications/noise"}`)
	tr.push(`{"jsonrpc":"2.0","method":"another/one"}`)

	got, err := c.ListTools(context.Background())
	if err != nil || len(got) != 1 {
		t.Errorf("ListTools after notifications = (%v, %v), want one tool", got, err)
	}
}

// Close fails every call still waiting — the reader exits and pending ids
// are released (§7.4).
func TestCloseFailsInFlightCall(t *testing.T) {
	c, tr := newTestClient(t, func(req map[string]any) []byte {
		if req["method"] == "tools/call" {
			return nil // the server hangs
		}
		return initServe(req)
	})
	errc := make(chan error, 1)
	go func() {
		_, err := c.CallTool(context.Background(), "slow", nil)
		errc <- err
	}()
	waitFor(t, "the call to reach the wire", func() bool {
		for _, m := range tr.record() {
			if m["method"] == "tools/call" {
				return true
			}
		}
		return false
	})
	c.Close()
	select {
	case err := <-errc:
		if err == nil || !strings.Contains(err.Error(), "closed") {
			t.Errorf("in-flight call after Close returned %v, want a closed-connection error", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the in-flight call outlived Close")
	}
}

// countedCloser records Close calls; it is a no-op Reader and Writer, so it
// can stand in for either pipe end.
type countedCloser struct {
	mu     sync.Mutex
	closed int
}

func (c *countedCloser) Read([]byte) (int, error)    { return 0, io.EOF }
func (c *countedCloser) Write(b []byte) (int, error) { return len(b), nil }
func (c *countedCloser) Close() error {
	c.mu.Lock()
	c.closed++
	c.mu.Unlock()
	return nil
}

func (c *countedCloser) closes() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.closed
}

// PipeTransport frames one JSON-RPC message per line: trimmed on read,
// newline-terminated on write, and Close releases the handed pipes once.
func TestPipeTransportFramesLines(t *testing.T) {
	var out bytes.Buffer
	tr := mcp.NewPipe(&out, strings.NewReader("{\"a\":1}\n   {\"b\": 2}  \n"))

	m1, err := tr.Recv(context.Background())
	if err != nil || string(m1) != `{"a":1}` {
		t.Fatalf("first message (%q, %v), want the trimmed line", m1, err)
	}
	m2, err := tr.Recv(context.Background())
	if err != nil || string(m2) != `{"b": 2}` {
		t.Fatalf("second message (%q, %v), want the trimmed line", m2, err)
	}
	if err := tr.Send(context.Background(), []byte("  {\"x\":1}  ")); err != nil {
		t.Fatalf("Send: %v", err)
	}
	if out.String() != "{\"x\":1}\n" {
		t.Errorf("wire holds %q, want one newline-terminated frame", out.String())
	}
}

func TestPipeCloseClosesHandedPipes(t *testing.T) {
	w, r := &countedCloser{}, &countedCloser{}
	tr := mcp.NewPipe(w, r)
	if err := tr.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if w.closes() != 1 || r.closes() != 1 {
		t.Errorf("closes: w %d r %d, want each pipe closed once", w.closes(), r.closes())
	}
	if err := tr.Close(); err != nil {
		t.Errorf("second Close: %v, want an idempotent nil", err)
	}
	if w.closes() != 1 || r.closes() != 1 {
		t.Errorf("closes after the second Close: w %d r %d, want still one each", w.closes(), r.closes())
	}
}

// HTTPTransport, JSON answer: the response body is staged for Recv, the
// assigned session id rides every later request, and the caller's headers
// (credentials) go out on each POST.
func TestHTTPTransportJSONRoundTripAndSession(t *testing.T) {
	var mu sync.Mutex
	var sessions, auths []string
	first := true
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		mu.Lock()
		sessions = append(sessions, r.Header.Get("Mcp-Session-Id"))
		auths = append(auths, r.Header.Get("Authorization"))
		mu.Unlock()
		if first {
			first = false
			w.Header().Set("Mcp-Session-Id", "sess-9")
		}
		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte(`{"echo":` + string(body) + `}`))
	}))
	defer srv.Close()

	tr := mcp.NewHTTP(srv.URL, map[string]string{"Authorization": "Bearer t"})
	defer tr.Close()
	ctx := context.Background()

	if err := tr.Send(ctx, []byte(`{"q":1}`)); err != nil {
		t.Fatalf("Send: %v", err)
	}
	msg, err := tr.Recv(ctx)
	if err != nil || string(msg) != `{"echo":{"q":1}}` {
		t.Fatalf("first staged message (%q, %v), want the JSON answer", msg, err)
	}
	if err := tr.Send(ctx, []byte(`{"q":2}`)); err != nil {
		t.Fatalf("second Send: %v", err)
	}
	if msg, err = tr.Recv(ctx); err != nil || string(msg) != `{"echo":{"q":2}}` {
		t.Fatalf("second staged message (%q, %v), want the JSON answer", msg, err)
	}

	mu.Lock()
	defer mu.Unlock()
	if sessions[0] != "" || sessions[1] != "sess-9" {
		t.Errorf("session ids sent %v, want the server-assigned id from the second request on", sessions)
	}
	for i, a := range auths {
		if a != "Bearer t" {
			t.Errorf("request %d carried Authorization %q, want the consumer's credentials", i, a)
		}
	}
}

// HTTPTransport, event-stream answer: the data lines of an event joined are
// the JSON-RPC message, CRLF frames are trimmed, and separate events stage
// separate messages.
func TestHTTPTransportEventStreamFraming(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		f := w.(http.Flusher)
		f.Flush()
		io.WriteString(w, "data: {\"a\":\ndata: 1}\n\nevent: message\r\ndata: {\"b\":2}\r\n\r\n")
	}))
	defer srv.Close()

	tr := mcp.NewHTTP(srv.URL, nil)
	defer tr.Close()
	ctx := context.Background()
	if err := tr.Send(ctx, []byte(`{"ping":true}`)); err != nil {
		t.Fatalf("Send: %v", err)
	}
	m1, err := tr.Recv(ctx)
	if err != nil || string(m1) != "{\"a\":\n1}" {
		t.Fatalf("first event (%q, %v), want the data lines joined", m1, err)
	}
	m2, err := tr.Recv(ctx)
	if err != nil || string(m2) != `{"b":2}` {
		t.Fatalf("second event (%q, %v), want the CRLF frame trimmed", m2, err)
	}
}

// A 202 — an accepted notification — stages nothing.
func TestHTTPTransportAcceptedStagesNothing(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusAccepted)
	}))
	defer srv.Close()

	tr := mcp.NewHTTP(srv.URL, nil)
	ctx := context.Background()
	if err := tr.Send(ctx, []byte(`{"method":"notifications/x"}`)); err != nil {
		t.Fatalf("Send: %v", err)
	}
	tr.Close()
	if _, err := tr.Recv(ctx); err == nil {
		t.Error("a staged message survived the 202, want nothing staged")
	}
}

func TestHTTPTransportSurfacesHTTPError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "boom", http.StatusInternalServerError)
	}))
	defer srv.Close()

	tr := mcp.NewHTTP(srv.URL, nil)
	defer tr.Close()
	if err := tr.Send(context.Background(), []byte(`{}`)); err == nil || !strings.Contains(err.Error(), "500") {
		t.Fatalf("Send error %v, want the HTTP status surfaced", err)
	}
}

// Close ends Recv immediately — the reader goroutine never hangs on a dead
// wire (§7.4).
func TestHTTPTransportCloseEndsRecv(t *testing.T) {
	tr := mcp.NewHTTP("http://127.0.0.1:1", nil)
	tr.Close()
	if _, err := tr.Recv(context.Background()); err == nil {
		t.Fatal("Recv on a closed transport returned nil error, want one")
	}
}
