package serve

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/daedalus-garage/hands/internal/loop"
	"github.com/daedalus-garage/hands/internal/provider"
	"github.com/daedalus-garage/hands/internal/session"
	"github.com/daedalus-garage/hands/protocol"
)

// The §5.1 transport is exercised end-to-end over its real unix socket
// against a scripted provider driving the real loop: the tests pin the
// observable wire contract — the JSON envelope, the per-round buffered
// events with gapless seq, attach/replay from a cursor, the cooperative
// cancel, and the refusal to let a slow consumer block a round.

// frameTimeout bounds every single expected frame read.
const frameTimeout = 5 * time.Second

// fakeTurn is one scripted provider reply.
type fakeTurn struct {
	Calls []protocol.ToolCall
	Usage *provider.Usage
	Fail  error         // returned by Stream before any channel exists
	Block bool          // the stream emits nothing and closes only on ctx done
	Gate  chan struct{} // the turn waits for the gate to close before emitting
}

// fakeProvider replays script, one turn per Stream call; past the script
// it answers loopReads read calls on big<i>.txt and then one delivery —
// the unbounded-looking round the slow-consumer test needs.
type fakeProvider struct {
	mu        sync.Mutex
	script    []fakeTurn
	loopReads int
	n         int
}

func newFakeProvider(turns ...fakeTurn) *fakeProvider {
	return &fakeProvider{script: turns}
}

func (f *fakeProvider) turnAt(i int) (fakeTurn, bool) {
	if i < len(f.script) {
		return f.script[i], true
	}
	if f.loopReads == 0 {
		return fakeTurn{}, false
	}
	n := i - len(f.script)
	if n < f.loopReads {
		return fakeTurn{Calls: []protocol.ToolCall{readCall(fmt.Sprintf("big%d.txt", n))}}, true
	}
	if n == f.loopReads {
		return fakeTurn{Calls: []protocol.ToolCall{deliverCall()}}, true
	}
	return fakeTurn{}, false
}

func (f *fakeProvider) Stream(ctx context.Context, conv []protocol.Message, ts []provider.Tool, force string, opts ...provider.CallOption) (<-chan provider.WireEvent, error) {
	f.mu.Lock()
	turn, ok := f.turnAt(f.n)
	f.n++
	f.mu.Unlock()
	if !ok {
		return nil, fmt.Errorf("fake provider: no scripted turn %d", f.n-1)
	}
	if turn.Fail != nil {
		return nil, turn.Fail
	}
	ch := make(chan provider.WireEvent, 8)
	if turn.Block {
		go func() {
			<-ctx.Done()
			close(ch)
		}()
		return ch, nil
	}
	if turn.Gate != nil {
		select {
		case <-turn.Gate:
		case <-ctx.Done():
			close(ch)
			return ch, nil
		}
	}
	for _, c := range turn.Calls {
		ch <- provider.WireEvent{Kind: provider.WireToolCall, Call: c}
	}
	if turn.Usage != nil {
		ch <- provider.WireEvent{Kind: provider.WireUsage, Usage: *turn.Usage}
	}
	close(ch)
	return ch, nil
}

func (f *fakeProvider) Window() (int64, int64) { return 200_000, 16384 }

func readCall(path string) protocol.ToolCall {
	name, _ := json.Marshal(path)
	return protocol.ToolCall{ID: "call-read-" + path, Name: "read", Args: json.RawMessage(`{"path":` + string(name) + `}`)}
}

func deliverCall() protocol.ToolCall {
	return protocol.ToolCall{ID: "call-deliver", Name: "deliver", Args: json.RawMessage(`{"summary":"done"}`)}
}

// env is one serve transport rig: a temp worktree, a real store, a unix
// socket under a temp HOME, and the server answering on it.
type env struct {
	t        *testing.T
	sock     string
	worktree string
	prov     *fakeProvider
	store    *session.Store     // the server's store: seeded directly for resume tests
	cancel   context.CancelFunc // the server's lifetime context
	srvErr   chan error
	stopped  bool // srvErr already consumed: Serve returned
}

// awaitServeStop waits for Serve to return after a cancel. The channel
// carries exactly one send, so the test body and cleanup share this.
func (e *env) awaitServeStop(wait time.Duration) error {
	select {
	case err := <-e.srvErr:
		e.stopped = true
		if err != nil && err != http.ErrServerClosed {
			return fmt.Errorf("Serve: %w", err)
		}
		return nil
	case <-time.After(wait):
		return fmt.Errorf("Serve did not return within %v of cancel", wait)
	}
}

func newEnv(t *testing.T, turns ...fakeTurn) *env {
	t.Helper()
	return newEnvProv(t, newFakeProvider(turns...))
}

func newEnvProv(t *testing.T, prov *fakeProvider) *env {
	t.Helper()
	worktree := t.TempDir()
	if err := os.WriteFile(filepath.Join(worktree, "notes.txt"), []byte("alpha line\nbeta line\n"), 0o644); err != nil {
		t.Fatalf("seed worktree: %v", err)
	}
	store, err := session.Open(filepath.Join(t.TempDir(), "hands.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	t.Setenv("HOME", t.TempDir())
	l, err := Listen()
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	sock, err := SocketPath()
	if err != nil {
		t.Fatalf("socket path: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	srv := New(ctx, prov, store, loop.Knobs{})
	env := &env{t: t, sock: sock, worktree: worktree, prov: prov, store: store, cancel: cancel, srvErr: make(chan error, 1)}
	go func() { env.srvErr <- srv.Serve(l) }()
	// Serve documents that the store may close the moment it returns, so
	// the shutdown must be awaited before the store goes away.
	t.Cleanup(func() {
		if !env.stopped {
			cancel()
			if err := env.awaitServeStop(10 * time.Second); err != nil {
				t.Error(err)
			}
		}
		store.Close()
	})
	return env
}

func (e *env) request(id string) protocol.Request {
	return protocol.Request{
		RoundID:  id,
		Worktree: e.worktree,
		Prompt:   "do the thing",
		Delivery: protocol.DeliverySpec{
			Name:   "deliver",
			Schema: json.RawMessage(`{"type":"object","required":["summary"],"properties":{"summary":{"type":"string"}}}`),
		},
	}
}

// --- wire helpers: the tests speak the raw envelope, not the internal
// structs, so the JSON field names are pinned from the outside. ---

type frameStart struct {
	Op      string           `json:"op"`
	Request protocol.Request `json:"request"`
}

type frameCancel struct {
	Op      string `json:"op"`
	RoundID string `json:"round_id"`
}

type frameAttach struct {
	Op       string `json:"op"`
	RoundID  string `json:"round_id"`
	AfterSeq *int64 `json:"after_seq,omitempty"` // omitted = from the first
}

// wireEvent is one hands frame as the envelope documents it: op plus the
// wrapped protocol.Event, nothing else.
type wireEvent struct {
	Op    string         `json:"op"`
	Event protocol.Event `json:"event"`
}

func startFrame(req protocol.Request) []byte {
	b, err := json.Marshal(frameStart{Op: "start", Request: req})
	if err != nil {
		panic(err)
	}
	return b
}

func cancelFrame(roundID string) []byte {
	b, err := json.Marshal(frameCancel{Op: "cancel", RoundID: roundID})
	if err != nil {
		panic(err)
	}
	return b
}

func attachFrame(roundID string, afterSeq *int64) []byte {
	b, err := json.Marshal(frameAttach{Op: "attach", RoundID: roundID, AfterSeq: afterSeq})
	if err != nil {
		panic(err)
	}
	return b
}

func dialWS(t *testing.T, path string) *websocket.Conn {
	t.Helper()
	d := websocket.DialOptions{HTTPClient: &http.Client{
		Transport: &http.Transport{
			DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
				var d net.Dialer
				return d.DialContext(ctx, "unix", path)
			},
		},
	}}
	ctx, cancel := context.WithTimeout(context.Background(), frameTimeout)
	defer cancel()
	conn, _, err := websocket.Dial(ctx, "ws://hands/", &d)
	if err != nil {
		t.Fatalf("dial %s: %v", path, err)
	}
	t.Cleanup(func() { conn.CloseNow() })
	return conn
}

func sendFrame(t *testing.T, conn *websocket.Conn, payload []byte) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), frameTimeout)
	defer cancel()
	if err := conn.Write(ctx, websocket.MessageText, payload); err != nil {
		t.Fatalf("write frame: %v", err)
	}
}

func readFrameData(t *testing.T, conn *websocket.Conn, wait time.Duration) ([]byte, websocket.MessageType) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), wait)
	defer cancel()
	typ, data, err := conn.Read(ctx)
	if err != nil {
		t.Fatalf("read frame (waited %v): %v", wait, err)
	}
	return data, typ
}

// readEvent reads one hands frame and unwraps the event.
func readEvent(t *testing.T, conn *websocket.Conn, wait time.Duration) protocol.Event {
	t.Helper()
	data, typ := readFrameData(t, conn, wait)
	if typ != websocket.MessageText {
		t.Fatalf("frame is %v, want a JSON text message", typ)
	}
	var f wireEvent
	if err := json.Unmarshal(data, &f); err != nil {
		t.Fatalf("frame %s is not a valid envelope: %v", data, err)
	}
	if f.Op != "event" {
		t.Fatalf("frame op %q, want %q", f.Op, "event")
	}
	return f.Event
}

// expectSilence asserts no frame arrives within wait — the observable
// form of "nothing more comes". The library closes a connection whose
// read times out, so this must be the last operation on the connection.
func expectSilence(t *testing.T, conn *websocket.Conn, wait time.Duration, what string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), wait)
	defer cancel()
	_, data, err := conn.Read(ctx)
	if err == nil {
		t.Fatalf("%s: expected no frame, got %s", what, data)
	}
}

// decodeEventStrict pins the envelope to exactly {op, event} and the
// event to the documented protocol.Event field names (D9).
func decodeEventStrict(t *testing.T, data []byte) protocol.Event {
	t.Helper()
	var f wireEvent
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&f); err != nil {
		t.Fatalf("envelope %s does not match the documented {op, event} shape: %v", data, err)
	}
	if f.Op != "event" {
		t.Fatalf("frame op %q, want %q", f.Op, "event")
	}
	var raw struct {
		Event map[string]any `json:"event"`
	}
	if err := json.Unmarshal(data, &raw); err != nil {
		t.Fatalf("frame %s is not valid JSON: %v", data, err)
	}
	for _, key := range []string{"round_id", "seq", "kind"} {
		if _, ok := raw.Event[key]; !ok {
			t.Fatalf("event lacks the documented %q field: %s", key, data)
		}
	}
	return f.Event
}

// payloadField digs one named field out of a JSON-decoded payload.
func payloadField(t *testing.T, ev protocol.Event, key string) any {
	t.Helper()
	m, ok := ev.Payload.(map[string]any)
	if !ok {
		t.Fatalf("event seq %d (%s) payload is %T, want an object", ev.Seq, ev.Kind, ev.Payload)
	}
	v, ok := m[key]
	if !ok {
		t.Fatalf("event seq %d (%s) payload lacks %q: %v", ev.Seq, ev.Kind, key, m)
	}
	return v
}

func isTerminal(kind protocol.EventKind) bool {
	return kind == protocol.EventDelivered || kind == protocol.EventPartial || kind == protocol.EventFailed
}

// assertRound pins the per-round event invariants: one round id on every
// event, seqs contiguous from firstSeq (D10), exactly one terminal, and
// it is last. firstSeq is nonzero for drains that joined mid-round.
func assertRound(t *testing.T, roundID string, firstSeq int64, events []protocol.Event) []protocol.Event {
	t.Helper()
	if len(events) == 0 {
		t.Fatalf("round %s produced no events", roundID)
	}
	for i, ev := range events {
		if ev.RoundID != roundID {
			t.Errorf("event %d carries round id %q, want %q", i, ev.RoundID, roundID)
		}
		if ev.Seq != firstSeq+int64(i) {
			t.Errorf("event %d has seq %d, want contiguous %d", i, ev.Seq, firstSeq+int64(i))
		}
	}
	terms := 0
	for _, ev := range events {
		if isTerminal(ev.Kind) {
			terms++
		}
	}
	if terms != 1 {
		t.Fatalf("round %s emitted %d terminal events, want exactly one", roundID, terms)
	}
	if last := events[len(events)-1]; !isTerminal(last.Kind) {
		t.Fatalf("round %s ended with %s, want the terminal last", roundID, last.Kind)
	}
	return events
}

// readUntilTerminal drains one connection until the round's terminal.
func readUntilTerminal(t *testing.T, conn *websocket.Conn, roundID string, firstSeq int64) []protocol.Event {
	t.Helper()
	var events []protocol.Event
	for {
		if len(events) > 10_000 {
			t.Fatalf("round %s exceeded 10000 events with no terminal", roundID)
		}
		ev := readEvent(t, conn, frameTimeout)
		events = append(events, ev)
		if isTerminal(ev.Kind) {
			return assertRound(t, roundID, firstSeq, events)
		}
	}
}

// expectReject asserts one connection-local control-plane refusal: the
// failed event with seq -1 that never enters any round's buffer.
func expectReject(t *testing.T, conn *websocket.Conn, roundID, reasonContains string) {
	t.Helper()
	ev := readEvent(t, conn, frameTimeout)
	if ev.Kind != protocol.EventFailed {
		t.Fatalf("got %s event, want a failed rejection", ev.Kind)
	}
	if ev.Seq != -1 {
		t.Fatalf("rejection seq %d, want -1", ev.Seq)
	}
	if ev.RoundID != roundID {
		t.Fatalf("rejection round id %q, want %q", ev.RoundID, roundID)
	}
	if reason := payloadField(t, ev, "reason").(string); !strings.Contains(reason, reasonContains) {
		t.Fatalf("rejection reason %q, want it to mention %q", reason, reasonContains)
	}
}

func cursor(after int64) *int64 { return &after }

// --- the socket (§5.1, R9/R10) ---

func TestSocketPathIsUnderConfigHome(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	path, err := SocketPath()
	if err != nil {
		t.Fatalf("SocketPath: %v", err)
	}
	if want := filepath.Join(home, ".config", "hands", "hands.sock"); path != want {
		t.Fatalf("socket path %q, want %q", path, want)
	}
}

func TestListenBindsPrivateSocket(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	l, err := Listen()
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	defer l.Close()
	path, _ := SocketPath()
	fi, err := os.Stat(path)
	if err != nil {
		t.Fatalf("stat %s: %v", path, err)
	}
	if fi.Mode()&os.ModePerm != 0o600 {
		t.Fatalf("socket mode %v, want 0600 — the permission is the auth (R10)", fi.Mode()&os.ModePerm)
	}
	conn, err := net.Dial("unix", path)
	if err != nil {
		t.Fatalf("fresh socket does not answer: %v", err)
	}
	conn.Close()
}

func TestListenRefusesLiveSocket(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	path, _ := SocketPath()
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	blocker, err := net.Listen("unix", path)
	if err != nil {
		t.Fatalf("bind blocker: %v", err)
	}
	defer blocker.Close()
	_, err = Listen()
	if err == nil || !strings.Contains(err.Error(), "already served") {
		t.Fatalf("Listen on a live socket: err %v, want a refusal", err)
	}
}

func TestListenReplacesStaleSocket(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	path, _ := SocketPath()
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	dead, err := net.Listen("unix", path)
	if err != nil {
		t.Fatalf("bind dead socket: %v", err)
	}
	// A UnixListener unlinks its bind path on Close; keep it — a socket
	// file nothing answers is exactly the stale socket Listen replaces.
	dead.(*net.UnixListener).SetUnlinkOnClose(false)
	dead.Close()
	if _, err := os.Stat(path); err != nil {
		t.Fatalf("stale socket file did not survive the close: %v", err)
	}
	if conn, derr := net.Dial("unix", path); derr == nil {
		conn.Close()
		t.Fatal("stale socket unexpectedly answers — setup does not exercise the stale branch")
	}
	if err := os.WriteFile(path+".bind", []byte("junk"), 0o644); err != nil {
		t.Fatalf("seed stale bind file: %v", err)
	}
	l, err := Listen()
	if err != nil {
		t.Fatalf("Listen over a stale socket: %v", err)
	}
	defer l.Close()
	fi, err := os.Stat(path)
	if err != nil {
		t.Fatalf("stat replaced socket: %v", err)
	}
	if fi.Mode()&os.ModePerm != 0o600 {
		t.Fatalf("replaced socket mode %v, want 0600", fi.Mode()&os.ModePerm)
	}
	conn, err := net.Dial("unix", path)
	if err != nil {
		t.Fatalf("replaced socket does not answer: %v", err)
	}
	conn.Close()
}

// --- one round over the wire (§5.1) ---

// A start streams the round's events as envelope frames: the exact
// protocol.Event (D9), gapless seq from 0, session token in started, one
// terminal last.
func TestServeRoundStreamsEnvelopeEvents(t *testing.T) {
	env := newEnv(t,
		fakeTurn{Calls: []protocol.ToolCall{readCall("notes.txt")}},
		fakeTurn{Calls: []protocol.ToolCall{deliverCall()}},
	)
	conn := dialWS(t, env.sock)
	sendFrame(t, conn, startFrame(env.request("env-1")))

	var events []protocol.Event
	for {
		data, typ := readFrameData(t, conn, frameTimeout)
		if typ != websocket.MessageText {
			t.Fatalf("frame is %v, want text", typ)
		}
		events = append(events, decodeEventStrict(t, data))
		if isTerminal(events[len(events)-1].Kind) {
			break
		}
	}
	assertRound(t, "env-1", 0, events)
	if events[0].Kind != protocol.EventStarted {
		t.Fatalf("first event is %s, want started", events[0].Kind)
	}
	if session := payloadField(t, events[0], "session").(string); session == "" {
		t.Fatal("started payload carries no session token (§5.3)")
	}
	if events[len(events)-1].Kind != protocol.EventDelivered {
		t.Fatalf("terminal is %s, want delivered", events[len(events)-1].Kind)
	}
}

// Control-plane mistakes answer with a connection-local failed event,
// seq -1, and the connection stays usable.
func TestServeControlPlaneMistakesAreConnectionLocal(t *testing.T) {
	env := newEnv(t, fakeTurn{Calls: []protocol.ToolCall{deliverCall()}})
	conn := dialWS(t, env.sock)

	sendFrame(t, conn, attachFrame("ghost", nil))
	expectReject(t, conn, "ghost", "no such round")

	sendFrame(t, conn, cancelFrame("ghost"))
	expectReject(t, conn, "ghost", "no such round")

	bad := env.request("")
	sendFrame(t, conn, startFrame(bad))
	expectReject(t, conn, "", "round_id is required")

	sendFrame(t, conn, []byte(`{"op":"frobnicate","round_id":"r"}`))
	expectReject(t, conn, "r", "unknown op")

	sendFrame(t, conn, []byte(`{not json`))
	expectReject(t, conn, "", "bad frame")

	ctx, cancel := context.WithTimeout(context.Background(), frameTimeout)
	defer cancel()
	if err := conn.Write(ctx, websocket.MessageBinary, []byte{0xff, 0xfe}); err != nil {
		t.Fatalf("write binary frame: %v", err)
	}
	expectReject(t, conn, "", "JSON text message")

	// The connection survived every mistake: a valid start still runs.
	sendFrame(t, conn, startFrame(env.request("after-mistakes")))
	events := readUntilTerminal(t, conn, "after-mistakes", 0)
	if events[0].Kind != protocol.EventStarted {
		t.Fatalf("post-mistake round opens with %s, want started", events[0].Kind)
	}
}

// attach answers a start after the fact: the gap after the caller's
// cursor replays, then the connection rides live — no loss, no double.
func TestServeAttachReplaysFromCursorAndRidesLive(t *testing.T) {
	gate := make(chan struct{})
	env := newEnv(t,
		fakeTurn{Calls: []protocol.ToolCall{readCall("notes.txt")}},
		fakeTurn{Calls: []protocol.ToolCall{deliverCall()}, Gate: gate},
	)
	connA := dialWS(t, env.sock)
	sendFrame(t, connA, startFrame(env.request("gap-1")))
	for i := 0; i < 3; i++ { // started, tool_call, tool_result of turn 1
		readEvent(t, connA, frameTimeout)
	}
	connB := dialWS(t, env.sock)
	sendFrame(t, connB, attachFrame("gap-1", cursor(1)))
	ev := readEvent(t, connB, frameTimeout)
	if ev.Seq != 2 {
		t.Fatalf("first replayed frame has seq %d, want the gap from 2", ev.Seq)
	}
	close(gate) // the round runs to its terminal
	tailA := readUntilTerminal(t, connA, "gap-1", 3)
	tailB := readUntilTerminal(t, connB, "gap-1", 3)
	if len(tailA) != len(tailB) {
		t.Fatalf("rider saw %d tail events, starter saw %d", len(tailB), len(tailA))
	}
	for i := range tailA {
		if tailA[i].Seq != tailB[i].Seq || tailA[i].Kind != tailB[i].Kind {
			t.Fatalf("tail event %d: starter %s/%d, rider %s/%d — the ride diverged from the buffer",
				i, tailA[i].Kind, tailA[i].Seq, tailB[i].Kind, tailB[i].Seq)
		}
	}
}

// A finished round's buffer is the attach key for the server's lifetime:
// a late attach replays the whole round, a cursor splits it, and at or
// past the end is a mistake. Cancel on a done round answers a typed
// reject — outcomes are never silent (§5.1).
func TestServeLateAttachReplaysFinishedRound(t *testing.T) {
	env := newEnv(t,
		fakeTurn{Calls: []protocol.ToolCall{readCall("notes.txt")}},
		fakeTurn{Calls: []protocol.ToolCall{deliverCall()}},
	)
	connA := dialWS(t, env.sock)
	sendFrame(t, connA, startFrame(env.request("done-1")))
	full := readUntilTerminal(t, connA, "done-1", 0)
	n := int64(len(full))

	connB := dialWS(t, env.sock)
	sendFrame(t, connB, attachFrame("done-1", nil)) // omitted cursor = from the first, never a silent 0
	var got []protocol.Event
	for i := int64(0); i < n; i++ {
		got = append(got, readEvent(t, connB, frameTimeout))
	}
	assertRound(t, "done-1", 0, got)
	if got[0].Seq != 0 {
		t.Fatalf("omitted cursor replayed from seq %d, want 0", got[0].Seq)
	}
	expectSilence(t, connB, 300*time.Millisecond, "replay past the terminal")

	connC := dialWS(t, env.sock)
	sendFrame(t, connC, attachFrame("done-1", cursor(1)))
	tail := readUntilTerminal(t, connC, "done-1", 2)
	if tail[0].Seq != 2 {
		t.Fatalf("cursor 1 replayed from seq %d, want 2", tail[0].Seq)
	}
	if len(tail) != len(full)-2 {
		t.Fatalf("cursor 1 replayed %d events, want the %d after the gap", len(tail), len(full)-2)
	}

	connD := dialWS(t, env.sock)
	sendFrame(t, connD, attachFrame("done-1", cursor(n)))
	expectReject(t, connD, "done-1", "outside round")
	sendFrame(t, connD, attachFrame("done-1", cursor(-2)))
	expectReject(t, connD, "done-1", "outside round")

	// The last event is a legal cursor: an empty gap and then nothing.
	connE := dialWS(t, env.sock)
	sendFrame(t, connE, attachFrame("done-1", cursor(n-1)))
	expectSilence(t, connE, 300*time.Millisecond, "cursor at the last event")

	// A done round is already in the state cancel asks for: the answer is
	// the typed reject, never a silent no-op (§5.1).
	sendFrame(t, connA, cancelFrame("done-1"))
	expectReject(t, connA, "done-1", "already finished")
}

// Riding a round twice on one connection is a mistake; the round keeps
// running for the connection that asked. Turn 1 is gated so the refusal
// cannot race any round event onto the wire.
func TestServeAlreadyAttachedRejected(t *testing.T) {
	gate := make(chan struct{})
	env := newEnv(t,
		fakeTurn{Calls: []protocol.ToolCall{readCall("notes.txt")}, Gate: gate},
		fakeTurn{Calls: []protocol.ToolCall{deliverCall()}},
	)
	conn := dialWS(t, env.sock)
	sendFrame(t, conn, startFrame(env.request("twice")))
	readEvent(t, conn, frameTimeout) // started: the start auto-rides the round
	sendFrame(t, conn, attachFrame("twice", cursor(0)))
	expectReject(t, conn, "twice", "already attached")
	close(gate)
	readUntilTerminal(t, conn, "twice", 1)
}

// round_id is caller-minted but never reusable: a round's buffer is the
// attach key (§5.3), so a second start with a used id is refused even
// after the round finished.
func TestServeRoundIDNeverReused(t *testing.T) {
	env := newEnv(t, fakeTurn{Calls: []protocol.ToolCall{deliverCall()}})
	conn := dialWS(t, env.sock)
	sendFrame(t, conn, startFrame(env.request("once")))
	readUntilTerminal(t, conn, "once", 0)
	sendFrame(t, conn, startFrame(env.request("once")))
	expectReject(t, conn, "once", "round_id already used")
}

// One connection multiplexes rounds: frames interleave, each round's
// seqs stay independent, and each ends in its own terminal.
func TestServeMultiplexesRoundsOnOneConnection(t *testing.T) {
	g1, g2 := make(chan struct{}), make(chan struct{})
	env := newEnv(t,
		fakeTurn{Calls: []protocol.ToolCall{readCall("notes.txt")}, Gate: g1},
		fakeTurn{Calls: []protocol.ToolCall{deliverCall()}},
		fakeTurn{Calls: []protocol.ToolCall{readCall("notes.txt")}, Gate: g2},
		fakeTurn{Calls: []protocol.ToolCall{deliverCall()}},
	)
	conn := dialWS(t, env.sock)
	sendFrame(t, conn, startFrame(env.request("mx-1")))
	sendFrame(t, conn, startFrame(env.request("mx-2")))
	close(g1)
	close(g2)

	byRound := map[string][]protocol.Event{}
	terminals := map[string]bool{}
	for len(terminals) < 2 {
		ev := readEvent(t, conn, frameTimeout)
		byRound[ev.RoundID] = append(byRound[ev.RoundID], ev)
		if isTerminal(ev.Kind) {
			terminals[ev.RoundID] = true
		}
	}
	for _, id := range []string{"mx-1", "mx-2"} {
		events := assertRound(t, id, 0, byRound[id])
		if events[0].Kind != protocol.EventStarted {
			t.Fatalf("round %s opens with %s, want started", id, events[0].Kind)
		}
	}
}

// cancel is a cooperative kill whose answer is the round's own terminal
// event — class killed (§2.8) — and the reason names the trigger (D5): a
// cancel request is labeled as itself, not as an unknown caller death.
func TestServeCancelRoutesKilledTerminal(t *testing.T) {
	env := newEnv(t, fakeTurn{Block: true})
	conn := dialWS(t, env.sock)
	sendFrame(t, conn, startFrame(env.request("kill-1")))
	started := readEvent(t, conn, frameTimeout)
	if started.Kind != protocol.EventStarted {
		t.Fatalf("first event is %s, want started", started.Kind)
	}
	sendFrame(t, conn, cancelFrame("kill-1"))
	events := readUntilTerminal(t, conn, "kill-1", 1)
	term := events[len(events)-1]
	if term.Kind != protocol.EventFailed {
		t.Fatalf("terminal is %s, want failed", term.Kind)
	}
	if class := payloadField(t, term, "class").(string); class != "killed" {
		t.Fatalf("terminal class %q, want killed (§2.8)", class)
	}
	if reason := payloadField(t, term, "reason").(string); !strings.Contains(reason, "canceled by a cancel request") {
		t.Fatalf("terminal reason %q, want it to name the cancel request", reason)
	}
}

// A death before the loop's first event is declared by the transport
// itself, buffered as the round's one terminal, and attachable.
func TestServePreLoopFailureStillBuffersOneTerminal(t *testing.T) {
	env := newEnv(t)
	req := env.request("bad-wt")
	req.Worktree = filepath.Join(env.worktree, "does-not-exist")
	conn := dialWS(t, env.sock)
	sendFrame(t, conn, startFrame(req))
	term := readEvent(t, conn, frameTimeout)
	if term.Kind != protocol.EventFailed || term.Seq != 0 {
		t.Fatalf("first event is %s seq %d, want failed seq 0", term.Kind, term.Seq)
	}
	if class := payloadField(t, term, "class").(string); class == "" {
		t.Fatal("failed event carries no class")
	}
	expectSilence(t, conn, 300*time.Millisecond, "round with one declared terminal")

	connB := dialWS(t, env.sock)
	sendFrame(t, connB, attachFrame("bad-wt", nil))
	ev := readEvent(t, connB, frameTimeout)
	if ev.Kind != protocol.EventFailed || ev.Seq != 0 {
		t.Fatalf("replayed event is %s seq %d, want the buffered failed seq 0", ev.Kind, ev.Seq)
	}
}

// Shutdown: the lifetime context kills live rounds through their own
// terminal events, a start past the stopping mark is refused, Serve
// returns, and the riding connection is dropped after the flush.
func TestServeShutdownKillsRoundsAndRefusesLateStarts(t *testing.T) {
	env := newEnv(t, fakeTurn{Block: true})
	connA := dialWS(t, env.sock)
	connB := dialWS(t, env.sock) // rides nothing: shutdown must not drop it mid-frame
	sendFrame(t, connA, startFrame(env.request("stop-1")))
	readEvent(t, connA, frameTimeout) // started

	env.cancel()

	events := readUntilTerminal(t, connA, "stop-1", 1)
	term := events[len(events)-1]
	if term.Kind != protocol.EventFailed {
		t.Fatalf("terminal is %s, want failed", term.Kind)
	}
	if class := payloadField(t, term, "class").(string); class != "killed" {
		t.Fatalf("terminal class %q, want killed", class)
	}
	if reason := payloadField(t, term, "reason").(string); !strings.Contains(reason, "server shutting down") {
		t.Fatalf("terminal reason %q, want it to name the shutdown", reason)
	}

	// Serve has returned: the stopping mark is long past, so the refusal
	// below is deterministic. connB rides nothing, so the flush leaves it
	// connected and dispatching.
	if err := env.awaitServeStop(10 * time.Second); err != nil {
		t.Fatal(err)
	}
	sendFrame(t, connB, startFrame(env.request("stop-2")))
	expectReject(t, connB, "stop-2", "shutting down")

	// The flushed rider is dropped once its tail is delivered.
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if _, _, err := connA.Read(ctx); err == nil {
		t.Fatal("rider connection was not dropped after the flush")
	}
}

// Buffers are bounded (R2): past keepBuffers finished rounds the oldest
// buffers are released, and a late attach to one answers the recovery
// path — typed "no longer kept", distinct from a bad round id — while the
// newest keepBuffers still replay whole. A cancel naming an evicted id
// answers the same recovery truth — "already finished, buffer evicted" —
// never conflated with an unknown round.
func TestServeEvictedBufferAnswersRecoveryPath(t *testing.T) {
	const rounds = 66 // keepBuffers + 2: exactly the two oldest are gone
	turns := make([]fakeTurn, rounds)
	for i := range turns {
		turns[i] = fakeTurn{Calls: []protocol.ToolCall{deliverCall()}}
	}
	env := newEnv(t, turns...)
	conn := dialWS(t, env.sock)
	for i := 0; i < rounds; i++ {
		id := fmt.Sprintf("evict-%d", i)
		sendFrame(t, conn, startFrame(env.request(id)))
		readUntilTerminal(t, conn, id, 0)
	}

	// A round's eviction runs just after its terminal is buffered, so the
	// release lags the last read by microseconds; poll briefly.
	waitEvicted := func(id string) {
		t.Helper()
		for attempt := 0; ; attempt++ {
			if attempt > 100 {
				t.Fatalf("round %s still buffered — eviction never released it", id)
			}
			c := dialWS(t, env.sock)
			sendFrame(t, c, attachFrame(id, nil))
			ev := readEvent(t, c, frameTimeout) // attach replays, or rejects with seq -1
			if ev.Seq == -1 {
				if ev.Kind != protocol.EventFailed {
					t.Fatalf("got %s event, want a failed rejection", ev.Kind)
				}
				if reason := payloadField(t, ev, "reason").(string); !strings.Contains(reason, "no longer kept") {
					t.Fatalf("rejection reason %q, want it to name the recovery path", reason)
				}
				return
			}
			for !isTerminal(ev.Kind) { // not yet evicted: drain the replay, retry
				ev = readEvent(t, c, frameTimeout)
			}
			time.Sleep(20 * time.Millisecond)
		}
	}
	waitEvicted("evict-0")
	waitEvicted("evict-1")

	// A cancel naming an evicted round's id answers typed: already
	// finished, buffer gone — not the unknown-round reject.
	cEv := dialWS(t, env.sock)
	sendFrame(t, cEv, cancelFrame("evict-0"))
	expectReject(t, cEv, "evict-0", "already finished, buffer evicted")

	// The oldest kept buffer — the boundary of the newest keepBuffers —
	// still replays the whole round.
	c := dialWS(t, env.sock)
	sendFrame(t, c, attachFrame("evict-2", nil))
	got := readUntilTerminal(t, c, "evict-2", 0)
	if got[0].Seq != 0 {
		t.Fatalf("kept buffer replayed from seq %d, want 0", got[0].Seq)
	}

	// An id never seen is still just unknown, not conflated with eviction.
	c2 := dialWS(t, env.sock)
	sendFrame(t, c2, attachFrame("never-seen", nil))
	expectReject(t, c2, "never-seen", "no such round")
}
