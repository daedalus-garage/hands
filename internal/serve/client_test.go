package serve

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/daedalus-garage/hands/protocol"
)

// The connection face (§5.1): backpressure policy and liveness layer one.

// A consumer too slow for its bounded queue is disconnected — never
// blocking the round — while a reader riding the same round keeps
// receiving events through the terminal.
func TestServeSlowConsumerDroppedRoundUnblocked(t *testing.T) {
	const loopReads = 1500 // the round runs ~2 events per read: far past the overflow point
	env := newEnvProv(t, &fakeProvider{loopReads: loopReads})
	content := strings.Repeat("0123456789\n", 300) // each read result ~3KB: fat frames
	for i := 0; i < loopReads; i++ {
		if err := os.WriteFile(filepath.Join(env.worktree, fmt.Sprintf("big%d.txt", i)), []byte(content), 0o644); err != nil {
			t.Fatalf("seed big files: %v", err)
		}
	}
	req := env.request("slow-1")
	// No budget cap is set: rounds are unlimited by default (R11), so only
	// the queue's overflow can end the slow consumer's connection.

	connSlow := dialWS(t, env.sock)
	sendFrame(t, connSlow, startFrame(req))
	if started := readEvent(t, connSlow, frameTimeout); started.Kind != protocol.EventStarted {
		t.Fatalf("first event is %s, want started", started.Kind)
	}
	// The slow consumer stops reading here.

	connFast := dialWS(t, env.sock)
	sendFrame(t, connFast, attachFrame("slow-1", cursor(-1))) // replay what it missed, then ride live
	type drained struct {
		events []protocol.Event
		err    error
	}
	fast := make(chan drained, 1)
	go func() {
		var d drained
		defer func() { fast <- d }()
		for {
			ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
			_, data, err := connFast.Read(ctx)
			cancel()
			if err != nil {
				d.err = err
				return
			}
			var f wireEvent
			if json.Unmarshal(data, &f) != nil || f.Op != "event" {
				d.err = fmt.Errorf("bad frame %s", data)
				return
			}
			d.events = append(d.events, f.Event)
			if isTerminal(f.Event.Kind) {
				return
			}
			if len(d.events) > 10_000 {
				d.err = errors.New("no terminal after 10000 events")
				return
			}
		}
	}()

	select {
	case d := <-fast:
		if d.err != nil {
			t.Fatalf("fast rider failed: %v", d.err)
		}
		events := assertRound(t, "slow-1", 0, d.events)
		if events[len(events)-1].Kind != protocol.EventDelivered {
			t.Fatalf("terminal is %s, want delivered — the dropped consumer must not take the round down", events[len(events)-1].Kind)
		}
	case <-time.After(70 * time.Second):
		t.Fatal("round did not reach its terminal")
	}

	// The round ended long after the ~1200-event overflow point, so the
	// stalled connection must already be gone. A ping answers this
	// without reading: a dropped peer fails fast on the dead socket,
	// while an alive-but-wedged one can never be ponged — the wedged
	// write pump serializes the auto-pong away — and survives to the
	// deadline. Both flavors mean the policy failed.
	pctx, pcancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer pcancel()
	if err := connSlow.Ping(pctx); err == nil || errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("the transport let a stalled consumer ride the whole round (ping: %v)", err)
	}
}

// Liveness layer one (§5.1): a connection that never answers a ping is
// dropped. The raw peer below speaks the handshake and then goes silent.
// The policy numbers make this inherently long: first ping at 30s, pong
// owed within 10s.
func TestServeHeartbeatDropsPeerThatNeverPongs(t *testing.T) {
	if testing.Short() {
		t.Skip("long: the heartbeat pings at 30s and owes the pong within 10s")
	}
	env := newEnv(t) // no scripted turns: only the heartbeat is under test
	raw, err := net.Dial("unix", env.sock)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer raw.Close()
	handshake := "GET / HTTP/1.1\r\n" +
		"Host: hands\r\n" +
		"Upgrade: websocket\r\n" +
		"Connection: Upgrade\r\n" +
		"Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n" +
		"Sec-WebSocket-Version: 13\r\n\r\n"
	if _, err := raw.Write([]byte(handshake)); err != nil {
		t.Fatalf("handshake write: %v", err)
	}
	raw.SetReadDeadline(time.Now().Add(10 * time.Second))
	var head []byte
	buf := make([]byte, 512)
	for !bytes.Contains(head, []byte("\r\n\r\n")) {
		n, err := raw.Read(buf)
		if err != nil {
			t.Fatalf("handshake read: %v (got %q)", err, head)
		}
		head = append(head, buf[:n]...)
	}
	if !bytes.Contains(head, []byte(" 101 ")) {
		t.Fatalf("handshake rejected: %q", head)
	}

	// Read frames until the drop: at least one ping (opcode 0x9) must
	// arrive first, then the connection dies unanswered.
	raw.SetReadDeadline(time.Now().Add(45 * time.Second))
	pinged := false
	header := make([]byte, 2)
	for {
		if _, err := io.ReadFull(raw, header); err != nil {
			if !pinged {
				t.Fatalf("connection closed before any ping: %v", err)
			}
			if errors.Is(err, os.ErrDeadlineExceeded) {
				t.Fatal("connection survived 45s despite never answering a ping")
			}
			return // dropped, as the heartbeat owes
		}
		opcode := header[0] & 0x0f
		length := int(header[1] & 0x7f)
		switch length {
		case 126:
			ext := make([]byte, 2)
			if _, err := io.ReadFull(raw, ext); err != nil {
				t.Fatalf("read 16-bit length: %v", err)
			}
			length = int(binary.BigEndian.Uint16(ext))
		case 127:
			ext := make([]byte, 8)
			if _, err := io.ReadFull(raw, ext); err != nil {
				t.Fatalf("read 64-bit length: %v", err)
			}
			length = int(binary.BigEndian.Uint64(ext))
		}
		if length > 0 {
			payload := make([]byte, length)
			if _, err := io.ReadFull(raw, payload); err != nil {
				t.Fatalf("read payload: %v", err)
			}
		}
		if opcode == 0x9 {
			pinged = true
		}
	}
}

// The envelope is versioned (R4): a frame naming a version newer than the
// server speaks is refused with a typed reject on every op — the round id
// under question rides along, and a refused start burns no round id —
// while the current version and the absent one (pre-versioning callers)
// are accepted.
func TestServeFrameVersionGate(t *testing.T) {
	env := newEnv(t,
		fakeTurn{Calls: []protocol.ToolCall{deliverCall()}},
		fakeTurn{Calls: []protocol.ToolCall{deliverCall()}},
	)
	conn := dialWS(t, env.sock)

	b, err := json.Marshal(struct {
		V       int              `json:"v"`
		Op      string           `json:"op"`
		Request protocol.Request `json:"request"`
	}{99, "start", env.request("v-new")})
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	sendFrame(t, conn, b)
	expectReject(t, conn, "v-new", "unsupported")

	// cancel and attach carry their round id at the top level; the gate
	// answers before dispatch, so the reason is the version, never
	// "no such round".
	sendFrame(t, conn, []byte(`{"v":99,"op":"cancel","round_id":"v-x"}`))
	expectReject(t, conn, "v-x", "unsupported")
	sendFrame(t, conn, []byte(`{"v":99,"op":"attach","round_id":"v-x"}`))
	expectReject(t, conn, "v-x", "unsupported")

	// The refused start burned nothing: the same id starts fine unversioned.
	sendFrame(t, conn, startFrame(env.request("v-new")))
	events := readUntilTerminal(t, conn, "v-new", 0)
	if events[len(events)-1].Kind != protocol.EventDelivered {
		t.Fatalf("terminal is %s, want delivered", events[len(events)-1].Kind)
	}

	// The version the server speaks is accepted.
	b, err = json.Marshal(struct {
		V       int              `json:"v"`
		Op      string           `json:"op"`
		Request protocol.Request `json:"request"`
	}{1, "start", env.request("v-cur")})
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	sendFrame(t, conn, b)
	events = readUntilTerminal(t, conn, "v-cur", 0)
	if events[len(events)-1].Kind != protocol.EventDelivered {
		t.Fatalf("terminal is %s, want delivered", events[len(events)-1].Kind)
	}
}
