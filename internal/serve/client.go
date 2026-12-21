// The connection face of the transport (§5.1): the JSON envelope, the
// read loop answering caller frames, the write pump serializing event
// frames onto the socket, and the ping heartbeat. One connection is one
// client; a round can ride several.
package serve

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"time"

	"github.com/coder/websocket"
	"github.com/daedalus-garage/hands/internal/logging"
	"github.com/daedalus-garage/hands/protocol"
)

// Tuning constants: the transport's policy numbers, declared once.
const (
	// pingEvery paces the WS pings; each pong is owed within pongWait. A
	// connection missing one is dropped — liveness layer one (§5.1).
	pingEvery = 30 * time.Second
	pongWait  = 10 * time.Second

	// queueFrames is a connection's outbound buffer. A consumer slower
	// than this is disconnected, never allowed to block a round (§5.1);
	// it reattaches with its cursor and receives the gap from the round's
	// buffer.
	queueFrames = 1024

	// flushGrace bounds the shutdown drain: how long a riding connection
	// may take to pull its queued events — the terminal a cancel just
	// routed — before it is dropped (reattach replays the gap).
	flushGrace = 2 * time.Second

	// maxFrameBytes caps one caller frame — a ceiling above any legal
	// prompt, the transport-side twin of the provider's response ceiling.
	// ponytail: fixed until a knob is actually needed.
	maxFrameBytes = 64 << 20
)

// The envelope's op vocabulary (§5.1): four caller frames, one hands
// frame. The event frame wraps the exact protocol.Event (D9) — its
// round_id and seq are the frame's facts, so they are not duplicated at
// the envelope level.
const (
	opStart  = "start"
	opCancel = "cancel"
	opAttach = "attach"
	opStatus = "status"
	opEvent  = "event"
)

// wireVersion is the envelope version this server speaks (R4): caller
// frames may name theirs in `v`, and one naming a newer version is
// refused with a typed reject — a future client meets a typed error, not
// undefined JSON drift. Absent means 0, the pre-versioning callers, and
// is accepted. Hands frames stay exactly {op, event} (D9): the outbound
// shape is the pinned, documented contract, and this server is the thing
// a future client must be able to detect and decline.
const wireVersion = 1

// inFrame is one caller frame: the op plus whichever fields it carries.
type inFrame struct {
	V        int              `json:"v,omitempty"` // envelope version; 0 = pre-versioning caller
	Op       string           `json:"op"`
	Request  protocol.Request `json:"request"`   // start
	RoundID  string           `json:"round_id"`  // cancel, attach
	AfterSeq *int64           `json:"after_seq"` // attach: replay events with seq > after_seq; omitted = from the first
}

// eventFrame is one hands frame.
type eventFrame struct {
	Op    string         `json:"op"`
	Event protocol.Event `json:"event"`
}

// client is one WebSocket connection: its outbound queue (the slow-
// consumer buffer), the rounds it rides live, and the lifetime context
// its three goroutines share.
type client struct {
	srv    *Server
	conn   *websocket.Conn
	ctx    context.Context // connection lifetime; canceled by drop or server shutdown
	cancel context.CancelFunc
	out    chan protocol.Event
	// attached holds the client's live rides, keyed by round id. Touched
	// only by the read loop's goroutine (dispatch, and the handler's defer
	// when the read loop returns), so it needs no lock.
	attached map[string]*round
}

// handle upgrades one connection and runs it: read loop on this
// goroutine, write pump and ping heartbeat beside it. Cleanup detaches
// every ridden round and kills the connection.
func (s *Server) handle(w http.ResponseWriter, r *http.Request) {
	conn, err := websocket.Accept(w, r, nil)
	if err != nil {
		return
	}
	conn.SetReadLimit(maxFrameBytes)
	logging.Debug("serve: connection opened")
	// The connection's context is its own: shutdown never cancels it, so
	// the write pumps keep draining while the server flushes riders.
	// Closing the connection is flushRiders' job, after the rounds finish.
	ctx, cancel := context.WithCancel(context.Background())
	c := &client{
		srv:      s,
		conn:     conn,
		ctx:      ctx,
		cancel:   cancel,
		out:      make(chan protocol.Event, queueFrames),
		attached: map[string]*round{},
	}
	defer func() {
		for _, rd := range c.attached {
			rd.dropConn(c)
		}
		logging.Debug("serve: connection closed", "rode", len(c.attached))
		c.drop()
	}()
	go c.writePump()
	go c.heartbeat()
	c.readLoop()
}

// readLoop answers frames until the connection dies. It is always
// reading, which is what lets pong and close frames flow for the
// heartbeat and clean hangups.
func (c *client) readLoop() {
	for {
		typ, data, err := c.conn.Read(c.ctx)
		if err != nil {
			return
		}
		if typ != websocket.MessageText {
			c.reject("", "serve: frame must be a JSON text message")
			continue
		}
		var f inFrame
		if err := json.Unmarshal(data, &f); err != nil {
			c.reject("", "serve: bad frame: "+err.Error())
			continue
		}
		c.dispatch(f)
	}
}

// dispatch answers one caller frame. Runs on the read loop's goroutine.
func (c *client) dispatch(f inFrame) {
	if f.V > wireVersion {
		id := f.RoundID // a start frame carries its id in the request
		if id == "" {
			id = f.Request.RoundID
		}
		c.reject(id, fmt.Sprintf("serve: frame version %d unsupported — this server speaks %d", f.V, wireVersion))
		return
	}
	switch f.Op {
	case opStart:
		c.srv.start(c, f.Request)
	case opCancel:
		c.srv.cancel(c, f.RoundID)
	case opAttach:
		after := int64(-1) // an omitted cursor means from the first event — never a silent 0
		if f.AfterSeq != nil {
			after = *f.AfterSeq
		}
		c.srv.attach(c, f.RoundID, after)
	case opStatus:
		c.srv.status(c)
	default:
		c.reject(f.RoundID, "serve: unknown op "+strconv.Quote(f.Op))
	}
}

// writePump serializes outbound events onto the connection, oldest first.
// Marshaling happens here, off the round's emit path, so a big payload
// never delays a round or another connection.
func (c *client) writePump() {
	for {
		select {
		case <-c.ctx.Done():
			return
		case ev := <-c.out:
			frame, err := json.Marshal(eventFrame{Op: opEvent, Event: ev})
			if err != nil {
				c.drop() // an unmarshalable event poisons this stream; reattach replays it
				return
			}
			if c.conn.Write(c.ctx, websocket.MessageText, frame) != nil {
				return
			}
		}
	}
}

// heartbeat is liveness layer one (§5.1): a ping per tick, each pong owed
// within pongWait. A connection that misses one dies here — drop closes
// the conn (the library will not on its own), the read loop notices,
// cleanup rides.
func (c *client) heartbeat() {
	t := time.NewTicker(pingEvery)
	defer t.Stop()
	for {
		select {
		case <-c.ctx.Done():
			return
		case <-t.C:
			pctx, cancel := context.WithTimeout(c.ctx, pongWait)
			err := c.conn.Ping(pctx)
			cancel()
			if err != nil {
				c.drop() // a missed pong is a dead peer; the library will not close it
				return
			}
		}
	}
}

// offer queues one event for this connection. A full queue means the
// consumer cannot keep up with live riding: drop it — the round never
// blocks — and the consumer reattaches with its cursor for the gap (§5.1).
func (c *client) offer(ev protocol.Event) {
	select {
	case c.out <- ev:
	default:
		c.drop()
	}
}

// reject answers a control-plane mistake with a failed event (the only
// hands frame is an event): connection-local, seq -1, never buffered — no
// round history exists to corrupt. The round_id under question rides
// along so the caller can correlate.
func (c *client) reject(roundID, msg string) {
	c.offer(protocol.Event{
		RoundID: roundID,
		Seq:     -1,
		Kind:    protocol.EventFailed,
		Payload: protocol.FailedPayload{Class: protocol.ClassTerminal, Reason: msg},
	})
}

// drop kills the connection and its goroutines now. Safe from any
// goroutine; both calls are idempotent.
func (c *client) drop() {
	c.cancel()
	c.conn.CloseNow()
}
