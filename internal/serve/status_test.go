package serve

import (
	"bytes"
	"encoding/json"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/daedalus-garage/hands/protocol"
)

// The status op (§5.1): a typed registry snapshot answered
// connection-local — seq -1, never buffered into any round's history —
// so a driver can ask "is this round still live" without a
// side-effect-bearing probe. The wire contract pinned here: the
// round_status kind carrying {rounds: [{id, live, events}, ...]}, and
// finished-but-kept rounds stay listed with live=false.

// statusRow is one decoded registry row of a status answer.
type statusRow struct {
	id     string
	live   bool
	events int64
}

func statusFrame() []byte {
	b, err := json.Marshal(struct {
		Op string `json:"op"`
	}{Op: "status"})
	if err != nil {
		panic(err)
	}
	return b
}

// expectStatus reads exactly one hands frame and asserts the typed
// status face: the round_status kind, seq -1, no round id, and the
// {id, live, events} row shape — decoded strictly, so a missing or
// extra wire field fails the test.
func expectStatus(t *testing.T, conn *websocket.Conn) []statusRow {
	t.Helper()
	data, typ := readFrameData(t, conn, frameTimeout)
	if typ != websocket.MessageText {
		t.Fatalf("frame is %v, want a JSON text message", typ)
	}
	var f wireEvent
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&f); err != nil {
		t.Fatalf("frame %s does not match the documented {op, event} shape: %v", data, err)
	}
	if f.Op != "event" {
		t.Fatalf("frame op %q, want %q", f.Op, "event")
	}
	ev := f.Event
	// The kind's wire literal is pinned here byte-exact: the protocol
	// package's own vocabulary test predates this kind and does not pin
	// its string.
	if !bytes.Contains(data, []byte(`"kind":"round_status"`)) {
		t.Fatalf("status frame %s lacks the pinned wire kind %q", data, "round_status")
	}
	if ev.Kind != protocol.EventStatus {
		t.Fatalf("got %s event, want %s", ev.Kind, protocol.EventStatus)
	}
	if ev.Seq != -1 {
		t.Fatalf("status seq %d, want -1 — connection-local like a reject", ev.Seq)
	}
	if ev.RoundID != "" {
		t.Fatalf("status carries round id %q, want none — it answers the registry, not one round", ev.RoundID)
	}
	var raw struct {
		Op    string `json:"op"`
		Event struct {
			RoundID string `json:"round_id"`
			Seq     int64  `json:"seq"`
			Kind    string `json:"kind"`
			Payload struct {
				Rounds []struct {
					ID     string `json:"id"`
					Live   bool   `json:"live"`
					Events int64  `json:"events"`
				} `json:"rounds"`
			} `json:"payload"`
		} `json:"event"`
	}
	dec = json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&raw); err != nil {
		t.Fatalf("status answer %s does not match the {rounds:[{id, live, events}]} shape: %v", data, err)
	}
	rows := make([]statusRow, len(raw.Event.Payload.Rounds))
	for i, r := range raw.Event.Payload.Rounds {
		rows[i] = statusRow{id: r.ID, live: r.Live, events: r.Events}
	}
	return rows
}

// findRow picks one round's row out of a status answer.
func findRow(t *testing.T, rows []statusRow, roundID string) statusRow {
	t.Helper()
	for _, r := range rows {
		if r.id == roundID {
			return r
		}
	}
	t.Fatalf("status lists %d row(s) %v, want one for round %s", len(rows), rows, roundID)
	return statusRow{}
}

// A fresh daemon answers an empty live set; a started round is listed
// live with its buffered event count while it runs, and once its
// terminal is buffered it stays listed as finished (live=false) — the
// pinned wire contract choice. Every answer is connection-local: no
// round's buffer ever holds a status event, in either state.
func TestServeStatusAnswersRegistrySnapshot(t *testing.T) {
	gate := make(chan struct{})
	env := newEnv(t,
		fakeTurn{Calls: []protocol.ToolCall{readCall("notes.txt")}, Gate: gate},
		fakeTurn{Calls: []protocol.ToolCall{deliverCall()}},
	)
	conn := dialWS(t, env.sock)

	// A fresh daemon: nothing registered, the live set is empty.
	sendFrame(t, conn, statusFrame())
	if rows := expectStatus(t, conn); len(rows) != 0 {
		t.Fatalf("fresh daemon's status lists %v, want an empty set", rows)
	}

	// The round runs parked in its first gated turn: buffered is exactly
	// the started event, and the status answer must say so without
	// joining that buffer — events stays 1 despite the status frame
	// just served on this very connection.
	sendFrame(t, conn, startFrame(env.request("live-1")))
	readEvent(t, conn, frameTimeout) // started
	sendFrame(t, conn, statusFrame())
	row := findRow(t, expectStatus(t, conn), "live-1")
	if !row.live {
		t.Fatal("a running round is listed live=false")
	}
	if row.events != 1 {
		t.Fatalf("gated round lists %d buffered events, want 1 (started) — a status answer must never land in the round's buffer", row.events)
	}

	// The round runs to its terminal...
	close(gate)
	full := readUntilTerminal(t, conn, "live-1", 1)

	// ...and stays listed, finished: the pinned contract choice (the
	// alternative — omitting finished rounds — is not what the server
	// does). done flips just after the terminal is emitted, so poll.
	connC := dialWS(t, env.sock)
	var rows []statusRow
	live := true
	for attempt := 0; live; attempt++ {
		if attempt > 100 {
			t.Fatalf("round live-1 still listed live after its terminal; last answer listed %v", rows)
		}
		sendFrame(t, connC, statusFrame())
		rows = expectStatus(t, connC)
		row = findRow(t, rows, "live-1")
		live = row.live
		if live {
			time.Sleep(10 * time.Millisecond)
		}
	}
	if want := int64(len(full)) + 1; row.events != want {
		t.Fatalf("finished round lists %d buffered events, want %d (started plus the drained tail)", row.events, want)
	}

	// The buffer holds only the round: a whole replay is exactly the
	// events the status answer registered, gapless from 0, with no
	// status answer among them.
	connB := dialWS(t, env.sock)
	sendFrame(t, connB, attachFrame("live-1", nil))
	replay := readUntilTerminal(t, connB, "live-1", 0)
	if int64(len(replay)) != row.events {
		t.Fatalf("replay holds %d events, want the %d the status answer registered", len(replay), row.events)
	}
	for _, ev := range replay {
		if ev.Kind == protocol.EventStatus {
			t.Fatalf("a status answer leaked into round live-1's buffer at seq %d", ev.Seq)
		}
	}
}

// The snapshot carries every registered round: two rounds parked live on
// two connections both appear in one answer, each with its own buffered
// count — a registry-wide face, not a per-connection one.
func TestServeStatusListsEveryRegisteredRound(t *testing.T) {
	// Every scripted turn is gated behind one gate, so whichever turn
	// either round's Stream call grabs, both rounds are parked with
	// exactly [started] buffered when the snapshot is read — the answer
	// cannot depend on the (racy) order the starts landed in.
	gate := make(chan struct{})
	env := newEnv(t,
		fakeTurn{Calls: []protocol.ToolCall{readCall("notes.txt")}, Gate: gate},
		fakeTurn{Calls: []protocol.ToolCall{readCall("notes.txt")}, Gate: gate},
		fakeTurn{Calls: []protocol.ToolCall{deliverCall()}, Gate: gate},
		fakeTurn{Calls: []protocol.ToolCall{deliverCall()}, Gate: gate},
	)
	connA := dialWS(t, env.sock)
	sendFrame(t, connA, startFrame(env.request("multi-1")))
	readEvent(t, connA, frameTimeout) // multi-1 started
	connB := dialWS(t, env.sock)
	sendFrame(t, connB, startFrame(env.request("multi-2")))
	readEvent(t, connB, frameTimeout) // multi-2 started

	// Both parked: the snapshot names both, each live with exactly its
	// started event buffered. The answer rides whichever connection
	// asked — here, the one riding only multi-1.
	sendFrame(t, connA, statusFrame())
	rows := expectStatus(t, connA)
	if len(rows) != 2 {
		t.Fatalf("status lists %v, want both live rounds", rows)
	}
	for _, id := range []string{"multi-1", "multi-2"} {
		row := findRow(t, rows, id)
		if !row.live || row.events != 1 {
			t.Fatalf("round %s listed as {live: %v, events: %d}, want {true, 1}", id, row.live, row.events)
		}
	}

	close(gate)
	readUntilTerminal(t, connA, "multi-1", 1)
	readUntilTerminal(t, connB, "multi-2", 1)
}
