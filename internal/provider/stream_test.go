package provider

import (
	"bufio"
	"encoding/json"
	"errors"
	"io"
	"strings"
	"testing"

	"github.com/daedalus-garage/hands/protocol"
)

// collect drains a Stream channel to its close; every Stream contract ends
// with the channel closing, so a hang here is itself a finding.
func collect(t *testing.T, ch <-chan WireEvent) []WireEvent {
	t.Helper()
	var evs []WireEvent
	for ev := range ch {
		evs = append(evs, ev)
	}
	return evs
}

// sseEvent renders one SSE event; tests assemble bodies from these.
func sseEvent(name, data string) string {
	return "event: " + name + "\ndata: " + data + "\n\n"
}

func TestScanSSE(t *testing.T) {
	tests := []struct {
		name      string
		in        string
		want      []sseWanted
		wantAlive int
	}{
		{
			name: "named events in order",
			in:   sseEvent("message_start", `{"a":1}`) + sseEvent("content_block_delta", `{"b":2}`),
			want: []sseWanted{{"message_start", `{"a":1}`}, {"content_block_delta", `{"b":2}`}},
		},
		{
			name: "omitted event name dispatches empty",
			in:   "data: one\n\n",
			want: []sseWanted{{"", "one"}},
		},
		{
			name: "multiple data lines join with newline",
			in:   "event: e\ndata: first\ndata: second\n\n",
			want: []sseWanted{{"e", "first\nsecond"}},
		},
		{
			name:      "comments skipped",
			in:        ": keepalive\nevent: e\ndata: x\n\n",
			want:      []sseWanted{{"e", "x"}},
			wantAlive: 1,
		},
		{
			name:      "every comment fires alive",
			in:        ": a\n: b\nevent: e\ndata: x\n\n",
			want:      []sseWanted{{"e", "x"}},
			wantAlive: 2,
		},
		{
			name: "CRLF line endings",
			in:   "event: e\r\ndata: x\r\n\r\n",
			want: []sseWanted{{"e", "x"}},
		},
		{
			name: "final event without trailing blank line still dispatches",
			in:   "event: e\ndata: tail",
			want: []sseWanted{{"e", "tail"}},
		},
		{
			name: "event with no data dispatches empty payload",
			in:   "event: ping\n\n",
			want: []sseWanted{{"ping", ""}},
		},
		{
			name: "stray blank lines and unknown fields ignored",
			in:   "\nid: 7\nretry: 5\n\nevent: e\ndata: x\n\n\n",
			want: []sseWanted{{"e", "x"}},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var got []sseWanted
			alive := 0
			err := scanSSE(strings.NewReader(tt.in), func() { alive++ }, func(event, data string) error {
				got = append(got, sseWanted{event, data})
				return nil
			})
			if err != nil {
				t.Fatalf("scanSSE: %v", err)
			}
			if alive != tt.wantAlive {
				t.Errorf("scanSSE fired alive %d times, want %d", alive, tt.wantAlive)
			}
			if len(got) != len(tt.want) {
				t.Fatalf("scanSSE dispatched %d events (%v), want %d", len(got), got, len(tt.want))
			}
			for i := range got {
				if got[i] != tt.want[i] {
					t.Errorf("event %d: dispatched %q/%q, want %q/%q", i, got[i].event, got[i].data, tt.want[i].event, tt.want[i].data)
				}
			}
		})
	}
}

type sseWanted struct {
	event, data string
}

func TestScanSSEHandlerErrorPropagates(t *testing.T) {
	sentinel := errors.New("stop here")
	err := scanSSE(strings.NewReader(sseEvent("a", "1")+sseEvent("b", "2")), nil, func(event, data string) error {
		if event == "b" {
			return sentinel
		}
		return nil
	})
	if !errors.Is(err, sentinel) {
		t.Fatalf("scanSSE: handler error not returned as-is: %v", err)
	}
}

// A nil alive callback stays legal in the presence of comments: the
// comments are skipped as before, no liveness is reported, and events
// still dispatch (§2.8).
func TestScanSSENilAliveIgnoresComments(t *testing.T) {
	var got []sseWanted
	err := scanSSE(strings.NewReader(": keepalive\nevent: e\ndata: x\n\n"), nil, func(event, data string) error {
		got = append(got, sseWanted{event, data})
		return nil
	})
	if err != nil {
		t.Fatalf("scanSSE: %v", err)
	}
	if len(got) != 1 || got[0] != (sseWanted{"e", "x"}) {
		t.Errorf("scanSSE dispatched %v, want one e/x event", got)
	}
}

// The body cap is a hard ceiling: once the byte budget is spent, reading
// fails terminally — never io.EOF, never a hang (§2.1).
func TestCapReaderTerminalAtCeiling(t *testing.T) {
	cr := &capReader{r: strings.NewReader("abcdef"), n: 4}
	buf := make([]byte, 8)
	n, err := cr.Read(buf)
	if n != 4 || string(buf[:4]) != "abcd" || err != nil {
		t.Fatalf("read at ceiling: n=%d data=%q err=%v, want 4/abcd/nil", n, buf[:n], err)
	}
	n, err = cr.Read(buf)
	if n != 0 || err == nil {
		t.Fatalf("read past ceiling: n=%d err=%v, want 0/terminal", n, err)
	}
	var we *WireError
	if !errors.As(err, &we) || we.Class != protocol.ErrTerminal {
		t.Fatalf("read past ceiling: err %v is not terminal wire error", err)
	}
}

func TestStreamErrClassification(t *testing.T) {
	capErr := wireErr(protocol.ErrTerminal, 0, "body_cap", "capped")
	tests := []struct {
		name string
		err  error
		want error
		kind string
	}{
		{"wire errors pass through untouched", capErr, protocol.ErrTerminal, "body_cap"},
		{"oversized line is terminal", bufio.ErrTooLong, protocol.ErrTerminal, "sse_line"},
		{"any other read failure is retriable", io.ErrUnexpectedEOF, protocol.ErrRetriable, "stream"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := streamErr(tt.err)
			if !errors.Is(got, tt.want) {
				t.Fatalf("streamErr(%v) class: got %v, want %v", tt.err, got, tt.want)
			}
			var we *WireError
			if !errors.As(got, &we) || we.Kind != tt.kind {
				t.Fatalf("streamErr(%v) kind: got %v, want %q", tt.err, got, tt.kind)
			}
		})
	}
}

// tolerantArgs applies the §2.1 degradation ladder: valid shards, then a
// whole-object input, then empty → empty object, then invalid shards →
// JSON string (the tool refuses in plain language, the round continues).
func TestTolerantArgs(t *testing.T) {
	tests := []struct {
		name   string
		whole  json.RawMessage
		shards string
		want   string
	}{
		{"valid shards win over whole input", json.RawMessage(`{"w":1}`), `{"a":1}`, `{"a":1}`},
		{"whole input when shards invalid", json.RawMessage(`{"w":1}`), `not json`, `{"w":1}`},
		{"whole input when no shards at all", json.RawMessage(`{"w":1}`), "", `{"w":1}`},
		{"empty everything degrades to empty object", nil, "", `{}`},
		{"invalid shards with no whole become a JSON string", nil, `oops`, `"oops"`},
		{"shards with surrounding whitespace still valid", nil, "  {}  ", `  {}  `},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := tolerantArgs(tt.whole, tt.shards)
			if string(got) != tt.want {
				t.Fatalf("tolerantArgs(%s, %q) = %s, want %s", tt.whole, tt.shards, got, tt.want)
			}
			if !json.Valid(got) {
				t.Fatalf("tolerantArgs(%s, %q) = %s, not valid JSON", tt.whole, tt.shards, got)
			}
		})
	}
}
