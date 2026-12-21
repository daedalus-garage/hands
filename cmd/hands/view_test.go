package main

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"syscall"
	"testing"

	"github.com/daedalus-garage/hands/internal/config"
	"github.com/daedalus-garage/hands/internal/loop"
	"github.com/daedalus-garage/hands/internal/provider"
	"github.com/daedalus-garage/hands/internal/session"
	"github.com/daedalus-garage/hands/internal/tools"
	"github.com/daedalus-garage/hands/protocol"
)

// The viewer (D9): json mode writes the exact protocol events to stdout,
// one per line, and nothing else; text mode writes progress to stderr and
// the delivery payload alone to stdout.

func sampleEvents() []protocol.Event {
	return []protocol.Event{
		{RoundID: "r", Seq: 0, Kind: protocol.EventStarted, Payload: protocol.StartedPayload{Session: "sess-1"}},
		{RoundID: "r", Seq: 1, Kind: protocol.EventToolCall, Payload: protocol.ToolCallPayload{Call: protocol.ToolCall{ID: "c1", Name: "read", Args: []byte(`{"path":"notes.txt"}`)}}},
		{RoundID: "r", Seq: 2, Kind: protocol.EventToolResult, Payload: protocol.ToolResultPayload{CallID: "c1", Name: "read", Text: "alpha line\nbeta line"}},
		{RoundID: "r", Seq: 3, Kind: protocol.EventText, Payload: protocol.TextPayload{Text: "the settled reply"}},
		{RoundID: "r", Seq: 4, Kind: protocol.EventUsage, Payload: protocol.UsagePayload{InputTokens: 12, OutputTokens: 5, CostSource: "tokens_only"}},
		{RoundID: "r", Seq: 5, Kind: protocol.EventNote, Payload: protocol.NotePayload{Version: 1, Entries: 2}},
		{RoundID: "r", Seq: 6, Kind: protocol.EventWarning, Payload: protocol.WarningPayload{Message: "mind the budget"}},
		{RoundID: "r", Seq: 7, Kind: protocol.EventDelivered, Payload: protocol.DeliveredPayload{Payload: []byte(`{"summary":"done"}`)}},
	}
}

func TestViewerJSONModeStreamsEventsOnly(t *testing.T) {
	var out, progress strings.Builder
	v := &viewer{json: true, out: &out, progress: &progress}

	for _, ev := range sampleEvents() {
		v.event(ev)
	}
	lines := strings.Split(strings.TrimSuffix(out.String(), "\n"), "\n")
	if len(lines) != 8 {
		t.Fatalf("json mode wrote %d lines, want one per event", len(lines))
	}
	for i, line := range lines {
		var ev protocol.Event
		if err := json.Unmarshal([]byte(line), &ev); err != nil {
			t.Fatalf("line %d is not a protocol event: %v", i, err)
		}
		if ev.Kind != sampleEvents()[i].Kind || ev.Seq != int64(i) {
			t.Errorf("line %d is %s/%d, want %s/%d", i, ev.Kind, ev.Seq, sampleEvents()[i].Kind, i)
		}
	}
	if progress.Len() != 0 {
		t.Errorf("json mode wrote to the progress channel: %q", progress.String())
	}

	// The terminal event already carries the payload: json mode adds no
	// second vocabulary on stdout (D9).
	if err := v.finish(sampleEvents()[7]); err != nil {
		t.Fatalf("finish delivered: %v", err)
	}
	if len(strings.Split(strings.TrimSuffix(out.String(), "\n"), "\n")) != 8 {
		t.Errorf("finish wrote past the event stream: %q", out.String())
	}
}

func TestViewerTextModeRendersProgress(t *testing.T) {
	var out, progress strings.Builder
	v := &viewer{out: &out, progress: &progress}

	for _, ev := range sampleEvents()[:7] {
		v.event(ev)
	}
	progressText := progress.String()
	for _, want := range []string{
		"session sess-1",
		"▸ read {\"path\":\"notes.txt\"}",
		"  → alpha line",
		"· tokens in 12 out 5",
		"(tokens_only)",
		"· notebook v1 (2 entries)",
		"⚠ mind the budget",
	} {
		if !strings.Contains(progressText, want) {
			t.Errorf("progress %q lacks %q", progressText, want)
		}
	}
	// Reply text renders nothing here by design — it is the json face's
	// event, not a progress line.
	if strings.Contains(progressText, "the settled reply") {
		t.Errorf("text mode rendered the reply text event: %q", progressText)
	}
	if out.Len() != 0 {
		t.Errorf("text mode wrote %q to stdout before finishing", out.String())
	}

	// A truncated result says so.
	progress.Reset()
	v.event(protocol.Event{Kind: protocol.EventToolResult, Payload: protocol.ToolResultPayload{CallID: "c", Name: "read", Text: "long", Truncated: true}})
	if !strings.Contains(progress.String(), "(truncated)") {
		t.Errorf("truncated result not marked: %q", progress.String())
	}
}

func TestViewerTextFinishPrintsPayloadOnStdout(t *testing.T) {
	var out, progress strings.Builder
	v := &viewer{out: &out, progress: &progress}

	term := protocol.Event{Kind: protocol.EventDelivered, Payload: protocol.DeliveredPayload{Payload: []byte(`{"summary":"done"}`)}}
	if err := v.finish(term); err != nil {
		t.Fatalf("finish: %v", err)
	}
	if got := out.String(); got != "{\n  \"summary\": \"done\"\n}\n" {
		t.Errorf("stdout = %q, want the indented payload", got)
	}
}

func TestViewerFinishPartialAnnouncesBrake(t *testing.T) {
	var out, progress strings.Builder
	v := &viewer{out: &out, progress: &progress}

	term := protocol.Event{Kind: protocol.EventPartial, Payload: protocol.PartialPayload{Payload: []byte(`{"summary":"partial"}`), Reason: "token budget exhausted"}}
	if err := v.finish(term); err != nil {
		t.Fatalf("finish: %v", err)
	}
	if !strings.Contains(progress.String(), "⚠ partial: token budget exhausted") {
		t.Errorf("progress %q does not name the brake", progress.String())
	}
	if !strings.Contains(out.String(), "partial") {
		t.Errorf("stdout %q lost the partial delivery", out.String())
	}
}

func TestViewerFinishFailedIsAnError(t *testing.T) {
	v := &viewer{out: &strings.Builder{}, progress: &strings.Builder{}}

	term := protocol.Event{Kind: protocol.EventFailed, Payload: protocol.FailedPayload{Class: "livelock", Reason: "same call three times"}}
	err := v.finish(term)
	if err == nil || err.Error() != "livelock: same call three times" {
		t.Fatalf("finish(failed) = %v, want class: reason", err)
	}

	if err := v.finish(protocol.Event{Kind: protocol.EventStarted}); err == nil {
		t.Fatal("finish of a non-terminal event succeeded")
	}
}

// epiper is a writer whose pipe has closed: every write fails with EPIPE,
// the error a dead caller's pipe delivers once the survive posture turned
// the runtime's SIGPIPE kill into a swallowed write error (D1).
type epiper struct{}

func (epiper) Write(p []byte) (int, error) { return 0, syscall.EPIPE }

// The survive posture (D1): a viewer whose stdout and stderr are dead
// pipes must not take the round down. The event face's writes are
// best-effort and swallowed mid-round, the loop runs to its own terminal,
// and the work lands in the store for later collection. The only EPIPE
// left surfaces after the round — finish's payload write — where the
// caller's exit code owns it.
func TestViewerDeadPipeLetsTheRoundFinish(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		io.WriteString(w, sseDeliverReply(`{"summary": "done"}`))
	}))
	defer srv.Close()

	worktree := t.TempDir()
	store, err := session.Open(filepath.Join(t.TempDir(), "hands.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer store.Close()
	set, err := tools.New(worktree, cliDelivery())
	if err != nil {
		t.Fatalf("tool set: %v", err)
	}
	p, err := provider.New(config.Provider{Type: "anthropic", Model: "m-test", URL: srv.URL, ContextTokens: 10000}, nil)
	if err != nil {
		t.Fatalf("provider: %v", err)
	}

	v := &viewer{out: epiper{}, progress: epiper{}}
	req := protocol.Request{
		RoundID:  session.NewUUID(),
		Worktree: worktree,
		Prompt:   "work",
		Delivery: cliDelivery(),
	}
	term, err := loop.Run(context.Background(), p, store, set, req, loop.Knobs{}, v.event)
	if err != nil {
		t.Fatalf("round with dead pipes: %v", err)
	}
	if term.Kind != protocol.EventDelivered {
		t.Fatalf("terminal %s, want delivered — a dead pipe must not kill the round", term.Kind)
	}

	// The work landed in the store, the survive posture's whole point.
	rows, err := store.List(context.Background())
	if err != nil {
		t.Fatalf("list: %v", err)
	}
	if len(rows) != 1 {
		t.Fatalf("%d sessions stored, want the finished round", len(rows))
	}

	finErr := v.finish(term)
	if !errors.Is(finErr, syscall.EPIPE) {
		t.Errorf("finish error %v, want the broken pipe", finErr)
	}
}
