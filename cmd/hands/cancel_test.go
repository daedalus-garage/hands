package main

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/daedalus-garage/hands/internal/loop"
	"github.com/daedalus-garage/hands/internal/provider"
	"github.com/daedalus-garage/hands/internal/serve"
	"github.com/daedalus-garage/hands/internal/session"
	"github.com/daedalus-garage/hands/protocol"
)

// The cancel verb (D3, D6): a thin client over the serve socket, exercised
// end-to-end against a live serve rig — the round's terminal is the ack,
// a finished round prints the notice, rejects surface as the exit error,
// and the argv contract matches the usage line.

// blockedProvider streams nothing and closes only when its context dies:
// the live round a cancel kills.
type blockedProvider struct{}

func (blockedProvider) Stream(ctx context.Context, _ []protocol.Message, _ []provider.Tool, _ string, _ ...provider.CallOption) (<-chan provider.WireEvent, error) {
	ch := make(chan provider.WireEvent)
	go func() {
		<-ctx.Done()
		close(ch)
	}()
	return ch, nil
}

func (blockedProvider) Window() (int64, int64) { return 200_000, 16384 }

// deliverProvider answers every turn with the smallest closing delivery:
// the round that finishes on its own.
type deliverProvider struct{}

func (deliverProvider) Stream(_ context.Context, _ []protocol.Message, _ []provider.Tool, _ string, _ ...provider.CallOption) (<-chan provider.WireEvent, error) {
	ch := make(chan provider.WireEvent, 1)
	ch <- provider.WireEvent{Kind: provider.WireToolCall, Call: protocol.ToolCall{
		ID:   "c1",
		Name: "deliver",
		Args: json.RawMessage(`{"summary":"done"}`),
	}}
	close(ch)
	return ch, nil
}

func (deliverProvider) Window() (int64, int64) { return 200_000, 16384 }

// serveRig is one live serve process inside the test: a real unix socket
// under a temp HOME, the server answering with p's rounds, and cleanup
// that stops Serve before the store closes. Returns the socket path and a
// worktree to point requests at. The path is SocketPath(), not the
// listener's Addr: Listen binds at the ".bind" name and renames into
// place, so the Addr names a file that no longer exists.
func serveRig(t *testing.T, p provider.Provider) (sock, worktree string) {
	t.Helper()
	t.Setenv("HOME", t.TempDir())
	l, err := serve.Listen()
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	sock, err = serve.SocketPath()
	if err != nil {
		t.Fatalf("socket path: %v", err)
	}
	store, err := session.Open(filepath.Join(t.TempDir(), "hands.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	srv := serve.New(ctx, p, store, loop.Knobs{})
	errc := make(chan error, 1)
	go func() { errc <- srv.Serve(l) }()
	t.Cleanup(func() {
		cancel()
		select {
		case err := <-errc:
			if err != nil && !errors.Is(err, http.ErrServerClosed) {
				t.Errorf("Serve: %v", err)
			}
		case <-time.After(10 * time.Second):
			t.Error("Serve did not return after cancel")
		}
		store.Close()
	})
	return sock, t.TempDir()
}

// rigRequest is one start payload for the rig: an existing worktree and
// the summary-only delivery the providers above can close.
func rigRequest(worktree, id string) protocol.Request {
	return protocol.Request{
		RoundID:  id,
		Worktree: worktree,
		Prompt:   "do the thing",
		Delivery: protocol.DeliverySpec{
			Name:   "deliver",
			Schema: json.RawMessage(`{"type":"object","required":["summary"],"properties":{"summary":{"type":"string"}}}`),
		},
	}
}

type rigStartFrame struct {
	Op      string           `json:"op"`
	Request protocol.Request `json:"request"`
}

func dialServeForTest(t *testing.T, sock string) *websocket.Conn {
	t.Helper()
	d := websocket.DialOptions{HTTPClient: &http.Client{
		Transport: &http.Transport{
			DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
				var d net.Dialer
				return d.DialContext(ctx, "unix", sock)
			},
		},
	}}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	conn, _, err := websocket.Dial(ctx, "ws://hands/", &d)
	if err != nil {
		t.Fatalf("dial serve socket: %v", err)
	}
	t.Cleanup(func() { conn.CloseNow() })
	return conn
}

func sendRigFrame(t *testing.T, conn *websocket.Conn, v any) {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatalf("marshal frame: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := conn.Write(ctx, websocket.MessageText, b); err != nil {
		t.Fatalf("write frame: %v", err)
	}
}

func readRigEvent(t *testing.T, conn *websocket.Conn) protocol.Event {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, data, err := conn.Read(ctx)
	if err != nil {
		t.Fatalf("read frame: %v", err)
	}
	var f struct {
		Op    string         `json:"op"`
		Event protocol.Event `json:"event"`
	}
	if err := json.Unmarshal(data, &f); err != nil || f.Op != "event" {
		t.Fatalf("frame %s is not an event envelope (err %v)", data, err)
	}
	return f.Event
}

func isRigTerminal(kind protocol.EventKind) bool {
	return kind == protocol.EventDelivered || kind == protocol.EventPartial || kind == protocol.EventFailed
}

// A cancel of a live round exits 0 with the round's own terminal printed,
// its reason naming the cancel request (D5, D6).
func TestCLICancelKillsALiveRound(t *testing.T) {
	sock, worktree := serveRig(t, blockedProvider{})
	conn := dialServeForTest(t, sock)
	sendRigFrame(t, conn, rigStartFrame{Op: "start", Request: rigRequest(worktree, "live-1")})
	if started := readRigEvent(t, conn); started.Kind != protocol.EventStarted {
		t.Fatalf("first event is %s, want started", started.Kind)
	}

	stdout, _, err := capture(t, func() error { return cmdCancel([]string{"live-1"}) })
	if err != nil {
		t.Fatalf("hands cancel: %v", err)
	}
	for _, want := range []string{"failed", "killed", "canceled by a cancel request"} {
		if !strings.Contains(stdout, want) {
			t.Errorf("cancel stdout %q lacks %q", stdout, want)
		}
	}
}

// A cancel of a round that already finished satisfies the kill's intent:
// exit 0 with the finished notice naming the terminal's kind (D6).
func TestCLICancelOfAFinishedRoundExitsClean(t *testing.T) {
	sock, worktree := serveRig(t, deliverProvider{})
	conn := dialServeForTest(t, sock)
	sendRigFrame(t, conn, rigStartFrame{Op: "start", Request: rigRequest(worktree, "fin-1")})
	for {
		ev := readRigEvent(t, conn)
		if isRigTerminal(ev.Kind) {
			if ev.Kind != protocol.EventDelivered {
				t.Fatalf("terminal is %s, want delivered", ev.Kind)
			}
			break
		}
	}

	stdout, _, err := capture(t, func() error { return cmdCancel([]string{"fin-1"}) })
	if err != nil {
		t.Fatalf("hands cancel: %v", err)
	}
	if !strings.Contains(stdout, "round already finished: delivered") {
		t.Errorf("cancel stdout %q, want the finished notice naming the kind", stdout)
	}
}

// A cancel naming an unknown round exits nonzero with the reject's reason
// (D4, D6) — the socket answered, so the error is the reject, not a dial
// failure.
func TestCLICancelUnknownRoundFailsWithTheReason(t *testing.T) {
	_, _ = serveRig(t, deliverProvider{})
	_, _, err := capture(t, func() error { return cmdCancel([]string{"ghost"}) })
	if err == nil || !strings.Contains(err.Error(), "no such round") {
		t.Fatalf("hands cancel ghost: err %v, want the reject's reason", err)
	}
}

// The argv contract (D6): one round-id is required — none or two fail
// with the usage line — and the usage face advertises the verb.
func TestCLICancelArgContract(t *testing.T) {
	for _, args := range [][]string{{"cancel"}, {"cancel", "a", "b"}} {
		_, _, err := capture(t, func() error { return run(args) })
		if err == nil || !strings.Contains(err.Error(), "usage: hands cancel <round-id>") {
			t.Fatalf("run(%v): err %v, want the usage line", args, err)
		}
	}

	out, _, err := capture(t, func() error { return run([]string{"help"}) })
	if err != nil {
		t.Fatalf("run(help): %v", err)
	}
	if !strings.Contains(out, "hands cancel") {
		t.Errorf("usage lacks the cancel verb: %q", out)
	}
}
