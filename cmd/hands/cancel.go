package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"net"
	"net/http"

	"github.com/coder/websocket"
	"github.com/daedalus-garage/hands/internal/serve"
	"github.com/daedalus-garage/hands/protocol"
)

// envelopeVersion is the envelope version this client speaks (R4): the
// server refuses frames naming a newer one with a typed reject.
const envelopeVersion = 1

// cmdCancel is the CLI face of the two-channel kill (verb `cancel`): a
// thin client over the serve socket's own vocabulary — no ack frames
// exist in it (§5.1), the round's terminal is the ack. It sends the
// cancel, attaches, and rides to the round's terminal (or the reject
// that answered instead).
func cmdCancel(args []string) error {
	fs := flag.NewFlagSet("cancel", flag.ContinueOnError)
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() != 1 {
		return fmt.Errorf("usage: hands cancel <round-id>")
	}
	id := fs.Arg(0)
	sock, err := serve.SocketPath()
	if err != nil {
		return err
	}
	conn, err := dialServeSocket(sock)
	if err != nil {
		return fmt.Errorf("hands cancel: %s: %w", sock, err)
	}
	defer conn.CloseNow()
	ctx := context.Background()
	if err := sendCancelAndAttach(ctx, conn, id); err != nil {
		return err
	}
	return awaitCancelTerminal(ctx, conn)
}

// sendCancelAndAttach writes the verb's two frames: the cancel request,
// then the attach that rides the round to its terminal. The frame order
// is the discriminator, because the server answers frames strictly in
// order.
func sendCancelAndAttach(ctx context.Context, conn *websocket.Conn, id string) error {
	for _, op := range []string{"cancel", "attach"} {
		if err := writeServeFrame(ctx, conn, serveOutFrame{V: envelopeVersion, Op: op, RoundID: id}); err != nil {
			return fmt.Errorf("hands cancel: %w", err)
		}
	}
	return nil
}

// awaitCancelTerminal reads events until the round's terminal arrives.
// A reject to the cancel means the round was already finished — the
// attach's replay then carries the terminal that names its kind — while
// a second reject means the attach could not either (unknown round,
// evicted buffer); the verb then fails with the cancel's own reject,
// the one that names what became of the round. A live round rides to
// its terminal and prints it.
func awaitCancelTerminal(ctx context.Context, conn *websocket.Conn) error {
	cancelRejected := false
	cancelReason := ""
	for {
		_, data, err := conn.Read(ctx)
		if err != nil {
			return fmt.Errorf("hands cancel: connection closed before the round's terminal: %w", err)
		}
		ev, ok := serveEventOf(data)
		if !ok {
			continue // not a hands frame; keep riding
		}
		if ev.Seq < 0 && ev.Kind == protocol.EventFailed {
			// A connection-local reject (seq -1); rejectReason folds it
			// into the verb's running verdict.
			reason, done := rejectReason(cancelRejected, cancelReason, ev)
			if done {
				return fmt.Errorf("%s", reason)
			}
			cancelRejected = true
			cancelReason = reason
			continue
		}
		switch ev.Kind {
		case protocol.EventDelivered, protocol.EventPartial, protocol.EventFailed:
			printCancelTerminal(ev, cancelRejected)
			return nil
		}
	}
}

// rejectReason folds a connection-local reject into the verb's running
// verdict: the first reject belongs to the cancel frame; the second is
// the attach's verdict. With both, the cancel's reject is the reason
// that names the round's fate — surface that one, falling back to the
// attach's verdict if the first carried none. done reports that the
// second reject answered and the verb must fail with the folded reason.
func rejectReason(cancelRejected bool, cancelReason string, ev serveEvent) (string, bool) {
	if cancelRejected {
		if cancelReason == "" {
			cancelReason = ev.Payload.Reason
		}
		return cancelReason, true
	}
	return ev.Payload.Reason, false
}

// serveEventOf decodes one frame as a hands event envelope, reporting
// whether the frame carried one at all.
func serveEventOf(data []byte) (serveEvent, bool) {
	var f serveInFrame
	if err := json.Unmarshal(data, &f); err != nil || f.Op != "event" {
		return serveEvent{}, false
	}
	return f.Event, true
}

// printCancelTerminal prints the verb's terminal line: the finished
// notice when the cancel was rejected against a round already done, the
// round's own terminal otherwise.
func printCancelTerminal(ev serveEvent, cancelRejected bool) {
	if cancelRejected {
		fmt.Printf("round already finished: %s\n", ev.Kind)
		return
	}
	fmt.Println(terminalLine(ev))
}

// dialServeSocket dials the serve socket over WebSocket: the URL host is
// a placeholder, the transport dials the unix socket the server bound.
func dialServeSocket(sock string) (*websocket.Conn, error) {
	d := websocket.DialOptions{HTTPClient: &http.Client{
		Transport: &http.Transport{
			DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
				var d net.Dialer
				return d.DialContext(ctx, "unix", sock)
			},
		},
	}}
	conn, _, err := websocket.Dial(context.Background(), "ws://hands/", &d)
	if err != nil {
		return nil, err
	}
	return conn, nil
}

// serveOutFrame is one caller frame; cancel and attach carry their round
// id at the top level.
type serveOutFrame struct {
	V       int    `json:"v"`
	Op      string `json:"op"`
	RoundID string `json:"round_id"`
}

func writeServeFrame(ctx context.Context, conn *websocket.Conn, f serveOutFrame) error {
	data, err := json.Marshal(f)
	if err != nil {
		return err
	}
	return conn.Write(ctx, websocket.MessageText, data)
}

// serveInFrame is one hands frame; the event's payload rides as raw JSON
// so the failed/partial class and reason read without a typed round-trip.
type serveInFrame struct {
	Op    string     `json:"op"`
	Event serveEvent `json:"event"`
}

type serveEvent struct {
	Seq     int64              `json:"seq"`
	Kind    protocol.EventKind `json:"kind"`
	Payload struct {
		Class  string `json:"class"`
		Reason string `json:"reason"`
	} `json:"payload"`
}

// terminalLine is the verb's one human line: the terminal's kind plus its
// class and reason where the payload carries them.
func terminalLine(ev serveEvent) string {
	line := string(ev.Kind)
	if ev.Payload.Class != "" {
		line += " " + ev.Payload.Class
	}
	if ev.Payload.Reason != "" {
		line += ": " + ev.Payload.Reason
	}
	return line
}
