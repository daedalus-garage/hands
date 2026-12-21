package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"strings"

	"github.com/daedalus-garage/hands/protocol"
)

// The viewer renders the event stream (D9): json mode writes the exact
// protocol events to stdout, one per line — the machine face; text mode
// writes readable progress to stderr and the delivery payload to stdout.
// Rendering is a pure function of the events; the loop stays the only
// writer to the world besides the store.

type viewer struct {
	json     bool
	out      io.Writer // stdout: json events in json mode, the payload in text mode
	progress io.Writer // stderr: text-mode progress
}

const jsonFormat = "json"

func newViewer(asJSON bool) *viewer {
	return &viewer{json: asJSON, out: os.Stdout, progress: os.Stderr}
}

// event renders one event as it arrives.
func (v *viewer) event(ev protocol.Event) {
	if v.json {
		_ = json.NewEncoder(v.out).Encode(ev)
		return
	}
	// Unknown payload kinds — thinking and reply text included — render nothing here by design.
	switch p := ev.Payload.(type) {
	case protocol.StartedPayload:
		fmt.Fprintf(v.progress, "session %s\n", p.Session)
	case protocol.ToolCallPayload:
		fmt.Fprintf(v.progress, "▸ %s %s\n", p.Call.Name, clipRunes(string(p.Call.Args), 120))
	case protocol.ToolResultPayload:
		mark := ""
		if p.Truncated {
			mark = " (truncated)"
		}
		fmt.Fprintf(v.progress, "  → %s%s\n", firstLine(p.Text), mark)
	case protocol.UsagePayload:
		fmt.Fprintf(v.progress, "· tokens in %d out %d (cache read %d write %d) · cost %s (%s)\n",
			p.InputTokens, p.OutputTokens, p.CacheReadTokens, p.CacheWriteTokens,
			moneyText(p.CostDollars), p.CostSource)
	case protocol.NotePayload:
		fmt.Fprintf(v.progress, "· notebook v%d (%d entries)\n", p.Version, p.Entries)
	case protocol.WarningPayload:
		fmt.Fprintf(v.progress, "⚠ %s\n", p.Message)
	}
}

// finish reports the round's exit state. In text mode the delivery
// payload also lands on stdout — the round's value, in the face a caller
// can pipe. json mode's stdout is the event stream alone: the terminal
// event already carries the payload, and D9 allows no second vocabulary.
func (v *viewer) finish(term protocol.Event) error {
	switch term.Kind {
	case protocol.EventDelivered:
		return v.payload(term)
	case protocol.EventPartial:
		if p, ok := term.Payload.(protocol.PartialPayload); ok {
			fmt.Fprintf(v.progress, "⚠ partial: %s\n", p.Reason)
		}
		return v.payload(term)
	case protocol.EventFailed:
		if p, ok := term.Payload.(protocol.FailedPayload); ok {
			return fmt.Errorf("%s: %s", p.Class, p.Reason)
		}
		return fmt.Errorf("the round failed")
	default:
		return fmt.Errorf("the round ended without a terminal event")
	}
}

// payload prints the delivery payload on stdout as indented JSON, text
// mode only.
func (v *viewer) payload(term protocol.Event) error {
	if v.json {
		return nil
	}
	var raw json.RawMessage
	switch p := term.Payload.(type) {
	case protocol.DeliveredPayload:
		raw = p.Payload
	case protocol.PartialPayload:
		raw = p.Payload
	}
	var pretty bytes.Buffer
	if len(raw) > 0 && json.Indent(&pretty, raw, "", "  ") == nil {
		_, err := v.out.Write(append(pretty.Bytes(), '\n'))
		return err
	}
	_, err := fmt.Fprintln(v.out, string(raw))
	return err
}

// firstLine is a result's first line for the progress view.
func firstLine(s string) string {
	if i := strings.IndexByte(s, '\n'); i >= 0 {
		return s[:i]
	}
	return s
}

// moneyText renders a cost figure or a dash when the source is
// tokens-only (§3.4: never a silent guess).
func moneyText(dollars float64) string {
	if dollars == 0 {
		return "—"
	}
	return fmt.Sprintf("$%.4f", dollars)
}

// clipRunes cuts s to n runes without splitting one.
func clipRunes(s string, n int) string {
	runes := []rune(s)
	if len(runes) <= n {
		return s
	}
	return string(runes[:n]) + "…"
}
