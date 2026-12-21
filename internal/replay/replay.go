// Package replay rebuilds a worktree's files from stored sessions (the
// hands replay surface): it walks each session's messages in seq order and
// re-applies the model's write, edit, mv, and rm calls — through hands'
// own tool implementations, byte-exact edit contract and write semantics
// included — against the target directory as the jail root. Tool results
// and assistant text are ignored; only calls act. Compaction summaries
// ride the projection as user turns and are ignored with the rest: the
// raw rows are complete, folded spans are not gaps.
package replay

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/daedalus-garage/hands/internal/session"
	"github.com/daedalus-garage/hands/internal/tools"
	"github.com/daedalus-garage/hands/protocol"
)

// Run replays tokens — already-resolved session uuids, applied in the
// order given — into to, writing the report to out. The target must exist
// and be empty: the caller guarantees freshness, and replay never mixes
// into an existing tree or touches anything outside to. The report is
// plain lines with stable leading status tokens: gap notes as they happen,
// the delivery payloads' files_changed surfaced, one final-status line per
// touched path, and the summary line. The returned error is non-nil when
// zero files were recovered — the caller's exit-status parity.
func Run(ctx context.Context, st *session.Store, to string, tokens []string, out io.Writer) error {
	info, err := os.Stat(to)
	switch {
	case err != nil:
		return fmt.Errorf("replay: target %s must exist and be empty — create it first (%v)", to, err)
	case !info.IsDir():
		return fmt.Errorf("replay: target %s is not a directory", to)
	}
	entries, err := os.ReadDir(to)
	if err != nil {
		return fmt.Errorf("replay: %w", err)
	}
	if len(entries) > 0 {
		return fmt.Errorf("replay: target %s is not empty — replay never mixes into an existing tree", to)
	}
	set, err := tools.New(to, protocol.DeliverySpec{Name: tools.DeliveryName})
	if err != nil {
		return err
	}
	var write, edit, mv, rm tools.Tool
	for _, t := range set.Tools {
		name, _ := t.Def()
		switch name {
		case "write":
			write = t
		case "edit":
			edit = t
		case "mv":
			mv = t
		case "rm":
			rm = t
		}
	}
	if write == nil || edit == nil || mv == nil || rm == nil {
		return fmt.Errorf("replay: the tool set carries no write/edit/mv/rm")
	}
	e := &engine{to: to, write: write, edit: edit, mv: mv, rm: rm, ok: map[string]bool{}}
	for _, token := range tokens {
		// The raw rows, not the compaction projection: replay recovers
		// files, and a write folded into a summary is still a call to
		// re-apply.
		rows, err := st.Messages(ctx, token)
		if err != nil {
			return err
		}
		for _, row := range rows {
			if row.Kind != protocol.MessageToolCall {
				continue
			}
			for _, call := range row.Calls {
				if err := e.call(ctx, call, out); err != nil {
					return err
				}
			}
		}
	}
	e.finish(out)
	if e.recovered == 0 {
		return fmt.Errorf("replay: no files recovered (%d partial, %d missing)", e.partial, e.missing)
	}
	return nil
}

// engine is one replay run's state: the write, edit, mv, and rm tools
// jailed to the target, and every touched path's last outcome in
// first-touch order — the final status reflects the last known outcome
// per path.
type engine struct {
	to        string
	write     tools.Tool
	edit      tools.Tool
	mv        tools.Tool
	rm        tools.Tool
	order     []string
	ok        map[string]bool
	recovered int
	partial   int
	missing   int
}

// call dispatches one stored call by name. write, edit, rm, and mv act
// through the tools themselves — the stored arguments ride verbatim, so
// nothing here re-implements their semantics (mv's from/to is decoded for
// the report only). deliver surfaces its payload's files_changed and
// nothing more. Everything else — read, grep, glob, list, note, webfetch,
// task calls, unknown names — has no filesystem effect and is skipped
// silently.
func (e *engine) call(ctx context.Context, call protocol.ToolCall, out io.Writer) error {
	switch call.Name {
	case "write":
		return e.file(ctx, e.write, call, out)
	case "edit":
		return e.file(ctx, e.edit, call, out)
	case "mv":
		return e.move(ctx, e.mv, call, out)
	case "rm":
		return e.remove(ctx, e.rm, call, out)
	case tools.DeliveryName:
		return e.deliver(call, out)
	}
	return nil
}

// file applies one write or edit call. A refusal or error is a gap
// for that path: the note is reported and the replay continues — later
// calls may repair or rewrite the file, and the final status line carries
// the last known outcome.
func (e *engine) file(ctx context.Context, t tools.Tool, call protocol.ToolCall, out io.Writer) error {
	path := argPath(call.Args)
	result := t.Call(ctx, call.Args)
	if path == "" {
		// The call decoded no path: the gap line is its whole report, and
		// it claims no file in the final-status lines.
		fmt.Fprintf(out, "gap <no-path> %s\n", oneLine(result))
		return nil
	}
	e.mark(path, succeeded(result))
	if !succeeded(result) {
		fmt.Fprintf(out, "gap %s %s\n", path, oneLine(result))
	}
	return nil
}

// move applies one mv call. A successful move empties from and fills to:
// from's earlier outcome no longer holds — the path is gone — and to
// carries the file. A refusal or error changes nothing and is a gap for
// both named paths, mirroring file's per-path reporting.
func (e *engine) move(ctx context.Context, t tools.Tool, call protocol.ToolCall, out io.Writer) error {
	from, to := argFromTo(call.Args)
	result := t.Call(ctx, call.Args)
	if from == "" || to == "" {
		// The call decoded no from/to pair: the gap line is its whole
		// report, and it claims no file in the final-status lines.
		fmt.Fprintf(out, "gap <no-path> %s\n", oneLine(result))
		return nil
	}
	if succeeded(result) {
		e.mark(from, false)
		e.mark(to, true)
		return nil
	}
	e.mark(from, false)
	e.mark(to, false)
	fmt.Fprintf(out, "gap %s %s\n", from, oneLine(result))
	fmt.Fprintf(out, "gap %s %s\n", to, oneLine(result))
	return nil
}

// remove applies one rm call. A successful removal empties the path —
// like move's from, the path is gone and its earlier outcome no longer
// holds — while a refusal or error changes nothing and is a gap for the
// path, mirroring file's per-path reporting.
func (e *engine) remove(ctx context.Context, t tools.Tool, call protocol.ToolCall, out io.Writer) error {
	path := argPath(call.Args)
	result := t.Call(ctx, call.Args)
	if path == "" {
		// The call decoded no path: the gap line is its whole report, and
		// it claims no file in the final-status lines.
		fmt.Fprintf(out, "gap <no-path> %s\n", oneLine(result))
		return nil
	}
	e.mark(path, false)
	if !succeeded(result) {
		fmt.Fprintf(out, "gap %s %s\n", path, oneLine(result))
	}
	return nil
}

// deliver prints one skipped-call line per path in the delivery payload's
// files_changed: no filesystem effect, the paths surfaced for the caller's
// report. An undecodable payload contributes no paths.
func (e *engine) deliver(call protocol.ToolCall, out io.Writer) error {
	payload, err := tools.NormalizeDelivery(call.Args)
	if err != nil {
		return nil
	}
	var p struct {
		FilesChanged []string `json:"files_changed"`
	}
	if err := json.Unmarshal(payload, &p); err != nil {
		return nil
	}
	for _, path := range p.FilesChanged {
		fmt.Fprintf(out, "skipped-call %s %s\n", tools.DeliveryName, path)
	}
	return nil
}

// finish writes the final-status line per touched path — recovered when
// the last touch succeeded, partial when a gap remains and the file
// exists, missing when no file stands at the path (never created, or
// emptied by a later mv or rm) — then the summary line.
func (e *engine) finish(out io.Writer) {
	for _, path := range e.order {
		switch {
		case e.ok[path]:
			e.recovered++
			fmt.Fprintf(out, "recovered %s\n", path)
		case e.exists(path):
			e.partial++
			fmt.Fprintf(out, "partial %s\n", path)
		default:
			e.missing++
			fmt.Fprintf(out, "missing %s\n", path)
		}
	}
	fmt.Fprintf(out, "%d recovered, %d partial, %d missing\n", e.recovered, e.partial, e.missing)
}

// mark records a path's last outcome, remembering first-touch order.
func (e *engine) mark(path string, ok bool) {
	if _, seen := e.ok[path]; !seen {
		e.order = append(e.order, path)
	}
	e.ok[path] = ok
}

// exists stats the path under the target: a gap-terminated path whose file
// nonetheless exists is partial, never missing. Paths the jail would
// refuse (absolute, dot-dot) are never statted — replay looks nowhere
// outside the target.
func (e *engine) exists(path string) bool {
	if path == "" || filepath.IsAbs(path) {
		return false
	}
	if clean := filepath.Clean(path); clean == ".." || strings.HasPrefix(clean, ".."+string(filepath.Separator)) {
		return false
	}
	info, err := os.Stat(filepath.Join(e.to, filepath.FromSlash(path)))
	return err == nil && info.Mode().IsRegular()
}

// succeeded applies the closed result vocabulary (§2.3): refusals and
// errors are declared prefixes on the result text — the loop's own success
// test, so replay reads outcomes by the same contract the round did.
func succeeded(result string) bool {
	return !strings.HasPrefix(result, "error:") && !strings.HasPrefix(result, "refused (")
}

// argPath decodes the call's path argument for the report; a call without
// one reports its gap under an empty path with the tool's own complaint.
func argPath(args json.RawMessage) string {
	var a struct {
		Path string `json:"path"`
	}
	if err := json.Unmarshal(args, &a); err != nil {
		return ""
	}
	return a.Path
}

// argFromTo decodes an mv call's from/to arguments for the report; a call
// without them reports its gap under an empty path with the tool's own
// complaint.
func argFromTo(args json.RawMessage) (from, to string) {
	var a struct {
		From string `json:"from"`
		To   string `json:"to"`
	}
	if err := json.Unmarshal(args, &a); err != nil {
		return "", ""
	}
	return a.From, a.To
}

// oneLine flattens a tool result to one report line.
func oneLine(s string) string {
	return strings.ReplaceAll(strings.TrimSpace(s), "\n", " ")
}
