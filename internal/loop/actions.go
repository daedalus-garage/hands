package loop

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"

	"github.com/daedalus-garage/hands/internal/tools"
	"github.com/daedalus-garage/hands/protocol"
)

// Tool-side behavior (§2.3, §2.5, §2.6): execution, refusal-aware
// livelock detection, the stalled strike cap, delivery validation with
// alert-only violations, the notebook re-injection, and the no-tool-call
// tolerance.

// runCalls executes one turn's tool calls in order. The delivery call is
// the round's possible exit; the rest record results and may trip the
// livelock brake. Every error path returns the already-emitted terminal
// event beside its error — drive's invariant.
func (r *runner) runCalls(calls []protocol.ToolCall) (*protocol.Event, error) {
	worked := false
	for _, call := range calls {
		result, term, err := r.execute(call)
		if term != nil || err != nil {
			return term, err
		}
		if call.Name == r.deliverName {
			if term, derr := r.afterDelivery(result); term != nil || derr != nil {
				return term, derr
			}
			continue
		}
		worked = true
	}
	if err := r.reinjectPad(); err != nil {
		ev, ferr := r.fail(protocol.ClassTerminal, storeFail(err), err)
		return ev, ferr
	}
	if worked {
		r.noTool = 0
	}
	return nil, nil
}

// execute runs one call: event in, tool ran, result message appended and
// stored, result event out (truncated per §2.7), livelock watched. A
// non-nil term carries the round's emitted Failed event for livelock.
func (r *runner) execute(call protocol.ToolCall) (string, *protocol.Event, error) {
	r.emit(r.event(protocol.EventToolCall, protocol.ToolCallPayload{Call: call}))
	result := r.invoke(call)
	full := result
	if r.pendingWarn != "" {
		full += "\n\n" + strings.TrimSpace(r.pendingWarn)
		r.pendingWarn = ""
	}
	kind := protocol.MessageToolResult
	msg := protocol.Message{Kind: kind, CallID: call.ID, Text: full}
	if err := r.record(msg); err != nil {
		ev, ferr := r.fail(protocol.ClassTerminal, storeFail(err), err)
		return "", ev, ferr
	}
	payload := protocol.ToolResultPayload{CallID: call.ID, Name: call.Name, Text: full}
	if len(payload.Text) > eventTextCap {
		payload.Text = clipRunes(payload.Text, eventTextCap)
		payload.Truncated = true
	}
	r.emit(r.event(protocol.EventToolResult, payload))
	if term, serr := r.stalled(call, result); term != nil || serr != nil {
		return "", term, serr
	}
	if call.Name != r.deliverName {
		if term, lerr := r.livelock(call, result); term != nil || lerr != nil {
			return "", term, lerr
		}
	}
	return result, nil, nil
}

// invoke calls the named tool from the phase's tool set — the closing
// phase offers the delivery tool only (§2.5). A tool the round's allowlist
// scoped out refuses from the closed vocabulary (spec 002, §6 step 5); an
// unknown name is plain-language result text the model can correct (§2.3);
// neither is ever a program error.
func (r *runner) invoke(call protocol.ToolCall) string {
	for _, t := range r.phaseTools() {
		if name, _ := t.Def(); name == call.Name {
			return t.Call(r.execCtx(), call.Args)
		}
	}
	if r.set.Denies(call.Name) {
		return tools.NotAllowed(call.Name)
	}
	return "error: unknown tool " + strconv.Quote(call.Name) + " — use one of the tools offered this turn"
}

// livelock hashes the normalized call (§2.4) and kills the round on the
// third identical successful call in a row — stream liveness proves
// nothing about progress (§7). Refusals and errors break the pattern:
// a failing call is not a livelock, it is the model being told why — the
// stalled cap bounds how often that can repeat.
func (r *runner) livelock(call protocol.ToolCall, result string) (*protocol.Event, error) {
	if !callSucceeded(result) {
		r.lockKey, r.lockRun = "", 0
		return nil, nil
	}
	key := callHash(call)
	if key != r.lockKey {
		r.lockKey, r.lockRun = key, 1
		return nil, nil
	}
	r.lockRun++
	if r.lockRun < 3 {
		return nil, nil
	}
	reason := "livelock: the same successful call ran three times in a row (" + call.Name + ")"
	return r.fail(protocol.ClassLivelock, reason, fmt.Errorf("%s: %w", reason, protocol.ErrTerminal))
}

// callSucceeded applies the closed result vocabulary: refusals and errors
// are declared prefixes on the result text (§2.3).
func callSucceeded(result string) bool {
	return !strings.HasPrefix(result, "error:") && !strings.HasPrefix(result, "refused (")
}

// stalled strikes the round out on failCap consecutive failed or refused
// calls (§2.6): the model is told why each time, but a regenerated call —
// even one token different in the args — escapes the byte-identical
// livelock brake, so without a strike of its own the round burns the wire
// until the caller kills it. Any success resets the run, and so does a
// call-free turn (noToolTurn).
func (r *runner) stalled(call protocol.ToolCall, result string) (*protocol.Event, error) {
	if callSucceeded(result) {
		r.failRun = 0
		return nil, nil
	}
	r.failRun++
	if r.failRun < failCap {
		return nil, nil
	}
	reason := "stalled: " + strconv.Itoa(r.failRun) + " tool calls in a row all failed (" + call.Name + ")"
	return r.fail(protocol.ClassStalled, reason, fmt.Errorf("%s: %w", reason, protocol.ErrTerminal))
}

// callHash is the normalized call identity: name plus canonicalized
// arguments (map keys sorted by re-decode), hashed.
func callHash(call protocol.ToolCall) string {
	var canon any
	if len(call.Args) > 0 {
		_ = json.Unmarshal(call.Args, &canon)
	}
	encoded, err := json.Marshal(canon)
	if err != nil {
		encoded = call.Args
	}
	sum := sha256.Sum256(append([]byte(call.Name+"\x00"), encoded...))
	return hex.EncodeToString(sum[:])
}

// afterDelivery decides the round's exit for a delivery call (§2.6): the
// payload is validated against the caller's schema; a violation is
// alert-only — one warning, the parseable payload salvaged, and the
// round closes partial. A braked round closes partial likewise, with the
// brake named.
func (r *runner) afterDelivery(result string) (*protocol.Event, error) {
	if !strings.HasPrefix(result, "delivered") {
		// The delivery tool refused the arguments; its reason rode the
		// result. One free retry, then the round fails declared.
		if r.deliveryUsed {
			return r.fail(protocol.ClassDelivery, "the delivery arguments were rejected twice ("+result+")",
				fmt.Errorf("delivery rejected twice: %w", protocol.ErrTerminal))
		}
		r.deliveryUsed = true
		return nil, nil
	}
	payload, _ := r.set.Delivery.Payload()
	violations := validatePayload(payload, r.req.Delivery.Schema)
	if len(violations) == 0 && r.closing == "" {
		return r.delivered(protocol.DeliveredPayload{Payload: payload}), nil
	}
	if len(violations) > 0 {
		msg := "[hands]: delivery accepted with violations: " + strings.Join(violations, "; ")
		r.emit(r.event(protocol.EventWarning, protocol.WarningPayload{Message: msg}))
	}
	if r.closing != "" {
		return r.partial(protocol.PartialPayload{Payload: payload, Reason: r.closing}), nil
	}
	// A violating delivery never fails the round: no correction round, no
	// resubmission, and a repeat violation does not escalate — the
	// salvaged payload is the round's declared value.
	return r.partial(protocol.PartialPayload{Payload: payload,
		Reason: "delivery accepted with violations: " + strings.Join(violations, "; ")}), nil
}

// reinjectPad re-injects the notebook after any bump (§2.3): the previous
// pad message stubs, the fresh pad rides as a user message, findings
// survive pruning. ponytail: the pad restarts empty on a resume — its
// latest text survives in the replayed history, but entries are not
// re-parsed into the live notebook.
func (r *runner) reinjectPad() error {
	version, text := r.set.Notebook.Snapshot()
	if version == 0 || version == r.padVersion {
		return nil
	}
	if r.padMsg >= 0 && r.padMsg < len(r.conv) {
		r.conv[r.padMsg].Text = "[notebook v" + strconv.Itoa(r.padVersion) + " superseded by v" + strconv.Itoa(version) + "]"
	}
	msg := protocol.Message{Kind: protocol.MessageUser,
		Text: "[hands notebook v" + strconv.Itoa(version) + "]\n\n" + text}
	if err := r.record(msg); err != nil {
		return err
	}
	r.padMsg = len(r.conv) - 1
	r.padVersion = version
	r.emit(r.event(protocol.EventNote, protocol.NotePayload{
		Version: version,
		Entries: r.set.Notebook.Len(),
	}))
	return nil
}

// noToolTurn applies the tolerance (§2.6): the first turn without a tool
// call earns a reminder; the second consecutive one fails the round
// declared. A round that set Request.SkipToolCheck skips the tolerance
// outright — the rule is absolute, so an empty turn (no text, no calls)
// terminals here too: the strike tolerance's recovery purpose is exactly
// what the caller opted out of.
func (r *runner) noToolTurn() (*protocol.Event, error) {
	if r.skipToolCheck {
		reason := "prose-terminal: the round ended on a turn without tool calls (skip-tool-check)"
		return r.fail(protocol.ClassNoDelivery, reason, fmt.Errorf("%s: %w", reason, protocol.ErrTerminal))
	}
	r.failRun = 0 // a call-free turn ends any run of failing calls
	r.noTool++
	if r.noTool < 2 {
		msg := protocol.Message{Kind: protocol.MessageUser,
			Text: "[hands]: that turn made no tool call. Continue with the tools, or call " + r.deliverName + " to finish."}
		if err := r.record(msg); err != nil {
			ev, ferr := r.fail(protocol.ClassTerminal, storeFail(err), err)
			return ev, ferr
		}
		return nil, nil
	}
	reason := "no tool call in " + strconv.Itoa(r.noTool) + " consecutive turns and nothing delivered"
	return r.fail(protocol.ClassNoDelivery, reason, fmt.Errorf("%s: %w", reason, protocol.ErrTerminal))
}

// clipRunes cuts s to at most n runes without splitting one.
func clipRunes(s string, n int) string {
	runes := []rune(s)
	if len(runes) <= n {
		return s
	}
	return string(runes[:n]) + "…"
}
