// Package protocol is hands's stability contract: the typed request, event,
// and conversation-message vocabulary shared by every integration form — the
// in-process module API, the CLI face, and the serve transport. Embedders
// build against this package, so it imports nothing internal and depends on
// the standard library only.
package protocol

import (
	"encoding/json"
)

// EventKind enumerates the typed facts of a round (§2.7). Exactly one
// terminal kind — Delivered, Partial, or Failed — is emitted, and it is
// always the last event of the round.
type EventKind string

// The complete event vocabulary. Everything a caller renders or persists
// derives from these — with one exception: EventStatus is the serve
// transport's registry report (§5.1), a control-plane answer that never
// rides a round's stream or the store, so callers rendering or persisting
// rounds never see it.
const (
	EventStarted    EventKind = "started"
	EventToolCall   EventKind = "tool_call"
	EventToolResult EventKind = "tool_result"
	EventText       EventKind = "text"
	EventUsage      EventKind = "usage"
	EventNote       EventKind = "note"
	EventWarning    EventKind = "warning"
	EventDelivered  EventKind = "delivered"
	EventPartial    EventKind = "partial"
	EventFailed     EventKind = "failed"
	EventStatus     EventKind = "round_status"
)

// Event is one typed fact of a running round, the harness's only output
// channel.
type Event struct {
	RoundID string    `json:"round_id"` // caller-minted correlation key of the round
	Seq     int64     `json:"seq"`      // per-round cursor, 0-based and gapless (D10): replay order in the store, reattach offset in the serve transport
	Kind    EventKind `json:"kind"`
	Payload any       `json:"payload,omitempty"` // typed per Kind
}

// Terminal contract: exactly one of delivered|partial|failed, last.
// The `started` event carries the session UUID in its payload so the caller
// can record it before the round completes; a round that dies before
// `started` had no conversation to lose.

// Request is one round's full input. Callers pass resolved provider values
// and task prompts per round (D2, R3) — hands owns no roles, no task
// prompts, and no consumer configuration.
type Request struct {
	RoundID  string       `json:"round_id"`         // caller-minted; multiplexes rounds and keys reattach
	Session  string       `json:"session"`          // session token (uuid or alias, resolved uuid-first); empty = fresh conversation
	Worktree string       `json:"worktree"`         // jail root; must exist, must be a dir
	Prompt   string       `json:"prompt"`           // full user prompt; hands owns no task prompts
	System   []string     `json:"system,omitempty"` // caller-supplied system additions, before hands' own assembly
	Delivery DeliverySpec `json:"delivery"`         // the closing tool and the shape of its payload
	Budget   BudgetSpec   `json:"budget"`           // the round's opt-in token cap
	// SkipToolCheck opts the round out of the no-tool-call tolerance
	// (§2.6): the first turn without a tool call ends the round
	// prose-terminal — failed, class no-delivery; no reminder, no
	// strikes. Zero value = the tolerance applies unchanged.
	SkipToolCheck bool `json:"skip_tool_check,omitempty"`
}

// DeliverySpec names the delivery tool forced at close and carries the JSON
// schema that teaches the model its output shape (§2.5).
type DeliverySpec struct {
	Name   string          `json:"name"`
	Schema json.RawMessage `json:"schema,omitempty"`
}

// BudgetSpec caps one round (§2.5): the opt-in token ceiling. Zero means
// unlimited — hands ships no default cap and no other brakes; bounding a
// round in time or money is the caller's policy.
type BudgetSpec struct {
	MaxTokens int64 `json:"max_tokens"` // total token ceiling
}

// MessageKind enumerates the strongly-typed turns of a conversation. Both
// wire faces serialize from this one internal form (§2.2).
type MessageKind string

const (
	MessageSystem     MessageKind = "system"
	MessageUser       MessageKind = "user"
	MessageAssistant  MessageKind = "assistant"
	MessageToolCall   MessageKind = "tool_call"
	MessageToolResult MessageKind = "tool_result"
)

// ToolCall is one model-issued tool invocation.
type ToolCall struct {
	ID   string          `json:"id"`
	Name string          `json:"name"`
	Args json.RawMessage `json:"args,omitempty"`
}

// Message is one turn of a conversation history. Which fields are set
// follows Kind: Text for system/user/assistant turns, Calls for assistant
// tool-call turns, CallID plus Text for tool results.
type Message struct {
	Kind   MessageKind `json:"kind"`
	Text   string      `json:"text,omitempty"`
	Calls  []ToolCall  `json:"calls,omitempty"`   // MessageToolCall
	CallID string      `json:"call_id,omitempty"` // MessageToolResult: the call this result answers
}

// SeqMessage is one stored conversation row beside its store position:
// Seq is the row's place in the session's gapless order (D10), negative
// for a projected row — a compaction summary stands where its folded span
// began and is itself no messages row, so a later compaction must chain
// after the span it summarizes, never overlap it.
type SeqMessage struct {
	Seq int64 `json:"seq"`
	Message
}
