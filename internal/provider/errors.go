package provider

import (
	"fmt"
	"time"

	"github.com/daedalus-garage/hands/protocol"
)

// WireError is a provider-facing failure carrying its class (§2.1).
// Callers decide with errors.Is(err, protocol.ErrRetriable) and friends,
// never by string matching.
type WireError struct {
	Class  error         // a protocol sentinel: retriable, terminal, api-exhausted, context-window
	Status int           // HTTP status; 0 when the failure never got a response
	Kind   string        // the provider's error type or code, when it stated one
	Msg    string        // provider message, body snippet, or transport detail
	After  time.Duration // Retry-After, already ceiling-capped; 0 when absent
	Err    error         // underlying transport error, when one exists
}

func (e *WireError) Error() string {
	msg := e.Class.Error()
	if e.Status != 0 {
		msg += fmt.Sprintf(" (status %d", e.Status)
		if e.Kind != "" {
			msg += " " + e.Kind
		}
		msg += ")"
	} else if e.Kind != "" {
		msg += " (" + e.Kind + ")"
	}
	if e.Msg != "" {
		msg += ": " + e.Msg
	}
	if e.After != 0 {
		msg += fmt.Sprintf("; retry after %s", e.After)
	}
	return msg
}

// Unwrap exposes both the class sentinel and any transport error, so
// errors.Is matches protocol.ErrRetriable and context.Canceled alike.
func (e *WireError) Unwrap() []error {
	if e.Err == nil {
		return []error{e.Class}
	}
	return []error{e.Class, e.Err}
}

// wireErr builds a classified wire error.
func wireErr(class error, status int, kind, msg string) *WireError {
	return &WireError{Class: class, Status: status, Kind: kind, Msg: msg}
}

// classifyStatus maps a bare HTTP status onto the taxonomy: 429 and 5xx
// are retriable, request-too-large its own class, billing its own;
// everything else is terminal.
func classifyStatus(status int) error {
	switch {
	case status == 429, status >= 500:
		return protocol.ErrRetriable
	case status == 413:
		return protocol.ErrContextWindow
	case status == 402:
		return protocol.ErrAPIExhausted
	}
	return protocol.ErrTerminal
}
