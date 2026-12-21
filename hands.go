// Package hands is the embedder's public face (R1): a thin layer of
// forwarding declarations over the internal packages, so a consumer can
// embed hands in-process — build a provider, open the store, assemble the
// tool set, call Run — without importing anything under internal/. Go's
// internal rule makes those paths unimportable from an external module,
// so every type an embedder names is aliased here; everything else stays
// free to change without breaking a consumer. The vocabulary itself is
// the [protocol] package, imported directly.
//
// hands's other face is the standalone CLI (cmd/hands); both run the
// same loop.
//
// Recorded decision (R9): the internal package assembling the system
// prompt keeps its name context — the spec pinned the layout knowing it
// shadows the stdlib package. The shadow never reaches this surface: no
// façade type or function carries the name, so embedders alias nothing.
package hands

import (
	"context"
	"net"

	"github.com/daedalus-garage/hands/internal/config"
	"github.com/daedalus-garage/hands/internal/loop"
	"github.com/daedalus-garage/hands/internal/provider"
	"github.com/daedalus-garage/hands/internal/serve"
	"github.com/daedalus-garage/hands/internal/session"
	"github.com/daedalus-garage/hands/internal/tools"
	"github.com/daedalus-garage/hands/protocol"
)

// The aliased types an embedder names. All are transparent aliases: a
// hands.Knobs is a loop.Knobs, and protocol types are used directly.
type (
	// Provider is one wire face (anthropic or openai); see provider.Provider.
	Provider = provider.Provider
	// Price is one model's rates in USD per million tokens; see provider.Price.
	Price = provider.Price
	// Prices keys rates by model name; see provider.Prices.
	Prices = provider.Prices
	// ProviderConfig carries the wire knobs; see config.Provider.
	ProviderConfig = config.Provider
	// Tools is one round's jailed tool set; see tools.Set.
	Tools = tools.Set
	// SessionStore is the durable conversation store; see session.Store.
	SessionStore = session.Store
	// Knobs carries the round's configured defaults; see loop.Knobs.
	Knobs = loop.Knobs
	// Store is what a round persists through — *SessionStore satisfies it.
	Store = loop.Store
	// Server is the WebSocket transport; see serve.Server.
	Server = serve.Server
)

// Run drives one round: the conversation loop over req, emitting typed
// events on emit and persisting every completed message in store; it
// returns the round's one terminal event. See loop.Run.
func Run(ctx context.Context, p Provider, store Store, set *Tools, req protocol.Request, knobs Knobs, emit func(protocol.Event)) (protocol.Event, error) {
	return loop.Run(ctx, p, store, set, req, knobs, emit)
}

// NewProvider builds the wire face cfg.Type names. prices is the optional
// cost table (§3.4); nil means report-or-tokens-only — the CLI passes
// nil, so a price table is an embedder capability. See provider.New.
func NewProvider(cfg ProviderConfig, prices Prices) (Provider, error) {
	return provider.New(cfg, prices)
}

// OpenStore opens (creating, with its parent directory, if needed) the
// session store at path. See session.Open.
func OpenStore(path string) (*SessionStore, error) { return session.Open(path) }

// DefaultStorePath is the store's fixed home (~/.config/hands/hands.db).
// See session.DefaultPath.
func DefaultStorePath() (string, error) { return session.DefaultPath() }

// NewTools builds the standard tool set jailed to worktree; resolution
// happened caller-side, so worktree is the jail root verbatim. See
// tools.New.
func NewTools(worktree string, delivery protocol.DeliverySpec, readRoots ...string) (*Tools, error) {
	return tools.New(worktree, delivery, readRoots...)
}

// NewServer builds a Server on ctx: one provider, one store, and the
// round registry every connection multiplexes against. See serve.New.
func NewServer(ctx context.Context, p Provider, store *SessionStore, knobs Knobs) *Server {
	return serve.New(ctx, p, store, knobs)
}

// SocketPath is the serve socket's fixed home (~/.config/hands/hands.sock).
// See serve.SocketPath.
func SocketPath() (string, error) { return serve.SocketPath() }

// Listen opens the serve socket: 0600, refusing a name a live process
// still answers, replacing a stale one. See serve.Listen.
func Listen() (net.Listener, error) { return serve.Listen() }
