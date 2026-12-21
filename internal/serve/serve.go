// Package serve is the WebSocket transport (§5.1, step 10, R9/R10): the
// same loop module consumers call in-process, behind `hands serve`, for
// process-separated and remote callers. One JSON envelope rides both
// directions of a connection — the caller's `start`/`cancel`/`attach` and
// hands's `event` frames, the latter wrapping the exact protocol.Event the
// CLI's --format json face speaks (D9). The envelope is versioned (R4):
// caller frames may name their version in `v`, and one naming a version
// newer than this server speaks is refused with a typed reject.
//
// Every round's events are buffered in memory (index == seq), terminal
// included. attach(round_id, after_seq) replays the gap and then rides
// live; a consumer too slow for its own bounded queue is disconnected —
// never blocking the round — and reattaches with its cursor. The newest
// keepBuffers finished rounds retain their buffers; past that they are
// evicted so a live daemon's memory stays bounded (R2), and a late attach
// to an evicted round answers "buffer gone" — the consumer re-drives
// through its session UUID (§5.3), the same path a serve restart sends it
// down.
//
// A thinking-heavy round grows its buffer per emitted delta until
// eviction: thinking events are buffered like any other, because
// exempting them would break the gapless index == seq replay contract,
// so keepBuffers' round count under-counts that memory and a late
// reattach replays every buffered delta.
//
// Liveness is two layers: WS ping/pong per connection here, stream-silence
// per round unchanged in the loop (§2.8). Auth is the socket's filesystem
// permissions (R10): mode 0600 on ~/.config/hands/hands.sock — no token,
// no TCP; remote transports would bring their own.
//
// Control-plane mistakes (unknown round, evicted buffer, cursor past the
// end, reused or missing round_id, unknown op, a too-new envelope
// version) are answered with a connection-local failed event carrying
// seq -1: typed, never buffered, never part of any round's history. The
// same channel carries the status op's registry snapshot: a typed
// round_status event, seq -1, connection-local like a reject.
package serve

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	hctx "github.com/daedalus-garage/hands/internal/context"
	"github.com/daedalus-garage/hands/internal/logging"
	"github.com/daedalus-garage/hands/internal/loop"
	"github.com/daedalus-garage/hands/internal/provider"
	"github.com/daedalus-garage/hands/internal/session"
	"github.com/daedalus-garage/hands/internal/tools"
	"github.com/daedalus-garage/hands/protocol"
)

// SocketPath is the serve socket's fixed home (§5.1, R9).
func SocketPath() (string, error) {
	home, err := os.UserHomeDir()
	if err != nil {
		return "", err
	}
	return filepath.Join(home, ".config", "hands", "hands.sock"), nil
}

// Listen opens the serve socket (§5.1, R9): the socket's home is ready
// (no live process still serving the name, no stale file in the way), a
// fresh 0600 listener is bound and renamed into place. The permission is
// the auth (R10) and must not ride the process umask.
// ponytail: probe-then-bind has a TOCTOU window a lock file would close;
// nothing has asked for one yet.
func Listen() (net.Listener, error) {
	path, err := SocketPath()
	if err != nil {
		return nil, err
	}
	if err := clearSocketPath(path); err != nil {
		return nil, err
	}
	return bindSocket(path)
}

// clearSocketPath makes the socket's home and name ready to bind: the
// directory exists, a socket a live process still answers is refused —
// probe-dialed, never assumed stale — and a stale one from a dead process
// is removed.
func clearSocketPath(path string) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return err
	}
	if _, err := os.Stat(path); err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	if live(path) {
		return fmt.Errorf("serve: %s is already served by another hands process", path)
	}
	return os.Remove(path)
}

// bindSocket binds beside the final name, chmods it 0600, and renames it
// into place, so it is never reachable at a permissive mode.
func bindSocket(path string) (net.Listener, error) {
	bind := path + ".bind"
	if err := os.Remove(bind); err != nil && !os.IsNotExist(err) {
		return nil, err
	}
	l, err := net.Listen("unix", bind)
	if err != nil {
		return nil, err
	}
	if err := os.Chmod(bind, 0o600); err != nil {
		l.Close()
		return nil, err
	}
	if err := os.Rename(bind, path); err != nil {
		l.Close()
		return nil, err
	}
	return l, nil
}

// live reports whether something answers on the socket — a running
// server, not the stale file a dead process left behind.
func live(path string) bool {
	conn, err := net.Dial("unix", path)
	if err != nil {
		return false
	}
	conn.Close()
	return true
}

// keepBuffers is how many finished rounds' event buffers the registry
// retains for late attaches (§5.3). A daemon would otherwise accumulate
// every round ever run — the process's one unbounded growth — and the
// §5.3 recovery path (re-drive through the session UUID) makes release
// safe. ponytail: a count, not a TTL or byte cap; nothing has asked for
// either.
const keepBuffers = 64

// The cancellation causes: each becomes the killed round's terminal
// reason verbatim, set through context.WithCancelCause and read back by
// the loop via context.Cause — a server shutdown and a cancel request
// no longer share one label.
var (
	errCancelRequest  = errors.New("canceled by a cancel request")
	errServerShutdown = errors.New("server shutting down")
)

// Server is the serve transport: one provider, one store, and the round
// registry every connection multiplexes against (§5.1). Round ids are
// never reused: a round's buffer is the attach key (§5.3), retained up to
// keepBuffers finished rounds and evicted after — the id is remembered so
// a late attach answers "buffer gone" instead of conflating eviction with
// a bad round id (§5.3).
type Server struct {
	ctx      context.Context
	provider provider.Provider
	store    *session.Store
	knobs    loop.Knobs

	mu       sync.Mutex
	rounds   map[string]*round
	evicted  []string       // FIFO of evicted buffer ids, capped at keepBuffers
	stopping bool           // set under mu before shutdown waits; start refuses past it
	wg       sync.WaitGroup // one tick per round goroutine; Serve waits for them all
}

// New builds a Server on ctx. The context is the server's lifetime: its
// cancellation kills every live round cooperatively, each routing through
// its own terminal event (§2.8, §5.3).
func New(ctx context.Context, p provider.Provider, store *session.Store, knobs loop.Knobs) *Server {
	return &Server{ctx: ctx, provider: p, store: store, knobs: knobs, rounds: map[string]*round{}}
}

// Serve accepts connections on l until the server's lifetime context is
// canceled or l closes. It then waits for every round to route its
// terminal event — a braked round runs out its own closing window (§2.5)
// — and flushes every riding connection's queue, so the caller may tear
// the process down (and close the store) the moment Serve returns
// without cutting a rider's tail.
func (s *Server) Serve(l net.Listener) error {
	hs := &http.Server{Handler: http.HandlerFunc(s.handle)}
	go func() {
		<-s.ctx.Done()
		s.mu.Lock()
		s.stopping = true
		// Label every live round's death honestly before the listener
		// closes: each cancel routes its terminal, so riders see "server
		// shutting down", not a bare "terminated by signal".
		for _, r := range s.rounds {
			r.cancelIfLive(errServerShutdown)
		}
		s.mu.Unlock()
		hs.Close()
	}()
	err := hs.Serve(l)
	s.wg.Wait()
	s.flushRiders()
	return err
}

// flushRiders drains every connection still riding a round — the terminal
// events cancellation just routed — and then drops it. Bounded: a consumer
// that cannot read loses its tail at the deadline and reattaches for the
// gap (§5.1). Connections attached to no round have nothing queued.
func (s *Server) flushRiders() {
	var riders []*client
	s.mu.Lock()
	for _, r := range s.rounds {
		riders = append(riders, r.riders()...)
	}
	s.mu.Unlock()
	deadline := time.Now().Add(flushGrace)
	seen := map[*client]bool{}
	for _, c := range riders {
		if seen[c] {
			continue
		}
		seen[c] = true
		for len(c.out) > 0 && time.Now().Before(deadline) {
			time.Sleep(time.Millisecond)
		}
		time.Sleep(10 * time.Millisecond) // the pump's final frame may be mid-write
		c.drop()
	}
}

// start answers a start frame: register the round, ride it from the first
// event on the connection that asked, and run it as a ctx-scoped
// goroutine (§5.3 — it cannot outlive the server). Once shutdown has
// begun, start is refused: Serve waits on the round goroutines, so none
// may spawn past it.
func (s *Server) start(c *client, req protocol.Request) {
	if req.RoundID == "" {
		c.reject("", "serve: request.round_id is required")
		return
	}
	s.mu.Lock()
	if s.stopping {
		s.mu.Unlock()
		c.reject(req.RoundID, "serve: server is shutting down")
		return
	}
	if _, dup := s.rounds[req.RoundID]; dup {
		s.mu.Unlock()
		c.reject(req.RoundID, "serve: round_id already used: "+req.RoundID)
		return
	}
	// The round's context is derived for its cause, not its cancellation:
	// WithoutCancel keeps the parent's lifetime values out of the way of
	// propagation, because a parent canceled without a cause would stamp
	// this one with Canceled in a race against the shutdown goroutine —
	// and the trigger label must be deterministic. Server shutdown
	// cancels live rounds explicitly (Serve), the cancel frame cancels
	// with its own cause (cancel).
	ctx, cancel := context.WithCancelCause(context.WithoutCancel(s.ctx))
	r := &round{srv: s, id: req.RoundID, cancel: cancel, conns: map[*client]bool{}}
	s.rounds[req.RoundID] = r
	s.wg.Add(1)
	s.mu.Unlock()
	_ = r.attach(c, -1) // a fresh round has no events; this cannot fail
	go r.run(ctx, req)
}

// attach answers an attach frame: replay from the caller's cursor. A
// round whose buffer was evicted is not "no such round": the caller did
// nothing wrong, so the answer names the recovery path (§5.3).
func (s *Server) attach(c *client, id string, after int64) {
	if c.attached[id] != nil {
		c.reject(id, "serve: already attached to round "+id)
		return
	}
	s.mu.Lock()
	r := s.rounds[id]
	gone := r == nil && slices.Contains(s.evicted, id)
	s.mu.Unlock()
	if r == nil {
		if gone {
			c.reject(id, "serve: round "+id+"'s buffer is no longer kept — re-drive through its session UUID (§5.3)")
		} else {
			c.reject(id, "serve: no such round: "+id)
		}
		return
	}
	if err := r.attach(c, after); err != nil {
		c.reject(id, err.Error())
	}
}

// cancel answers a cancel frame: a cooperative kill whose answer is the
// round's own terminal event — the vocabulary has no ack frames (§5.1).
// Outcomes are typed, never silent: a live round is canceled with the
// cancel-request cause; a round that already finished (its terminal is
// buffered) and an evicted round are rejects; an unknown round keeps its
// reject.
func (s *Server) cancel(c *client, id string) {
	s.mu.Lock()
	r := s.rounds[id]
	evicted := r == nil && slices.Contains(s.evicted, id)
	s.mu.Unlock()
	if r == nil {
		if evicted {
			c.reject(id, "serve: round "+id+" already finished, buffer evicted")
		} else {
			c.reject(id, "serve: no such round: "+id)
		}
		return
	}
	if !r.cancelIfLive(errCancelRequest) {
		c.reject(id, "serve: round "+id+" already finished")
	}
}

// status answers a status frame: a typed snapshot of the round registry
// — every registered round with its id, live-or-finished (done), and
// event count — so a driver can ask "is this id still running" and
// "what is live" without a side-effect-bearing probe (§5.1). Evicted
// rounds are not listed; finished-but-kept rounds are, with live false.
// Like every control-plane answer it is connection-local — seq -1,
// never buffered into any round's history — and it carries no terminal
// kind, so a driver riding only for a terminal keeps waiting past it.
func (s *Server) status(c *client) {
	s.mu.Lock()
	rounds := make([]protocol.StatusRound, 0, len(s.rounds))
	for _, r := range s.rounds {
		r.mu.Lock()
		rounds = append(rounds, protocol.StatusRound{
			ID:     r.id,
			Live:   !r.done,
			Events: int64(len(r.events)),
		})
		r.mu.Unlock()
	}
	s.mu.Unlock()
	slices.SortFunc(rounds, func(a, b protocol.StatusRound) int { return strings.Compare(a.ID, b.ID) })
	c.offer(protocol.Event{
		Seq:     -1,
		Kind:    protocol.EventStatus,
		Payload: protocol.StatusPayload{Rounds: rounds},
	})
}

// round is one running or finished round: the event buffer that attach
// replays (§5.3) and the connections riding it live.
type round struct {
	srv    *Server
	id     string
	cancel context.CancelCauseFunc

	mu         sync.Mutex
	events     []protocol.Event // the full round, terminal included; index == Seq
	conns      map[*client]bool // connections receiving live events; dead once done
	done       bool             // the terminal is buffered; nothing more comes
	finishedAt time.Time        // eviction orders finished rounds by it
}

// emit is the loop's emit callback: buffer the event, then fan it out.
// Non-blocking end to end — a slow consumer fills its own queue and is
// dropped, never delaying the round (§5.1).
func (r *round) emit(ev protocol.Event) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.events = append(r.events, ev)
	for c := range r.conns {
		c.offer(ev)
	}
}

// attach subscribes c at its cursor: replay every event after after_seq,
// then ride live. Replay and fan-out hold the same lock, so they cannot
// interleave — no event is lost or doubled. after_seq is the caller's
// cursor (-1 = from the first event); at or past the end is a mistake.
func (r *round) attach(c *client, after int64) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if after < -1 || after >= int64(len(r.events)) {
		return fmt.Errorf("serve: after_seq %d is outside round %s (last seq %d)", after, r.id, len(r.events)-1)
	}
	for i := after + 1; i < int64(len(r.events)); i++ {
		c.offer(r.events[i])
	}
	if !r.done {
		r.conns[c] = true
		c.attached[r.id] = r
	}
	return nil
}

// dropConn removes a connection that hung up or was dropped.
func (r *round) dropConn(c *client) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.conns, c)
}

// cancelIfLive cancels the round's context with cause — the loop routes
// the death through its terminal event, naming the cause (§2.8). A
// finished round is already in the state the caller asked for, so
// canceling it is answered as a typed reject, never a silent no-op.
func (r *round) cancelIfLive(cause error) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.done {
		return false
	}
	r.cancel(cause)
	return true
}

// finish closes the buffer behind the terminal event: live riding ends,
// late attaches replay only. The rider set stays — the shutdown flush
// walks it to deliver the last frames.
func (r *round) finish() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.done = true
	r.finishedAt = time.Now()
}

// evict bounds the registry (R2), called after a round finishes: the
// newest keepBuffers finished rounds keep their buffers for late attaches,
// older ones are released and their ids remembered for the typed
// late-attach answer. Riders of a released round lose nothing — a finished
// round emits nothing more, and their pumps drain the queues they hold —
// only the shutdown flush's grace wait skips them. Shutdown skips eviction
// entirely so flushRiders always sees every round. Release lags until the
// next finish: a daemon runs rounds, so the registry catches up on the
// next one. Lock order s.mu → r.mu matches flushRiders.
func (s *Server) evict() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stopping {
		return
	}
	var finished []*round
	for _, r := range s.rounds {
		r.mu.Lock()
		releasable := r.done
		r.mu.Unlock()
		if releasable {
			finished = append(finished, r)
		}
	}
	if len(finished) <= keepBuffers {
		return
	}
	slices.SortFunc(finished, func(a, b *round) int { return a.finishedAt.Compare(b.finishedAt) })
	for _, r := range finished[:len(finished)-keepBuffers] {
		delete(s.rounds, r.id)
		s.evicted = append(s.evicted, r.id)
	}
	if n := len(s.evicted) - keepBuffers; n > 0 {
		s.evicted = s.evicted[n:]
	}
}

// riders snapshots the connections riding the round.
func (r *round) riders() []*client {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]*client, 0, len(r.conns))
	for c := range r.conns {
		out = append(out, c)
	}
	return out
}

// run drives the round: the tool set jails to the request's worktree
// (§2.3 — resolution happened caller-side), the loop runs to its terminal,
// and the buffer closes. A death before the loop's first event — a bad
// worktree, a store failure — is declared here, so every round has exactly
// one terminal event in its buffer.
func (r *round) run(ctx context.Context, req protocol.Request) {
	defer r.srv.wg.Done()
	set, err := tools.New(req.Worktree, req.Delivery, hctx.SkillsDirs(req.Worktree)...)
	if err == nil && req.Session != "" {
		// The session token resolves uuid-first, then alias, at the loop
		// boundary; an unknown token is a death before the terminal,
		// declared below like any other.
		var uuid string
		uuid, _, err = r.srv.store.Resolve(ctx, req.Session)
		if err == nil {
			req.Session = uuid
		}
	}
	if err == nil {
		var term protocol.Event
		term, err = loop.Run(ctx, r.srv.provider, r.srv.store, set, req, r.srv.knobs, r.emit)
		if term.Kind != "" {
			err = nil // the loop emitted its own terminal; nothing to add
		}
	}
	if err != nil {
		// The event stream carries the classified failure to the caller;
		// the log line is for the operator (R6) — a store failure that
		// killed a round is invisible everywhere else.
		logging.Warn("serve: round died before the loop's terminal", "round", req.RoundID, "err", err.Error())
		r.emit(protocol.Event{
			RoundID: req.RoundID,
			Seq:     int64(len(r.events)), // nothing was emitted: this is the first
			Kind:    protocol.EventFailed,
			Payload: protocol.FailedPayload{Class: protocol.ClassOf(err), Reason: err.Error()},
		})
	}
	r.finish()
	r.srv.evict()
}
