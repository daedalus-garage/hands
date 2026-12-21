package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"github.com/daedalus-garage/hands/internal/loop"
	"github.com/daedalus-garage/hands/internal/serve"
)

// cmdServe runs the WebSocket transport (verb `serve`, §5.1): the same
// loop module consumers call in-process, hosted on the unix socket for
// process-separated callers. The socket's filesystem permissions are the
// auth (R10); a socket a live process still answers is refused, a stale
// one is replaced. Shutdown on SIGINT/SIGTERM cancels live rounds through
// their terminal events and waits for them — a braked round runs out its
// closing window — then flushes every rider's queue and removes the
// socket; sessions persist in the store, so callers resume by UUID (§5.3).
func cmdServe(args []string) error {
	// The server survives its caller by default: an ignored SIGPIPE turns
	// a dead caller's pipe into swallowed EPIPE on the operator's stderr,
	// never a mid-round death; rounds run to their own terminals.
	signal.Ignore(syscall.SIGPIPE)
	fs := flag.NewFlagSet("serve", flag.ContinueOnError)
	dieWithCaller := fs.Bool("die-with-caller", false, "Linux: end the server when the direct parent process dies (kernel PR_SET_PDEATHSIG)")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if err := optInDeath(*dieWithCaller); err != nil {
		return err
	}
	cfg, err := loadConfig()
	if err != nil {
		return err
	}
	p, store, err := wireRound(cfg)
	if err != nil {
		return err
	}
	defer store.Close()
	sock, err := serve.SocketPath()
	if err != nil {
		return err
	}
	l, err := serve.Listen()
	if err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	fmt.Fprintf(os.Stderr, "hands serve on %s\n", sock)
	err = serve.New(ctx, p, store, loop.Knobs{
		WarnFrac:    cfg.Run.WarnFrac,
		CompactFrac: cfg.Run.CompactFrac,
		Imports:     cfg.Context.Import,
	}).Serve(l)
	os.Remove(sock)
	if ctx.Err() != nil {
		return nil // the signal asked for this shutdown
	}
	return err
}
