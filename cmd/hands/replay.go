package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/daedalus-garage/hands/internal/replay"
	"github.com/daedalus-garage/hands/internal/session"
)

// cmdReplay rebuilds files by re-applying stored sessions' write and edit
// calls (verb `replay`): one or more session tokens — uuid or alias —
// applied in the order given, a preserved store copy opened read-only, and
// an existing empty target directory as the jail root. The report is plain
// lines on stdout with stable leading status tokens; the exit is nonzero
// when zero files were recovered.
func cmdReplay(args []string) error {
	fs := flag.NewFlagSet("replay", flag.ContinueOnError)
	toPtr := fs.String("to", "", "target directory; must exist and be empty (default ./replay-<alias-or-uuid> of the first token)")
	dbPtr := fs.String("db", "", "session store to read — pass a preserved copy; opens read-only")
	// The documented surface puts the flags after the tokens — `hands
	// replay <uuid-or-alias>... [--to <dir>] [--db <path>]` — but stdlib
	// flag stops at the first non-flag argument and would swallow every
	// trailing flag into the tokens. Hoist the flag-looking words — and,
	// for the two value flags, their detached value word — to the front so
	// Parse sees them; the tokens keep their order. No token can look like
	// a flag: aliases start with a letter or digit and uuids are hex.
	var flagArgs, tokens []string
	for i := 0; i < len(args); i++ {
		arg := args[i]
		if arg == "--" { // the terminator: everything after it is a token
			tokens = append(tokens, args[i+1:]...)
			break
		}
		if !strings.HasPrefix(arg, "-") || arg == "-" {
			tokens = append(tokens, arg)
			continue
		}
		flagArgs = append(flagArgs, arg)
		takesValue := arg == "-to" || arg == "--to" || arg == "-db" || arg == "--db"
		nextIsFlag := i+1 < len(args) && strings.HasPrefix(args[i+1], "-") && args[i+1] != "-"
		if takesValue && !strings.Contains(arg, "=") && i+1 < len(args) && !nextIsFlag {
			i++
			flagArgs = append(flagArgs, args[i])
		}
	}
	if err := fs.Parse(flagArgs); err != nil {
		return err
	}
	if len(tokens) == 0 {
		return fmt.Errorf("usage: hands replay <uuid-or-alias>... [--to <dir>] [--db <path>]")
	}
	dbPath := *dbPtr
	if dbPath == "" {
		p, err := session.DefaultPath()
		if err != nil {
			return err
		}
		dbPath = p
	}
	st, err := session.OpenReadOnly(dbPath)
	if err != nil {
		return err
	}
	defer st.Close()
	ctx := context.Background()
	type resolved struct{ uuid, alias string }
	sessions := make([]resolved, 0, len(tokens))
	for _, token := range tokens {
		uuid, alias, err := st.Resolve(ctx, token)
		if err != nil {
			return err
		}
		sessions = append(sessions, resolved{uuid, alias})
	}
	to := *toPtr
	if to == "" {
		name := sessions[0].alias
		if name == "" {
			name = sessions[0].uuid
		}
		to = "replay-" + name
	}
	uuids := make([]string, 0, len(sessions))
	for _, s := range sessions {
		uuids = append(uuids, s.uuid)
	}
	return replay.Run(ctx, st, filepath.Clean(to), uuids, os.Stdout)
}
