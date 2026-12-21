// Command hands is the standalone CLI face (§3.1 step 9, D9): the same
// loop module consumers call in-process, behind a thin serializer — a
// testing surface, a probe, and a door for non-Go consumers. Readable
// text by default; --format json speaks the exact protocol event stream.
package main

import (
	"fmt"
	"io"
	"os"

	"github.com/daedalus-garage/hands/internal/version"
)

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, "hands: "+err.Error())
		os.Exit(1)
	}
}

func run(args []string) error {
	if len(args) == 0 {
		usage(os.Stderr)
		return fmt.Errorf("a verb is required")
	}
	switch args[0] {
	case "round":
		return cmdRound(args[1:], "")
	case "resume":
		return cmdResume(args)
	case "export":
		return cmdExport(args[1:])
	case "replay":
		return cmdReplay(args[1:])
	case "serve":
		return cmdServe(args[1:])
	case "cancel":
		return cmdCancel(args[1:])
	case "sessions":
		return cmdSessions(args[1:])
	case "config":
		return runConfig(args)
	case "version":
		fmt.Println(version.String())
		return nil
	case "help", "-h", "--help":
		usage(os.Stdout)
		return nil
	default:
		usage(os.Stderr)
		return fmt.Errorf("unknown verb %q", args[0])
	}
}

// cmdResume dispatches verb resume: the session token, then the round
// flags and prompt, forwarded to the same round command.
func cmdResume(args []string) error {
	if len(args) < 2 {
		return fmt.Errorf("usage: hands resume <uuid-or-alias> [-f prompt.md] [--format json] [prompt words...]")
	}
	return cmdRound(args[2:], args[1])
}

// runConfig dispatches the config verb's subcommand.
func runConfig(args []string) error {
	if len(args) >= 2 && args[1] == "init" {
		return cmdConfigInit(args[2:])
	}
	usage(os.Stderr)
	return fmt.Errorf("config: only init is a verb")
}

func usage(w io.Writer) {
	fmt.Fprint(w, `hands — an agentic harness

  hands round [-f prompt.md] [-a name] [--compact-frac f] [--format text|json] [--die-with-caller] [prompt words...]
      Run one round; the process's working directory is the worktree.
      The prompt comes from the remaining words, -f, or piped stdin.
      -a names the fresh session (its alias, usable beside the uuid).
      The round survives a dead caller by default (an ignored SIGPIPE);
      --die-with-caller arms the Linux parent-death signal instead.
  hands resume <uuid-or-alias> [-f prompt.md] [-a name] [--compact-frac f] [--format text|json] [--die-with-caller] [prompt words...]
      Continue a stored session with a new prompt (words, -f, or piped
      stdin); -a sets the session's alias.
  hands export <uuid-or-alias>
      Print the session's store rows as JSONL.
  hands replay <uuid-or-alias>... [--to <dir>] [--db <path>]
      Rebuild files by re-applying the sessions' write and edit calls
      into an existing empty directory (default ./replay-<name> of the
      first token; --db is a store copy, opened read-only). The report
      prints recovered/partial/missing per path; the exit is nonzero
      when nothing was recovered.
  hands serve [--die-with-caller]
      Serve rounds over WebSocket on ~/.config/hands/hands.sock.
  hands cancel <round-id>
      Kill one serve-hosted round through the serve socket; prints the
      round's terminal event, or the reject that answered instead.
  hands sessions
      List stored sessions, newest first.
  hands config init
      Write the default ~/.config/hands/config.yaml (never overwrites).
  hands version
      Print the build version.

Configuration: ~/.config/hands/config.yaml; sessions live in
~/.config/hands/hands.db. Context and skills: ~/.config/hands/{context,
skills} and <worktree>/.hands/.
`)
}
