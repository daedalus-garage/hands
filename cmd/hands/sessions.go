package main

import (
	"context"
	"fmt"
	"os"

	"github.com/daedalus-garage/hands/internal/session"
)

// cmdSessions lists the store's sessions, newest first (§2.2: UUIDv7 keys
// sort chronologically for free).
func cmdSessions(args []string) error {
	path, err := session.DefaultPath()
	if err != nil {
		return err
	}
	store, err := session.Open(path)
	if err != nil {
		return err
	}
	defer store.Close()
	rows, err := store.List(context.Background())
	if err != nil {
		return err
	}
	if len(rows) == 0 {
		fmt.Println("no sessions yet")
		return nil
	}
	for _, r := range rows {
		fmt.Printf("%s  %s  %s  %4d msgs  %s\n", r.UUID, aliasCol(r.Alias), r.Created.Format("2006-01-02 15:04:05"), r.Messages, string(r.Meta))
	}
	return nil
}

// aliasCol renders the listing's alias column: the alias when set, else a
// placeholder so the columns stay aligned.
func aliasCol(alias string) string {
	if alias == "" {
		return "-"
	}
	return alias
}

// cmdExport prints a session's JSONL view (§2.2, D3): rows are the truth,
// JSONL is the grep/probe lens. The token may be a uuid or an alias.
func cmdExport(args []string) error {
	if len(args) != 1 || args[0] == "" {
		return fmt.Errorf("usage: hands export <uuid-or-alias>")
	}
	path, err := session.DefaultPath()
	if err != nil {
		return err
	}
	store, err := session.Open(path)
	if err != nil {
		return err
	}
	defer store.Close()
	uuid, _, err := store.Resolve(context.Background(), args[0])
	if err != nil {
		return err
	}
	return store.Export(context.Background(), os.Stdout, uuid)
}
