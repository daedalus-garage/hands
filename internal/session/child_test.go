package session_test

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/daedalus-garage/hands/internal/session"
	"github.com/daedalus-garage/hands/protocol"
)

// Child sessions (spec 002, Q3): a child round is an ordinary session row
// whose parent_round_id names the spawning round — gapless seq, replay,
// export, listing all ride the one audited path. One migration brings
// stores written by older builds up to the column.

func TestNewChildSessionRecordsParentRound(t *testing.T) {
	s, path := openStore(t)
	ctx := context.Background()
	child, err := s.NewChildSession(ctx, "round-parent", json.RawMessage(`{"role":"scout"}`))
	if err != nil {
		t.Fatalf("new child session: %v", err)
	}
	plain := mustSession(t, s, nil)

	db := openRaw(t, path)
	var parent sql.NullString
	if err := db.QueryRow(`SELECT parent_round_id FROM sessions WHERE uuid = ?`, child).Scan(&parent); err != nil {
		t.Fatalf("select child row: %v", err)
	}
	if !parent.Valid || parent.String != "round-parent" {
		t.Errorf("child's parent_round_id is %v, want round-parent", parent)
	}
	var plainParent sql.NullString
	if err := db.QueryRow(`SELECT parent_round_id FROM sessions WHERE uuid = ?`, plain).Scan(&plainParent); err != nil {
		t.Fatalf("select ordinary row: %v", err)
	}
	if plainParent.Valid {
		t.Errorf("ordinary session carries parent_round_id %q, want NULL", plainParent.String)
	}
}

func TestNewChildSessionRequiresParentRound(t *testing.T) {
	s, _ := openStore(t)
	for _, parent := range []string{"", "   "} {
		if _, err := s.NewChildSession(context.Background(), parent, nil); err == nil || !strings.Contains(err.Error(), "parent") {
			t.Errorf("NewChildSession(%q) succeeded with err %v, want a parent-required error", parent, err)
		}
	}
}

// A child round is an ordinary session: gapless appends, byte-identical
// replay, the JSONL view, and a listing row with its message count.
func TestChildSessionIsAnOrdinarySession(t *testing.T) {
	s, _ := openStore(t)
	ctx := context.Background()
	child, err := s.NewChildSession(ctx, "round-1", nil)
	if err != nil {
		t.Fatalf("new child session: %v", err)
	}
	msgs := []protocol.Message{
		{Kind: protocol.MessageUser, Text: "m0"},
		{Kind: protocol.MessageAssistant, Text: "m1"},
	}
	for i, m := range msgs {
		seq, err := s.Append(ctx, child, m)
		if err != nil {
			t.Fatalf("append %d: %v", i, err)
		}
		if seq != int64(i) {
			t.Fatalf("append %d returned seq %d, want gapless %d", i, seq, i)
		}
	}

	got, err := s.Replay(ctx, child)
	if err != nil {
		t.Fatalf("replay: %v", err)
	}
	if !reflect.DeepEqual(got, msgs) {
		t.Errorf("replay of a child session:\n got %+v\nwant %+v", got, msgs)
	}

	var buf bytes.Buffer
	if err := s.Export(ctx, &buf, child); err != nil {
		t.Fatalf("export: %v", err)
	}
	wantJSONL := `{"seq":0,"kind":"user","text":"m0"}` + "\n" + `{"seq":1,"kind":"assistant","text":"m1"}` + "\n"
	if buf.String() != wantJSONL {
		t.Errorf("export of a child session is %q, want %q", buf.String(), wantJSONL)
	}

	rows, err := s.List(ctx)
	if err != nil {
		t.Fatalf("list: %v", err)
	}
	if len(rows) != 1 || rows[0].UUID != child || rows[0].Messages != 2 {
		t.Errorf("listing is %+v, want the child row with 2 messages", rows)
	}
}

// legacySchema is the pre-002 sessions schema: no parent_round_id column.
const legacySchema = `
CREATE TABLE IF NOT EXISTS sessions (
	uuid    TEXT PRIMARY KEY,
	created INTEGER NOT NULL,
	meta    TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS messages (
	session TEXT NOT NULL REFERENCES sessions(uuid),
	seq     INTEGER NOT NULL,
	kind    TEXT NOT NULL,
	payload TEXT NOT NULL,
	PRIMARY KEY (session, seq)
);
CREATE TABLE IF NOT EXISTS compactions (
	session  TEXT NOT NULL REFERENCES sessions(uuid),
	from_seq INTEGER NOT NULL,
	to_seq   INTEGER NOT NULL,
	summary  TEXT NOT NULL,
	PRIMARY KEY (session, to_seq)
);`

// Open migrates a store written by an older build in place: the column
// arrives, legacy data survives untouched, and the migrated store takes
// child writes (spec 002, §6 step 4).
func TestOpenMigratesLegacyStore(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "hands.db")
	db, err := sql.Open("sqlite", "file:"+path+"?_pragma=busy_timeout(10000)")
	if err != nil {
		t.Fatalf("open legacy db: %v", err)
	}
	if _, err := db.Exec(legacySchema); err != nil {
		t.Fatalf("create legacy schema: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO sessions (uuid, created, meta) VALUES ('legacy-round', 1700000000000, '{}')`); err != nil {
		t.Fatalf("seed legacy session: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO messages (session, seq, kind, payload) VALUES ('legacy-round', 0, 'user', '{"kind":"user","text":"old"}')`); err != nil {
		t.Fatalf("seed legacy message: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("close legacy db: %v", err)
	}

	s, err := session.Open(path)
	if err != nil {
		t.Fatalf("open legacy store: %v", err)
	}
	defer s.Close()

	raw := openRaw(t, path)
	var n int
	if err := raw.QueryRow(`SELECT COUNT(*) FROM pragma_table_info('sessions') WHERE name = 'parent_round_id'`).Scan(&n); err != nil {
		t.Fatalf("check migrated column: %v", err)
	}
	if n != 1 {
		t.Fatalf("sessions table carries %d parent_round_id columns, want 1 after migration", n)
	}

	got, err := s.Replay(ctx, "legacy-round")
	if err != nil {
		t.Fatalf("replay of the legacy session: %v", err)
	}
	want := []protocol.Message{{Kind: protocol.MessageUser, Text: "old"}}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("legacy data did not survive the migration:\n got %+v\nwant %+v", got, want)
	}

	child, err := s.NewChildSession(ctx, "round-parent", nil)
	if err != nil {
		t.Fatalf("child write into the migrated store: %v", err)
	}
	queries := map[string]string{"child": child, "legacy": "legacy-round"}
	for label, uuid := range queries {
		var parent sql.NullString
		if err := raw.QueryRow(`SELECT parent_round_id FROM sessions WHERE uuid = ?`, uuid).Scan(&parent); err != nil {
			t.Fatalf("select %s row: %v", label, err)
		}
		if want := label == "child"; parent.Valid != want || (parent.Valid && parent.String != "round-parent") {
			t.Errorf("%s row's parent_round_id is %v, want valid=%v", label, parent, want)
		}
	}
}
