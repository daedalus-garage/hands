package session_test

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/daedalus-garage/hands/internal/session"
	"github.com/daedalus-garage/hands/protocol"
)

// Session aliasing (maintainer ruling 2026-11-13): every token-accepting
// surface resolves through Resolve — uuid first, alias second — an alias
// never shadows a token, and the shape stays path-safe because the replay
// surface derives ./replay-<alias> from it.

// legacy is the uuid of the session the pre-alias stores are seeded with:
// it must keep resolving through the migration and the read-only fallback
// alike.
const legacy = "0193ac1e-0000-7de0-9a4b-3f2c1d0e5a6b"

// namedSession mints a session carrying an alias.
func namedSession(t *testing.T, s *session.Store, alias string) string {
	t.Helper()
	id, err := s.NewSession(context.Background(), alias, nil)
	if err != nil {
		t.Fatalf("new session named %q: %v", alias, err)
	}
	return id
}

// A session created with an alias resolves by both tokens: the uuid is the
// primary key and wins first, the alias second, and an unnamed session's
// alias reads back empty. The listing carries the alias for the sessions
// view.
func TestNewSessionCarriesAlias(t *testing.T) {
	s, _ := openStore(t)
	ctx := context.Background()
	id := namedSession(t, s, "dino-dev")
	plain := mustSession(t, s, nil)

	gotUUID, gotAlias, err := s.Resolve(ctx, id)
	if err != nil {
		t.Fatalf("resolve by uuid: %v", err)
	}
	if gotUUID != id || gotAlias != "dino-dev" {
		t.Errorf("resolve(%s) = (%s, %q), want (%s, dino-dev)", id, gotUUID, gotAlias, id)
	}
	gotUUID, gotAlias, err = s.Resolve(ctx, "dino-dev")
	if err != nil {
		t.Fatalf("resolve by alias: %v", err)
	}
	if gotUUID != id {
		t.Errorf("resolve(dino-dev) = %s, want the aliased session's uuid %s", gotUUID, id)
	}
	if _, alias, err := s.Resolve(ctx, plain); err != nil || alias != "" {
		t.Errorf("resolve of an unnamed session gave alias %q (err %v), want empty", alias, err)
	}

	rows, err := s.List(ctx)
	if err != nil {
		t.Fatalf("list: %v", err)
	}
	seen := map[string]string{}
	for _, r := range rows {
		seen[r.UUID] = r.Alias
	}
	if seen[id] != "dino-dev" || seen[plain] != "" {
		t.Errorf("listing aliases %v, want dino-dev for the named and empty for the unnamed", seen)
	}
}

// Anything the store never saw — uuid or alias-shaped — is ErrNoSession,
// never a silent miss.
func TestResolveUnknownTokenIsErrNoSession(t *testing.T) {
	s, _ := openStore(t)
	for _, token := range []string{"0193ac1e-0000-7de0-9a4b-3f2c1d0e5a6b", "no-such-alias"} {
		_, _, err := s.Resolve(context.Background(), token)
		if err == nil {
			t.Fatalf("resolve of unknown token %q succeeded, want error", token)
		}
		if !errors.Is(err, session.ErrNoSession) {
			t.Errorf("resolve of %q returned %v, want ErrNoSession", token, err)
		}
	}
}

// The alias shape is path-safe (Q3, option A): 1–64 characters of
// [A-Za-z0-9._-], no leading dot — every accepted name is a safe path
// component and shell word; everything else is refused at set time.
func TestAliasShapeIsEnforced(t *testing.T) {
	s, _ := openStore(t)
	ctx := context.Background()

	valid := []string{"dino-dev", "a", "A.b_c-9", strings.Repeat("a", 64)}
	for _, alias := range valid {
		if _, err := s.NewSession(ctx, alias, nil); err != nil {
			t.Errorf("creation with alias %q: %v", alias, err)
		}
	}

	invalid := []string{
		".leading", "..", "-dash-first", "_under", "has space", "has/slash",
		"a+b", "naïve", strings.Repeat("a", 65),
	}
	for _, alias := range invalid {
		if _, err := s.NewSession(ctx, alias, nil); err == nil {
			t.Errorf("creation accepted alias %q, want a shape refusal", alias)
		}
		plain := mustSession(t, s, nil)
		if err := s.SetAlias(ctx, plain, alias); err == nil {
			t.Errorf("SetAlias accepted alias %q, want a shape refusal", alias)
		} else if !strings.Contains(err.Error(), "1-64 characters") {
			t.Errorf("SetAlias(%q) error %q does not state the shape rule", alias, err)
		}
	}
}

// An alias may never equal any other session's uuid or alias — it could
// not shadow a token. Naming a session after its own uuid is the one
// overlap allowed: it names nothing new (the self-exclusion in the check).
func TestAliasCollisionsAreRefused(t *testing.T) {
	s, path := openStore(t)
	ctx := context.Background()
	a := namedSession(t, s, "nick")
	b := mustSession(t, s, nil)

	for _, stolen := range []string{"nick", a} {
		if err := s.SetAlias(ctx, b, stolen); err == nil {
			t.Errorf("SetAlias took %q, want a collision refusal", stolen)
		} else if !strings.Contains(err.Error(), "already a session's uuid or alias") {
			t.Errorf("SetAlias(%q) error %q does not name the collision", stolen, err)
		}
	}
	for _, stolen := range []string{"nick", a} {
		if _, err := s.NewSession(ctx, stolen, nil); err == nil {
			t.Errorf("creation took alias %q, want a collision refusal", stolen)
		}
	}
	// b's own uuid, on b: the self-exclusion makes this a no-op, not a
	// collision.
	if err := s.SetAlias(ctx, b, b); err != nil {
		t.Errorf("SetAlias to the session's own uuid: %v, want the idempotent no-op", err)
	}

	// The unique index is the backstop behind the check: even a write that
	// bypasses checkAlias cannot mint a second row with a taken alias.
	db := openRaw(t, path)
	if _, err := db.Exec(
		`INSERT INTO sessions (uuid, created, meta, alias) VALUES ('dupe-alias', 0, '{}', 'nick')`); err == nil {
		t.Error("a raw insert with a taken alias succeeded, want the unique index to refuse it")
	}
}

// SetAlias("", ...) unnames: the alias stops resolving and the uuid stays
// the handle.
func TestSetAliasUnnamesAndUnknownSessionFails(t *testing.T) {
	s, _ := openStore(t)
	ctx := context.Background()
	id := namedSession(t, s, "nick")

	if err := s.SetAlias(ctx, id, ""); err != nil {
		t.Fatalf("unnaming: %v", err)
	}
	if _, _, err := s.Resolve(ctx, "nick"); !errors.Is(err, session.ErrNoSession) {
		t.Errorf("resolve of the dropped alias returned %v, want ErrNoSession", err)
	}
	if _, alias, err := s.Resolve(ctx, id); err != nil || alias != "" {
		t.Errorf("resolve after unnaming = alias %q (err %v), want the uuid alone", alias, err)
	}

	if err := s.SetAlias(ctx, "0193ac1e-0000-7de0-9a4b-3f2c1d0e5a6b", "x"); !errors.Is(err, session.ErrNoSession) {
		t.Errorf("SetAlias of an unknown session returned %v, want ErrNoSession", err)
	}
}

// seedPreAliasStore builds a store written by the oldest shape — sessions
// without parent_round_id and without alias — holding one legacy session
// with a single message, and returns its path.
func seedPreAliasStore(t *testing.T) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "hands.db")
	db, err := sql.Open("sqlite", "file:"+path+"?_pragma=busy_timeout(10000)")
	if err != nil {
		t.Fatalf("open raw db: %v", err)
	}
	oldSchema := `
CREATE TABLE sessions (
	uuid    TEXT PRIMARY KEY,
	created INTEGER NOT NULL,
	meta    TEXT NOT NULL
);
CREATE TABLE messages (
	session TEXT NOT NULL REFERENCES sessions(uuid),
	seq     INTEGER NOT NULL,
	kind    TEXT NOT NULL,
	payload TEXT NOT NULL,
	PRIMARY KEY (session, seq)
);
CREATE TABLE compactions (
	session  TEXT NOT NULL REFERENCES sessions(uuid),
	from_seq INTEGER NOT NULL,
	to_seq   INTEGER NOT NULL,
	summary  TEXT NOT NULL,
	PRIMARY KEY (session, to_seq)
);`
	if _, err := db.Exec(oldSchema); err != nil {
		t.Fatalf("create old-schema db: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO sessions (uuid, created, meta) VALUES (?, 0, '{}')`, legacy); err != nil {
		t.Fatalf("seed legacy session: %v", err)
	}
	payload := `{"kind":"user","text":"legacy row"}`
	if _, err := db.Exec(`INSERT INTO messages (session, seq, kind, payload) VALUES (?, 0, 'user', ?)`, legacy, payload); err != nil {
		t.Fatalf("seed legacy message: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("close raw db: %v", err)
	}
	return path
}

// Opening a store written before the alias column migrates it in: the
// pragma-guarded ALTER TABLE steps run once per column, idempotently
// across repeated Opens, and the seeded conversation and the alias surface
// both work on the migrated store.
func TestOpenMigratesPreAliasStore(t *testing.T) {
	ctx := context.Background()
	path := seedPreAliasStore(t)

	s, err := session.Open(path)
	if err != nil {
		t.Fatalf("open the pre-alias store: %v", err)
	}
	defer s.Close()

	raw := openRaw(t, path)
	var cols int
	if err := raw.QueryRow(
		`SELECT COUNT(*) FROM pragma_table_info('sessions') WHERE name IN ('parent_round_id', 'alias')`).Scan(&cols); err != nil {
		t.Fatalf("check migrated columns: %v", err)
	}
	if cols != 2 {
		t.Errorf("migrated sessions table carries %d of the expected columns, want both", cols)
	}

	got, err := s.Replay(ctx, legacy)
	if err != nil {
		t.Fatalf("replay of the migrated store: %v", err)
	}
	if len(got) != 1 || got[0].Kind != protocol.MessageUser || got[0].Text != "legacy row" {
		t.Errorf("migrated replay = %+v, want the seeded row untouched", got)
	}
	if err := s.SetAlias(ctx, legacy, "migrated"); err != nil {
		t.Errorf("SetAlias on the migrated store: %v", err)
	}
	if uuid, _, err := s.Resolve(ctx, "migrated"); err != nil || uuid != legacy {
		t.Errorf("resolve(migrated) = (%s, %v), want the legacy uuid", uuid, err)
	}

	// Idempotent: a second Open re-runs the same steps over a store that
	// already carries the columns.
	if err := s.Close(); err != nil {
		t.Fatalf("close migrated store: %v", err)
	}
	s2, err := session.Open(path)
	if err != nil {
		t.Fatalf("second open of the migrated store: %v", err)
	}
	defer s2.Close()
	if _, _, err := s2.Resolve(ctx, "migrated"); err != nil {
		t.Errorf("resolve after the second open: %v", err)
	}
}

// ReplaySeq is Replay with store positions: real rows carry their gapless
// seq, and a projected compaction summary rides row-less (a negative seq)
// at the span head — a later compaction chains after it, never over it.
func TestReplaySeqCarriesStorePositions(t *testing.T) {
	s, _ := openStore(t)
	ctx := context.Background()
	id := seedSession(t, s, 4)

	rows, err := s.ReplaySeq(ctx, id)
	if err != nil {
		t.Fatalf("replayseq: %v", err)
	}
	if len(rows) != 4 {
		t.Fatalf("replayseq holds %d rows, want 4", len(rows))
	}
	// Spelled out, so a wrong seq or a shuffled order names itself:
	for i, want := range []struct {
		seq  int64
		text string
	}{{0, "m0"}, {1, "m1"}, {2, "m2"}, {3, "m3"}} {
		if rows[i].Seq != want.seq || rows[i].Text != want.text {
			t.Errorf("replayseq row %d = (seq %d, %q), want (seq %d, %q)", i, rows[i].Seq, rows[i].Text, want.seq, want.text)
		}
	}

	summary := protocol.Message{Kind: protocol.MessageUser, Text: "distilled"}
	if err := s.Compact(ctx, id, 1, 2, summary); err != nil {
		t.Fatalf("compact [1,2]: %v", err)
	}
	rows, err = s.ReplaySeq(ctx, id)
	if err != nil {
		t.Fatalf("replayseq after compaction: %v", err)
	}
	want := []struct {
		seq  int64
		text string
	}{{0, "m0"}, {-1, "distilled"}, {3, "m3"}}
	if len(rows) != len(want) {
		t.Fatalf("replayseq after compaction holds %d rows, want %d", len(rows), len(want))
	}
	for i, w := range want {
		if rows[i].Seq != w.seq || rows[i].Text != w.text {
			t.Errorf("compacted replayseq row %d = (seq %d, %q), want (seq %d, %q)", i, rows[i].Seq, rows[i].Text, w.seq, w.text)
		}
	}
}

// Messages is the raw lens the replay surface walks: every stored row in
// seq order, compaction spans left unfolded — a write folded into a
// summary is still a call to re-apply. Unknown tokens are ErrNoSession on
// both raw and projected reads.
func TestMessagesKeepsRawRowsPastCompaction(t *testing.T) {
	s, _ := openStore(t)
	ctx := context.Background()
	id := seedSession(t, s, 4)
	summary := protocol.Message{Kind: protocol.MessageUser, Text: "distilled"}
	if err := s.Compact(ctx, id, 1, 2, summary); err != nil {
		t.Fatalf("compact [1,2]: %v", err)
	}

	rows, err := s.Messages(ctx, id)
	if err != nil {
		t.Fatalf("messages: %v", err)
	}
	if len(rows) != 4 {
		t.Fatalf("messages holds %d rows, want the raw 4 (folds are projections, never deletions)", len(rows))
	}
	for i, r := range rows {
		if r.Seq != int64(i) || r.Text != fmt.Sprintf("m%d", i) {
			t.Errorf("raw row %d = (seq %d, %q), want the untouched store row", i, r.Seq, r.Text)
		}
	}

	for _, read := range []func(string) error{
		func(token string) error { _, err := s.Messages(ctx, token); return err },
		func(token string) error { _, err := s.ReplaySeq(ctx, token); return err },
	} {
		if err := read("0193ac1e-0000-7de0-9a4b-3f2c1d0e5a6b"); !errors.Is(err, session.ErrNoSession) {
			t.Errorf("raw-lens read of an unknown token returned %v, want ErrNoSession", err)
		}
	}
}

// OpenReadOnly is the replay surface's open: an existing file only, reads
// answer, and every write the store could take refuses — a --db mis-pointed
// at a live store can never be written to.
func TestOpenReadOnlyReadsAndRefusesWrites(t *testing.T) {
	ctx := context.Background()
	src, srcPath := openStore(t)
	id := seedSession(t, src, 2)
	if err := src.SetAlias(ctx, id, "nick"); err != nil {
		t.Fatalf("name the session: %v", err)
	}
	if err := src.Close(); err != nil {
		t.Fatalf("close the source store: %v", err)
	}

	// A preserved copy — exactly what the replay caller hands over. Any
	// WAL sidecars ride along, so the copy is whole however the source was
	// shut down.
	copyPath := filepath.Join(t.TempDir(), "preserved.db")
	raw, err := os.ReadFile(srcPath)
	if err != nil {
		t.Fatalf("read the store copy: %v", err)
	}
	if err := os.WriteFile(copyPath, raw, 0o600); err != nil {
		t.Fatalf("write the store copy: %v", err)
	}
	for _, sidecar := range []string{srcPath + "-wal", srcPath + "-shm"} {
		if b, err := os.ReadFile(sidecar); err == nil {
			if err := os.WriteFile(copyPath+filepath.Ext(sidecar), b, 0o600); err != nil {
				t.Fatalf("copy %s: %v", sidecar, err)
			}
		}
	}

	ro, err := session.OpenReadOnly(copyPath)
	if err != nil {
		t.Fatalf("open read-only: %v", err)
	}
	defer ro.Close()

	gotUUID, gotAlias, err := ro.Resolve(ctx, "nick")
	if err != nil || gotUUID != id || gotAlias != "nick" {
		t.Errorf("read-only resolve = (%s, %q, %v), want the aliased session", gotUUID, gotAlias, err)
	}
	rows, err := ro.Messages(ctx, id)
	if err != nil || len(rows) != 2 {
		t.Errorf("read-only messages = %d rows (err %v), want the stored 2", len(rows), err)
	}

	summary := protocol.Message{Kind: protocol.MessageUser, Text: "distilled"}
	for _, write := range []func() error{
		func() error {
			_, err := ro.Append(ctx, id, protocol.Message{Kind: protocol.MessageUser, Text: "x"})
			return err
		},
		func() error { return ro.SetAlias(ctx, id, "other") },
		func() error { return ro.Compact(ctx, id, 0, 0, summary) },
	} {
		if err := write(); err == nil {
			t.Error("a write through the read-only store succeeded, want it refused")
		}
	}

	// The refusal is real: the copy kept exactly what it held.
	rw, err := session.Open(copyPath)
	if err != nil {
		t.Fatalf("reopen the copy writable: %v", err)
	}
	defer rw.Close()
	replayed, err := rw.Replay(ctx, id)
	if err != nil || len(replayed) != 2 {
		t.Errorf("the copy's conversation changed: %d rows (err %v), want the untouched 2", len(replayed), err)
	}
	if _, alias, err := rw.Resolve(ctx, id); err != nil || alias != "nick" {
		t.Errorf("the copy's alias changed to %q (err %v), want nick untouched", alias, err)
	}
}

// A read-only open of a preserved pre-alias copy never migrates — both
// migration steps write — so Resolve falls back: the uuid still resolves,
// with an empty alias (no aliases exist to read), and an alias-shaped
// token is ErrNoSession. The legacy shape stays untouched on disk.
func TestOpenReadOnlyPreAliasStoreResolvesUUIDOnly(t *testing.T) {
	ctx := context.Background()
	path := seedPreAliasStore(t)

	ro, err := session.OpenReadOnly(path)
	if err != nil {
		t.Fatalf("open the pre-alias copy read-only: %v", err)
	}
	defer ro.Close()

	gotUUID, gotAlias, err := ro.Resolve(ctx, legacy)
	if err != nil || gotUUID != legacy || gotAlias != "" {
		t.Errorf("read-only resolve of the legacy uuid = (%s, %q, %v), want the uuid with an empty alias", gotUUID, gotAlias, err)
	}
	if _, _, err := ro.Resolve(ctx, "nick"); !errors.Is(err, session.ErrNoSession) {
		t.Errorf("read-only resolve of an alias-shaped token on a pre-alias store returned %v, want ErrNoSession", err)
	}

	// The open never wrote: the copy on disk still lacks the migrated
	// columns — the condition the uuid-only fallback rides on.
	raw := openRaw(t, path)
	var cols int
	if err := raw.QueryRow(
		`SELECT COUNT(*) FROM pragma_table_info('sessions') WHERE name IN ('parent_round_id', 'alias')`).Scan(&cols); err != nil {
		t.Fatalf("check unmigrated columns: %v", err)
	}
	if cols != 0 {
		t.Errorf("the read-only open migrated the store (%d columns added), want the preserved copy untouched", cols)
	}
}

// A read-only open of a path with no store behind it fails naming the
// miss — the caller's preserved copy is expected to exist.
func TestOpenReadOnlyRequiresAnExistingFile(t *testing.T) {
	_, err := session.OpenReadOnly(filepath.Join(t.TempDir(), "absent.db"))
	if err == nil {
		t.Fatal("read-only open of an absent file succeeded, want error")
	}
	if !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("error %v does not carry fs.ErrNotExist", err)
	}
}
