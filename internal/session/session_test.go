package session_test

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/daedalus-garage/hands/internal/session"
	"github.com/daedalus-garage/hands/protocol"
)

func openStore(t *testing.T) (*session.Store, string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "hands.db")
	s, err := session.Open(path)
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	t.Cleanup(func() { s.Close() })
	return s, path
}

func mustSession(t *testing.T, s *session.Store, meta json.RawMessage) string {
	t.Helper()
	id, err := s.NewSession(context.Background(), "", meta)
	if err != nil {
		t.Fatalf("new session: %v", err)
	}
	return id
}

// seedSession mints a session and appends n alternating user/assistant
// turns, text "m0".."m(n-1)".
func seedSession(t *testing.T, s *session.Store, n int) string {
	t.Helper()
	id := mustSession(t, s, nil)
	for i := 0; i < n; i++ {
		kind := protocol.MessageUser
		if i%2 == 1 {
			kind = protocol.MessageAssistant
		}
		if _, err := s.Append(context.Background(), id, protocol.Message{Kind: kind, Text: fmt.Sprintf("m%d", i)}); err != nil {
			t.Fatalf("seed append %d: %v", i, err)
		}
	}
	return id
}

// openRaw opens the store's database file directly, for tests that inspect
// the spec-pinned rows — queryable session listing is the point of D3.
func openRaw(t *testing.T, path string) *sql.DB {
	t.Helper()
	db, err := sql.Open("sqlite", "file:"+path+"?_pragma=busy_timeout(10000)")
	if err != nil {
		t.Fatalf("open raw db: %v", err)
	}
	t.Cleanup(func() { db.Close() })
	return db
}

func mustJSON(t *testing.T, v any) string {
	t.Helper()
	data, err := json.Marshal(v)
	if err != nil {
		t.Fatalf("marshal %v: %v", v, err)
	}
	return string(data)
}

// Open is the store's front door: it creates the database with its parent
// directories and keeps every conversation outside the tool jail, so the
// file must never land world-readable.
func TestOpenCreatesPrivateNestedDatabase(t *testing.T) {
	path := filepath.Join(t.TempDir(), "deep", "nested", "hands.db")
	s, err := session.Open(path)
	if err != nil {
		t.Fatalf("open store in fresh directories: %v", err)
	}
	defer s.Close()
	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("stat database: %v", err)
	}
	if info.IsDir() {
		t.Fatal("database path is a directory")
	}
	if got := info.Mode().Perm(); got != 0o600 {
		t.Errorf("database mode is %v, want 0600 (the store holds conversations outside the jail)", got)
	}
}

func TestDefaultPath(t *testing.T) {
	path, err := session.DefaultPath()
	if err != nil {
		t.Fatalf("default path: %v", err)
	}
	if filepath.Base(path) != "hands.db" {
		t.Errorf("default path %q does not end in hands.db", path)
	}
	if base := filepath.Base(filepath.Dir(path)); base != "hands" {
		t.Errorf("default path %q is not under a hands directory", path)
	}
	if base := filepath.Base(filepath.Dir(filepath.Dir(path))); base != ".config" {
		t.Errorf("default path %q is not under .config", path)
	}
}

// Tokens are minted by NewUUID and stored as the primary key with caller
// meta and a creation timestamp beside it (D3: sessions(uuid, created, meta)).
func TestNewSessionStoresTokens(t *testing.T) {
	s, path := openStore(t)
	a := mustSession(t, s, nil)
	b := mustSession(t, s, []byte(`{"role":"dev"}`))
	if a == b {
		t.Fatalf("two sessions minted the same token %q", a)
	}
	checkUUIDv7(t, a) // tokens are v7 UUIDs like NewUUID mints

	db := openRaw(t, path)
	var count int
	if err := db.QueryRow(`SELECT COUNT(*) FROM sessions`).Scan(&count); err != nil {
		t.Fatalf("count sessions: %v", err)
	}
	if count != 2 {
		t.Fatalf("sessions table has %d rows, want 2", count)
	}
	var meta, created, stored string
	if err := db.QueryRow(`SELECT uuid, created, meta FROM sessions WHERE uuid = ?`, a).Scan(&stored, &created, &meta); err != nil {
		t.Fatalf("select session row: %v", err)
	}
	// nil meta stores {}, opaque to the store.
	if meta != "{}" {
		t.Errorf("nil meta stored as %s, want {}", meta)
	}
	// Caller meta round-trips verbatim, byte for byte — the store never
	// re-encodes, truncates, or flattens it.
	var callerMeta string
	if err := db.QueryRow(`SELECT meta FROM sessions WHERE uuid = ?`, b).Scan(&callerMeta); err != nil {
		t.Fatalf("select caller meta: %v", err)
	}
	if callerMeta != `{"role":"dev"}` {
		t.Errorf("caller meta stored as %s, want {\"role\":\"dev\"} verbatim", callerMeta)
	}
	var ms int64
	if err := db.QueryRow(`SELECT created FROM sessions WHERE uuid = ?`, a).Scan(&ms); err != nil {
		t.Fatalf("select created: %v", err)
	}
	// created mirrors the UUIDv7 timestamp: the same millisecond, near enough.
	if drift := ms - int64(checkUUIDv7(t, a)); drift < 0 || drift > 5_000 {
		t.Errorf("created %d drifts %dms from the token's timestamp %d", ms, drift, checkUUIDv7(t, a))
	}
}

func TestNewSessionRejectsInvalidMeta(t *testing.T) {
	s, _ := openStore(t)
	if _, err := s.NewSession(context.Background(), "", json.RawMessage(`{nope`)); err == nil {
		t.Fatal("new session accepted invalid meta JSON, want error")
	}
}

// The full vocabulary round-trips byte-identical: replay is the resume
// reconstruction, so stored JSON must come back exactly as marshaled (§5.3).
func TestAppendAndReplayRoundTrip(t *testing.T) {
	s, path := openStore(t)
	ctx := context.Background()
	id := mustSession(t, s, nil)
	msgs := []protocol.Message{
		{Kind: protocol.MessageSystem, Text: "harness rules"},
		{Kind: protocol.MessageUser, Text: "fix the flaky test"},
		{Kind: protocol.MessageAssistant, Text: "on it"},
		{Kind: protocol.MessageToolCall, Calls: []protocol.ToolCall{
			{ID: "t1", Name: "read", Args: json.RawMessage(`{"path":"main.go"}`)},
			{ID: "t2", Name: "grep"},
		}},
		{Kind: protocol.MessageToolResult, CallID: "t1", Text: "file contents"},
	}
	for i, m := range msgs {
		seq, err := s.Append(ctx, id, m)
		if err != nil {
			t.Fatalf("append %d: %v", i, err)
		}
		if seq != int64(i) {
			t.Fatalf("append %d returned seq %d, want %d (gapless, 0-based)", i, seq, i)
		}
	}

	got, err := s.Replay(ctx, id)
	if err != nil {
		t.Fatalf("replay: %v", err)
	}
	if len(got) != len(msgs) {
		t.Fatalf("replay returned %d messages, want %d", len(got), len(msgs))
	}
	for i := range msgs {
		if !reflect.DeepEqual(msgs[i], got[i]) {
			t.Errorf("replay %d changed the message:\n in: %+v\nout: %+v", i, msgs[i], got[i])
		}
		if in, out := mustJSON(t, msgs[i]), mustJSON(t, got[i]); in != out {
			t.Errorf("replay %d is not byte-identical:\n in: %s\nout: %s", i, in, out)
		}
	}

	// Rows are the truth: kind is denormalized for direct SQL inspection.
	db := openRaw(t, path)
	rows, err := db.Query(`SELECT seq, kind, payload FROM messages WHERE session = ? ORDER BY seq`, id)
	if err != nil {
		t.Fatalf("select messages: %v", err)
	}
	defer rows.Close()
	var seq int64
	for rows.Next() {
		var kind, payload string
		if err := rows.Scan(&seq, &kind, &payload); err != nil {
			t.Fatalf("scan message row: %v", err)
		}
		if seq >= int64(len(msgs)) {
			t.Fatalf("messages table holds an unexpected row at seq %d", seq)
		}
		if want := string(msgs[seq].Kind); kind != want {
			t.Errorf("kind column at seq %d is %q, want %q (denormalized from payload)", seq, kind, want)
		}
		var decoded protocol.Message
		if err := json.Unmarshal([]byte(payload), &decoded); err != nil {
			t.Errorf("payload at seq %d is not protocol.Message JSON: %v", seq, err)
		}
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("iterate messages: %v", err)
	}
}

func TestAppendUnknownSessionFails(t *testing.T) {
	s, _ := openStore(t)
	if _, err := s.Append(context.Background(), "0193ac1e-0000-7de0-9a4b-3f2c1d0e5a6b", protocol.Message{Kind: protocol.MessageUser, Text: "hi"}); err == nil {
		t.Fatal("append to an unknown session succeeded, want a foreign-key error")
	}
}

// An unknown token is ErrNoSession, never an empty history — a resume of a
// lost conversation must fail loudly, not start over (§5.3).
func TestReplayUnknownSessionIsErrNoSession(t *testing.T) {
	s, _ := openStore(t)
	_, err := s.Replay(context.Background(), "0193ac1e-0000-7de0-9a4b-3f2c1d0e5a6b")
	if err == nil {
		t.Fatal("replay of an unknown session succeeded, want error")
	}
	if !errors.Is(err, session.ErrNoSession) {
		t.Errorf("replay of an unknown session returned %v, want ErrNoSession", err)
	}
}

func TestReplayEmptySession(t *testing.T) {
	s, _ := openStore(t)
	id := mustSession(t, s, nil)
	got, err := s.Replay(context.Background(), id)
	if err != nil {
		t.Fatalf("replay of a fresh session: %v", err)
	}
	if len(got) != 0 {
		t.Errorf("replay of a fresh session returned %d messages, want 0", len(got))
	}
}

// The summary stands where its span began on replay; the span's original
// rows stay in the store (rows are the truth — Export and SQL keep them).
func TestCompactFoldsSpanOnReplay(t *testing.T) {
	s, path := openStore(t)
	ctx := context.Background()
	id := seedSession(t, s, 6)
	summary := protocol.Message{Kind: protocol.MessageUser, Text: "distilled"}
	if err := s.Compact(ctx, id, 1, 3, summary); err != nil {
		t.Fatalf("compact [1,3]: %v", err)
	}
	got, err := s.Replay(ctx, id)
	if err != nil {
		t.Fatalf("replay: %v", err)
	}
	want := []protocol.Message{
		{Kind: protocol.MessageUser, Text: "m0"},
		summary,
		{Kind: protocol.MessageUser, Text: "m4"},
		{Kind: protocol.MessageAssistant, Text: "m5"},
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("replay after compaction:\n got %+v\nwant %+v", got, want)
	}

	db := openRaw(t, path)
	var messages, compactions int
	if err := db.QueryRow(`SELECT COUNT(*) FROM messages WHERE session = ?`, id).Scan(&messages); err != nil {
		t.Fatalf("count messages: %v", err)
	}
	if messages != 6 {
		t.Errorf("messages table has %d rows after compaction, want 6 (originals stay)", messages)
	}
	if err := db.QueryRow(`SELECT COUNT(*) FROM compactions WHERE session = ?`, id).Scan(&compactions); err != nil {
		t.Fatalf("count compactions: %v", err)
	}
	if compactions != 1 {
		t.Errorf("compactions table has %d rows, want 1", compactions)
	}
}

// Disjoint compactions each fold at their own from_seq, in span order.
func TestCompactMultipleSpansOnReplay(t *testing.T) {
	s, _ := openStore(t)
	ctx := context.Background()
	id := seedSession(t, s, 5)
	s1 := protocol.Message{Kind: protocol.MessageUser, Text: "first"}
	s2 := protocol.Message{Kind: protocol.MessageUser, Text: "second"}
	if err := s.Compact(ctx, id, 0, 1, s1); err != nil {
		t.Fatalf("compact [0,1]: %v", err)
	}
	if err := s.Compact(ctx, id, 2, 3, s2); err != nil {
		t.Fatalf("compact [2,3]: %v", err)
	}
	got, err := s.Replay(ctx, id)
	if err != nil {
		t.Fatalf("replay: %v", err)
	}
	want := []protocol.Message{
		s1,
		s2,
		{Kind: protocol.MessageUser, Text: "m4"},
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("replay after two compactions:\n got %+v\nwant %+v", got, want)
	}
}

// A span lands only on stored messages of an existing session, never
// overlapping another compaction — anything else would make Replay silently
// drop rows. Adjacent spans are fine; overlapping or nested ones are not.
func TestCompactRefusals(t *testing.T) {
	s, _ := openStore(t)
	ctx := context.Background()
	summary := protocol.Message{Kind: protocol.MessageUser, Text: "distilled"}
	empty := mustSession(t, s, nil)
	two := seedSession(t, s, 2)
	five := seedSession(t, s, 5)

	if err := s.Compact(ctx, five, 3, 1, summary); err == nil {
		t.Error("compact with from > to succeeded, want error")
	}
	if err := s.Compact(ctx, two, 0, 5, summary); err == nil {
		t.Error("compact past the last stored message succeeded, want error")
	}
	if err := s.Compact(ctx, empty, 0, 0, summary); err == nil {
		t.Error("compact of a message-less session succeeded, want error")
	}
	err := s.Compact(ctx, "0193ac1e-0000-7de0-9a4b-3f2c1d0e5a6b", 0, 1, summary)
	if err == nil {
		t.Fatal("compact of an unknown session succeeded, want error")
	}
	if !errors.Is(err, session.ErrNoSession) {
		t.Errorf("compact of an unknown session returned %v, want ErrNoSession", err)
	}

	if err := s.Compact(ctx, five, 0, 1, summary); err != nil {
		t.Fatalf("compact [0,1]: %v", err)
	}
	if err := s.Compact(ctx, five, 1, 2, summary); err == nil {
		t.Error("compact overlapping [0,1] at seq 1 succeeded, want error")
	}
	if err := s.Compact(ctx, five, 0, 1, summary); err == nil {
		t.Error("duplicate compact of [0,1] succeeded, want error")
	}
	if err := s.Compact(ctx, five, 0, 3, summary); err == nil {
		t.Error("compact spanning [0,1] succeeded, want error")
	}
	if err := s.Compact(ctx, five, 2, 3, summary); err != nil {
		t.Errorf("compact of adjacent span [2,3]: %v", err)
	}
}

// The JSONL view is the grep/probe lens, not the storage form: raw rows in
// seq order, the compaction row directly after the message at its to_seq.
func TestExportJSONLView(t *testing.T) {
	s, _ := openStore(t)
	ctx := context.Background()
	id := seedSession(t, s, 4)
	if err := s.Compact(ctx, id, 1, 2, protocol.Message{Kind: protocol.MessageUser, Text: "distilled"}); err != nil {
		t.Fatalf("compact [1,2]: %v", err)
	}
	var buf bytes.Buffer
	if err := s.Export(ctx, &buf, id); err != nil {
		t.Fatalf("export: %v", err)
	}
	want := strings.Join([]string{
		`{"seq":0,"kind":"user","text":"m0"}`,
		`{"seq":1,"kind":"assistant","text":"m1"}`,
		`{"seq":2,"kind":"user","text":"m2"}`,
		`{"from_seq":1,"to_seq":2,"summary":{"kind":"user","text":"distilled"}}`,
		`{"seq":3,"kind":"assistant","text":"m3"}`,
	}, "\n") + "\n"
	if got := buf.String(); got != want {
		t.Errorf("export:\n got %q\nwant %q", got, want)
	}
}

func TestExportEmptyAndUnknownSession(t *testing.T) {
	s, _ := openStore(t)
	ctx := context.Background()
	var buf bytes.Buffer
	if err := s.Export(ctx, &buf, mustSession(t, s, nil)); err != nil {
		t.Fatalf("export of a fresh session: %v", err)
	}
	if buf.Len() != 0 {
		t.Errorf("export of a fresh session wrote %q, want nothing", buf.String())
	}
	err := s.Export(ctx, &buf, "0193ac1e-0000-7de0-9a4b-3f2c1d0e5a6b")
	if err == nil {
		t.Fatal("export of an unknown session succeeded, want error")
	}
	if !errors.Is(err, session.ErrNoSession) {
		t.Errorf("export of an unknown session returned %v, want ErrNoSession", err)
	}
}

// failWriter fails Export's first write, to prove a broken lens reports the
// error instead of writing a partial view silently.
type failWriter struct{}

func (failWriter) Write([]byte) (int, error) { return 0, errors.New("disk gone") }

func TestExportReportsWriteError(t *testing.T) {
	s, _ := openStore(t)
	id := seedSession(t, s, 1)
	if err := s.Export(context.Background(), failWriter{}, id); err == nil {
		t.Fatal("export to a failing writer succeeded, want error")
	}
}

// The store is durable state (D3): rows survive a close/reopen, the schema
// re-applies idempotently, and the reopened store keeps taking writes.
func TestReopenKeepsConversation(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "hands.db")
	s1, err := session.Open(path)
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	id := seedSession(t, s1, 3)
	summary := protocol.Message{Kind: protocol.MessageUser, Text: "distilled"}
	if err := s1.Compact(ctx, id, 0, 1, summary); err != nil {
		t.Fatalf("compact [0,1]: %v", err)
	}
	if err := s1.Close(); err != nil {
		t.Fatalf("close store: %v", err)
	}

	s2, err := session.Open(path)
	if err != nil {
		t.Fatalf("reopen store: %v", err)
	}
	defer s2.Close()
	got, err := s2.Replay(ctx, id)
	if err != nil {
		t.Fatalf("replay after reopen: %v", err)
	}
	want := []protocol.Message{
		summary,
		{Kind: protocol.MessageUser, Text: "m2"},
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("replay after reopen:\n got %+v\nwant %+v", got, want)
	}
	seq, err := s2.Append(ctx, id, protocol.Message{Kind: protocol.MessageUser, Text: "m3"})
	if err != nil {
		t.Fatalf("append after reopen: %v", err)
	}
	if seq != 3 {
		t.Errorf("append after reopen returned seq %d, want 3", seq)
	}
}

// Safe for concurrent use: appends racing on one session must serialize
// into a gapless, lossless history.
func TestConcurrentAppendsStayGapless(t *testing.T) {
	s, _ := openStore(t)
	ctx := context.Background()
	id := mustSession(t, s, nil)
	const workers, per = 8, 3

	var mu sync.Mutex
	var seqs []int64
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < per; i++ {
				seq, err := s.Append(ctx, id, protocol.Message{Kind: protocol.MessageUser, Text: fmt.Sprintf("w%d-m%d", w, i)})
				if err != nil {
					t.Errorf("append from worker %d: %v", w, err)
					return
				}
				mu.Lock()
				seqs = append(seqs, seq)
				mu.Unlock()
			}
		}(w)
	}
	wg.Wait()

	sort.Slice(seqs, func(i, j int) bool { return seqs[i] < seqs[j] })
	for want := int64(0); want < workers*per; want++ {
		if seqs[want] != want {
			t.Fatalf("concurrent appends produced %v, want gapless 0..%d", seqs, workers*per-1)
		}
	}
	got, err := s.Replay(ctx, id)
	if err != nil {
		t.Fatalf("replay: %v", err)
	}
	if len(got) != workers*per {
		t.Errorf("replay holds %d messages after concurrent appends, want %d", len(got), workers*per)
	}
}

// List is `hands sessions`'s lens over the store (§2.2): every session
// newest first, with its message count and opaque meta.
func TestListNewestFirstWithCounts(t *testing.T) {
	s, _ := openStore(t)
	ctx := context.Background()

	old := mustSession(t, s, json.RawMessage(`{"label":"earlier"}`))
	for i := 0; i < 2; i++ {
		if _, err := s.Append(ctx, old, protocol.Message{Kind: protocol.MessageUser, Text: fmt.Sprintf("m%d", i)}); err != nil {
			t.Fatalf("seed append: %v", err)
		}
	}
	time.Sleep(5 * time.Millisecond) // separate the sessions' creation times
	newest := mustSession(t, s, nil)

	rows, err := s.List(ctx)
	if err != nil {
		t.Fatalf("list: %v", err)
	}
	if len(rows) != 2 {
		t.Fatalf("list returned %d rows, want 2", len(rows))
	}
	if rows[0].UUID != newest || rows[1].UUID != old {
		t.Errorf("rows [%s %s], want newest first", rows[0].UUID, rows[1].UUID)
	}
	if rows[0].Messages != 0 {
		t.Errorf("newest session carries %d messages, want 0", rows[0].Messages)
	}
	if rows[1].Messages != 2 {
		t.Errorf("older session carries %d messages, want 2", rows[1].Messages)
	}
	var meta struct {
		Label string `json:"label"`
	}
	if err := json.Unmarshal(rows[1].Meta, &meta); err != nil || meta.Label != "earlier" {
		t.Errorf("meta %s did not round-trip (err %v)", rows[1].Meta, err)
	}
	if rows[1].Created.IsZero() {
		t.Error("created timestamp missing")
	}
}

func TestListEmptyStore(t *testing.T) {
	s, _ := openStore(t)
	rows, err := s.List(context.Background())
	if err != nil {
		t.Fatalf("list: %v", err)
	}
	if len(rows) != 0 {
		t.Errorf("empty store listed %d rows", len(rows))
	}
}
