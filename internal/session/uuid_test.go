package session_test

import (
	"encoding/hex"
	"strings"
	"testing"
	"time"

	"github.com/daedalus-garage/hands/internal/session"
)

// The session token is a hands-maintained UUIDv7 (§2.2, D3): the canonical
// 8-4-4-4-12 lowercase hex form, version 7, RFC variant, carrying the unix
// millisecond in its top 48 bits so listings sort chronologically for free.

// checkUUIDv7 verifies the RFC 9562 shape and returns the mint timestamp in
// unix milliseconds.
func checkUUIDv7(t *testing.T, id string) uint64 {
	t.Helper()
	groups := strings.Split(id, "-")
	if len(groups) != 5 {
		t.Fatalf("token %q has %d dash groups, want 5 (8-4-4-4-12)", id, len(groups))
	}
	for i, want := range []int{8, 4, 4, 4, 12} {
		if len(groups[i]) != want {
			t.Fatalf("token %q group %d is %d chars, want %d", id, i, len(groups[i]), want)
		}
	}
	lower := strings.ToLower(id)
	if id != lower {
		t.Fatalf("token %q is not lowercase hex", id)
	}
	if _, err := hex.DecodeString(strings.ReplaceAll(id, "-", "")); err != nil {
		t.Fatalf("token %q is not hex: %v", id, err)
	}
	// Version is the high nibble of byte 6: first char of the third group.
	if groups[2][0] != '7' {
		t.Fatalf("token %q version nibble is %q, want 7", id, groups[2][0])
	}
	// Variant 10xx: high nibble of byte 8 in 8..b.
	switch groups[3][0] {
	case '8', '9', 'a', 'b':
	default:
		t.Fatalf("token %q variant nibble is %q, want 8/9/a/b", id, groups[3][0])
	}
	raw, err := hex.DecodeString(groups[0] + groups[1])
	if err != nil {
		t.Fatalf("decode timestamp of %q: %v", id, err)
	}
	var ms uint64
	for _, b := range raw {
		ms = ms<<8 | uint64(b)
	}
	return ms
}

func TestNewUUIDShapeAndUniqueness(t *testing.T) {
	seen := map[string]bool{}
	for i := 0; i < 1000; i++ {
		id := session.NewUUID()
		if seen[id] {
			t.Fatalf("NewUUID minted %q twice in %d draws", id, i+1)
		}
		seen[id] = true
		checkUUIDv7(t, id)
	}
}

// Chronological order is the reason for v7: two tokens minted in distinct
// milliseconds must sort by mint time, and the embedded timestamp must sit
// beside the wall clock.
func TestNewUUIDIsTimeOrdered(t *testing.T) {
	first := session.NewUUID()
	time.Sleep(5 * time.Millisecond) // cross a millisecond boundary
	second := session.NewUUID()
	if first >= second {
		t.Fatalf("tokens do not sort chronologically:\n first %s\nsecond %s", first, second)
	}
	ts1 := checkUUIDv7(t, first)
	ts2 := checkUUIDv7(t, second)
	if ts2 < ts1 {
		t.Fatalf("timestamps went backwards: %d then %d", ts1, ts2)
	}
	// Signed both ways: a wall-clock step backwards between mint and read
	// must fail honestly, not underflow into a huge unsigned diff.
	if diff := int64(time.Now().UnixMilli()) - int64(ts2); diff < -60_000 || diff > 60_000 {
		t.Fatalf("embedded timestamp %d is over a minute away from the wall clock", ts2)
	}
}
