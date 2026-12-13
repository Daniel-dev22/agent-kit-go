package logtail

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// fakeClock (declared in ackfilter_test.go) drives Config.Now so RotateGrace
// expiry is deterministic.

func TestRotationGraceDeliversLateWrites(t *testing.T) {
	dir := t.TempDir()
	path, state := filepath.Join(dir, "syslog"), filepath.Join(dir, "state.json")
	clock := &fakeClock{t: time.Unix(1_700_000_000, 0)}
	mut := func(c *Config) { c.Now = clock.now }
	tl := seedTailer(t, path, state, mut)

	if err := os.Rename(path, path+".1"); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	if got := pollAck(t, tl); got != nil {
		t.Fatalf("old file must stay open during grace, got %v", got)
	}
	appendTo(t, path+".1", "late\n")
	if got := pollAck(t, tl); !equal(got, []string{"late"}) {
		t.Fatalf("late write to rotated file: got %v", got)
	}
	appendTo(t, path, "n1\n")
	if got := pollAck(t, tl); !equal(got, []string{"n1"}) {
		t.Fatalf("new file after grace: got %v", got)
	}
	if n := tl.Stats().RotationGaps; n != 0 {
		t.Fatalf("RotationGaps=%d, want 0", n)
	}
}

func TestRotationGraceExpiresNoFalseGap(t *testing.T) {
	dir := t.TempDir()
	path, state := filepath.Join(dir, "syslog"), filepath.Join(dir, "state.json")
	clock := &fakeClock{t: time.Unix(1_700_000_000, 0)}
	mut := func(c *Config) { c.Now = clock.now }
	tl := seedTailer(t, path, state, mut)

	if err := os.Rename(path, path+".1"); err != nil {
		t.Fatal(err)
	}
	if got := pollAck(t, tl); got != nil {
		t.Fatalf("rotation without successor must not emit, got %v", got)
	}
	clock.advance(31 * time.Second)
	if got := pollAck(t, tl); got != nil {
		t.Fatalf("expired grace must not emit, got %v", got)
	}
	if err := os.WriteFile(path, []byte("x\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if got := pollAck(t, tl); !equal(got, []string{"x"}) {
		t.Fatalf("successor after expiry: got %v", got)
	}
	if n := tl.Stats().RotationGaps; n != 0 {
		t.Fatalf("RotationGaps=%d, want 0", n)
	}
	if n := tl.Stats().Rotations; n != 1 {
		t.Fatalf("Rotations=%d, want 1", n)
	}
}

func TestDeletedThenRecreatedAcrossRestart(t *testing.T) {
	dir := t.TempDir()
	path, state := filepath.Join(dir, "syslog"), filepath.Join(dir, "state.json")
	clock := &fakeClock{t: time.Unix(1_700_000_000, 0)}
	mut := func(c *Config) { c.Now = clock.now }
	tl := seedTailer(t, path, state, mut)

	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	// First Poll notices the path is gone and starts the grace; only a LATER Poll
	// past RotateGrace retires the file and commits Drained. Advancing the clock
	// before the first Poll leaves the file un-retired at Close, and then whether
	// the recreated file counts a gap depends on whether the filesystem reuses
	// the old inode number (the intermittent failure).
	if got := pollAck(t, tl); got != nil {
		t.Fatalf("deleted file with no successor must not emit, got %v", got)
	}
	clock.advance(31 * time.Second)
	if got := pollAck(t, tl); got != nil {
		t.Fatalf("deleted file with no successor must not emit, got %v", got)
	}
	if n := tl.Stats().GraceTimeouts; n != 1 {
		t.Fatalf("GraceTimeouts=%d, want 1 (retired by timeout)", n)
	}
	_ = tl.Close()

	tl2 := newTailer(t, state, path, mut)
	if err := os.WriteFile(path, []byte("y\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if got := pollAck(t, tl2); !equal(got, []string{"y"}) {
		t.Fatalf("recreated file after restart: got %v", got)
	}
	if n := tl2.Stats().RotationGaps; n != 0 {
		t.Fatalf("RotationGaps=%d, want 0", n)
	}
}

func TestLiveTruncateThenGrowIsGap(t *testing.T) {
	dir := t.TempDir()
	path, state := filepath.Join(dir, "syslog"), filepath.Join(dir, "state.json")
	tl := seedTailer(t, path, state, nil)

	appendTo(t, path, "aaaa\nbbbb\n")
	if got := pollAck(t, tl); !equal(got, []string{"aaaa", "bbbb"}) {
		t.Fatalf("pre-truncate: got %v", got)
	}
	// Same inode: truncated, then regrown past the old offset before we poll.
	if err := os.WriteFile(path, []byte(strings.Repeat("zzzzzzzzz\n", 3)), 0o644); err != nil {
		t.Fatal(err)
	}
	if got := pollAck(t, tl); !equal(got, []string{"zzzzzzzzz", "zzzzzzzzz", "zzzzzzzzz"}) {
		t.Fatalf("truncate then grow: got %v", got)
	}
	if n := tl.Stats().RotationGaps; n != 1 {
		t.Fatalf("RotationGaps=%d, want 1", n)
	}
}

func TestOverlongLineKeepsCursorAtLineStart(t *testing.T) {
	dir := t.TempDir()
	path, state := filepath.Join(dir, "syslog"), filepath.Join(dir, "state.json")
	mut := func(c *Config) { c.MaxLineBytes = 8 }
	tl := seedTailer(t, path, state, mut)

	appendTo(t, path, strings.Repeat("x", 20))
	if got := pollAck(t, tl); got != nil {
		t.Fatalf("unterminated over-long line must not emit, got %v", got)
	}
	appendTo(t, path, strings.Repeat("x", 10))
	if got := pollAck(t, tl); got != nil {
		t.Fatalf("still unterminated, must not emit, got %v", got)
	}
	_ = tl.Close()

	tl2 := newTailer(t, state, path, mut)
	appendTo(t, path, "\nnext\n")
	b, err := tl2.Poll()
	if err != nil {
		t.Fatal(err)
	}
	if b == nil || len(b.Lines) != 2 {
		t.Fatalf("want 2 lines, got %v", b)
	}
	first, second := b.Lines[0], b.Lines[1]
	if !first.Truncated || len(first.Text) != 8 {
		t.Fatalf("first line: truncated=%v len=%d, want true/8", first.Truncated, len(first.Text))
	}
	if string(second.Text) != "next" || second.Truncated {
		t.Fatalf("second line: text=%q truncated=%v, want next/false", second.Text, second.Truncated)
	}
	if err := tl2.Ack(b); err != nil {
		t.Fatal(err)
	}
	if n := tl2.Stats().LongLines; n != 1 {
		t.Fatalf("LongLines=%d, want 1", n)
	}
}
