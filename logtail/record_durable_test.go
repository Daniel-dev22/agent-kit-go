package logtail

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// framedStart is the record start matcher for these tests: a line that begins with four digits and '-' (for example a
// "2026-12-24 ERROR ..." header). Every other line belongs to the record above it, or is an orphan when none is open.
func framedStart(line []byte) bool {
	if len(line) < 5 || line[4] != '-' {
		return false
	}
	for _, c := range line[:4] {
		if c < '0' || c > '9' {
			return false
		}
	}
	return true
}

// framedMut opts source 0 into multi-line records, sets a short RecordIdle and drives the clock from *clk, so an open
// record is closed by advancing the clock rather than by wall time. extra, when set, adjusts the config further.
func framedMut(clk *time.Time, extra func(*Config)) func(*Config) {
	return func(c *Config) {
		c.Sources[0].RecordStart = framedStart
		c.RecordIdle = time.Second
		c.Now = func() time.Time { return *clk }
		if extra != nil {
			extra(c)
		}
	}
}

func framedPaths(t *testing.T) (path, state string) {
	t.Helper()
	dir := t.TempDir()
	return filepath.Join(dir, "syslog"), filepath.Join(dir, "state.json")
}

// lineIdentity returns the dev and inode of the file at path.
func lineIdentity(t *testing.T, path string) (dev, ino uint64) {
	t.Helper()
	fi, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	return ids(fi)
}

// A record that is still open at restart is not emitted, and its bytes are not re-delivered before it closes. Once it
// closes, the restarted Tailer re-frames it from its header: same Offset, same Gen, same ID. Nothing before it is re-read.
func TestRecordDurableRestartOpenRecordReframes(t *testing.T) {
	path, state := framedPaths(t)
	clk := time.Unix(1_800_000_000, 0)
	mut := framedMut(&clk, nil)
	tl := seedTailer(t, path, state, mut)

	a := "2026-12-24 INFO a\n"
	b := "2026-12-24 ERROR b\n  tb1\n"
	c := "2026-12-24 ERROR c\n  tb2\n"
	appendTo(t, path, a+b+c)

	b1, err := tl.Poll()
	if err != nil || b1 == nil || len(b1.Lines) != 2 {
		t.Fatalf("closed records before restart: %v %v", b1, err)
	}
	if got, want := texts(b1), []string{"2026-12-24 INFO a", "2026-12-24 ERROR b\n  tb1"}; !equal(got, want) {
		t.Fatalf("closed records before restart: got %q want %q", got, want)
	}
	gen := b1.Lines[0].Gen
	if gen == 0 {
		t.Fatal("expected a non-zero generation on a freshly seen file")
	}
	if err := tl.Ack(b1); err != nil {
		t.Fatal(err)
	}
	_ = tl.Close()

	tl2 := newTailer(t, state, path, mut)
	if got := pollAck(t, tl2); got != nil {
		t.Fatalf("restart re-delivered %q; the open record must wait for its close", got)
	}
	if n := tl2.Stats().BytesRead; n != uint64(len(c)) {
		t.Fatalf("restart read %d bytes, want %d (the open record only, no acked record re-read)", n, len(c))
	}

	clk = clk.Add(time.Minute) // a quiet application: RecordIdle closes the open record
	b2, err := tl2.Poll()
	if err != nil || b2 == nil || len(b2.Lines) != 1 {
		t.Fatalf("re-framed open record: %v %v", b2, err)
	}
	l := b2.Lines[0]
	if want := "2026-12-24 ERROR c\n  tb2"; string(l.Text) != want {
		t.Fatalf("re-framed text %q, want %q", l.Text, want)
	}
	dev, ino := lineIdentity(t, path)
	// seedTailer writes a seed line first, so the header is not at len(a)+len(b): it is where the file's last
	// len(c) bytes (the open record) begin.
	fi, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	wantOff := fi.Size() - int64(len(c))
	if l.Offset != wantOff || l.Dev != dev || l.Inode != ino || l.Gen != gen {
		t.Fatalf("re-framed identity: offset=%d dev=%d inode=%d gen=%d, want offset=%d dev=%d inode=%d gen=%d",
			l.Offset, l.Dev, l.Inode, l.Gen, wantOff, dev, ino, gen)
	}
	if want := fmt.Sprintf("%x-%x-%x-%x", dev, ino, wantOff, gen); l.ID() != want {
		t.Fatalf("ID %q changed across restart, want %q", l.ID(), want)
	}
	if err := tl2.Ack(b2); err != nil {
		t.Fatal(err)
	}
}

// After a full Ack and a restart nothing is delivered again, and the restarted Tailer reads only the bytes appended
// after the restart.
func TestRecordDurableRestartNoReread(t *testing.T) {
	path, state := framedPaths(t)
	clk := time.Unix(1_800_000_000, 0)
	mut := framedMut(&clk, nil)
	tl := seedTailer(t, path, state, mut)

	appendTo(t, path, "2026-12-24 INFO a\n2026-12-24 ERROR b\n  tb\n")
	if got := pollAck(t, tl); !equal(got, []string{"2026-12-24 INFO a"}) {
		t.Fatalf("closed record: got %q", got)
	}
	clk = clk.Add(time.Minute) // idle flush closes b, so the committed cursor reaches the end of the file
	if got := pollAck(t, tl); !equal(got, []string{"2026-12-24 ERROR b\n  tb"}) {
		t.Fatalf("idle-flushed record: got %q", got)
	}
	_ = tl.Close()

	tl2 := newTailer(t, state, path, mut)
	if got := pollAck(t, tl2); got != nil {
		t.Fatalf("restart re-delivered %q", got)
	}
	if n := tl2.Stats().BytesRead; n != 0 {
		t.Fatalf("restart read %d bytes, want 0", n)
	}

	appended := "2026-12-24 ERROR c\n  tc\n2026-12-24 INFO d\n"
	appendTo(t, path, appended)
	if got := pollAck(t, tl2); !equal(got, []string{"2026-12-24 ERROR c\n  tc"}) {
		t.Fatalf("after restart: got %q", got)
	}
	if n := tl2.Stats().BytesRead; n != uint64(len(appended)) {
		t.Fatalf("restart read %d bytes, want %d (appended after restart only)", n, len(appended))
	}
}

// First-ever run seeks to END: a traceback that already sits in the file is not shipped, only records appended later.
func TestRecordDurableFirstRunSeekToEnd(t *testing.T) {
	path, state := framedPaths(t)
	clk := time.Unix(1_800_000_000, 0)
	appendTo(t, path, "2026-12-24 ERROR old\n  Traceback (most recent call last):\n  ValueError: old\n")

	tl := newTailer(t, state, path, framedMut(&clk, nil))
	if got := pollAck(t, tl); got != nil {
		t.Fatalf("first-ever run shipped history: %q", got)
	}
	if n := tl.Stats().BytesRead; n != 0 {
		t.Fatalf("first run read %d bytes, want 0", n)
	}

	fresh := "2026-12-24 INFO new1\n2026-12-24 INFO new2\n"
	appendTo(t, path, fresh)
	if got := pollAck(t, tl); !equal(got, []string{"2026-12-24 INFO new1"}) {
		t.Fatalf("appended records: got %q", got)
	}
	if n := tl.Stats().BytesRead; n != uint64(len(fresh)) {
		t.Fatalf("read %d bytes, want %d", n, len(fresh))
	}
}

// A backlog larger than ReplayCapBytes after downtime is cut at a line boundary inside a traceback. The continuation
// lines become orphans (emitted alone, never skipped), and the newer records are delivered intact.
func TestRecordDurableReplayCap(t *testing.T) {
	path, state := framedPaths(t)
	clk := time.Unix(1_800_000_000, 0)
	seedTailer(t, path, state, framedMut(&clk, nil)).Close()

	head := "2026-12-24 INFO r1\n2026-12-24 ERROR r2\nTraceback (most recent call last):\n"
	tail := "  File \"x.py\", line 1\nValueError: boom\n2026-12-24 INFO r3\n2026-12-24 INFO r4\n"
	appendTo(t, path, head+tail)

	tl := newTailer(t, state, path, framedMut(&clk, func(c *Config) {
		c.ReplayCapBytes = int64(len(tail)) // cut exactly at the start of the traceback's "  File" line
	}))
	b, err := tl.Poll()
	if err != nil || b == nil {
		t.Fatalf("replay poll: %v %v", b, err)
	}
	want := []string{"  File \"x.py\", line 1", "ValueError: boom", "2026-12-24 INFO r3"}
	if got := texts(b); !equal(got, want) {
		t.Fatalf("replayed %q, want %q", got, want)
	}
	if err := tl.Ack(b); err != nil {
		t.Fatal(err)
	}
	st := tl.Stats()
	if st.ReplayCapped != 1 {
		t.Fatalf("ReplayCapped=%d, want 1", st.ReplayCapped)
	}
	if st.SkippedBytes != uint64(len(head)) {
		t.Fatalf("SkippedBytes=%d, want %d", st.SkippedBytes, len(head))
	}
	if st.RecordOrphans != 2 {
		t.Fatalf("RecordOrphans=%d, want 2 (the two traceback continuation lines)", st.RecordOrphans)
	}
}

// copytruncate while a record is open: the shrink is seen, reading restarts at 0, and the carried open record (carry,
// skipRec) is cleared so the new records are framed from the new bytes only.
func TestRecordDurableTruncationClearsOpenRecord(t *testing.T) {
	path, state := framedPaths(t)
	clk := time.Unix(1_800_000_000, 0)
	tl := seedTailer(t, path, state, framedMut(&clk, nil))

	// The first record is padded so the rewritten file is shorter than the old cursor: the shrink is then seen as a
	// truncation (size < readOff) and not as a regrow past the offset.
	s1 := "2026-12-24 ERROR s1\n  c1 a long continuation line that pads the record\n"
	s2 := "2026-12-24 INFO s2\n"
	appendTo(t, path, s1+s2)
	if got := pollAck(t, tl); !equal(got, []string{"2026-12-24 ERROR s1\n  c1 a long continuation line that pads the record"}) {
		t.Fatalf("before truncate: got %q", got)
	}

	if err := os.Truncate(path, 0); err != nil {
		t.Fatal(err)
	}
	appendTo(t, path, "2026-12-24 INFO n1\n  x\n2026-12-24 INFO n2\n")
	// H1: s2 was an open (complete-line) record when the file shrank. Its bytes are gone from the file, so it is emitted
	// ONCE at the truncation (old offset, old gen) instead of being dropped; it must not come back afterwards.
	if got := pollAck(t, tl); !equal(got, []string{"2026-12-24 INFO s2", "2026-12-24 INFO n1\n  x"}) {
		t.Fatalf("after truncate: got %q (s2 must be flushed at the truncation, not lost)", got)
	}
	st := tl.Stats()
	if st.Truncations != 1 {
		t.Fatalf("Truncations=%d, want 1", st.Truncations)
	}
	if st.RotationGaps != 0 {
		t.Fatalf("RotationGaps=%d, want 0 (a shrink is a truncation, not a gap)", st.RotationGaps)
	}
	r := tl.srcs[0].rd[0]
	if r.discard {
		t.Fatal("discard mode survived the truncation")
	}
	if want := "2026-12-24 INFO n2\n"; string(r.carry) != want {
		t.Fatalf("carry=%q, want only the new open record %q", r.carry, want)
	}
}

// logrotate renames app.log to app.log.2026-12-24 (a dated suffix, expressed through RotatedSuffixes) while a record is
// open. The open record is emitted exactly once when the rotated file is retired, then the new file's records follow.
func TestRecordDurableMidnightRotationToDatedBackup(t *testing.T) {
	const datedSuffix = ".2026-12-24"
	path, state := framedPaths(t)
	clk := time.Unix(1_800_000_000, 0)
	mut := framedMut(&clk, func(c *Config) { c.RotatedSuffixes = []string{datedSuffix} })
	tl := seedTailer(t, path, state, mut)

	appendTo(t, path, "2026-12-24 ERROR a\n  tb\n")
	if got := pollAck(t, tl); got != nil {
		t.Fatalf("open record emitted before rotation: %q", got)
	}

	if err := os.Rename(path, path+datedSuffix); err != nil {
		t.Fatal(err)
	}
	appendTo(t, path, "2026-12-24 INFO n1\n2026-12-24 INFO n2\n")
	if got := pollAck(t, tl); !equal(got, []string{"2026-12-24 ERROR a\n  tb", "2026-12-24 INFO n1"}) {
		t.Fatalf("rotation: got %q, want the retired open record once, then n1", got)
	}
	appendTo(t, path, "2026-12-24 INFO n3\n")
	if got := pollAck(t, tl); !equal(got, []string{"2026-12-24 INFO n2"}) {
		t.Fatalf("after rotation: got %q", got)
	}
	st := tl.Stats()
	if st.Rotations != 1 {
		t.Fatalf("Rotations=%d, want 1", st.Rotations)
	}
	if st.RotationGaps != 0 {
		t.Fatalf("RotationGaps=%d, want 0 (the dated backup is found by its suffix)", st.RotationGaps)
	}
}

// Across rotation, truncation and restart, BytesRead equals the bytes appended (TailBytesRead is excluded). Only the
// counts of delivered lines are asserted here; record text is covered by the cases above.
func TestRecordDurableOpCount(t *testing.T) {
	const datedSuffix = ".2026-12-24"
	path, state := framedPaths(t)
	clk := time.Unix(1_800_000_000, 0)
	mut := framedMut(&clk, func(c *Config) { c.RotatedSuffixes = []string{datedSuffix} })
	tl := seedTailer(t, path, state, mut)

	var appended uint64
	appendCounted := func(s string) {
		appendTo(t, path, s)
		appended += uint64(len(s))
	}
	expectLines := func(phase string, got []string, n int) {
		t.Helper()
		if len(got) != n {
			t.Fatalf("%s: delivered %d lines, want %d (%q)", phase, len(got), n, got)
		}
	}

	appendCounted("2026-12-24 INFO a\n2026-12-24 ERROR b\n  tb\n2026-12-24 INFO c\n")
	expectLines("pre-rotation", pollAck(t, tl), 2) // a, b; c stays open

	if err := os.Rename(path, path+datedSuffix); err != nil {
		t.Fatal(err)
	}
	appendCounted("2026-12-24 INFO d\n  dd\n2026-12-24 INFO e\n")
	expectLines("rotation", pollAck(t, tl), 2) // c (retired carry), d; e stays open
	clk = clk.Add(time.Minute)
	expectLines("rotation idle", pollAck(t, tl), 1) // e

	if err := os.Truncate(path, 0); err != nil {
		t.Fatal(err)
	}
	appendCounted("2026-12-24 INFO f\n") // shorter than the cursor, so the shrink is a truncation
	expectLines("truncate", pollAck(t, tl), 0)
	clk = clk.Add(time.Minute)
	expectLines("truncate idle", pollAck(t, tl), 1) // f

	st := tl.Stats()
	if st.BytesRead != appended {
		t.Fatalf("BytesRead=%d, want %d appended across rotation and truncation", st.BytesRead, appended)
	}
	if st.Truncations != 1 || st.Rotations != 1 || st.RotationGaps != 0 {
		t.Fatalf("Truncations=%d Rotations=%d RotationGaps=%d, want 1 1 0", st.Truncations, st.Rotations, st.RotationGaps)
	}
	_ = tl.Close()

	tl2 := newTailer(t, state, path, mut)
	expectLines("restart", pollAck(t, tl2), 0)
	if n := tl2.Stats().BytesRead; n != 0 {
		t.Fatalf("restart read %d bytes, want 0", n)
	}
	h := "2026-12-24 INFO h\n2026-12-24 INFO i\n"
	appendTo(t, path, h)
	expectLines("restart append", pollAck(t, tl2), 1) // h; i stays open
	if n := tl2.Stats().BytesRead; n != uint64(len(h)) {
		t.Fatalf("restart BytesRead=%d, want %d", n, len(h))
	}
}
