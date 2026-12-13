package logtail

import (
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

// seedTailer writes the seed line and runs the first-ever poll, which seeks to
// END and returns nothing. The returned tailer is ready for the scenario.
func seedTailer(t *testing.T, path, state string, mut func(*Config)) *Tailer {
	t.Helper()
	appendTo(t, path, "seed\n")
	tl := newTailer(t, state, path, mut)
	if got := pollAck(t, tl); got != nil {
		t.Fatalf("first-ever run must seek to END, got %v", got)
	}
	return tl
}

// lineOf returns "L<ddd>\n" for i in [0,999] without fmt.
func lineOf(i int) string {
	return "L" + string(rune('0'+i/100)) + string(rune('0'+i/10%10)) + string(rune('0'+i%10)) + "\n"
}

func TestRotationDrainsOldTail(t *testing.T) {
	dir := t.TempDir()
	path, state := filepath.Join(dir, "syslog"), filepath.Join(dir, "state.json")
	tl := seedTailer(t, path, state, nil)

	appendTo(t, path, "b\n")
	if err := os.Rename(path, path+".1"); err != nil {
		t.Fatal(err)
	}
	appendTo(t, path, "c\n")
	if got := pollAck(t, tl); !equal(got, []string{"b", "c"}) {
		t.Fatalf("old tail then new file: got %v", got)
	}
	if n := tl.Stats().Rotations; n != 1 {
		t.Fatalf("Rotations=%d, want 1", n)
	}
	if n := tl.Stats().BytesRead; n != 4 {
		t.Fatalf("BytesRead=%d, want 4", n)
	}
	appendTo(t, path, "d\n")
	if got := pollAck(t, tl); !equal(got, []string{"d"}) {
		t.Fatalf("after rotation: got %v", got)
	}
}

func TestRotationWhileDown(t *testing.T) {
	dir := t.TempDir()
	path, state := filepath.Join(dir, "syslog"), filepath.Join(dir, "state.json")
	tl := seedTailer(t, path, state, nil)
	_ = tl.Close()

	appendTo(t, path, "b\n")
	if err := os.Rename(path, path+".1"); err != nil {
		t.Fatal(err)
	}
	appendTo(t, path, "c\n")

	tl2 := newTailer(t, state, path, nil)
	if got := pollAck(t, tl2); !equal(got, []string{"b", "c"}) {
		t.Fatalf("rotated while down: got %v", got)
	}
	if n := tl2.Stats().Rotations; n != 1 {
		t.Fatalf("Rotations=%d, want 1", n)
	}
	if n := tl2.Stats().RotationGaps; n != 0 {
		t.Fatalf("RotationGaps=%d, want 0", n)
	}
}

func TestRotationLostIsCountedGap(t *testing.T) {
	dir := t.TempDir()
	path, state := filepath.Join(dir, "syslog"), filepath.Join(dir, "state.json")
	tl := seedTailer(t, path, state, nil)
	_ = tl.Close()

	appendTo(t, path, "b\n")
	if err := os.Rename(path, path+".1"); err != nil {
		t.Fatal(err)
	}
	// Create the new file while the old inode is still allocated, so the
	// filesystem cannot hand its number to the new file; then lose the old one.
	appendTo(t, path, "c\n")
	if err := os.Remove(path + ".1"); err != nil {
		t.Fatal(err)
	}

	tl2 := newTailer(t, state, path, nil)
	if got := pollAck(t, tl2); !equal(got, []string{"c"}) {
		t.Fatalf("old tail was removed, only new file expected: got %v", got)
	}
	if n := tl2.Stats().RotationGaps; n != 1 {
		t.Fatalf("RotationGaps=%d, want 1", n)
	}
}

func TestTruncationRestartsAtZero(t *testing.T) {
	dir := t.TempDir()
	path, state := filepath.Join(dir, "syslog"), filepath.Join(dir, "state.json")
	tl := seedTailer(t, path, state, nil)

	appendTo(t, path, "aaaa\nbbbb\n")
	if got := pollAck(t, tl); !equal(got, []string{"aaaa", "bbbb"}) {
		t.Fatalf("pre-truncate: got %v", got)
	}
	if err := os.Truncate(path, 0); err != nil {
		t.Fatal(err)
	}
	appendTo(t, path, "x\n")
	if got := pollAck(t, tl); !equal(got, []string{"x"}) {
		t.Fatalf("after truncate: got %v", got)
	}
	if n := tl.Stats().Truncations; n != 1 {
		t.Fatalf("Truncations=%d, want 1", n)
	}
}

func TestPartialLineCarry(t *testing.T) {
	dir := t.TempDir()
	path, state := filepath.Join(dir, "syslog"), filepath.Join(dir, "state.json")
	tl := seedTailer(t, path, state, nil)

	appendTo(t, path, "par")
	if got := pollAck(t, tl); got != nil {
		t.Fatalf("partial line must not emit, got %v", got)
	}
	appendTo(t, path, "tial\nnext")
	if got := pollAck(t, tl); !equal(got, []string{"partial"}) {
		t.Fatalf("completed line: got %v", got)
	}
	appendTo(t, path, "\n")
	if got := pollAck(t, tl); !equal(got, []string{"next"}) {
		t.Fatalf("carried line: got %v", got)
	}
	if n := tl.Stats().BytesRead; n != 3+9+1 {
		t.Fatalf("BytesRead=%d, want 13", n)
	}
}

func TestPartialLineAcrossRestart(t *testing.T) {
	dir := t.TempDir()
	path, state := filepath.Join(dir, "syslog"), filepath.Join(dir, "state.json")
	tl := seedTailer(t, path, state, nil)

	appendTo(t, path, "half")
	if got := pollAck(t, tl); got != nil {
		t.Fatalf("partial must not emit, got %v", got)
	}
	_ = tl.Close()

	tl2 := newTailer(t, state, path, nil)
	appendTo(t, path, "-done\n")
	if got := pollAck(t, tl2); !equal(got, []string{"half-done"}) {
		t.Fatalf("partial across restart: got %v", got)
	}
	if n := tl2.Stats().BytesRead; n != 10 {
		t.Fatalf("BytesRead=%d, want 10 (uncommitted partial re-read once)", n)
	}
}

func TestReplayCapAfterDowntime(t *testing.T) {
	dir := t.TempDir()
	path, state := filepath.Join(dir, "syslog"), filepath.Join(dir, "state.json")
	tl := seedTailer(t, path, state, nil)
	_ = tl.Close()

	var backlog strings.Builder
	for i := 0; i < 100; i++ {
		backlog.WriteString(lineOf(i))
	}
	appendTo(t, path, backlog.String())

	tl2 := newTailer(t, state, path, func(c *Config) {
		c.ReplayCapBytes = 100
		c.MaxLineBytes = 16
	})
	got := pollAck(t, tl2)
	if len(got) == 0 {
		t.Fatal("replay cap must still deliver the tail of the backlog")
	}
	lineRe := regexp.MustCompile(`^L\d{3}$`)
	for _, l := range got {
		if !lineRe.MatchString(l) {
			t.Fatalf("replayed line %q is not a whole backlog line", l)
		}
	}
	if last := got[len(got)-1]; last != "L099" {
		t.Fatalf("last replayed line=%q, want L099", last)
	}
	if len(got) > 21 {
		t.Fatalf("replayed %d lines, cap should bound it to <=21", len(got))
	}
	st := tl2.Stats()
	if st.ReplayCapped != 1 {
		t.Fatalf("ReplayCapped=%d, want 1", st.ReplayCapped)
	}
	if st.SkippedBytes < 380 {
		t.Fatalf("SkippedBytes=%d, want >=380", st.SkippedBytes)
	}
	if st.BytesRead > 100 {
		t.Fatalf("BytesRead=%d, want <=100", st.BytesRead)
	}
}

func TestMaxLineTruncated(t *testing.T) {
	dir := t.TempDir()
	path, state := filepath.Join(dir, "syslog"), filepath.Join(dir, "state.json")
	tl := seedTailer(t, path, state, func(c *Config) { c.MaxLineBytes = 8 })

	appendTo(t, path, strings.Repeat("x", 20))
	if got := pollAck(t, tl); got != nil {
		t.Fatalf("unterminated line must not emit yet, got %v", got)
	}
	appendTo(t, path, "\n")
	b, err := tl.Poll()
	if err != nil || b == nil {
		t.Fatalf("poll: %v %v", b, err)
	}
	if len(b.Lines) != 1 {
		t.Fatalf("got %d lines, want exactly 1", len(b.Lines))
	}
	if !b.Lines[0].Truncated {
		t.Fatal("over-long line must be marked Truncated")
	}
	if len(b.Lines[0].Text) != 8 {
		t.Fatalf("Text len=%d, want 8", len(b.Lines[0].Text))
	}
	if err := tl.Ack(b); err != nil {
		t.Fatal(err)
	}
}

func TestLineIDStableAcrossRestart(t *testing.T) {
	dir := t.TempDir()
	path, state := filepath.Join(dir, "syslog"), filepath.Join(dir, "state.json")
	tl := seedTailer(t, path, state, nil)

	appendTo(t, path, "x\n")
	b, err := tl.Poll()
	if err != nil || b == nil || len(b.Lines) == 0 {
		t.Fatalf("poll: %v %v", b, err)
	}
	id1 := b.Lines[0].ID()
	_ = tl.Close() // crash before Ack

	tl2 := newTailer(t, state, path, nil)
	b2, err := tl2.Poll()
	if err != nil || b2 == nil || len(b2.Lines) == 0 {
		t.Fatalf("poll after restart: %v %v", b2, err)
	}
	if id2 := b2.Lines[0].ID(); id2 != id1 {
		t.Fatalf("ID changed across restart: %q -> %q", id1, id2)
	}
	if !regexp.MustCompile(`^[0-9a-f]+-[0-9a-f]+-[0-9a-f]+(-[0-9a-f]+)?$`).MatchString(id1) {
		t.Fatalf("ID %q has unexpected shape", id1)
	}
}
