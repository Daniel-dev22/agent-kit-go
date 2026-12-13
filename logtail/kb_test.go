package logtail

import (
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

func mustRename(t *testing.T, from, to string) {
	t.Helper()
	if err := os.Rename(from, to); err != nil {
		t.Fatal(err)
	}
}

// R2-M5: two rotations while a batch is outstanding. Poll must keep watching the
// path, so the intermediate file is opened and read, with no gap.
func TestTwoRotationsWhileOutstandingLoseNothing(t *testing.T) {
	dir := t.TempDir()
	path, state := filepath.Join(dir, "syslog"), filepath.Join(dir, "state.json")
	tl := seedTailer(t, path, state, func(c *Config) { c.RotatedSuffixes = []string{".1", ".2"} })

	appendTo(t, path, "a1\n")
	b, err := tl.Poll()
	if err != nil || b == nil {
		t.Fatalf("poll: %v %v", b, err)
	}
	// Outstanding (consumer down). First rotation, observed by a redelivery Poll.
	mustRename(t, path, path+".1")
	appendTo(t, path, "b1\n")
	if _, err := tl.Poll(); err != nil {
		t.Fatal(err)
	}
	// Second rotation.
	mustRename(t, path+".1", path+".2")
	mustRename(t, path, path+".1")
	appendTo(t, path, "c1\n")
	if _, err := tl.Poll(); err != nil {
		t.Fatal(err)
	}
	if err := tl.Ack(b); err != nil {
		t.Fatal(err)
	}
	if got := pollAck(t, tl); !equal(got, []string{"b1", "c1"}) {
		t.Fatalf("after outage: got %v, want [b1 c1]", got)
	}
	if n := tl.Stats().RotationGaps; n != 0 {
		t.Fatalf("RotationGaps=%d, want 0", n)
	}
}

// R2-M5: when both rotations pass between two observations the intermediate file
// cannot be opened, and that is counted rather than silent.
func TestUnobservedDoubleRotationCountsGap(t *testing.T) {
	dir := t.TempDir()
	path, state := filepath.Join(dir, "syslog"), filepath.Join(dir, "state.json")
	tl := seedTailer(t, path, state, func(c *Config) { c.RotatedSuffixes = []string{".1", ".2"} })

	appendTo(t, path, "a1\n")
	mustRename(t, path, path+".1")
	appendTo(t, path, "b1\n")
	mustRename(t, path+".1", path+".2")
	mustRename(t, path, path+".1")
	appendTo(t, path, "c1\n")
	if got := pollAck(t, tl); !equal(got, []string{"a1", "c1"}) {
		t.Fatalf("got %v, want [a1 c1] (b1 was never observable)", got)
	}
	if n := tl.Stats().RotationGaps; n != 1 {
		t.Fatalf("RotationGaps=%d, want 1", n)
	}
}

// R2-L6: a short read must fingerprint the file's bytes ending at readOff, not
// just the chunk, so a truncate-and-regrow that reproduces the chunk is caught.
func TestShortReadFingerprintCatchesRegrow(t *testing.T) {
	dir := t.TempDir()
	path, state := filepath.Join(dir, "syslog"), filepath.Join(dir, "state.json")
	tl := seedTailer(t, path, state, nil)

	appendTo(t, path, strings.Repeat("aaaaaaaaa\n", 10))
	pollAck(t, tl)
	appendTo(t, path, "x\n") // short read: chunk is 2 bytes
	if got := pollAck(t, tl); !equal(got, []string{"x"}) {
		t.Fatalf("got %v", got)
	}
	// Truncate and regrow past readOff (107 = seed 5 + 100 + 2) with the same
	// two bytes ending at readOff, so a chunk-only fingerprint would match.
	if err := os.WriteFile(path, []byte("seed\n"+strings.Repeat("bbbbbbbbb\n", 10)+"x\nnew1\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	got := pollAck(t, tl)
	if len(got) == 0 || got[0] != "seed" {
		t.Fatalf("regrown file must be re-read from 0, got %v", got)
	}
	if n := tl.Stats().RotationGaps; n != 1 {
		t.Fatalf("RotationGaps=%d, want 1", n)
	}
}

// R2-L7: restart with three files unread (A rotated twice, B, live C). Every one
// is read, each located by inode, with no gap.
func restartThreeFiles(t *testing.T, suffixes []string) (*Tailer, string) {
	t.Helper()
	dir := t.TempDir()
	path, state := filepath.Join(dir, "syslog"), filepath.Join(dir, "state.json")
	tl := seedTailer(t, path, state, func(c *Config) { c.MaxReadBytes = 3 })

	appendTo(t, path, "a1\na2\na3\n")
	mustRename(t, path, path+".1")
	appendTo(t, path, "b1\n")
	if got := pollAck(t, tl); !equal(got, []string{"a1"}) {
		t.Fatalf("got %v", got)
	}
	mustRename(t, path+".1", path+".2")
	mustRename(t, path, path+".1")
	appendTo(t, path, "c1\n")
	if got := pollAck(t, tl); !equal(got, []string{"a2"}) {
		t.Fatalf("got %v", got)
	}
	_ = tl.Close()
	return newTailer(t, state, path, func(c *Config) { c.RotatedSuffixes = suffixes }), state
}

func TestRestartReadsEveryQueuedFile(t *testing.T) {
	tl, _ := restartThreeFiles(t, []string{".1", ".2"})
	if got := pollAck(t, tl); !equal(got, []string{"a3", "b1", "c1"}) {
		t.Fatalf("got %v, want [a3 b1 c1]", got)
	}
	if n := tl.Stats().RotationGaps; n != 0 {
		t.Fatalf("RotationGaps=%d, want 0", n)
	}
}

// With only ".1" configured the cursor's own file is out of reach: one counted
// gap, but the queued file B is still read (it used to be skipped entirely).
func TestRestartQueuedFileReadWhenCursorFileUnreachable(t *testing.T) {
	tl, _ := restartThreeFiles(t, nil)
	if got := pollAck(t, tl); !equal(got, []string{"b1", "c1"}) {
		t.Fatalf("got %v, want [b1 c1]", got)
	}
	if n := tl.Stats().RotationGaps; n != 1 {
		t.Fatalf("RotationGaps=%d, want 1", n)
	}
}

// R2-L7: same inode, same size, different bytes is a replaced file, not a shrink.
func TestSameInodeDifferentTailIsGapNotTruncation(t *testing.T) {
	dir := t.TempDir()
	path, state := filepath.Join(dir, "syslog"), filepath.Join(dir, "state.json")
	tl := seedTailer(t, path, state, nil)
	appendTo(t, path, "aaaa\nbbbb\n")
	pollAck(t, tl)
	_ = tl.Close()

	if err := os.WriteFile(path, []byte("cccc\ndddd\neeeee\nf\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	tl2 := newTailer(t, state, path, nil)
	if got := pollAck(t, tl2); len(got) == 0 || got[0] != "cccc" {
		t.Fatalf("got %v, want a re-read from 0", got)
	}
	s := tl2.Stats()
	if s.Truncations != 0 || s.RotationGaps != 1 {
		t.Fatalf("Truncations=%d RotationGaps=%d, want 0 and 1", s.Truncations, s.RotationGaps)
	}
}

// R2-L8: the generation keeps IDs apart when dev/inode/offset repeat.
func TestLineIDIncludesGeneration(t *testing.T) {
	a := Line{Dev: 1, Inode: 2, Offset: 3, Gen: 5}
	b := Line{Dev: 1, Inode: 2, Offset: 3, Gen: 6}
	if a.ID() == b.ID() {
		t.Fatalf("IDs repeat across generations: %q", a.ID())
	}
	if got := (Line{Dev: 1, Inode: 2, Offset: 3}).ID(); got != "1-2-3" {
		t.Fatalf("generation-less ID changed format: %q", got)
	}
}

func TestEachNewFileGetsNewGeneration(t *testing.T) {
	dir := t.TempDir()
	path, state := filepath.Join(dir, "syslog"), filepath.Join(dir, "state.json")
	tl := seedTailer(t, path, state, nil)
	appendTo(t, path, "a\n")
	b1, _ := tl.Poll()
	if b1 == nil {
		t.Fatal("no batch")
	}
	g1 := b1.Lines[0].Gen
	if err := tl.Ack(b1); err != nil {
		t.Fatal(err)
	}
	// Delete and recreate: a filesystem may hand the inode number back.
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	appendTo(t, path, "b\n")
	b2, _ := tl.Poll()
	for b2 == nil {
		b2, _ = tl.Poll()
	}
	g2 := b2.Lines[len(b2.Lines)-1].Gen
	if g1 == 0 || g2 <= g1 {
		t.Fatalf("generations %d then %d, want 0 < first < second", g1, g2)
	}
	if b1.Lines[0].ID() == b2.Lines[len(b2.Lines)-1].ID() {
		t.Fatal("IDs repeat across files")
	}
}

// State written before generations existed still loads, and its file keeps its
// generation-less IDs.
func TestOldStateWithoutGenerationLoads(t *testing.T) {
	dir := t.TempDir()
	path, state := filepath.Join(dir, "syslog"), filepath.Join(dir, "state.json")
	tl := seedTailer(t, path, state, nil)
	appendTo(t, path, "a\n")
	pollAck(t, tl)
	_ = tl.Close()

	raw, err := os.ReadFile(state)
	if err != nil {
		t.Fatal(err)
	}
	old := regexp.MustCompile(`,"gen":\d+`).ReplaceAll(raw, nil)
	if err := os.WriteFile(state, old, 0o644); err != nil {
		t.Fatal(err)
	}
	appendTo(t, path, "b\n")
	tl2 := newTailer(t, state, path, nil)
	b, err := tl2.Poll()
	if err != nil || b == nil || len(b.Lines) != 1 || string(b.Lines[0].Text) != "b" {
		t.Fatalf("poll: %v %v", b, err)
	}
	if b.Lines[0].Gen != 0 || strings.Count(b.Lines[0].ID(), "-") != 2 {
		t.Fatalf("old-state file must keep gen-less IDs, got %q", b.Lines[0].ID())
	}
}
