package journal

import (
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"
)

// Regression tests for the review findings. Each one fails on the code before
// the fix; the finding id is in the test name or comment.

func put64(b []byte, off, v uint64)     { binary.LittleEndian.PutUint64(b[off:], v) }
func get64(b []byte, off uint64) uint64 { return binary.LittleEndian.Uint64(b[off:]) }

// chainOffsets walks the entry-array chain of an image.
func chainOffsets(b []byte) []uint64 {
	var out []uint64
	for off := get64(b, 176); off != 0 && len(out) < 64; off = get64(b, off+16) {
		out = append(out, off)
	}
	return out
}

// patchFile rewrites path in place (same inode and size unless fn resizes).
func patchFile(t *testing.T, path string, fn func(b []byte) []byte) {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, fn(b), 0o600); err != nil {
		t.Fatal(err)
	}
}

const (
	hdrNEntries = 152
	hdrArrayOff = 176
)

// H1: the entry-array chain must move forward and stay inside the file; a
// crafted or bit-flipped chain is ErrCorrupt, never an unbounded loop.
func TestEntryArrayChainMustAdvanceInsideTheFile(t *testing.T) {
	wanted := map[string]int{"MESSAGE": 0}
	rows := []struct {
		name string
		mut  func(b []byte, a []uint64)
	}{
		{"cycle-to-first", func(b []byte, a []uint64) { put64(b, a[1]+16, a[0]) }},
		{"self", func(b []byte, a []uint64) { put64(b, a[1]+16, a[1]) }},
		{"oversized-wraps", func(b []byte, a []uint64) { put64(b, a[1]+8, 0xFFFFFFFFFFFFFFF8) }},
		{"past-eof", func(b []byte, a []uint64) { put64(b, a[1]+8, 24+4*100_000) }},
	}
	for _, tc := range rows {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "system.journal")
			s := newJ(true, false, 1, 1, 1_000_000)
			s.addRange(1, 5)
			s.write(t, path)
			patchFile(t, path, func(b []byte) []byte {
				put64(b, hdrNEntries, 1<<20)
				tc.mut(b, chainOffsets(b))
				return b
			})
			f, err := openFile(path, wanted, 1024, &Stats{})
			if f != nil {
				defer f.close()
				t.Fatalf("crafted chain accepted: %d arrays, visible %d", len(f.arrays), f.visible())
			}
			if !errors.Is(err, ErrCorrupt) {
				t.Fatalf("err = %v, want ErrCorrupt", err)
			}
		})
	}
	t.Run("refresh-of-an-open-file", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "system.journal")
		s := newJ(true, false, 1, 1, 1_000_000)
		s.addRange(1, 3)
		s.write(t, path)
		f, err := openFile(path, wanted, 1024, &Stats{})
		if err != nil {
			t.Fatal(err)
		}
		defer f.close()
		before := len(f.arrays)
		patchFile(t, path, func(b []byte) []byte {
			a := chainOffsets(b)
			put64(b, hdrNEntries, 1<<20)
			put64(b, a[len(a)-1]+16, a[0])
			return b
		})
		if err := f.refresh(); !errors.Is(err, ErrCorrupt) || len(f.arrays) != before {
			t.Fatalf("refresh err = %v, arrays %d -> %d", err, before, len(f.arrays))
		}
	})
}

// A data object whose size would wrap off+size is corrupt, not a valid field.
func TestOversizedDataObjectIsCorrupt(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "system.journal")
	s := newJ(true, false, 1, 1, 1_000_000)
	s.add("line 1")
	s.write(t, path)
	j := newJournal(t, dir, func(c *Config) { c.MaxValueBytes = 100 })
	poll(t, j)
	s.add("line 2")
	s.buf = append(s.buf, make([]byte, 1024)...)
	put64(s.buf, s.data["MESSAGE=line 2"]+8, 0xFFFFFFFFFFFFFFF8)
	s.write(t, path)
	b := poll(t, j)
	mi, _ := j.FieldIndex("MESSAGE")
	if b == nil || len(b.Entries) != 1 || b.Entries[0].Values[mi] != nil || j.Stats().FieldErrors != 1 {
		t.Fatalf("batch %+v stats %+v", b, j.Stats())
	}
}

// M1: one data object with a bogus XZ/LZ4 flag costs that entry (a counted
// Gap), not the rest of the file, and the file is not marked unsupported.
func TestOneUnsupportedObjectDoesNotSkipTheRestOfTheFile(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "system.journal")
	s := newJ(true, false, 1, 1, 1_000_000)
	s.add("line 1")
	s.write(t, path)
	j := newJournal(t, dir, nil)
	poll(t, j)
	s.addRange(2, 6)
	s.buf[s.data["MESSAGE=line 4"]+1] = objFlagXZ
	s.write(t, path)
	b, err := j.Poll()
	if !errors.Is(err, ErrUnsupported) {
		t.Fatalf("first poll err = %v, want ErrUnsupported", err)
	}
	if got := messages(t, j, b); !equal(got, []string{"line 2", "line 3", "line 5", "line 6"}) {
		t.Fatalf("delivered %v", got)
	}
	if st := j.Stats(); st.Gaps != 1 || st.UnsupportedFiles != 0 || st.CorruptFiles != 0 {
		t.Fatalf("stats = %+v", st)
	}
	if err := j.Ack(b); err != nil {
		t.Fatal(err)
	}
	s.addRange(7, 9)
	s.buf[s.data["MESSAGE=line 8"]+1] = objFlagLZ4
	s.write(t, path)
	b, err = j.Poll()
	if err != nil {
		t.Fatalf("second bad object reported again: %v (the error is once per file)", err)
	}
	if got := messages(t, j, b); !equal(got, []string{"line 7", "line 9"}) || j.Stats().Gaps != 2 {
		t.Fatalf("delivered %v stats %+v", got, j.Stats())
	}
}

// M2: an unreadable probe entry in the resume binary search must not drop the
// unread entries of the file; they are delivered and the bad one is counted.
func TestUnreadableResumeProbeDoesNotDropTheFile(t *testing.T) {
	dir := t.TempDir()
	s := newJ(true, false, 5, 1, 1_000_000)
	for i := 1; i <= 20; i++ {
		if i == 11 { // index 10: the first probe of a 20-entry search
			s.addCorrupt("line 11")
		} else {
			s.add(fmt.Sprintf("line %d", i))
		}
	}
	s.write(t, filepath.Join(dir, "system.journal"))
	state := filepath.Join(t.TempDir(), "state.json")
	cur := `{"version":1,"set":true,"cursor":{"seqnum_id":"05000000000000000000000000000000","seqnum":4}}`
	if err := os.WriteFile(state, []byte(cur), 0o600); err != nil {
		t.Fatal(err)
	}
	j, err := New(Config{StatePath: state, Dirs: []string{dir}, Now: fixedNow})
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()
	got := messages(t, j, poll(t, j))
	if len(got) != 15 || got[0] != "line 5" || got[len(got)-1] != "line 20" {
		t.Fatalf("delivered %d: %v", len(got), got)
	}
	if st := j.Stats(); st.CorruptEntries != 1 || st.CorruptFiles != 0 {
		t.Fatalf("stats = %+v", st)
	}
}

// M3: a file removed while unread entries remain is drained through its open
// descriptor (TestVanishedFileIsDrainedThroughItsOpenFd); a new file reusing the
// name is read as a new file alongside it.
func TestVanishedFileAndItsReplacementAreBothRead(t *testing.T) {
	dir := t.TempDir()
	active := filepath.Join(dir, "system.journal")
	s := newJ(true, false, 3, 1, 1_000_000)
	s.addRange(1, 2)
	s.write(t, active)
	j := newJournal(t, dir, nil)
	poll(t, j)
	s.addRange(3, 5)
	s.write(t, active)
	j.scan()
	if err := os.Remove(active); err != nil {
		t.Fatal(err)
	}
	next := newJ(true, false, 3, 6, 1_005_000)
	next.addRange(6, 7)
	next.write(t, active)
	b := poll(t, j)
	if got := messages(t, j, b); !equal(got, []string{"line 3", "line 4", "line 5", "line 6", "line 7"}) {
		t.Fatalf("delivered %v", got)
	}
	if st := j.Stats(); st.Gaps != 0 || st.Duplicates != 0 {
		t.Fatalf("stats = %+v", st)
	}
}

// M4: the unknown-flag refusal names the flag even when the layout it changes
// would make the rest of the header unparseable.
func TestUnknownFlagWithBrokenLayoutIsRefusedAsUnsupported(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "system.journal")
	s := newJ(true, false, 1, 1, 1_000_000)
	s.incompat = 1 << 6
	s.addRange(1, 3)
	s.write(t, path)
	patchFile(t, path, func(b []byte) []byte { put64(b, hdrArrayOff, 3); return b })
	j := newJournal(t, dir, nil)
	_, err := j.Poll()
	if !errors.Is(err, ErrUnsupported) || !strings.Contains(err.Error(), "unknown(0x40)") {
		t.Fatalf("err = %v, want ErrUnsupported naming unknown(0x40)", err)
	}
}

// M4: an unsupported file that keeps growing (fallocate steps) is reported once.
func TestRefusalIsReportedOnceAcrossGrowth(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "system.journal")
	s := newJ(true, false, 1, 1, 1_000_000)
	s.incompat = incompatLZ4
	s.addRange(1, 3)
	s.write(t, path)
	j := newJournal(t, dir, nil)
	if _, err := j.Poll(); !errors.Is(err, ErrUnsupported) {
		t.Fatalf("first poll err = %v", err)
	}
	for i := 4; i <= 12; i += 4 {
		s.addRange(i, i+3)
		s.write(t, path)
		if _, err := j.Poll(); err != nil {
			t.Fatalf("poll after growth to %d: %v (refusal must be reported once)", i+3, err)
		}
	}
	if st := j.Stats(); st.UnsupportedFiles != 1 || st.CorruptFiles != 0 {
		t.Fatalf("stats = %+v", st)
	}
}

// M4: a persistent refresh error on an online file is reported on the state
// change, not on every Poll.
func TestCorruptChainErrorIsEdgeTriggered(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "system.journal")
	s := newJ(true, false, 1, 1, 1_000_000)
	s.state = stateOnline
	s.addRange(1, 3)
	s.write(t, path)
	j := newJournal(t, dir, nil)
	poll(t, j)
	patchFile(t, path, func(b []byte) []byte {
		a := chainOffsets(b)
		put64(b, hdrNEntries, 1<<20)
		put64(b, a[len(a)-1]+16, a[0])
		return b
	})
	if _, err := j.Poll(); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("first poll err = %v, want ErrCorrupt", err)
	}
	for i := 0; i < 3; i++ {
		if _, err := j.Poll(); err != nil {
			t.Fatalf("poll %d repeated the error: %v", i+2, err)
		}
	}
	if st := j.Stats(); st.CorruptFiles != 1 {
		t.Fatalf("CorruptFiles = %d, want 1", st.CorruptFiles)
	}
}

// L3: a refused file replaced in place (same inode, same size) with a different
// header (file_id) is re-evaluated, not skipped until it grows.
func TestRefusedFileReplacedWithSameSizeIsReopened(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "system.journal")
	s := newJ(true, false, 1, 1, 1_000_000)
	s.incompat = incompatLZ4
	s.addRange(1, 3)
	s.write(t, path)
	j := newJournal(t, dir, nil)
	if _, err := j.Poll(); !errors.Is(err, ErrUnsupported) {
		t.Fatalf("first poll err = %v", err)
	}
	patchFile(t, path, func(b []byte) []byte {
		binary.LittleEndian.PutUint32(b[12:], incompatKeyed|incompatCompact)
		b[24] = 0xEE // new file_id
		return b
	})
	if _, err := j.Poll(); err != nil {
		t.Fatalf("poll after replacement: %v", err)
	}
	if st := j.Stats(); st.Files != 1 || st.UnsupportedFiles != 0 {
		t.Fatalf("stats = %+v", st)
	}
}

// L1: a steady-state entry must not cost per-entry allocations beyond its value
// bytes (the Values slice, both id strings and the compressed-payload buffer
// were allocated per entry; before the fix this was ~3 per entry).
func TestAllocationsPerEntryAreBounded(t *testing.T) {
	for _, zst := range []bool{false, true} {
		t.Run(fmt.Sprintf("zstd=%v", zst), func(t *testing.T) {
			dir := t.TempDir()
			path := filepath.Join(dir, "system.journal")
			const n = 4000
			s := newJ(true, zst, 5, 1, 1_000_000)
			s.add("line 1")
			s.write(t, path)
			j := newJournal(t, dir, func(c *Config) { c.Fields = []string{"MESSAGE"}; c.MaxEntries = n })
			poll(t, j)
			for i := 2; i <= n; i++ {
				s.add(fmt.Sprintf("line %d", i))
			}
			s.write(t, path)
			var m0, m1 runtime.MemStats
			runtime.ReadMemStats(&m0)
			b := poll(t, j)
			runtime.ReadMemStats(&m1)
			if b == nil || len(b.Entries) != n-1 {
				t.Fatalf("batch %v", b)
			}
			if per := float64(m1.Mallocs-m0.Mallocs) / float64(n-1); per > 1.5 { // ~0.1 normally, ~1 under -race instrumentation; was 3.0
				t.Fatalf("%.2f allocations per entry, want <= 1.5", per)
			}
		})
	}
}

// L2: firstAfter on realtime (the age cutoff and the other-sequence-id resume)
// is only a heuristic when the wall clock stepped backwards inside a file: it
// may land at the wrong index, but every entry is either delivered or counted in
// SkippedReplay, never silently lost. Resume within one sequence id uses the
// monotonic seqnum and is exact.
func TestBackwardClockStepKeepsReplayAccounting(t *testing.T) {
	dir := t.TempDir()
	s := newJ(true, false, 5, 1, 1_000_000)
	s.rtBack = func(n int) uint64 {
		if n >= 50 {
			return 60_000 // the clock stepped back 60 ms after entry 49
		}
		return 0
	}
	s.addRange(1, 100)
	s.write(t, filepath.Join(dir, "system.journal"))
	state := filepath.Join(t.TempDir(), "state.json")
	cur := `{"version":1,"set":true,"cursor":{"seqnum_id":"05000000000000000000000000000000","seqnum":0}}`
	if err := os.WriteFile(state, []byte(cur), 0o600); err != nil {
		t.Fatal(err)
	}
	now := func() time.Time { return time.UnixMicro(1_100_000) }
	j, err := New(Config{StatePath: state, Dirs: []string{dir}, ReplayMaxAge: 70 * time.Millisecond, Now: now})
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()
	got := messages(t, j, poll(t, j))
	if uint64(len(got))+j.Stats().SkippedReplay != 100 {
		t.Fatalf("delivered %d + skipped %d != 100", len(got), j.Stats().SkippedReplay)
	}
	for i := 1; i < len(got); i++ {
		var a, b int
		fmt.Sscanf(got[i-1], "line %d", &a)
		fmt.Sscanf(got[i], "line %d", &b)
		if b != a+1 {
			t.Fatalf("delivery is not contiguous at %q -> %q", got[i-1], got[i])
		}
	}
}
