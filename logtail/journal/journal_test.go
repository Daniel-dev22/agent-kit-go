package journal

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"
)

var fixedNow = func() time.Time { return time.UnixMicro(2_000_000_000) }

func newJournal(t *testing.T, dir string, mut func(*Config)) *Journal {
	t.Helper()
	cfg := Config{StatePath: filepath.Join(t.TempDir(), "state.json"), Dirs: []string{dir}, Now: fixedNow}
	if mut != nil {
		mut(&cfg)
	}
	j, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { j.Close() })
	return j
}

func poll(t *testing.T, j *Journal) *Batch {
	t.Helper()
	b, err := j.Poll()
	if err != nil {
		t.Fatalf("poll: %v", err)
	}
	return b
}

func messages(t *testing.T, j *Journal, b *Batch) []string {
	t.Helper()
	if b == nil {
		return nil
	}
	mi, _ := j.FieldIndex("MESSAGE")
	var out []string
	for _, e := range b.Entries {
		out = append(out, string(e.Values[mi]))
	}
	return out
}

func equal(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func TestLayoutsDecodeAndFirstRunStartsAtTail(t *testing.T) {
	for _, tc := range []struct {
		name         string
		compact, zst bool
	}{{"regular", false, false}, {"compact", true, false}, {"compact-zstd", true, true}, {"regular-zstd", false, true}} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			path := filepath.Join(dir, "system.journal")
			s := newJ(tc.compact, tc.zst, 7, 1, 1_000_000)
			s.addRange(1, 5)
			s.write(t, path)
			j := newJournal(t, dir, nil)
			if b := poll(t, j); b != nil {
				t.Fatalf("first run replayed %d entries", len(b.Entries))
			}
			if !j.posSet || j.pos.Seqnum != 5 {
				t.Fatalf("first run cursor = %+v, want seqnum 5", j.pos)
			}
			s.addRange(6, 8)
			s.write(t, path)
			b := poll(t, j)
			if got := messages(t, j, b); !equal(got, []string{"line 6", "line 7", "line 8"}) {
				t.Fatalf("delivered %v", got)
			}
			e := b.Entries[0]
			pi, _ := j.FieldIndex("PRIORITY")
			ci, _ := j.FieldIndex("_COMM")
			if string(e.Values[pi]) != "6" || string(e.Values[ci]) != "sshd" || e.Seqnum != 6 || e.Realtime != 1_005_000 {
				t.Fatalf("entry = %+v", e)
			}
			if e.BootID[:2] != "ab" {
				t.Fatalf("boot id %q", e.BootID)
			}
		})
	}
}

func TestAckPersistsCursorAndRestartResumes(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "system.journal")
	state := filepath.Join(t.TempDir(), "state.json")
	s := newJ(true, false, 1, 1, 1_000_000)
	s.addRange(1, 5)
	s.write(t, path)
	mk := func() *Journal {
		j, err := New(Config{StatePath: state, Dirs: []string{dir}, Now: fixedNow})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { j.Close() })
		return j
	}
	j := mk()
	poll(t, j) // first run: tail
	s.addRange(6, 8)
	s.write(t, path)
	b := poll(t, j)
	if b == nil || len(b.Entries) != 3 {
		t.Fatalf("batch = %+v", b)
	}
	// An unacked batch is redelivered, not re-read.
	if again := poll(t, j); again != b || j.Stats().Redeliveries != 1 {
		t.Fatal("unacked batch not redelivered")
	}
	if err := j.Ack(&Batch{}); !errors.Is(err, ErrStaleBatch) {
		t.Fatalf("stale ack: %v", err)
	}
	// Restart before the ack: the saved cursor is the first-run tail (seqnum 5), so all three return.
	j2 := mk()
	if got := messages(t, j2, poll(t, j2)); len(got) != 3 {
		t.Fatalf("restart before ack delivered %v", got)
	}
	if err := j.Ack(b); err != nil {
		t.Fatal(err)
	}
	s.addRange(9, 10)
	s.write(t, path)
	j3 := mk()
	if got := messages(t, j3, poll(t, j3)); !equal(got, []string{"line 9", "line 10"}) {
		t.Fatalf("restart after ack delivered %v", got)
	}
}

func TestRefusesUnsupportedFlagsLoudlyOnce(t *testing.T) {
	for _, tc := range []struct {
		name string
		flag uint32
	}{{"lz4", incompatLZ4}, {"xz", incompatXZ}, {"unknown", 1 << 6}} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			s := newJ(true, false, 1, 1, 1_000_000)
			s.incompat = tc.flag
			s.addRange(1, 3)
			s.write(t, filepath.Join(dir, "system.journal"))
			j := newJournal(t, dir, nil)
			if _, err := j.Poll(); !errors.Is(err, ErrUnsupported) {
				t.Fatalf("first poll error = %v, want ErrUnsupported", err)
			}
			if _, err := j.Poll(); err != nil {
				t.Fatalf("repeat poll error = %v: the WARN must fire once", err)
			}
			if st := j.Stats(); st.UnsupportedFiles != 1 || st.EntriesEmitted != 0 {
				t.Fatalf("stats = %+v", st)
			}
		})
	}
}

func TestRotationDeliversOldTailThenNewFileWithoutLossOrDuplicates(t *testing.T) {
	dir := t.TempDir()
	active := filepath.Join(dir, "system.journal")
	s := newJ(true, false, 3, 1, 1_000_000)
	s.addRange(1, 4)
	s.write(t, active)
	j := newJournal(t, dir, nil)
	poll(t, j)
	s.addRange(5, 6)
	s.write(t, active)
	if err := os.Rename(active, filepath.Join(dir, "system@abc.journal")); err != nil {
		t.Fatal(err)
	}
	next := newJ(true, false, 3, 7, 1_006_000)
	next.addRange(7, 9)
	next.write(t, active)
	b := poll(t, j)
	if got := messages(t, j, b); !equal(got, []string{"line 5", "line 6", "line 7", "line 8", "line 9"}) {
		t.Fatalf("delivered %v", got)
	}
	if st := j.Stats(); st.Duplicates != 0 || st.Gaps != 0 {
		t.Fatalf("stats = %+v", st)
	}
}

// TestVanishedFileIsDrainedThroughItsOpenFd: a file vacuumed or deleted while
// unread entries remain still holds its data through the open descriptor, so
// the backlog is delivered (not counted lost) and the file is closed once empty.
func TestVanishedFileIsDrainedThroughItsOpenFd(t *testing.T) {
	dir := t.TempDir()
	active := filepath.Join(dir, "system.journal")
	s := newJ(true, false, 3, 1, 1_000_000)
	s.addRange(1, 2)
	s.write(t, active)
	j := newJournal(t, dir, nil)
	poll(t, j)
	s.addRange(3, 9)
	s.write(t, active)
	j.scan() // the file grew; entries 3..9 are visible but unread
	if err := os.Remove(active); err != nil {
		t.Fatal(err)
	}
	j.scan()
	b := poll(t, j)
	if got := messages(t, j, b); !equal(got, []string{"line 3", "line 4", "line 5", "line 6", "line 7", "line 8", "line 9"}) {
		t.Fatalf("delivered %v from the vanished file", got)
	}
	if err := j.Ack(b); err != nil {
		t.Fatal(err)
	}
	if b := poll(t, j); b != nil {
		t.Fatalf("drained file delivered again: %v", messages(t, j, b))
	}
	if st := j.Stats(); st.Gaps != 0 || st.Files != 0 {
		t.Fatalf("gaps = %d files = %d, want 0 and 0 (drained, then closed)", st.Gaps, st.Files)
	}
}

func TestCursorGapAndInvalid(t *testing.T) {
	dir := t.TempDir()
	s := newJ(true, false, 5, 10, 1_000_000)
	s.addRange(10, 14)
	s.write(t, filepath.Join(dir, "system.journal"))
	for _, tc := range []struct {
		name       string
		cur        string
		gaps, inv  uint64
		wantFirst  string
		wantNumber int
	}{
		{"vacuumed", `{"version":1,"set":true,"cursor":{"seqnum_id":"05000000000000000000000000000000","seqnum":3,"realtime_usec":500}}`, 6, 0, "line 10", 5},
		{"other-id", `{"version":1,"set":true,"cursor":{"seqnum_id":"ff000000000000000000000000000000","seqnum":3,"realtime_usec":1002000}}`, 0, 1, "line 13", 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			state := filepath.Join(t.TempDir(), "state.json")
			if err := os.WriteFile(state, []byte(tc.cur), 0o600); err != nil {
				t.Fatal(err)
			}
			j, err := New(Config{StatePath: state, Dirs: []string{dir}, Now: func() time.Time { return time.UnixMicro(1_100_000) }})
			if err != nil {
				t.Fatal(err)
			}
			defer j.Close()
			b, perr := j.Poll()
			// R2-L2: an unmatched cursor loses an unknown number of entries, so the
			// first Poll reports it (ErrCursorInvalid) alongside the batch.
			if (tc.inv > 0) != errors.Is(perr, ErrCursorInvalid) || (tc.inv == 0 && perr != nil) {
				t.Fatalf("poll err = %v, want ErrCursorInvalid=%v", perr, tc.inv > 0)
			}
			got := messages(t, j, b)
			if len(got) != tc.wantNumber || got[0] != tc.wantFirst {
				t.Fatalf("delivered %v", got)
			}
			if st := j.Stats(); st.Gaps != tc.gaps || st.CursorInvalid != tc.inv {
				t.Fatalf("stats = %+v", st)
			}
		})
	}
}

func TestReplayCapsAreCounted(t *testing.T) {
	dir := t.TempDir()
	s := newJ(true, false, 5, 1, 1_000_000)
	s.addRange(1, 50)
	s.write(t, filepath.Join(dir, "system.journal"))
	state := filepath.Join(t.TempDir(), "state.json")
	if err := os.WriteFile(state, []byte(`{"version":1,"set":true,"cursor":{"seqnum_id":"05000000000000000000000000000000","seqnum":0}}`), 0o600); err != nil {
		t.Fatal(err)
	}
	now := func() time.Time { return time.UnixMicro(1_050_000) }
	j, err := New(Config{StatePath: state, Dirs: []string{dir}, ReplayMaxEntries: 10, Now: now})
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()
	got := messages(t, j, poll(t, j))
	if len(got) != 10 || got[0] != "line 41" || j.Stats().SkippedReplay != 40 {
		t.Fatalf("delivered %d first %q skipped %d", len(got), got, j.Stats().SkippedReplay)
	}

	// The age cap: only entries newer than now-ReplayMaxAge are read.
	j2, err := New(Config{StatePath: state, Dirs: []string{dir}, ReplayMaxAge: 20 * time.Millisecond, Now: now})
	if err != nil {
		t.Fatal(err)
	}
	defer j2.Close()
	got = messages(t, j2, poll(t, j2))
	// Entry i has realtime 1_000_000+i*1000 and the cutoff is 1_030_000: only
	// entries strictly newer than it (line 32 onward) are read.
	if len(got) != 19 || got[0] != "line 32" || j2.Stats().SkippedReplay != 31 {
		t.Fatalf("age cap: delivered %d first %q skipped %d", len(got), got, j2.Stats().SkippedReplay)
	}
}

func TestCorruptEntryIsSkippedAndCounted(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "system.journal")
	s := newJ(true, false, 1, 1, 1_000_000)
	s.add("line 1")
	s.write(t, path)
	j := newJournal(t, dir, nil)
	poll(t, j)
	s.add("line 2")
	s.addCorrupt("line 3")
	s.add("line 4")
	s.write(t, path)
	got := messages(t, j, poll(t, j))
	if !equal(got, []string{"line 2", "line 4"}) || j.Stats().CorruptEntries != 1 {
		t.Fatalf("delivered %v stats %+v", got, j.Stats())
	}
}

func TestLongValueIsTruncatedAndCounted(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "system.journal")
	long := make([]byte, 5000)
	for i := range long {
		long[i] = 'x'
	}
	s := newJ(true, false, 1, 1, 1_000_000)
	s.add("a")
	s.write(t, path)
	j := newJournal(t, dir, func(c *Config) { c.MaxValueBytes = 1000 })
	poll(t, j)
	s.add(string(long))
	s.write(t, path)
	b := poll(t, j)
	mi, _ := j.FieldIndex("MESSAGE")
	if b == nil || len(b.Entries) != 1 || len(b.Entries[0].Values[mi]) != 1000 || j.Stats().FieldsTruncated == 0 {
		t.Fatalf("batch %+v stats %+v", b, j.Stats())
	}
}

// TestValueJustOverThePeekIsRead is the regression for the panic a real
// journal exposed: a payload longer than the peek buffer but shorter than its
// capacity once sliced past it (fixed header + payload > cap).
func TestValueJustOverThePeekIsRead(t *testing.T) {
	for _, compact := range []bool{false, true} {
		for _, n := range []int{200, 256, 257, 280, 300, 330, 400, 2000} {
			dir := t.TempDir()
			path := filepath.Join(dir, "system.journal")
			b := make([]byte, n)
			for i := range b {
				b[i] = 'a' + byte(i%26)
			}
			s := newJ(compact, false, 1, 1, 1_000_000)
			s.add("first")
			s.write(t, path)
			j := newJournal(t, dir, nil)
			poll(t, j)
			s.add(string(b))
			s.write(t, path)
			got := messages(t, j, poll(t, j))
			if len(got) != 1 || got[0] != string(b) {
				t.Fatalf("compact=%v len=%d: delivered %q", compact, n, got)
			}
		}
	}
}

// TestPreadsPerEntryAreBounded is the op-count assertion: repeated fields
// (_HOSTNAME, _COMM, ...) are cached by data-object offset, so a steady-state
// entry costs the array item, the entry object and its unique MESSAGE only.
func TestPreadsPerEntryAreBounded(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "system.journal")
	const n = 1000
	s := newJ(true, false, 1, 1, 1_000_000)
	s.add("line 1")
	s.write(t, path)
	j := newJournal(t, dir, nil)
	poll(t, j)
	s.addRange(2, n)
	s.write(t, path)
	before := j.Stats().Preads
	if got := len(poll(t, j).Entries); got != n-1 {
		t.Fatalf("got %d entries", got)
	}
	st := j.Stats()
	if per := float64(st.Preads-before) / float64(n); per > 3.5 {
		t.Fatalf("%.2f preads per entry (want <= 3.5), cache hits %d", per, st.CacheHits)
	}
	if st.CacheHits < uint64(4*(n-2)) {
		t.Fatalf("cache hits %d: repeated fields are being re-read", st.CacheHits)
	}
}
