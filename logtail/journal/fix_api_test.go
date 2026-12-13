package journal

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// H2: one Poll examines at most MaxAttempts entries even when none is returned
// (a damaged file with an inflated item count), and later Polls keep going.
func TestAttemptBudgetBoundsOnePoll(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "system.journal")
	s := newJ(true, false, 1, 1, 1_000_000)
	s.addRange(1, 3)
	s.write(t, path)
	j := newJournal(t, dir, func(c *Config) { c.MaxEntries = 10; c.MaxAttempts = 1000 })
	poll(t, j)
	const items = 100_000
	patchFile(t, path, func(b []byte) []byte {
		a := chainOffsets(b)
		last := a[len(a)-1]
		off := uint64(len(b))
		hdr := make([]byte, 24+4*items) // an array of zero items: every entry is "no object"
		hdr[0] = objEntryArray
		put64(hdr, 8, uint64(len(hdr)))
		b = append(b, hdr...)
		put64(b, last+16, off)
		put64(b, hdrNEntries, 6+items)
		return b
	})
	if b, err := j.Poll(); b != nil || err != nil {
		t.Fatalf("poll = %v, %v", b, err)
	}
	if got := j.Stats().CorruptEntries; got > 1000 || got == 0 {
		t.Fatalf("first poll examined %d corrupt entries, want 1..1000", got)
	}
	if _, err := j.Poll(); err != nil {
		t.Fatal(err)
	}
	if got := j.Stats().CorruptEntries; got < 1500 || got > 2000 {
		t.Fatalf("second poll did not continue: %d", got)
	}
}

// M5: a batch stops at the byte cap but always holds at least one entry.
func TestBatchByteCap(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "system.journal")
	s := newJ(true, false, 1, 1, 1_000_000)
	s.add("first")
	s.write(t, path)
	j := newJournal(t, dir, func(c *Config) { c.MaxBatchBytes = 10_000; c.Fields = []string{"MESSAGE"} })
	poll(t, j)
	msg := strings.Repeat("x", 1000)
	for i := 0; i < 50; i++ {
		s.add(msg)
	}
	s.write(t, path)
	total := 0
	for {
		b := poll(t, j)
		if b == nil {
			break
		}
		if len(b.Entries) < 1 || len(b.Entries) > 10 {
			t.Fatalf("batch of %d entries, want 1..10", len(b.Entries))
		}
		total += len(b.Entries)
		if err := j.Ack(b); err != nil {
			t.Fatal(err)
		}
	}
	if total != 50 {
		t.Fatalf("delivered %d, want 50", total)
	}
}

// L2: matching files beyond the 256-file limit are counted.
func TestFilesBeyondTheLimitAreCounted(t *testing.T) {
	dir := t.TempDir()
	s := newJ(true, false, 1, 1, 1_000_000)
	s.addRange(1, 2)
	s.write(t, filepath.Join(dir, "system.journal"))
	raw, err := os.ReadFile(filepath.Join(dir, "system.journal"))
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < maxFiles+1; i++ {
		if err := os.WriteFile(filepath.Join(dir, fmt.Sprintf("system@%04d.journal", i)), raw, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	j := newJournal(t, dir, nil)
	poll(t, j)
	if st := j.Stats(); st.Files != maxFiles || st.FilesIgnored != 2 {
		t.Fatalf("files %d ignored %d, want %d and 2", st.Files, st.FilesIgnored, maxFiles)
	}
}

// Restart litmus: an unreadable cursor file is reported loudly, once.
func TestStateResetIsReportedOnce(t *testing.T) {
	dir := t.TempDir()
	s := newJ(true, false, 1, 1, 1_000_000)
	s.addRange(1, 2)
	s.write(t, filepath.Join(dir, "system.journal"))
	state := filepath.Join(t.TempDir(), "state.json")
	if err := os.WriteFile(state, []byte("{not json"), 0o600); err != nil {
		t.Fatal(err)
	}
	j, err := New(Config{StatePath: state, Dirs: []string{dir}, Now: fixedNow})
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()
	if _, err := j.Poll(); !errors.Is(err, ErrStateReset) {
		t.Fatalf("first poll err = %v, want ErrStateReset", err)
	}
	if _, err := j.Poll(); err != nil {
		t.Fatalf("second poll err = %v", err)
	}
	if j.Stats().StateResets != 1 {
		t.Fatalf("stats = %+v", j.Stats())
	}
}
