package storage

import (
	"errors"
	"os"
	"path"
	"testing"
	"time"
)

func skipIfRoot(t *testing.T) {
	t.Helper()
	if os.Geteuid() == 0 {
		t.Skip("permission-bit tests are vacuous as root")
	}
}

// K1: replacing a file without owner rw is refused at open, before any record or part exists.
func TestReplaceRefusesFileWithoutOwnerRW(t *testing.T) {
	skipIfRoot(t)
	for _, m := range []os.FileMode{0o444, 0o440, 0o400, 0o555, 0o200} {
		r, dir := newTestRoot(t)
		if err := os.WriteFile(path.Join(dir, "t.txt"), []byte("OLD"), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.Chmod(path.Join(dir, "t.txt"), m); err != nil {
			t.Fatal(err)
		}
		o := withEnv(t, r, OffsetOptions{ID: "ro", OnConflict: ConflictReplace})
		_, err := OpenOffsetStage(r, "t.txt", 3, o)
		if !errors.Is(err, ErrModeNotCarried) {
			t.Fatalf("mode %o: open = %v, want ErrModeNotCarried", m, err)
		}
		if n, _ := o.Sessions.Count(); n != 0 {
			t.Fatalf("mode %o: a refused open left %d records", m, n)
		}
	}
}

// Negative control: a normal 0644 replace still opens.
func TestReplaceAllowsOwnerRW(t *testing.T) {
	r, dir := newTestRoot(t)
	_ = os.WriteFile(path.Join(dir, "t.txt"), []byte("OLD"), 0o644)
	o := withEnv(t, r, OffsetOptions{ID: "rw", OnConflict: ConflictReplace})
	mustStage(t, r, "t.txt", 3, o)
}

// K2: a legacy record whose part is 0444 (created rw, now unopenable O_RDWR) must still be
// sweepable and abortable; the cap slot must come back.
func plantReadOnlySession(t *testing.T, mode os.FileMode) (*UploadSessions, string, string) {
	t.Helper()
	r, dir := newTestRoot(t)
	s, err := NewUploadSessions(r, testSessionsDir)
	if err != nil {
		t.Fatal(err)
	}
	const id = "aabbccddeeff00112233aabb"
	part := PartPath("t.txt", id)
	if err := os.WriteFile(path.Join(dir, part), nil, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(path.Join(dir, part), mode); err != nil {
		t.Fatal(err)
	}
	rec := UploadSession{ID: id, Target: "t.txt", Size: 3, OnConflict: ConflictReplace, Created: time.Now().UTC().Add(-48 * time.Hour), State: SessionOpen}
	if err := s.Put(rec); err != nil {
		t.Fatal(err)
	}
	old := time.Now().Add(-48 * time.Hour)
	_ = os.Chtimes(path.Join(dir, part), old, old)
	return s, id, path.Join(dir, part)
}

func TestSweepRemovesReadOnlyPart(t *testing.T) {
	skipIfRoot(t)
	for _, m := range []os.FileMode{0o444, 0o440, 0o400} {
		s, _, partAbs := plantReadOnlySession(t, m)
		n, err := s.Sweep(24*time.Hour, time.Now())
		if err != nil || n != 1 {
			t.Fatalf("mode %o: sweep = %d, %v; want 1, nil", m, n, err)
		}
		if _, serr := os.Lstat(partAbs); !errors.Is(serr, os.ErrNotExist) {
			t.Fatalf("mode %o: part survived the sweep", m)
		}
		if c, _ := s.Count(); c != 0 {
			t.Fatalf("mode %o: Count = %d after sweep", m, c)
		}
	}
}

func TestAbortSessionRemovesReadOnlyPartAndRecord(t *testing.T) {
	skipIfRoot(t)
	s, id, partAbs := plantReadOnlySession(t, 0o444)
	if _, _, err := s.AbortSession(id); err != nil {
		t.Fatalf("AbortSession = %v", err)
	}
	if _, serr := os.Lstat(partAbs); !errors.Is(serr, os.ErrNotExist) {
		t.Fatal("part survived abort")
	}
	if _, gerr := s.Get(id); !errors.Is(gerr, ErrSessionNotFound) {
		t.Fatalf("record survived abort: %v", gerr)
	}
	if _, _, err := s.AbortSession(id); !errors.Is(err, ErrSessionNotFound) {
		t.Fatalf("second abort = %v, want ErrSessionNotFound", err)
	}
}

// Abort must still respect a live writer (busy), through the read-lock fallback too.
func TestAbortSessionBusyWhileWriterHoldsPart(t *testing.T) {
	r, _ := newTestRoot(t)
	o := withEnv(t, r, OffsetOptions{ID: "bb", OnConflict: ConflictRename})
	st := mustStage(t, r, "t.txt", 3, o)
	release, err := st.lockPart()
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	if _, _, err := o.Sessions.AbortSession("bb"); !errors.Is(err, ErrUploadBusy) {
		t.Fatalf("AbortSession with a live writer = %v, want ErrUploadBusy", err)
	}
	if _, gerr := o.Sessions.Get("bb"); gerr != nil {
		t.Fatalf("busy abort removed the record: %v", gerr)
	}
}
