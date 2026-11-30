package storage

import (
	"errors"
	"io/fs"
	"os"
	"path"
	"testing"
)

// Replaced and TrashID are durable: a retried Finish after a lost response must repeat what
// the first one did, or a router deriving its audit from the answer records an edit as an upload.
func TestOffsetStageRecordsReplacedAndSurvivesRetry(t *testing.T) {
	r, dir := newTestRoot(t)
	_ = os.WriteFile(path.Join(dir, "t.txt"), []byte("OLD"), 0o644)
	o := withEnv(t, r, OffsetOptions{ID: "rr", OnConflict: ConflictReplace})
	st := mustStage(t, r, "t.txt", 3, o)
	putAll(t, st, "NEW")
	if _, err := st.Finish(); err != nil {
		t.Fatal(err)
	}
	rec := st.Session()
	list, _ := st.grave.List()
	if !rec.Replaced || len(list) != 1 || rec.TrashID != list[0].ID {
		t.Fatalf("record replaced=%v trash=%q, graveyard=%+v", rec.Replaced, rec.TrashID, list)
	}
	_, err := OpenOffsetStage(r, "t.txt", 3, o)
	var done *SessionDoneError
	if !errors.As(err, &done) || !done.Session.Replaced || done.Session.TrashID != rec.TrashID || done.Final != "t.txt" {
		t.Fatalf("retry = %v (%+v), want SessionDoneError repeating replaced and trash id", err, done)
	}
}

// A fresh target is not a replace: the flag stays false (negative control for the test above).
func TestOffsetStageFreshTargetIsNotReplaced(t *testing.T) {
	r, _ := newTestRoot(t)
	st := mustStage(t, r, "n.txt", 3, OffsetOptions{ID: "nf", OnConflict: ConflictReplace})
	putAll(t, st, "NEW")
	if _, err := st.Finish(); err != nil {
		t.Fatal(err)
	}
	if rec := st.Session(); rec.Replaced || rec.TrashID != "" {
		t.Fatalf("record = %+v, want not replaced", rec)
	}
}

// The precondition runs under the part lock before anything is swapped: a refusal leaves the
// target, the graveyard and the open session exactly as they were, and the same session can
// finish once the precondition holds.
func TestOffsetStagePreconditionRefusalChangesNothing(t *testing.T) {
	r, dir := newTestRoot(t)
	_ = os.WriteFile(path.Join(dir, "t.txt"), []byte("OLD"), 0o644)
	errNo := errors.New("precondition failed")
	allow := false
	var seenExisting bool
	o := withEnv(t, r, OffsetOptions{ID: "pc", OnConflict: ConflictReplace, Precondition: func(ex fs.FileInfo) error {
		seenExisting = ex != nil
		if !allow {
			return errNo
		}
		return nil
	}})
	st := mustStage(t, r, "t.txt", 3, o)
	putAll(t, st, "NEW")
	if _, err := st.Finish(); !errors.Is(err, errNo) {
		t.Fatalf("Finish = %v, want the precondition error", err)
	}
	if !seenExisting {
		t.Fatal("precondition did not see the existing file")
	}
	if b, _ := os.ReadFile(path.Join(dir, "t.txt")); string(b) != "OLD" {
		t.Fatalf("target = %q, want OLD untouched", b)
	}
	if list, _ := st.grave.List(); len(list) != 0 {
		t.Fatalf("graveyard = %+v, want empty", list)
	}
	if rec, _ := o.Sessions.Get("pc"); rec.State != SessionOpen || rec.Replaced {
		t.Fatalf("record = %+v, want open and not replaced", rec)
	}
	allow = true
	if _, err := st.Finish(); err != nil {
		t.Fatalf("Finish after the precondition holds: %v", err)
	}
	if b, _ := os.ReadFile(path.Join(dir, "t.txt")); string(b) != "NEW" {
		t.Fatalf("target = %q, want NEW", b)
	}
}

// A foreign (symlinked) graveyard is refused BEFORE the swap: the target keeps its inode and
// content, the part is still there, the session is still open, and a retry repeats the refusal
// without ever having published.
func TestOffsetStageReplaceRefusesUnsafeGraveyardBeforeSwap(t *testing.T) {
	r, dir := newTestRoot(t)
	tgt := path.Join(dir, "t.txt")
	_ = os.WriteFile(tgt, []byte("OLD"), 0o644)
	o := withEnv(t, r, OffsetOptions{ID: "gy", OnConflict: ConflictReplace})
	st := mustStage(t, r, "t.txt", 3, o)
	putAll(t, st, "NEW")
	if err := os.Symlink(t.TempDir(), path.Join(dir, DefaultRootGraveyardDir)); err != nil {
		t.Fatal(err)
	}
	before, _ := os.Lstat(tgt)
	bdev, bino := devIno(before)
	for i := 0; i < 2; i++ {
		if _, err := st.Finish(); !errors.Is(err, ErrForeignGraveyard) {
			t.Fatalf("Finish #%d = %v, want ErrForeignGraveyard", i, err)
		}
		if b, _ := os.ReadFile(tgt); string(b) != "OLD" {
			t.Fatalf("target = %q, want OLD untouched", b)
		}
		after, _ := os.Lstat(tgt)
		if dev, ino := devIno(after); dev != bdev || ino != bino {
			t.Fatalf("target inode changed: %d/%d -> %d/%d", bdev, bino, dev, ino)
		}
		if _, err := os.Lstat(path.Join(dir, PartPath("t.txt", "gy"))); err != nil {
			t.Fatalf("part gone: %v", err)
		}
		if rec, _ := o.Sessions.Get("gy"); rec.State != SessionOpen || rec.Replaced || rec.TrashID != "" {
			t.Fatalf("record = %+v, want open and not replaced", rec)
		}
	}
}

// With the target absent the precondition is still asked, with nil.
func TestOffsetStagePreconditionSeesAbsentTarget(t *testing.T) {
	r, _ := newTestRoot(t)
	called, nilSeen := false, false
	st := mustStage(t, r, "n.txt", 1, OffsetOptions{ID: "pa", OnConflict: ConflictReplace, Precondition: func(ex fs.FileInfo) error {
		called, nilSeen = true, ex == nil
		return nil
	}})
	putAll(t, st, "x")
	if _, err := st.Finish(); err != nil {
		t.Fatal(err)
	}
	if !called || !nilSeen {
		t.Fatalf("called=%v nilSeen=%v", called, nilSeen)
	}
}

func TestUploadSessionsCount(t *testing.T) {
	r, _ := newTestRoot(t)
	s, err := NewUploadSessions(r, testSessionsDir)
	if err != nil {
		t.Fatal(err)
	}
	if n, err := s.Count(); err != nil || n != 0 {
		t.Fatalf("empty Count = (%d, %v)", n, err)
	}
	for _, id := range []string{"a", "b", "c"} {
		if err := s.Put(UploadSession{ID: id, Target: id, State: SessionOpen}); err != nil {
			t.Fatal(err)
		}
	}
	if n, err := s.Count(); err != nil || n != 3 {
		t.Fatalf("Count = (%d, %v), want 3", n, err)
	}
	_ = s.Delete("b")
	if n, _ := s.Count(); n != 2 {
		t.Fatalf("Count after delete = %d, want 2", n)
	}
}
