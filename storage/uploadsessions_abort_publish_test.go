package storage

import (
	"os"
	"path"
	"testing"
	"time"
)

// swappedNotBuried leaves a replace swapped but unburied (a crash at "swapped") and returns the
// options with the sessions bound to the graveyard.
func swappedNotBuried(t *testing.T, id string) (OffsetOptions, string, *OffsetStage) {
	t.Helper()
	r, dir := newTestRoot(t)
	_ = os.WriteFile(path.Join(dir, "t.txt"), []byte("OLD"), 0o644)
	o := withEnv(t, r, OffsetOptions{ID: id, OnConflict: ConflictReplace})
	s, err := NewUploadSessions(r, testSessionsDir, WithGraveyard(o.Graveyard))
	if err != nil {
		t.Fatal(err)
	}
	o.Sessions = s
	st := mustStage(t, r, "t.txt", 3, o)
	putAll(t, st, "NEW")
	st.crash = func(step string) error {
		if step == "swapped" {
			return errCrash
		}
		return nil
	}
	_, _ = st.Finish()
	_ = st.Close()
	return o, dir, st
}

// (a) A swapped-but-unburied replace is a PUBLISHED file: abort finishes the bury, answers
// published, and never reports an abort. The old content ends up in the graveyard.
func TestAbortSessionFinishesTheBuryOfASwappedReplace(t *testing.T) {
	o, dir, st := swappedNotBuried(t, "ab1")
	rec, published, err := o.Sessions.AbortSession("ab1")
	if err != nil || !published {
		t.Fatalf("AbortSession = published %v, %v, want published and no error", published, err)
	}
	if rec.Final != "t.txt" || !rec.Replaced {
		t.Fatalf("record = %+v, want Final and Replaced for the caller's answer", rec)
	}
	if got := readOrEmpty(path.Join(dir, "t.txt")); got != "NEW" {
		t.Fatalf("target = %q, want NEW", got)
	}
	if _, err := os.Lstat(path.Join(dir, PartPath("t.txt", "ab1"))); err == nil {
		t.Fatal("part path still holds the old file after the bury")
	}
	if g := graveContents(t, st, dir); len(g) != 1 || g[0] != "OLD" {
		t.Fatalf("graveyard = %v, want the old content", g)
	}
	got, gerr := o.Sessions.Get("ab1")
	if gerr != nil || got.State != SessionDone {
		t.Fatalf("record = %+v, %v, want a done record a retried complete can answer from", got, gerr)
	}
}

// (b) The part is gone and the final path is the part's own inode, but the record never reached
// done (the lost-Done window): abort answers published and touches nothing.
func TestAbortSessionOnAPublishedButNotDoneRecord(t *testing.T) {
	r, dir := newTestRoot(t)
	o := withEnv(t, r, OffsetOptions{ID: "ab2", OnConflict: ConflictFail})
	st := mustStage(t, r, "t.txt", 3, o)
	putAll(t, st, "NEW")
	if _, err := st.Finish(); err != nil {
		t.Fatal(err)
	}
	rec := st.Session()
	rec.State = SessionPublishing // the Done write was lost
	if err := o.Sessions.Put(rec); err != nil {
		t.Fatal(err)
	}
	got, published, err := o.Sessions.AbortSession("ab2")
	if err != nil || !published {
		t.Fatalf("AbortSession = published %v, %v, want published and no error", published, err)
	}
	if got.Final != "t.txt" {
		t.Fatalf("Final = %q, want t.txt", got.Final)
	}
	if b := readOrEmpty(path.Join(dir, "t.txt")); b != "NEW" {
		t.Fatalf("target = %q, want it untouched", b)
	}
	if _, gerr := o.Sessions.Get("ab2"); gerr != nil {
		t.Fatalf("record deleted by an abort of a published session: %v", gerr)
	}
}

// The sweep finishes a swapped-but-unburied replace instead of skipping it forever.
func TestSweepFinishesTheBuryOfASwappedReplace(t *testing.T) {
	o, dir, st := swappedNotBuried(t, "sw1")
	if _, err := o.Sessions.Sweep(1, time.Now().AddDate(0, 0, 400)); err != nil {
		t.Fatal(err)
	}
	if g := graveContents(t, st, dir); len(g) != 1 || g[0] != "OLD" {
		t.Fatalf("graveyard = %v, want the old content buried by the sweep", g)
	}
	if _, err := os.Lstat(path.Join(dir, PartPath("t.txt", "sw1"))); err == nil {
		t.Fatal("part path still holds the old file")
	}
	if got := readOrEmpty(path.Join(dir, "t.txt")); got != "NEW" {
		t.Fatalf("target = %q, want NEW", got)
	}
}
