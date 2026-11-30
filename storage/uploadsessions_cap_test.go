package storage

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path"
	"testing"
	"time"
)

// H1: completed uploads must not count toward the open-session cap. A user who
// drops 100 files must not find the 65th refused for the rest of the day.
func TestUploadSessionsCountIgnoresFinished(t *testing.T) {
	r, dir := newTestRoot(t)
	o := withEnv(t, r, OffsetOptions{OnConflict: ConflictRename})
	for i := range 100 {
		oo := o
		oo.ID = fmt.Sprintf("done%03d", i)
		st := mustStage(t, r, fmt.Sprintf("f%03d.txt", i), 3, oo)
		putAll(t, st, "abc")
		if _, err := st.Finish(); err != nil {
			t.Fatal(err)
		}
		if n, err := o.Sessions.Count(); err != nil || n != 0 {
			t.Fatalf("after %d completed uploads Count = %d, %v; want 0", i+1, n, err)
		}
	}
	// the 101st opens
	oo := o
	oo.ID = "next"
	st := mustStage(t, r, "next.txt", 1, oo)
	if n, _ := o.Sessions.Count(); n != 1 {
		t.Fatalf("open session not counted: %d", n)
	}
	_ = st
	if es, _ := os.ReadDir(path.Join(dir, testSessionsDir)); len(es) != 101 {
		t.Fatalf("records on disk = %d, want 100 done + 1 open", len(es))
	}
}

// Negative control: open sessions DO count, so the cap still bounds real
// concurrency.
func TestUploadSessionsCountStillCountsOpen(t *testing.T) {
	r, _ := newTestRoot(t)
	o := withEnv(t, r, OffsetOptions{})
	for i := range 64 {
		oo := o
		oo.ID = fmt.Sprintf("open%03d", i)
		mustStage(t, r, fmt.Sprintf("o%03d.txt", i), 1, oo)
	}
	if n, _ := o.Sessions.Count(); n != 64 {
		t.Fatalf("Count = %d, want 64 open", n)
	}
}

// A finished record stays readable for idempotent retries and is swept by its
// own short retention, long before the open-session TTL.
func TestUploadSessionsDoneRetention(t *testing.T) {
	r, dir := newTestRoot(t)
	o := withEnv(t, r, OffsetOptions{ID: "fin", OnConflict: ConflictRename})
	st := mustStage(t, r, "t.txt", 3, o)
	putAll(t, st, "abc")
	final, err := st.Finish()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := OpenOffsetStage(r, "t.txt", 3, o); err == nil {
		t.Fatal("retry of a finished session must report done")
	} else {
		var d *SessionDoneError
		if !errors.As(err, &d) || d.Final != final {
			t.Fatalf("retry err = %v", err)
		}
	}
	// inside retention: kept
	if n, err := o.Sessions.Sweep(24*time.Hour, time.Now().Add(DoneRetention/2)); err != nil || n != 0 {
		t.Fatalf("sweep inside retention = %d, %v", n, err)
	}
	// past retention (but far inside the open TTL): removed
	if n, err := o.Sessions.Sweep(24*time.Hour, time.Now().Add(2*DoneRetention)); err != nil || n != 1 {
		t.Fatalf("sweep past retention = %d, %v", n, err)
	}
	if _, err := o.Sessions.Get("fin"); !errors.Is(err, ErrSessionNotFound) {
		t.Fatalf("Get after sweep = %v", err)
	}
	if _, err := os.Stat(path.Join(dir, "t.txt")); err != nil {
		t.Fatalf("sweeping a done record must never touch the published file: %v", err)
	}
}

// A crash between writing .done and removing .json leaves both: Get names the
// finished one and Sweep drops the stale open record without touching the file.
func TestUploadSessionsCrashLeavesBothRecords(t *testing.T) {
	r, dir := newTestRoot(t)
	s, err := NewUploadSessions(r, testSessionsDir)
	if err != nil {
		t.Fatal(err)
	}
	rec := UploadSession{ID: "both", Target: "t.txt", Size: 1, Created: time.Now().UTC(), State: SessionOpen}
	if err := s.Put(rec); err != nil {
		t.Fatal(err)
	}
	rec.State, rec.Final = SessionDone, "t.txt"
	if err := s.Put(rec); err != nil {
		t.Fatal(err)
	}
	// re-create the stale open record as the crash would have left it
	rec.State, rec.Final = SessionOpen, ""
	raw := []byte(`{"id":"both","target":"t.txt","size":1,"state":"open"}`)
	if err := os.WriteFile(path.Join(dir, testSessionsDir, "both.json"), raw, 0o600); err != nil {
		t.Fatal(err)
	}
	got, err := s.Get("both")
	if err != nil || got.State != SessionDone {
		t.Fatalf("Get = %+v, %v; want done", got, err)
	}
	if _, err := s.Sweep(24*time.Hour, time.Now()); err != nil {
		t.Fatal(err)
	}
	if n, _ := s.Count(); n != 0 {
		t.Fatalf("stale open record survived sweep: Count = %d", n)
	}
	if got, err := s.Get("both"); err != nil || got.State != SessionDone {
		t.Fatalf("done record lost: %+v, %v", got, err)
	}
}

// K4: a legacy/crashed .json whose State is already Done is not an open session.
// A boot-time Sweep migrates it to .done so Count frees the cap slot at once,
// even though the record is far younger than maxAge.
func TestUploadSessionsSweepMigratesDoneJSON(t *testing.T) {
	r, dir := newTestRoot(t)
	o := withEnv(t, r, OffsetOptions{})
	sd := path.Join(dir, testSessionsDir)
	if err := os.MkdirAll(sd, 0o700); err != nil {
		t.Fatal(err)
	}
	raw, err := json.Marshal(UploadSession{ID: "legacy1", State: SessionDone, Created: time.Now()})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path.Join(sd, "legacy1.json"), raw, 0o600); err != nil {
		t.Fatal(err)
	}
	if n, _ := o.Sessions.Count(); n != 1 {
		t.Fatalf("precondition: Count = %d, want 1", n)
	}
	if _, err := o.Sessions.Sweep(24*time.Hour, time.Now()); err != nil {
		t.Fatal(err)
	}
	if n, _ := o.Sessions.Count(); n != 0 {
		t.Fatalf("Count after sweep = %d, want 0", n)
	}
	if _, err := os.Stat(path.Join(sd, "legacy1.done")); err != nil {
		t.Fatalf(".done not written: %v", err)
	}
	if _, err := os.Stat(path.Join(sd, "legacy1.json")); !os.IsNotExist(err) {
		t.Fatalf(".json must be gone: %v", err)
	}
	if got, err := o.Sessions.Get("legacy1"); err != nil || got.State != SessionDone {
		t.Fatalf("Get after migrate = %+v, %v", got, err)
	}
}
