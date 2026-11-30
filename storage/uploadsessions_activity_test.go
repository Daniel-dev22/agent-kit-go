package storage

import (
	"context"
	"errors"
	"os"
	"path"
	"strings"
	"testing"
	"time"
)

// openAged opens a session whose record says it was opened 48 h ago.
func openAged(t *testing.T, id string) (o OffsetOptions, partOnDisk string) {
	t.Helper()
	r, dir := newTestRoot(t)
	o = withEnv(t, r, OffsetOptions{ID: id})
	st := mustStage(t, r, id+".bin", 4, o)
	if _, err := st.Write(context.Background(), 0, strings.NewReader("ab")); err != nil {
		t.Fatal(err)
	}
	_ = st.Close()
	rec, err := o.Sessions.Get(id)
	if err != nil {
		t.Fatal(err)
	}
	rec.Created = time.Now().Add(-48 * time.Hour)
	if err := o.Sessions.Put(rec); err != nil {
		t.Fatal(err)
	}
	return o, path.Join(dir, PartPath(id+".bin", id))
}

// M1: a long upload is judged by its last write, not by when it was opened.
func TestSweepKeepsASessionThatIsStillBeingWritten(t *testing.T) {
	o, part := openAged(t, "active")
	if n, err := o.Sessions.Sweep(24*time.Hour, time.Now()); err != nil || n != 0 {
		t.Fatalf("Sweep = (%d, %v); an upload written moments ago must survive being opened 48 h ago", n, err)
	}
	if _, err := os.Stat(part); err != nil {
		t.Fatalf("active part removed: %v", err)
	}
	if _, err := o.Sessions.Get("active"); err != nil {
		t.Fatalf("active record removed: %v", err)
	}
}

// Negative control: the same session left idle IS swept.
func TestSweepRemovesASessionIdleForTheWholeWindow(t *testing.T) {
	o, part := openAged(t, "idle")
	stale := time.Now().Add(-30 * time.Hour)
	if err := os.Chtimes(part, stale, stale); err != nil {
		t.Fatal(err)
	}
	if n, err := o.Sessions.Sweep(24*time.Hour, time.Now()); err != nil || n != 1 {
		t.Fatalf("Sweep = (%d, %v), want (1, nil)", n, err)
	}
	if _, err := os.Stat(part); !os.IsNotExist(err) {
		t.Fatalf("idle part survived: %v", err)
	}
}

// Sweep never deletes a part under its lock: a live request holding it makes the
// whole session skipped, even when it looks idle; once released it is swept.
func TestSweepSkipsAPartHeldByALiveRequest(t *testing.T) {
	o, part := openAged(t, "held")
	stale := time.Now().Add(-30 * time.Hour)
	if err := os.Chtimes(part, stale, stale); err != nil {
		t.Fatal(err)
	}
	f, err := os.OpenFile(part, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	unlock, err := lockFile(f)
	if err != nil {
		t.Fatal(err)
	}
	if n, err := o.Sessions.Sweep(24*time.Hour, time.Now()); err != nil || n != 0 {
		t.Fatalf("Sweep under a held lock = (%d, %v), want (0, nil)", n, err)
	}
	if _, err := os.Stat(part); err != nil {
		t.Fatalf("a part under its lock was deleted: %v", err)
	}
	unlock()
	if n, err := o.Sessions.Sweep(24*time.Hour, time.Now()); err != nil || n != 1 {
		t.Fatalf("Sweep after release = (%d, %v), want (1, nil)", n, err)
	}
}

// lockFile itself: a second description is refused while the first holds it.
func TestLockFileExcludesASecondHolder(t *testing.T) {
	p := path.Join(t.TempDir(), "p")
	if err := os.WriteFile(p, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	a, _ := os.OpenFile(p, os.O_RDWR, 0)
	b, _ := os.OpenFile(p, os.O_RDWR, 0)
	defer a.Close()
	defer b.Close()
	unlock, err := lockFile(a)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := lockFile(b); !errors.Is(err, ErrUploadBusy) {
		t.Fatalf("second holder err = %v, want ErrUploadBusy", err)
	}
	unlock()
	if rel, err := lockFile(b); err != nil {
		t.Fatalf("after release: %v", err)
	} else {
		rel()
	}
}
