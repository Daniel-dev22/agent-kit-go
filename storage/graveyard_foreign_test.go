package storage

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

const validBucket = "0123456789abcdef0123456789abcdef"

// plantVictim makes <dir>/photos with a file, and returns its absolute file path.
func plantVictim(t *testing.T, dir string) string {
	t.Helper()
	writeTree(t, dir, map[string]string{"photos/a.jpg": "precious", "photos/sub/b.jpg": "precious2"})
	return filepath.Join(dir, "photos", "a.jpg")
}

func requireIntact(t *testing.T, victim string) {
	t.Helper()
	if b, err := os.ReadFile(victim); err != nil || string(b) != "precious" {
		t.Fatalf("a user file was touched: %q, %v", b, err)
	}
	if _, err := os.Stat(filepath.Join(filepath.Dir(victim), "sub", "b.jpg")); err != nil {
		t.Fatalf("a user subtree was touched: %v", err)
	}
}

// H3: a symlink at the graveyard path makes EVERY operation refuse, and nothing it points at is touched.
func TestRootGraveyardRefusesASymlinkedGraveyardEverywhere(t *testing.T) {
	g, _, dir := newRootGrave(t)
	victim := plantVictim(t, dir)
	writeTree(t, dir, map[string]string{"f.txt": "x"})
	if err := os.Symlink("photos", filepath.Join(dir, DefaultRootGraveyardDir)); err != nil {
		t.Fatal(err)
	}
	ent := RootEntry{ID: validBucket}
	ops := map[string]func() error{
		"Bury":         func() error { _, err := g.Bury("f.txt", graveT0); return err },
		"Preserve":     func() error { _, err := g.Preserve("f.txt", graveT0); return err },
		"Adopt":        func() error { _, err := g.Adopt(validBucket, "f.txt", "f.txt", graveT0); return err },
		"Discard":      func() error { return g.Discard(ent) },
		"List":         func() error { _, err := g.List(); return err },
		"Sweep":        func() error { _, err := g.Sweep(1, graveT0.AddDate(1, 0, 0)); return err },
		"SweepBounded": func() error { _, err := g.SweepBounded(1, 10, graveT0.AddDate(1, 0, 0)); return err },
		"Purge":        func() error { _, err := g.Purge(validBucket); return err },
		"PurgeAll":     func() error { _, err := g.PurgeAll(); return err },
	}
	for name, op := range ops {
		if err := op(); !errors.Is(err, ErrForeignGraveyard) {
			t.Errorf("%s = %v, want ErrForeignGraveyard", name, err)
		}
	}
	if _, ok := g.EntryMeta(validBucket); ok {
		t.Error("EntryMeta answered through a symlinked graveyard")
	}
	requireIntact(t, victim)
	if _, err := os.Stat(filepath.Join(dir, "f.txt")); err != nil {
		t.Fatalf("a refused Bury still moved the file: %v", err)
	}
}

func TestRootGraveyardRefusesAFileAtTheGraveyardPath(t *testing.T) {
	g, _, dir := newRootGrave(t)
	writeTree(t, dir, map[string]string{DefaultRootGraveyardDir: "not a dir"})
	if _, err := g.PurgeAll(); !errors.Is(err, ErrForeignGraveyard) {
		t.Fatalf("PurgeAll = %v, want ErrForeignGraveyard", err)
	}
}

// A graveyard owned by another uid is refused (the euid seam stands in for a planted foreign dir).
func TestRootGraveyardRefusesAForeignOwner(t *testing.T) {
	g, _, dir := newRootGrave(t)
	writeTree(t, dir, map[string]string{"f.txt": "x"})
	if _, err := g.Bury("f.txt", graveT0); err != nil {
		t.Fatal(err)
	}
	old := geteuid
	geteuid = func() int { return old() + 1 }
	t.Cleanup(func() { geteuid = old })
	if _, err := g.PurgeAll(); !errors.Is(err, ErrForeignGraveyard) {
		t.Fatalf("PurgeAll = %v, want ErrForeignGraveyard", err)
	}
	if _, err := g.List(); !errors.Is(err, ErrForeignGraveyard) {
		t.Fatalf("List = %v, want ErrForeignGraveyard", err)
	}
}

// Negative control: a missing graveyard is fine, and an own real directory works.
func TestRootGraveyardMissingAndOwnDirAreAccepted(t *testing.T) {
	g, _, dir := newRootGrave(t)
	if _, err := g.List(); err != nil {
		t.Fatalf("List on a missing graveyard = %v", err)
	}
	writeTree(t, dir, map[string]string{"f.txt": "x"})
	if _, err := g.Bury("f.txt", graveT0); err != nil {
		t.Fatalf("Bury = %v", err)
	}
	if _, err := g.PurgeAll(); err != nil {
		t.Fatalf("PurgeAll = %v", err)
	}
}

// H3 layout: a REAL folder that merely has the graveyard's name only loses what the agent minted.
func TestRootGraveyardOnlyTouchesItsOwnLayout(t *testing.T) {
	g, _, dir := newRootGrave(t)
	gd := DefaultRootGraveyardDir
	old := graveT0.Add(-1000 * 24 * time.Hour)
	writeTree(t, dir, map[string]string{
		"f.txt":            "x",
		gd + "/notes.txt":  "user file",
		gd + "/notes.json": "user json",
		gd + "/photos/" + graveStamp(old) + "__a.jpg": "user photo",
		gd + "/photos/keep.txt":                       "user",
	})
	oldT := time.Now().Add(-48 * time.Hour)
	_ = os.Chtimes(filepath.Join(dir, gd, "notes.json"), oldT, oldT)
	e, err := g.Bury("f.txt", graveT0)
	if err != nil {
		t.Fatal(err)
	}
	if list, _ := g.List(); len(list) != 1 || list[0].ID != e.ID {
		t.Fatalf("List = %+v, want only the minted entry", list)
	}
	if _, err := g.Sweep(1, time.Now()); err != nil {
		t.Fatal(err)
	}
	if _, err := g.SweepBounded(1, 1, time.Now().AddDate(1, 0, 0)); err != nil {
		t.Fatal(err)
	}
	if _, err := g.PurgeAll(); err != nil {
		t.Fatal(err)
	}
	for _, p := range []string{"notes.txt", "notes.json", "photos/keep.txt", "photos/" + graveStamp(old) + "__a.jpg"} {
		if _, err := os.Stat(filepath.Join(dir, gd, p)); err != nil {
			t.Errorf("user file %s was removed: %v", p, err)
		}
	}
}

// The agent's own debris (valid sidecar, its temp, a hand-placed valid bucket) is still purged.
func TestRootGraveyardPurgeAllStillClearsItsOwnDebris(t *testing.T) {
	g, _, dir := newRootGrave(t)
	gd := DefaultRootGraveyardDir
	writeTree(t, dir, map[string]string{
		gd + "/" + validBucket + ".json":                                        "{}",
		gd + "/" + validBucket + ".json.0badc0de.tmp":                           "junk",
		gd + "/" + strings.Repeat("ab", 16) + "/" + graveStamp(graveT0) + "__x": "123",
	})
	if _, err := g.PurgeAll(); err != nil {
		t.Fatal(err)
	}
	if top := graveTop(t, dir); len(top) != 0 {
		t.Fatalf("graveyard still holds %v", top)
	}
}

func TestRootGraveyardAdoptRefusesANonMintedID(t *testing.T) {
	g, _, dir := newRootGrave(t)
	writeTree(t, dir, map[string]string{"f.txt": "x"})
	for _, id := range []string{"a", "../x", "abc", strings.Repeat("A", 32)} {
		if _, err := g.Adopt(id, "f.txt", "f.txt", graveT0); err == nil {
			t.Errorf("Adopt accepted id %q", id)
		}
	}
	if _, err := os.Stat(filepath.Join(dir, "f.txt")); err != nil {
		t.Fatal(err)
	}
}

// UploadSessions: a symlinked record dir is refused before any operation.
func TestUploadSessionsRefuseASymlinkedDir(t *testing.T) {
	r, dir := newTestRoot(t)
	victim := plantVictim(t, dir)
	if err := os.Symlink("photos", filepath.Join(dir, testSessionsDir)); err != nil {
		t.Fatal(err)
	}
	s, err := NewUploadSessions(r, testSessionsDir)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Count(); !errors.Is(err, ErrForeignGraveyard) {
		t.Errorf("Count = %v", err)
	}
	if err := s.Put(UploadSession{ID: "aa", Target: "t", State: SessionOpen}); !errors.Is(err, ErrForeignGraveyard) {
		t.Errorf("Put = %v", err)
	}
	if _, err := s.Sweep(time.Hour, time.Now().AddDate(1, 0, 0)); !errors.Is(err, ErrForeignGraveyard) {
		t.Errorf("Sweep = %v", err)
	}
	if _, err := s.Get("aa"); !errors.Is(err, ErrForeignGraveyard) {
		t.Errorf("Get = %v", err)
	}
	requireIntact(t, victim)
}
