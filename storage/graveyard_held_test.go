package storage

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"testing"
)

// L5(1): a graveyard on another device than the root is refused before any burial, so a replace
// cannot swap and then fail to bury across a mount.
func TestRootGraveyardRefusesAnotherDevice(t *testing.T) {
	g, _, dir := newRootGrave(t)
	writeTree(t, dir, map[string]string{"f.txt": "x", "g.txt": "y"})
	if _, err := g.Bury("g.txt", graveT0); err != nil {
		t.Fatal(err)
	}
	old := devOf
	devOf = func(fi fs.FileInfo) uint64 {
		if fi.Name() == DefaultRootGraveyardDir {
			return old(fi) + 1
		}
		return old(fi)
	}
	t.Cleanup(func() { devOf = old })

	if err := g.Check(); !errors.Is(err, ErrForeignGraveyard) {
		t.Fatalf("Check = %v, want ErrForeignGraveyard", err)
	}
	if _, err := g.Preserve("f.txt", graveT0); !errors.Is(err, ErrForeignGraveyard) {
		t.Fatalf("Preserve = %v, want ErrForeignGraveyard", err)
	}
	if _, err := os.Stat(filepath.Join(dir, "f.txt")); err != nil {
		t.Fatalf("a refused op touched the file: %v", err)
	}
}

// Negative control: the same graveyard on the root's own device passes.
func TestRootGraveyardCheckPassesOnTheSameDevice(t *testing.T) {
	g, _, dir := newRootGrave(t)
	if err := g.Check(); err != nil {
		t.Fatalf("Check on a missing graveyard = %v", err)
	}
	writeTree(t, dir, map[string]string{"f.txt": "x"})
	if _, err := g.Bury("f.txt", graveT0); err != nil {
		t.Fatal(err)
	}
	if err := g.Check(); err != nil {
		t.Fatalf("Check on an own graveyard = %v", err)
	}
}

// L5(2): the graveyard is swapped for a symlink between the entry check and the removal. Every
// destructive operation must hold the directory it verified, so the swap changes nothing it
// removes and the operation refuses.
func TestRootGraveyardDestructiveOpsHoldTheVerifiedDirectory(t *testing.T) {
	ops := map[string]func(g RootGraveyard) error{
		"Purge":    func(g RootGraveyard) error { _, err := g.Purge(validBucket); return err },
		"PurgeAll": func(g RootGraveyard) error { _, err := g.PurgeAll(); return err },
		"Discard":  func(g RootGraveyard) error { return g.Discard(RootEntry{ID: validBucket}) },
		"Sweep":    func(g RootGraveyard) error { _, err := g.Sweep(1, graveT0.AddDate(1, 0, 0)); return err },
		"SweepBounded": func(g RootGraveyard) error {
			_, err := g.SweepBounded(1, 10, graveT0.AddDate(1, 0, 0))
			return err
		},
	}
	for name, op := range ops {
		t.Run(name, func(t *testing.T) {
			g, _, dir := newRootGrave(t)
			writeTree(t, dir, map[string]string{"f.txt": "x"})
			if _, err := g.Bury("f.txt", graveT0); err != nil {
				t.Fatal(err)
			}
			// A victim directory that holds a bucket-named folder the attacker wants gone.
			writeTree(t, dir, map[string]string{"victim/" + validBucket + "/" + graveStamp(graveT0) + "__v.txt": "precious"})
			victim := filepath.Join(dir, "victim", validBucket, graveStamp(graveT0)+"__v.txt")
			done := false
			afterGraveLstat = func() {
				if done {
					return
				}
				done = true
				if err := os.Rename(filepath.Join(dir, DefaultRootGraveyardDir), filepath.Join(dir, "aside")); err != nil {
					t.Error(err)
				}
				if err := os.Symlink("victim", filepath.Join(dir, DefaultRootGraveyardDir)); err != nil {
					t.Error(err)
				}
			}
			t.Cleanup(func() { afterGraveLstat = nil })
			if err := op(g); !errors.Is(err, ErrForeignGraveyard) {
				t.Fatalf("%s = %v, want ErrForeignGraveyard", name, err)
			}
			if b, err := os.ReadFile(victim); err != nil || string(b) != "precious" {
				t.Fatalf("%s removed through the swapped link: %q, %v", name, b, err)
			}
		})
	}
}

// Negative control: with no swap the same operations work through the held directory.
func TestRootGraveyardHeldOpsStillPurge(t *testing.T) {
	g, _, dir := newRootGrave(t)
	writeTree(t, dir, map[string]string{"f.txt": "x"})
	e, err := g.Bury("f.txt", graveT0)
	if err != nil {
		t.Fatal(err)
	}
	if res, err := g.Purge(e.ID); err != nil || res.Buckets != 1 {
		t.Fatalf("Purge = %+v, %v", res, err)
	}
	if res, err := g.PurgeAll(); err != nil || res.Buckets != 0 {
		t.Fatalf("PurgeAll on an empty graveyard = %+v, %v", res, err)
	}
	writeTree(t, dir, map[string]string{"h.txt": "x"})
	if _, err := g.Bury("h.txt", graveT0); err != nil {
		t.Fatal(err)
	}
	if n, err := g.Sweep(1, graveT0.AddDate(1, 0, 0)); err != nil || n != 1 {
		t.Fatalf("Sweep = %d, %v", n, err)
	}
}
