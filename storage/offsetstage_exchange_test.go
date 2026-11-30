package storage

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path"
	"testing"
	"time"
)

// Replace is ONE renameat2(RENAME_EXCHANGE) plus a bury of the swapped-out file. These tests kill
// the publish after every step and check the two promises of the design: the target path is
// never absent, and the old content is never lost; then recovery finishes the job.

func readOrEmpty(p string) string {
	b, err := os.ReadFile(p)
	if err != nil {
		return ""
	}
	return string(b)
}

// graveContents lists the payload bodies currently in the graveyard.
func graveContents(t *testing.T, st *OffsetStage, dir string) []string {
	t.Helper()
	list, err := st.grave.List()
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for _, e := range list {
		out = append(out, readOrEmpty(path.Join(dir, e.Path)))
	}
	return out
}

// crashInvariant is the check a crash state must pass: the target holds old or new content
// (never nothing), and the old content is still somewhere (the target, the part path, or the
// graveyard).
func crashInvariant(t *testing.T, st *OffsetStage, dir, target, part string) error {
	t.Helper()
	tgt := readOrEmpty(path.Join(dir, target))
	if tgt != "OLD" && tgt != "NEW" {
		return fmt.Errorf("target holds %q: absent or foreign, want OLD or NEW", tgt)
	}
	oldKept := tgt == "OLD" || readOrEmpty(path.Join(dir, part)) == "OLD"
	for _, g := range graveContents(t, st, dir) {
		oldKept = oldKept || g == "OLD"
	}
	if !oldKept {
		return errors.New("the old content is gone")
	}
	return nil
}

func TestReplaceKilledAtEveryStep(t *testing.T) {
	for _, step := range []string{"marked", "swapped", "verified"} {
		t.Run(step, func(t *testing.T) {
			r, dir := newTestRoot(t)
			if err := os.WriteFile(path.Join(dir, "t.txt"), []byte("OLD"), 0o644); err != nil {
				t.Fatal(err)
			}
			o := withEnv(t, r, OffsetOptions{ID: "kx", OnConflict: ConflictReplace})
			st := mustStage(t, r, "t.txt", 3, o)
			putAll(t, st, "NEW")
			st.crash = func(s string) error {
				if s == step {
					return errCrash
				}
				return nil
			}
			if _, err := st.Finish(); !errors.Is(err, errCrash) {
				t.Fatalf("Finish at %s = %v, want the simulated crash", step, err)
			}
			part := PartPath("t.txt", "kx")
			if err := crashInvariant(t, st, dir, "t.txt", part); err != nil {
				t.Fatalf("after a kill at %q: %v", step, err)
			}
			_ = st.Close() // the process is dead: its handle is gone

			// A restart: the retried Finish either finds the session published (and finishes the
			// bury) or runs again; both end with NEW live and OLD in the graveyard, nothing at the part path.
			st2, err := OpenOffsetStage(r, "t.txt", 3, o)
			var done *SessionDoneError
			switch {
			case errors.As(err, &done):
				if done.Final != "t.txt" {
					t.Fatalf("done = %+v", done)
				}
			case err == nil:
				t.Cleanup(func() { _ = st2.Close() })
				if _, err := st2.Finish(); err != nil {
					t.Fatalf("second Finish after a kill at %q: %v", step, err)
				}
				st = st2
			default:
				t.Fatalf("reopen after a kill at %q: %v", step, err)
			}
			if got := readOrEmpty(path.Join(dir, "t.txt")); got != "NEW" {
				t.Fatalf("after recovery target = %q, want NEW", got)
			}
			if _, err := os.Lstat(path.Join(dir, part)); !errors.Is(err, fs.ErrNotExist) {
				t.Fatalf("the part path still exists after recovery: %v", err)
			}
			g, _ := NewRootGraveyard(r, "")
			if list, _ := g.List(); len(list) != 1 || readOrEmpty(path.Join(dir, list[0].Path)) != "OLD" || list[0].Meta.OrigPath != "t.txt" {
				t.Fatalf("graveyard after recovery = %+v, want exactly one OLD entry for t.txt", list)
			}
		})
	}
}

// Negative control: the design this replaced (rename the target into the graveyard, then the
// part into place) fails the same invariant when killed between its two renames. If the check
// could not fail, the green runs above would prove nothing.
func TestCrashInvariantCatchesTheTwoRenameDesign(t *testing.T) {
	r, dir := newTestRoot(t)
	_ = os.WriteFile(path.Join(dir, "t.txt"), []byte("OLD"), 0o644)
	o := withEnv(t, r, OffsetOptions{ID: "tr", OnConflict: ConflictReplace})
	st := mustStage(t, r, "t.txt", 3, o)
	putAll(t, st, "NEW")
	if _, err := st.grave.Bury("t.txt", time.Time{}); err != nil { // first rename; the kill lands here
		t.Fatal(err)
	}
	if err := crashInvariant(t, st, dir, "t.txt", PartPath("t.txt", "tr")); err == nil {
		t.Fatal("the invariant accepted a state with the target absent")
	}
}

// An outside writer replaces the target between the look at it and the swap: the swap is undone,
// the outsider's file is back at the target untouched, the upload stays resumable, and nothing
// reaches the graveyard.
func TestReplaceRefusesWhenTheTargetChangedUnderIt(t *testing.T) {
	r, dir := newTestRoot(t)
	_ = os.WriteFile(path.Join(dir, "t.txt"), []byte("OLD"), 0o644)
	swapped := false
	o := withEnv(t, r, OffsetOptions{ID: "oc", OnConflict: ConflictReplace, Precondition: func(fs.FileInfo) error {
		if !swapped {
			swapped = true
			tmp := path.Join(dir, "outsider.tmp")
			_ = os.WriteFile(tmp, []byte("OUTSIDER"), 0o644)
			return os.Rename(tmp, path.Join(dir, "t.txt")) // a new inode lands after the look
		}
		return nil
	}})
	st := mustStage(t, r, "t.txt", 3, o)
	putAll(t, st, "NEW")
	if _, err := st.Finish(); !errors.Is(err, ErrTargetChanged) {
		t.Fatalf("Finish = %v, want ErrTargetChanged", err)
	}
	if got := readOrEmpty(path.Join(dir, "t.txt")); got != "OUTSIDER" {
		t.Fatalf("target = %q, want the outsider's file untouched", got)
	}
	if got := readOrEmpty(path.Join(dir, PartPath("t.txt", "oc"))); got != "NEW" {
		t.Fatalf("part = %q, want the upload intact for a retry", got)
	}
	if g := graveContents(t, st, dir); len(g) != 0 {
		t.Fatalf("graveyard = %v, want empty", g)
	}
	if rec := st.Session(); rec.State != SessionOpen || rec.Replaced || rec.OldIno != 0 {
		t.Fatalf("record = %+v, want open and not replaced", rec)
	}
}

// A write to the target's own inode between the precondition and the swap keeps the identity but
// moves size and mtime, which is what the ETag judged: the swap is undone and nothing is buried.
func TestReplaceRefusesAnInPlaceWriteBetweenPreconditionAndSwap(t *testing.T) {
	r, dir := newTestRoot(t)
	_ = os.WriteFile(path.Join(dir, "t.txt"), []byte("OLD"), 0o644)
	o := withEnv(t, r, OffsetOptions{ID: "ip", OnConflict: ConflictReplace})
	st := mustStage(t, r, "t.txt", 3, o)
	putAll(t, st, "NEW")
	st.crash = func(s string) error {
		if s == "swapped" {
			// The old file now sits at the part path; an outside writer still holds it open.
			f, err := os.OpenFile(path.Join(dir, PartPath("t.txt", "ip")), os.O_WRONLY|os.O_APPEND, 0)
			if err != nil {
				return err
			}
			defer f.Close()
			_, err = f.WriteString("+LATE")
			return err
		}
		return nil
	}
	if _, err := st.Finish(); !errors.Is(err, ErrTargetChanged) {
		t.Fatalf("Finish = %v, want ErrTargetChanged", err)
	}
	if got := readOrEmpty(path.Join(dir, "t.txt")); got != "OLD+LATE" {
		t.Fatalf("target = %q, want the outside writer's file back in place", got)
	}
	if got := readOrEmpty(path.Join(dir, PartPath("t.txt", "ip"))); got != "NEW" {
		t.Fatalf("part = %q, want the upload intact for a retry", got)
	}
	if g := graveContents(t, st, dir); len(g) != 0 {
		t.Fatalf("graveyard = %v, want empty", g)
	}
}

// The sweep must never remove the only copy of the old content: a swapped session whose bury
// did not happen keeps its part path (the old file) however old the record is.
func TestSweepKeepsASwappedSessionsOldFile(t *testing.T) {
	r, dir := newTestRoot(t)
	_ = os.WriteFile(path.Join(dir, "t.txt"), []byte("OLD"), 0o644)
	o := withEnv(t, r, OffsetOptions{ID: "sw", OnConflict: ConflictReplace})
	st := mustStage(t, r, "t.txt", 3, o)
	putAll(t, st, "NEW")
	st.crash = func(s string) error {
		if s == "swapped" {
			return errCrash
		}
		return nil
	}
	_, _ = st.Finish()
	_ = st.Close()
	n, err := o.Sessions.Sweep(1, time.Now().AddDate(0, 0, 400))
	if err != nil || n != 0 {
		t.Fatalf("Sweep = %d, %v, want 0 removed", n, err)
	}
	if got := readOrEmpty(path.Join(dir, PartPath("t.txt", "sw"))); got != "OLD" {
		t.Fatalf("part path = %q, want the old file kept", got)
	}
}
