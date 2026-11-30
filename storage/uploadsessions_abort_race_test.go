package storage

import (
	"errors"
	"os"
	"path"
	"testing"
	"time"
)

// swapUnder arms the seam so a complete marks publishing and swaps between the record read and
// the part removal of whatever the test then runs.
func swapUnder(o OffsetOptions, st *OffsetStage) {
	st.crash = func(s string) error {
		if s == "swapped" {
			return errCrash
		}
		return nil
	}
	o.Sessions.beforeRemove = func() {
		o.Sessions.beforeRemove = nil
		_, _ = st.Finish()
	}
}

// The abort read the record as "open"; before it locks the part, a complete marks publishing and
// swaps, so the part path now holds the ONLY copy of the old content. The abort must verify what
// it locked and refuse, leaving that file alone.
func TestAbortSessionRefusesAPartSwappedUnderIt(t *testing.T) {
	r, dir := newTestRoot(t)
	_ = os.WriteFile(path.Join(dir, "t.txt"), []byte("OLD"), 0o644)
	o := withEnv(t, r, OffsetOptions{ID: "ar", OnConflict: ConflictReplace})
	st := mustStage(t, r, "t.txt", 3, o)
	putAll(t, st, "NEW")
	swapUnder(o, st)
	_, _, err := o.Sessions.AbortSession("ar")
	if !errors.Is(err, ErrUploadBusy) {
		t.Fatalf("AbortSession = %v, want ErrUploadBusy", err)
	}
	if got := readOrEmpty(path.Join(dir, PartPath("t.txt", "ar"))); got != "OLD" {
		t.Fatalf("part path = %q, want the swapped-out old file kept", got)
	}
	if got := readOrEmpty(path.Join(dir, "t.txt")); got != "NEW" {
		t.Fatalf("target = %q, want the published content", got)
	}
	if _, gerr := o.Sessions.Get("ar"); gerr != nil {
		t.Fatalf("record gone: %v", gerr)
	}
}

// The same interleave for the sweep: the record it judged stale was an open one.
func TestSweepRefusesAPartSwappedUnderIt(t *testing.T) {
	r, dir := newTestRoot(t)
	_ = os.WriteFile(path.Join(dir, "t.txt"), []byte("OLD"), 0o644)
	o := withEnv(t, r, OffsetOptions{ID: "sr", OnConflict: ConflictReplace})
	st := mustStage(t, r, "t.txt", 3, o)
	putAll(t, st, "NEW")
	swapUnder(o, st)
	if _, err := o.Sessions.Sweep(1, time.Now().AddDate(0, 0, 400)); err != nil {
		t.Fatalf("Sweep = %v", err)
	}
	if got := readOrEmpty(path.Join(dir, PartPath("t.txt", "sr"))); got != "OLD" {
		t.Fatalf("part path = %q, want the swapped-out old file kept", got)
	}
}
