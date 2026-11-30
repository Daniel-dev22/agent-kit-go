package storage

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"
)

var graveT0 = time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC)

func newRootGrave(t *testing.T) (RootGraveyard, *os.Root, string) {
	t.Helper()
	r, dir := newTestRoot(t)
	g, err := NewRootGraveyard(r, "")
	if err != nil {
		t.Fatal(err)
	}
	return g, r, dir
}

func writeTree(t *testing.T, dir string, files map[string]string) {
	t.Helper()
	for name, body := range files {
		p := filepath.Join(dir, name)
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}
}

func graveTop(t *testing.T, dir string) []string {
	t.Helper()
	es, _ := os.ReadDir(filepath.Join(dir, DefaultRootGraveyardDir))
	var out []string
	for _, e := range es {
		out = append(out, e.Name())
	}
	return out
}

// Round trip: bury a file deep in the tree, read the sidecar's original path
// back from List, and restore it from that alone (what Phase 4 restore does).
func TestRootGraveyardRoundTripWithSidecar(t *testing.T) {
	g, r, dir := newRootGrave(t)
	writeTree(t, dir, map[string]string{"docs/a/report.txt": "hello"})

	ent, err := g.Bury("docs/a/report.txt", graveT0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(dir, "docs/a/report.txt")); !os.IsNotExist(err) {
		t.Fatalf("original still present: %v", err)
	}
	// the sidecar sits BESIDE the bucket, never inside it
	if _, err := os.Stat(filepath.Join(dir, DefaultRootGraveyardDir, ent.ID+".json")); err != nil {
		t.Fatalf("sidecar not beside the bucket: %v", err)
	}
	if es, _ := os.ReadDir(filepath.Join(dir, DefaultRootGraveyardDir, ent.ID)); len(es) != 1 {
		t.Fatalf("bucket holds %d entries, want only the payload", len(es))
	}
	list, err := g.List()
	if err != nil || len(list) != 1 {
		t.Fatalf("List = (%v, %v)", list, err)
	}
	got := list[0]
	if !got.HasMeta || got.Meta.OrigPath != "docs/a/report.txt" || got.Meta.Entries != 1 ||
		got.Meta.Bytes != 5 || got.Meta.IsDir || got.Path != ent.Path || got.Meta.Partial ||
		!got.Meta.DeletedAt.Equal(graveT0) {
		t.Fatalf("entry = %+v", got)
	}
	if err := r.Rename(got.Path, got.Meta.OrigPath); err != nil {
		t.Fatalf("restore by sidecar: %v", err)
	}
	if b, _ := os.ReadFile(filepath.Join(dir, "docs/a/report.txt")); string(b) != "hello" {
		t.Fatalf("restored body = %q", b)
	}
}

// A recursive delete records how many entries and bytes went, and a symlink
// inside it is buried as a link, never followed out of the root.
func TestRootGraveyardDirectoryCountsEntries(t *testing.T) {
	g, _, dir := newRootGrave(t)
	writeTree(t, dir, map[string]string{"d/a": "12", "d/b": "345", "d/s/c": "6789"})
	_ = os.Symlink(t.TempDir(), filepath.Join(dir, "d/out"))

	ent, err := g.Bury("d", graveT0)
	if err != nil {
		t.Fatal(err)
	}
	// d, a, b, s, c, out = 6 entries; 2+3+4 = 9 bytes (the link's target is not walked).
	if ent.Meta.Entries != 6 || ent.Meta.Bytes != 9 || !ent.Meta.IsDir || ent.Meta.Partial {
		t.Fatalf("meta = %+v", ent.Meta)
	}
}

func TestRootGraveyardRefusals(t *testing.T) {
	g, r, dir := newRootGrave(t)
	writeTree(t, dir, map[string]string{"a": "x"})
	ent, _ := g.Bury("a", graveT0)

	if _, err := g.Bury(DefaultRootGraveyardDir, graveT0); !errors.Is(err, ErrInGraveyard) {
		t.Errorf("bury graveyard err = %v", err)
	}
	if _, err := g.Bury(ent.Path, graveT0); !errors.Is(err, ErrInGraveyard) {
		t.Errorf("bury inside graveyard err = %v", err)
	}
	if _, err := g.Bury("missing", graveT0); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("bury missing err = %v", err)
	}
	for _, bad := range []string{"", ".", "../x", "/etc/passwd"} {
		if _, err := g.Bury(bad, graveT0); err == nil {
			t.Errorf("bury %q accepted", bad)
		}
	}
	// a directory that CONTAINS the graveyard is refused too
	nested, err := NewRootGraveyard(r, "up/.graveyard")
	if err != nil {
		t.Fatal(err)
	}
	writeTree(t, dir, map[string]string{"up/f": "x"})
	if _, err := nested.Bury("up", graveT0); !errors.Is(err, ErrInGraveyard) {
		t.Errorf("bury ancestor of the graveyard err = %v, want ErrInGraveyard", err)
	}
}

// One sweep core: the legacy path Graveyard and the os.Root one prune the same
// stamps from an equivalent layout, with the same counts and the SAME survivors.
func TestSweepCoreSharedByBothGraveyards(t *testing.T) {
	now := graveT0.Add(100 * 24 * time.Hour)
	legacyRoot := t.TempDir()
	lg := NewGraveyard(legacyRoot)
	rg, _, rdir := newRootGrave(t)

	ages := []int{60, 40, 10, 1} // days before now
	for i, a := range ages {
		at := now.Add(-time.Duration(a) * 24 * time.Hour)
		name := string(rune('a'+i)) + ".txt"
		writeTree(t, legacyRoot, map[string]string{"live-" + name: "x"})
		if _, err := lg.Bury("id1", filepath.Join(legacyRoot, "live-"+name), name, at); err != nil {
			t.Fatal(err)
		}
		writeTree(t, rdir, map[string]string{name: "x"})
		if _, err := rg.Bury(name, at); err != nil {
			t.Fatal(err)
		}
	}
	lp, lerr := lg.Sweep(30, now)
	rp, rerr := rg.Sweep(30, now)
	if lerr != nil || rerr != nil || lp != 2 || rp != 2 {
		t.Fatalf("pruned legacy=%d (%v) root=%d (%v), want 2 and 2", lp, lerr, rp, rerr)
	}
	left, _ := rg.List()
	var got []string
	for _, e := range left {
		got = append(got, e.Meta.Name)
	}
	if strings.Join(got, ",") != "c.txt,d.txt" {
		t.Fatalf("root survivors = %v, want the two youngest (c.txt,d.txt)", got)
	}
	names, _ := lg.ListGraveyard("id1")
	if len(names) != 2 || !strings.HasSuffix(names[0], "__c.txt") && !strings.HasSuffix(names[1], "__c.txt") {
		t.Fatalf("legacy survivors = %v, want c.txt and d.txt", names)
	}
}

// The legacy sweep now removes an expired stamped DIRECTORY (os.Remove would
// have failed ENOTEMPTY): the one behaviour delta of the shared core, pinned.
func TestLegacySweepRemovesExpiredStampedDirectory(t *testing.T) {
	root := t.TempDir()
	lg := NewGraveyard(root)
	old := graveStamp(graveT0)
	writeTree(t, root, map[string]string{
		"graveyard/id1/" + old + "__d/inner":   "x",
		"graveyard/id1/" + old + "__plain.txt": "y",
	})
	n, err := lg.Sweep(30, graveT0.Add(40*24*time.Hour))
	if err != nil || n != 2 {
		t.Fatalf("Sweep = (%d, %v), want (2, nil)", n, err)
	}
	if _, err := os.Stat(filepath.Join(root, "graveyard/id1")); !os.IsNotExist(err) {
		t.Fatalf("emptied bucket left behind: %v", err)
	}
}

// Sweep of a buried DIRECTORY needs RemoveAll, counts one payload, drops the
// emptied bucket and, once old enough, its orphaned sidecar.
func TestRootGraveyardSweepRemovesBuriedDirectoryAndSidecar(t *testing.T) {
	g, _, dir := newRootGrave(t)
	writeTree(t, dir, map[string]string{"d/x/y": "1", "d/z": "2"})
	at := time.Now().UTC().Add(-40 * 24 * time.Hour)
	if _, err := g.Bury("d", at); err != nil {
		t.Fatal(err)
	}
	// the sidecar was just written: inside the grace window it is left alone
	n, err := g.Sweep(30, time.Now())
	if err != nil || n != 1 {
		t.Fatalf("Sweep = (%d, %v), want (1, nil)", n, err)
	}
	if left := graveTop(t, dir); len(left) != 1 || !strings.HasSuffix(left[0], ".json") {
		t.Fatalf("after the payload sweep want only the young sidecar, got %v", left)
	}
	// an hour later the orphan is past its grace
	if _, err := g.Sweep(30, time.Now().Add(time.Hour)); err != nil {
		t.Fatal(err)
	}
	if left := graveTop(t, dir); len(left) != 0 {
		t.Fatalf("orphan sidecar survived: %v", left)
	}
}

// A crash between sidecar and rename leaves an orphan sidecar; a legacy or
// hand-placed payload has no sidecar; a corrupt sidecar describes nothing.
// List and Sweep must tolerate all of them.
func TestRootGraveyardToleratesOrphansBothWays(t *testing.T) {
	g, _, dir := newRootGrave(t)
	old := graveStamp(graveT0)
	orphanID, noMetaID, badMetaID := strings.Repeat("1", 32), strings.Repeat("2", 32), strings.Repeat("3", 32)
	writeTree(t, dir, map[string]string{
		".graveyard/" + orphanID + ".json":                    `{"orig_path":"gone.txt"}`,
		".graveyard/" + noMetaID + "/" + old + "__legacy.txt": "payload",
		".graveyard/" + badMetaID + "/" + old + "__bad.txt":   "payload",
		".graveyard/" + badMetaID + ".json":                   "{not json",
	})
	sweepNow := graveT0.Add(140 * 24 * time.Hour) // the sweep's clock, not the wall clock
	past := sweepNow.Add(-2 * time.Hour)
	if err := os.Chtimes(filepath.Join(dir, ".graveyard/"+orphanID+".json"), past, past); err != nil {
		t.Fatal(err)
	}
	list, err := g.List()
	if err != nil || len(list) != 2 {
		t.Fatalf("List = (%v, %v), want the 2 payloads", list, err)
	}
	for _, e := range list {
		if e.HasMeta {
			t.Errorf("%s reports meta it does not have", e.Name)
		}
	}
	n, err := g.Sweep(30, sweepNow)
	if err != nil || n != 2 {
		t.Fatalf("Sweep = (%d, %v), want (2, nil): an orphan sidecar must not count", n, err)
	}
	if _, err := os.Stat(filepath.Join(dir, ".graveyard/"+orphanID+".json")); !os.IsNotExist(err) {
		t.Fatalf("old orphan sidecar survived: %v", err)
	}
}

// A user file named like the old sidecar suffix must be an ordinary payload:
// listed, swept by age, and counted by the size bound.
func TestRootGraveyardPayloadNamedLikeSidecar(t *testing.T) {
	g, _, dir := newRootGrave(t)
	writeTree(t, dir, map[string]string{"settings.orig.json": strings.Repeat("x", 100), "a.json": "{}"})
	for _, n := range []string{"settings.orig.json", "a.json"} {
		if _, err := g.Bury(n, graveT0); err != nil {
			t.Fatal(err)
		}
	}
	list, _ := g.List()
	if len(list) != 2 {
		t.Fatalf("List = %d entries, want 2 (a payload ending .json must not vanish)", len(list))
	}
	rep, err := g.SweepBounded(0, 50, graveT0)
	if err != nil || len(rep.Oversized) != 1 || rep.Oversized[0].Meta.Name != "settings.orig.json" {
		t.Fatalf("size bound did not see the payload: %+v, %v", rep, err)
	}
	n, err := g.Sweep(30, graveT0.Add(40*24*time.Hour))
	if err != nil || n != 2 {
		t.Fatalf("Sweep = (%d, %v), want (2, nil)", n, err)
	}
}

// An unreadable subdirectory must not stop the delete: the counts are flagged
// partial instead (a best-effort count never outranks the delete).
func TestRootGraveyardUnreadableSubdirDoesNotBlockBury(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root reads a 0000 directory; TestRootGraveyardMeasureBudget covers Partial as root")
	}
	g, _, dir := newRootGrave(t)
	writeTree(t, dir, map[string]string{"d/ok": "123", "d/locked/f": "456"})
	locked := filepath.Join(dir, "d/locked")
	if err := os.Chmod(locked, 0); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(filepath.Join(dir, DefaultRootGraveyardDir), 0o700) })
	ent, err := g.Bury("d", graveT0)
	if err != nil {
		t.Fatalf("Bury refused over an unreadable subdir: %v", err)
	}
	_ = os.Chmod(filepath.Join(dir, ent.Path, "locked"), 0o755)
	if !ent.Meta.Partial {
		t.Fatalf("meta not flagged partial: %+v", ent.Meta)
	}
}

// A walk past the budget is flagged Partial, and SweepBounded completes the
// sidecar off the request path so the walk happens once.
func TestRootGraveyardMeasureBudgetThenSweepCompletes(t *testing.T) {
	g, _, dir := newRootGrave(t)
	old := measureBudget
	measureBudget = 3
	t.Cleanup(func() { measureBudget = old })
	files := map[string]string{}
	for i := 0; i < 10; i++ {
		files[fmt.Sprintf("d/f%d", i)] = "12345"
	}
	writeTree(t, dir, files)
	ent, err := g.Bury("d", graveT0)
	if err != nil || !ent.Meta.Partial || ent.Meta.Entries > 4 {
		t.Fatalf("Bury = (%+v, %v), want a partial lower bound", ent.Meta, err)
	}
	measureBudget = old
	rep, err := g.SweepBounded(0, 1<<30, graveT0)
	if err != nil || rep.Bytes != 50 {
		t.Fatalf("SweepBounded = (%+v, %v), want the completed 50 bytes", rep, err)
	}
	list, _ := g.List()
	if len(list) != 1 || list[0].Meta.Partial || list[0].Meta.Entries != 11 || list[0].Meta.Bytes != 50 {
		t.Fatalf("sidecar not completed: %+v", list)
	}
}

func buryN(t *testing.T, g RootGraveyard, dir, name string, n int, at time.Time) {
	t.Helper()
	writeTree(t, dir, map[string]string{name: strings.Repeat("x", n)})
	if _, err := g.Bury(name, at); err != nil {
		t.Fatal(err)
	}
}

func TestRootGraveyardSweepBoundedBySize(t *testing.T) {
	g, _, dir := newRootGrave(t)
	for i, name := range []string{"a", "b", "c"} {
		buryN(t, g, dir, name, 100, graveT0.Add(time.Duration(i)*time.Hour))
	}
	// Nothing is old enough for the age pass; 300 B > 250 B drops the oldest only.
	rep, err := g.SweepBounded(30, 250, graveT0.Add(24*time.Hour))
	if err != nil || rep.Pruned != 1 || rep.Bytes != 200 {
		t.Fatalf("SweepBounded = (%+v, %v), want 1 pruned, 200 bytes left", rep, err)
	}
	left, _ := g.List()
	if len(left) != 2 || left[0].Meta.Name != "b" {
		t.Fatalf("survivors = %+v, want b and c", left)
	}
	if _, err := os.Stat(filepath.Join(dir, DefaultRootGraveyardDir, "a.json")); err == nil {
		t.Fatal("size pass left the evicted entry's sidecar")
	}
}

// The age pass of SweepBounded: an old entry goes even when the size is fine.
func TestRootGraveyardSweepBoundedAgePass(t *testing.T) {
	g, _, dir := newRootGrave(t)
	buryN(t, g, dir, "old", 10, graveT0)
	buryN(t, g, dir, "new", 10, graveT0.Add(50*24*time.Hour))
	rep, err := g.SweepBounded(30, 1000, graveT0.Add(60*24*time.Hour))
	if err != nil || rep.Pruned != 1 {
		t.Fatalf("SweepBounded = (%+v, %v), want the old entry aged out", rep, err)
	}
	if left, _ := g.List(); len(left) != 1 || left[0].Meta.Name != "new" {
		t.Fatalf("survivors = %+v", left)
	}
}

// An entry bigger than the cap is exempt from the size pass and surfaced; it
// must not take the older, smaller entries with it.
func TestRootGraveyardSweepBoundedOversizedEntry(t *testing.T) {
	g, _, dir := newRootGrave(t)
	buryN(t, g, dir, "a", 1, graveT0)
	buryN(t, g, dir, "b", 1, graveT0.Add(time.Hour))
	buryN(t, g, dir, "big", 12, graveT0.Add(2*time.Hour))
	rep, err := g.SweepBounded(30, 10, graveT0.Add(24*time.Hour))
	if err != nil || rep.Pruned != 0 || len(rep.Oversized) != 1 || rep.Oversized[0].Meta.Name != "big" || rep.Bytes != 2 {
		t.Fatalf("cap 10 over {1,1,12}: %+v, %v; want nothing evicted and big surfaced", rep, err)
	}
	if left, _ := g.List(); len(left) != 3 {
		t.Fatalf("entries lost: %d left", len(left))
	}
}

func TestRootGraveyardSweepBoundedEvictsOldestKeepsOversized(t *testing.T) {
	g, _, dir := newRootGrave(t)
	buryN(t, g, dir, "a", 6, graveT0)
	buryN(t, g, dir, "b", 6, graveT0.Add(time.Hour))
	buryN(t, g, dir, "big", 12, graveT0.Add(2*time.Hour))
	rep, err := g.SweepBounded(30, 10, graveT0.Add(24*time.Hour))
	if err != nil || rep.Pruned != 1 || rep.Bytes != 6 || len(rep.Oversized) != 1 {
		t.Fatalf("cap 10 over {6,6,12}: %+v, %v; want the oldest evicted only", rep, err)
	}
	var names []string
	left, _ := g.List()
	for _, e := range left {
		names = append(names, e.Meta.Name)
	}
	if strings.Join(names, ",") != "b,big" {
		t.Fatalf("survivors = %v, want b,big", names)
	}
}

// A hand-placed multi-payload bucket with no sidecar is measured and counted
// as ONE bucket (removing it once, not once per payload).
func TestRootGraveyardSweepBoundedLegacyMultiPayloadBucket(t *testing.T) {
	g, _, dir := newRootGrave(t)
	s1, s2 := graveStamp(graveT0), graveStamp(graveT0.Add(time.Minute))
	writeTree(t, dir, map[string]string{
		".graveyard/" + strings.Repeat("4", 32) + "/" + s1 + "__x": strings.Repeat("x", 100),
		".graveyard/" + strings.Repeat("4", 32) + "/" + s2 + "__y": strings.Repeat("y", 100),
	})
	buryN(t, g, dir, "z", 100, graveT0.Add(time.Hour))
	rep, err := g.SweepBounded(30, 250, graveT0.Add(2*time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	if rep.Pruned != 2 || rep.Bytes != 100 {
		t.Fatalf("SweepBounded = %+v, want the 2-payload bucket removed once (2 pruned, 100 left)", rep)
	}
}

// Failure path of Bury: the move is refused, so the original stays, and no
// bucket or sidecar is left behind. (The kernel EPERM case is the sticky rig.)
func TestRootGraveyardFailedMoveLeavesNothing(t *testing.T) {
	g, _, dir := newRootGrave(t)
	writeTree(t, dir, map[string]string{"keep.txt": "x"})
	g.rename = func(string, string) error { return syscall.EPERM }
	if _, err := g.Bury("keep.txt", graveT0); !errors.Is(err, syscall.EPERM) {
		t.Fatalf("Bury err = %v, want EPERM", err)
	}
	if _, err := os.Stat(filepath.Join(dir, "keep.txt")); err != nil {
		t.Fatalf("original lost: %v", err)
	}
	if left := graveTop(t, dir); len(left) != 0 {
		t.Fatalf("failed Bury left %v", left)
	}
}

// Crash ordering: the sidecar is on disk BEFORE the payload moves.
func TestRootGraveyardSidecarExistsBeforeMove(t *testing.T) {
	g, r, dir := newRootGrave(t)
	writeTree(t, dir, map[string]string{"f": "x"})
	real := g.rename
	sawSidecar := false
	g.rename = func(o, n string) error {
		es, _ := os.ReadDir(filepath.Join(dir, DefaultRootGraveyardDir))
		for _, e := range es {
			sawSidecar = sawSidecar || strings.HasSuffix(e.Name(), ".json")
		}
		return real(o, n)
	}
	_ = r
	if _, err := g.Bury("f", graveT0); err != nil {
		t.Fatal(err)
	}
	if !sawSidecar {
		t.Fatal("payload moved before its sidecar existed")
	}
}

// A sweep that removes the just-created empty bucket must not fail the delete.
func TestRootGraveyardBuryRetriesWhenBucketSweptAway(t *testing.T) {
	g, r, dir := newRootGrave(t)
	writeTree(t, dir, map[string]string{"f": "x"})
	real := g.rename
	calls := 0
	g.rename = func(o, n string) error {
		calls++
		if calls == 1 {
			_ = r.RemoveAll(path.Dir(n)) // the sweep wins the race
		}
		return real(o, n)
	}
	if _, err := g.Bury("f", graveT0); err != nil {
		t.Fatalf("Bury did not recover from a swept bucket: %v", err)
	}
	if calls != 2 {
		t.Fatalf("rename attempts = %d, want 2", calls)
	}
}

func TestRootGraveyardPreserveKeepsOriginal(t *testing.T) {
	g, _, dir := newRootGrave(t)
	writeTree(t, dir, map[string]string{"f.txt": "data", "d/x": "1"})
	ent, err := g.Preserve("f.txt", graveT0)
	if err != nil {
		t.Fatal(err)
	}
	if b, _ := os.ReadFile(filepath.Join(dir, "f.txt")); string(b) != "data" {
		t.Fatalf("original disturbed: %q", b)
	}
	a, _ := os.Stat(filepath.Join(dir, "f.txt"))
	b, _ := os.Stat(filepath.Join(dir, ent.Path))
	if !os.SameFile(a, b) {
		t.Fatal("preserved copy is not the same inode (a hard link)")
	}
	if _, err := g.Preserve("d", graveT0); err == nil {
		t.Fatal("preserving a directory accepted")
	}
	if err := g.Discard(ent); err != nil {
		t.Fatal(err)
	}
	if left := graveTop(t, dir); len(left) != 0 {
		t.Fatalf("Discard left %v", left)
	}
}

// Sidecar JSON round trip keeps every field (Phase 4 restore reads them).
func TestRootEntryMetaJSONShape(t *testing.T) {
	raw, _ := json.Marshal(RootEntryMeta{OrigPath: "a/b", Name: "b", Payload: "p", Entries: 3, Bytes: 9, Partial: true})
	for _, k := range []string{`"orig_path":"a/b"`, `"payload":"p"`, `"entries":3`, `"partial":true`} {
		if !strings.Contains(string(raw), k) {
			t.Errorf("sidecar JSON lacks %s: %s", k, raw)
		}
	}
}

// ---- Sticky directory + foreign-owned file (kernel EPERM) ----
//
// Needs two real uids, so it runs only as root, re-executing a COPY of the test
// binary (in a 0755 directory: the go-build dir is 0700 and the unprivileged
// uid could not exec the original) as an unprivileged uid. Rig command:
//
//	go test -c -o /var/tmp/kit.test ./storage && \
//	  sudo env FILEAGENT_REQUIRE_PRIV=1 /var/tmp/kit.test -test.run Sticky -test.v
//
// With FILEAGENT_REQUIRE_PRIV=1 a missing privilege FAILS instead of skipping,
// so a green run can never be a silent skip.
func TestRootGraveyardStickyForeignOwner(t *testing.T) {
	if os.Geteuid() != 0 {
		if os.Getenv("FILEAGENT_REQUIRE_PRIV") == "1" {
			t.Fatal("FILEAGENT_REQUIRE_PRIV=1 but not root: the sticky rig did not run")
		}
		t.Skip("needs root to create a foreign-owned file and drop to another uid (rig: see comment)")
	}
	const owner, actor = 40001, 40002
	base, err := os.MkdirTemp("", "sticky")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(base) })
	_ = os.Chmod(base, 0o755)
	self, _ := os.Executable()
	helper := filepath.Join(base, "helper.test")
	if err := copyFile(self, helper, 0o755); err != nil {
		t.Fatal(err)
	}
	dir := filepath.Join(base, "sticky")
	if err := os.Mkdir(dir, 0o777); err != nil {
		t.Fatal(err)
	}
	// Go drops a raw 0o1000 from a perm; the sticky bit is os.ModeSticky.
	if err := os.Chmod(dir, 0o777|os.ModeSticky); err != nil {
		t.Fatal(err)
	}
	if fi, _ := os.Stat(dir); fi.Mode()&os.ModeSticky == 0 {
		t.Fatal("test setup: sticky bit not set")
	}
	mk := func(name string, uid int) string {
		p := filepath.Join(dir, name)
		_ = os.WriteFile(p, []byte("x"), 0o666)
		if err := os.Chown(p, uid, uid); err != nil {
			t.Fatal(err)
		}
		return p
	}
	victim := mk("victim", owner)
	mine := mk("mine", actor)
	run := func(file string) string {
		cmd := exec.Command(helper, "-test.run=^TestHelperBuryAsOtherUser$")
		cmd.Env = append(os.Environ(), "GRAVE_HELPER_DIR="+dir, "GRAVE_HELPER_FILE="+file)
		cmd.SysProcAttr = &syscall.SysProcAttr{Credential: &syscall.Credential{Uid: actor, Gid: actor}}
		out, _ := cmd.CombinedOutput()
		return string(out)
	}
	// foreign-owned: the kernel refuses, nothing is left behind
	if out := run("victim"); !strings.Contains(out, "HELPER-EPERM") {
		t.Fatalf("foreign-owned bury was not refused with EPERM: %s", out)
	}
	if _, err := os.Stat(victim); err != nil {
		t.Fatalf("victim vanished: %v", err)
	}
	// negative control: the actor's OWN file in the same sticky dir buries fine,
	// so the refusal above is the sticky bit and not a broken helper
	if out := run("mine"); !strings.Contains(out, "HELPER-BURIED") {
		t.Fatalf("own file in sticky dir was refused (the rig is broken, not the code): %s", out)
	}
	if _, err := os.Stat(mine); !os.IsNotExist(err) {
		t.Fatalf("own file was not buried: %v", err)
	}
}

func copyFile(src, dst string, mode os.FileMode) error {
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer in.Close()
	out, err := os.OpenFile(dst, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, mode)
	if err != nil {
		return err
	}
	if _, err := io.Copy(out, in); err != nil {
		_ = out.Close()
		return err
	}
	return out.Close()
}

func TestHelperBuryAsOtherUser(t *testing.T) {
	dir, file := os.Getenv("GRAVE_HELPER_DIR"), os.Getenv("GRAVE_HELPER_FILE")
	if dir == "" {
		t.Skip("helper process only")
	}
	r, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	g, _ := NewRootGraveyard(r, "")
	_, err = g.Bury(file, graveT0)
	switch {
	case err == nil:
		fmt.Println("HELPER-BURIED")
	case errors.Is(err, syscall.EPERM):
		fmt.Println("HELPER-EPERM")
	default:
		t.Fatalf("Bury err = %v", err)
	}
}
