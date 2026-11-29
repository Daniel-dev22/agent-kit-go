package storage

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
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
	list, err := g.List()
	if err != nil || len(list) != 1 {
		t.Fatalf("List = (%v, %v)", list, err)
	}
	got := list[0]
	if !got.HasMeta || got.Meta.OrigPath != "docs/a/report.txt" || got.Meta.Entries != 1 ||
		got.Meta.Bytes != 5 || got.Meta.IsDir || got.Path != ent.Path ||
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
	if ent.Meta.Entries != 6 || ent.Meta.Bytes != 9 || !ent.Meta.IsDir {
		t.Fatalf("meta = %+v", ent.Meta)
	}
}

func TestRootGraveyardRefusals(t *testing.T) {
	g, _, dir := newRootGrave(t)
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
}

// One sweep core: the legacy path Graveyard and the os.Root one prune the same
// stamps from an equivalent layout, with the same counts and survivors.
func TestSweepCoreSharedByBothGraveyards(t *testing.T) {
	now := graveT0.Add(100 * 24 * time.Hour)
	// legacy: graveyard/<fileID>/<iso>__<name>
	legacyRoot := t.TempDir()
	lg := NewGraveyard(legacyRoot)
	// root: .graveyard/<bucket>/<iso>__<name> (+ sidecar)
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
	if len(left) != 2 {
		t.Fatalf("root survivors = %d, want 2", len(left))
	}
	if names, _ := lg.ListGraveyard("id1"); len(names) != 2 {
		t.Fatalf("legacy survivors = %v", names)
	}
}

// Sweep of a buried DIRECTORY needs RemoveAll (the legacy os.Remove would fail
// ENOTEMPTY), removes its sidecar beside it, counts one payload, and drops the
// emptied bucket.
func TestRootGraveyardSweepRemovesBuriedDirectory(t *testing.T) {
	g, _, dir := newRootGrave(t)
	writeTree(t, dir, map[string]string{"d/x/y": "1", "d/z": "2"})
	if _, err := g.Bury("d", graveT0); err != nil {
		t.Fatal(err)
	}
	n, err := g.Sweep(30, graveT0.Add(31*24*time.Hour))
	if err != nil || n != 1 {
		t.Fatalf("Sweep = (%d, %v), want (1, nil)", n, err)
	}
	if es, _ := os.ReadDir(filepath.Join(dir, DefaultRootGraveyardDir)); len(es) != 0 {
		t.Fatalf("bucket/sidecar left behind: %v", es)
	}
}

// A crash between sidecar and rename leaves an orphan sidecar; a legacy or
// hand-placed payload has no sidecar. Both must be tolerated by List and Sweep.
func TestRootGraveyardToleratesOrphansBothWays(t *testing.T) {
	g, _, dir := newRootGrave(t)
	old := graveStamp(graveT0)
	writeTree(t, dir, map[string]string{
		".graveyard/orphanmeta/" + old + "__gone.txt.orig.json": `{"orig_path":"gone.txt"}`,
		".graveyard/nometa/" + old + "__legacy.txt":             "payload",
		".graveyard/badmeta/" + old + "__bad.txt":               "payload",
		".graveyard/badmeta/" + old + "__bad.txt.orig.json":     "{not json",
	})
	list, err := g.List()
	if err != nil || len(list) != 2 {
		t.Fatalf("List = (%v, %v), want the 2 payloads", list, err)
	}
	for _, e := range list {
		if e.HasMeta {
			t.Errorf("%s reports meta it does not have", e.Name)
		}
	}
	n, err := g.Sweep(30, graveT0.Add(40*24*time.Hour))
	if err != nil || n != 2 {
		t.Fatalf("Sweep = (%d, %v), want (2, nil): orphan sidecar must not count", n, err)
	}
	if es, _ := os.ReadDir(filepath.Join(dir, DefaultRootGraveyardDir)); len(es) != 0 {
		t.Fatalf("orphans survived: %v", es)
	}
}

func TestRootGraveyardSweepBoundedBySize(t *testing.T) {
	g, _, dir := newRootGrave(t)
	for i, name := range []string{"a", "b", "c"} {
		writeTree(t, dir, map[string]string{name: strings.Repeat("x", 100)})
		if _, err := g.Bury(name, graveT0.Add(time.Duration(i)*time.Hour)); err != nil {
			t.Fatal(err)
		}
	}
	// Nothing is old enough for the age pass; 300 B > 250 B drops the oldest only.
	n, err := g.SweepBounded(30, 250, graveT0.Add(24*time.Hour))
	if err != nil || n != 1 {
		t.Fatalf("SweepBounded = (%d, %v), want (1, nil)", n, err)
	}
	left, _ := g.List()
	if len(left) != 2 || left[0].Meta.Name != "b" {
		t.Fatalf("survivors = %+v, want b and c", left)
	}
}

// Sticky directory + foreign-owned file: the rename must be refused by the
// kernel, surface as EPERM, and leave the file and no bucket behind. Needs a
// second uid, so it runs only as root (the Pi rig) and re-execs itself as the
// unprivileged user; skipped otherwise because a skip proves nothing, so the
// hand-off states where it actually ran.
func TestRootGraveyardStickyForeignOwner(t *testing.T) {
	if os.Geteuid() != 0 {
		t.Skip("needs root to create a foreign-owned file and drop to another uid")
	}
	dir, err := os.MkdirTemp("", "sticky")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	const owner, actor = 40001, 40002
	// Go drops a raw 0o1000 from a perm; the sticky bit is os.ModeSticky.
	if err := os.Chmod(dir, 0o777|os.ModeSticky); err != nil {
		t.Fatal(err)
	}
	if fi, _ := os.Stat(dir); fi.Mode()&os.ModeSticky == 0 {
		t.Fatal("test setup: sticky bit not set")
	}
	victim := filepath.Join(dir, "victim")
	_ = os.WriteFile(victim, []byte("x"), 0o666)
	if err := os.Chown(victim, owner, owner); err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(os.Args[0], "-test.run=^TestHelperBuryAsOtherUser$")
	cmd.Env = append(os.Environ(), "GRAVE_HELPER_DIR="+dir)
	cmd.SysProcAttr = &syscall.SysProcAttr{Credential: &syscall.Credential{Uid: actor, Gid: actor}}
	out, err := cmd.CombinedOutput()
	if err != nil || !strings.Contains(string(out), "HELPER-EPERM") {
		t.Fatalf("helper: err=%v out=%s", err, out)
	}
	if _, err := os.Stat(victim); err != nil {
		t.Fatalf("victim vanished: %v", err)
	}
	if es, _ := os.ReadDir(filepath.Join(dir, DefaultRootGraveyardDir)); len(es) != 0 {
		t.Fatalf("failed bury left %d entries", len(es))
	}
}

func TestHelperBuryAsOtherUser(t *testing.T) {
	dir := os.Getenv("GRAVE_HELPER_DIR")
	if dir == "" {
		t.Skip("helper process only")
	}
	r, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	g, _ := NewRootGraveyard(r, "")
	_, err = g.Bury("victim", graveT0)
	if !errors.Is(err, syscall.EPERM) {
		t.Fatalf("Bury err = %v, want EPERM", err)
	}
	fmt.Println("HELPER-EPERM")
}
