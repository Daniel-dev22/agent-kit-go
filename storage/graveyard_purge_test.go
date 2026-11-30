package storage

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// TotalBytes counts everything still in the graveyard, the oversized entry included: it is what a
// purge could unlink, and Bytes (oversized excluded) understated exactly the case a full disk is.
func TestRootGraveyardSweepBoundedTotalIncludesOversized(t *testing.T) {
	g, _, dir := newRootGrave(t)
	buryN(t, g, dir, "a", 6, graveT0)
	buryN(t, g, dir, "b", 6, graveT0.Add(time.Hour))
	buryN(t, g, dir, "big", 12, graveT0.Add(2*time.Hour))
	rep, err := g.SweepBounded(30, 10, graveT0.Add(24*time.Hour))
	if err != nil || !rep.Sized || rep.Bytes != 6 || rep.TotalBytes != 18 || rep.TotalPartial {
		t.Fatalf("SweepBounded = (%+v, %v), want Sized, Bytes 6 (b), TotalBytes 18 (b + big) after evicting a", rep, err)
	}
}

// An empty graveyard is a measured zero. K5: a disabled bound (maxBytes 0) still MEASURES, so a
// full disk can be told what a purge may reclaim; only eviction is skipped and nothing is oversized.
func TestRootGraveyardSweepBoundedSizedFlag(t *testing.T) {
	g, _, dir := newRootGrave(t)
	rep, err := g.SweepBounded(30, 10, graveT0)
	if err != nil || !rep.Sized || rep.TotalBytes != 0 {
		t.Fatalf("empty graveyard: %+v, %v; want Sized with 0 bytes", rep, err)
	}
	buryN(t, g, dir, "a", 6, graveT0)
	rep, err = g.SweepBounded(30, 0, graveT0)
	if err != nil || !rep.Sized || rep.TotalBytes != 6 || rep.Bytes != 6 || len(rep.Oversized) != 0 || rep.Pruned != 0 {
		t.Fatalf("maxBytes 0: %+v, %v; want Sized, TotalBytes 6, nothing oversized or evicted", rep, err)
	}
}

// L3: a partial entry is completed with ONE walk of its payload, not one for the bytes and a
// second for the entry count.
func TestRootGraveyardSweepBoundedWalksAPartialEntryOnce(t *testing.T) {
	g, _, dir := newRootGrave(t)
	old := measureBudget
	measureBudget = 3
	t.Cleanup(func() { measureBudget = old })
	files := map[string]string{}
	for _, n := range []string{"f0", "f1", "f2", "f3", "f4", "f5"} {
		files["d/"+n] = "12345"
	}
	writeTree(t, dir, files)
	if _, err := g.Bury("d", graveT0); err != nil {
		t.Fatal(err)
	}
	measureBudget = old
	before := measureWalks.Load()
	if _, err := g.SweepBounded(0, 1<<30, graveT0); err != nil {
		t.Fatal(err)
	}
	if got := measureWalks.Load() - before; got != 1 {
		t.Fatalf("SweepBounded walked the partial entry %d times, want 1", got)
	}
}

func mustBury(t *testing.T, g RootGraveyard, rel string, at time.Time) RootEntry {
	t.Helper()
	e, err := g.Bury(rel, at)
	if err != nil {
		t.Fatal(err)
	}
	return e
}

func TestRootGraveyardPurgeUnlinksTheEntryAndIsIdempotent(t *testing.T) {
	g, _, dir := newRootGrave(t)
	writeTree(t, dir, map[string]string{"d/x/y": "123", "d/z": "45", "keep.txt": "k", "other": "o"})
	e1 := mustBury(t, g, "d", graveT0)
	e2 := mustBury(t, g, "other", graveT0.Add(time.Hour))
	other := filepath.Join(dir, DefaultRootGraveyardDir, e2.ID+rootGraveMetaSuffix)
	sidecarBefore, err := os.ReadFile(other)
	if err != nil {
		t.Fatal(err)
	}

	res, err := g.Purge(e1.ID)
	if err != nil || res.Buckets != 1 || res.Bytes != 5 || res.Entries != 5 || res.Partial {
		t.Fatalf("Purge = (%+v, %v), want 1 bucket, 5 bytes, 5 entries (bucket, d, x, y, z)", res, err)
	}
	for _, p := range []string{e1.ID, e1.ID + rootGraveMetaSuffix} {
		if _, serr := os.Lstat(filepath.Join(dir, DefaultRootGraveyardDir, p)); !os.IsNotExist(serr) {
			t.Fatalf("%s survived the purge: %v", p, serr)
		}
	}
	// Writes nothing else: the other entry's sidecar is byte-identical and nothing new appeared.
	if after, _ := os.ReadFile(other); string(after) != string(sidecarBefore) {
		t.Fatal("purge rewrote another entry's sidecar")
	}
	if top := graveTop(t, dir); len(top) != 2 {
		t.Fatalf("graveyard holds %v, want only the other entry and its sidecar", top)
	}
	if _, serr := os.Stat(filepath.Join(dir, "keep.txt")); serr != nil {
		t.Fatalf("purge touched a user file: %v", serr)
	}

	again, err := g.Purge(e1.ID)
	if err != nil || again != (PurgeResult{}) {
		t.Fatalf("second Purge = (%+v, %v), want a zero result and nil", again, err)
	}
}

// The id is one minted bucket id and nothing else: a fragment that would resolve outside the
// graveyard is refused before the filesystem is touched. NEGATIVE CONTROL: with the validBucketID
// gate removed, "../victim" resolves to <root>/victim and this test fails.
func TestRootGraveyardPurgeRefusesAnythingButABucketID(t *testing.T) {
	g, _, dir := newRootGrave(t)
	writeTree(t, dir, map[string]string{"victim": "v", "sub/victim": "v"})
	mustBury(t, g, "sub/victim", graveT0)
	for _, id := range []string{
		"", ".", "..", "../victim", "../../victim", "a/b", "/victim",
		strings.Repeat("a", 31), strings.Repeat("a", 33), strings.Repeat("A", 32), strings.Repeat("g", 32),
		DefaultRootGraveyardDir, "victim",
	} {
		if _, err := g.Purge(id); !errors.Is(err, ErrInvalidEntryID) {
			t.Fatalf("Purge(%q) = %v, want ErrInvalidEntryID", id, err)
		}
	}
	if _, err := os.Stat(filepath.Join(dir, "victim")); err != nil {
		t.Fatalf("a refused id removed a user file: %v", err)
	}
	if left, _ := g.List(); len(left) != 1 {
		t.Fatalf("a refused id removed buried entries: %+v", left)
	}
}

// A symlink planted where a bucket belongs is unlinked, never followed: the directory it points
// at inside the root survives. This is the escape that matters (os.Root already stops one that
// leaves the root).
func TestRootGraveyardPurgeNeverFollowsASymlinkBucket(t *testing.T) {
	g, _, dir := newRootGrave(t)
	writeTree(t, dir, map[string]string{"precious/data": "keep me"})
	if err := os.MkdirAll(filepath.Join(dir, DefaultRootGraveyardDir), 0o700); err != nil {
		t.Fatal(err)
	}
	id := strings.Repeat("ab", 16)
	link := filepath.Join(dir, DefaultRootGraveyardDir, id)
	if err := os.Symlink("../precious", link); err != nil {
		t.Fatal(err)
	}
	res, err := g.Purge(id)
	if err != nil || res.Bytes != 0 {
		t.Fatalf("Purge = (%+v, %v), want the link unlinked with no bytes counted", res, err)
	}
	if _, serr := os.Lstat(link); !os.IsNotExist(serr) {
		t.Fatalf("the link survived: %v", serr)
	}
	if b, rerr := os.ReadFile(filepath.Join(dir, "precious", "data")); rerr != nil || string(b) != "keep me" {
		t.Fatalf("purge followed the link into a user directory: %q, %v", b, rerr)
	}
}

func TestRootGraveyardPurgeAllEmptiesTheGraveyard(t *testing.T) {
	g, _, dir := newRootGrave(t)
	if res, err := g.PurgeAll(); err != nil || res != (PurgeResult{}) {
		t.Fatalf("PurgeAll on a missing graveyard = (%+v, %v), want zero and nil", res, err)
	}
	writeTree(t, dir, map[string]string{"a": "12", "d/b": "345", "keep": "k"})
	mustBury(t, g, "a", graveT0)
	mustBury(t, g, "d", graveT0.Add(time.Hour))
	// A hand-placed bucket and a crashed atomic write go too.
	writeTree(t, dir, map[string]string{
		DefaultRootGraveyardDir + "/" + strings.Repeat("ab", 16) + "/" + graveStamp(graveT0) + "__x": "123456",
		DefaultRootGraveyardDir + "/" + strings.Repeat("cd", 16) + ".json.0badc0de.tmp":              "junk",
	})
	res, err := g.PurgeAll()
	if err != nil || res.Buckets != 3 || res.Bytes != 11 || res.Partial {
		t.Fatalf("PurgeAll = (%+v, %v), want 3 buckets and 11 bytes (2 + 3 + 6)", res, err)
	}
	if top := graveTop(t, dir); len(top) != 0 {
		t.Fatalf("graveyard still holds %v", top)
	}
	if _, serr := os.Stat(filepath.Join(dir, "keep")); serr != nil {
		t.Fatalf("PurgeAll touched a user file: %v", serr)
	}
}

func TestRootGraveyardEntryMeta(t *testing.T) {
	g, _, dir := newRootGrave(t)
	writeTree(t, dir, map[string]string{"a": "12345"})
	e := mustBury(t, g, "a", graveT0)
	m, ok := g.EntryMeta(e.ID)
	if !ok || m.Bytes != 5 || m.OrigPath != "a" {
		t.Fatalf("EntryMeta = (%+v, %v), want the 5-byte entry for a", m, ok)
	}
	for _, id := range []string{"", "../a", strings.Repeat("0", 32)} {
		if _, ok := g.EntryMeta(id); ok {
			t.Fatalf("EntryMeta(%q) answered for an id with no entry", id)
		}
	}
}
