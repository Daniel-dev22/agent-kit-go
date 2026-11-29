package storage

import (
	"io/fs"
	"os"
	"path"
	"time"
)

// graveStampLayout is the filesystem-safe ISO stamp every graveyard entry name
// starts with ("2026-05-14T03-00-00Z"): '-' between H/M/S instead of ':'.
const graveStampLayout = "2006-01-02T15-04-05Z"

// graveStamp is the one place an entry timestamp is formatted; ParseStamp is
// its inverse.
func graveStamp(at time.Time) string { return at.UTC().Format(graveStampLayout) }

// graveFS is the three directory operations the retention sweep needs. One
// sweep core serves both the path-based Graveyard (osGraveFS) and the
// os.Root-based RootGraveyard (rootGraveFS), so retention can never diverge
// between them. Names are slash-separated.
type graveFS interface {
	ReadDir(name string) ([]fs.DirEntry, error)
	// Remove deletes a file or an EMPTY directory. The sweep uses it for a
	// bucket it has just emptied: a concurrent Bury that landed in that bucket
	// makes it non-empty and Remove refuses, where RemoveAll would delete it.
	Remove(name string) error
	// RemoveAll deletes an expired entry, which may be a buried directory.
	RemoveAll(name string) error
}

type osGraveFS struct{}

func (osGraveFS) ReadDir(name string) ([]fs.DirEntry, error) { return os.ReadDir(name) }
func (osGraveFS) Remove(name string) error                   { return os.Remove(name) }
func (osGraveFS) RemoveAll(name string) error                { return os.RemoveAll(name) }

type rootGraveFS struct{ r *os.Root }

func (g rootGraveFS) ReadDir(name string) ([]fs.DirEntry, error) {
	return fs.ReadDir(g.r.FS(), name)
}
func (g rootGraveFS) Remove(name string) error    { return g.r.Remove(name) }
func (g rootGraveFS) RemoveAll(name string) error { return g.r.RemoveAll(name) }

// sweepStamped prunes every <root>/<bucket>/<stamp>__<name> entry whose stamp
// is before cutoff. An entry whose name does not parse is left alone (it is
// not ours to delete). countable, when non-nil, decides whether a pruned name
// counts toward the returned total, so a sidecar removed beside its payload is
// not double-counted. It returns the count pruned and the first error; the
// rest continue best-effort. A missing root is not an error.
func sweepStamped(g graveFS, root string, cutoff time.Time, countable func(name string) bool) (int, error) {
	buckets, err := g.ReadDir(root)
	if err != nil {
		if os.IsNotExist(err) {
			return 0, nil
		}
		return 0, err
	}
	pruned := 0
	var firstErr error
	note := func(err error) {
		if firstErr == nil {
			firstErr = err
		}
	}
	for _, b := range buckets {
		if !b.IsDir() {
			continue
		}
		bucket := path.Join(root, b.Name())
		ents, err := g.ReadDir(bucket)
		if err != nil {
			note(err)
			continue
		}
		for _, e := range ents {
			iso, _, ok := SplitVersionName(e.Name())
			if !ok {
				continue
			}
			t, err := parseGraveStamp(iso)
			if err != nil || !t.Before(cutoff) {
				continue
			}
			if rmErr := g.RemoveAll(path.Join(bucket, e.Name())); rmErr != nil && !os.IsNotExist(rmErr) {
				note(rmErr)
				continue
			}
			if countable == nil || countable(e.Name()) {
				pruned++
			}
		}
		// A bucket this sweep emptied goes too; Remove (not RemoveAll) so a
		// concurrent Bury into it is never lost.
		if remaining, rerr := g.ReadDir(bucket); rerr == nil && len(remaining) == 0 {
			_ = g.Remove(bucket)
		}
	}
	return pruned, firstErr
}
