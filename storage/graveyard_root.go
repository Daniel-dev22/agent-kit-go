package storage

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path"
	"slices"
	"strings"
	"time"
)

// DefaultRootGraveyardDir is the graveyard folder inside the confined root.
// It sits inside the same os.Root as the files it receives, so burying is one
// atomic same-filesystem rename and the root's escape protection covers it.
const DefaultRootGraveyardDir = ".graveyard"

// rootGraveMetaSuffix marks the sidecar written beside each buried payload.
const rootGraveMetaSuffix = ".orig.json"

// ErrInGraveyard is returned when asked to bury the graveyard itself or
// something already inside it.
var ErrInGraveyard = errors.New("storage: path is the graveyard or inside it")

// RootGraveyard is the os.Root variant of Graveyard: delete-to-trash for a
// confined tree. Layout, one bucket per burial:
//
//	<dir>/<bucketID>/<iso>__<sanitizedName>
//	<dir>/<bucketID>/<iso>__<sanitizedName>.orig.json   (original-path sidecar)
//
// The bucket/<iso>__ shape is the legacy Graveyard's, so retention is the one
// shared sweepStamped core. The sidecar is written BEFORE the rename: a crash
// leaves at worst an orphan sidecar (swept by its stamp, ignored by List),
// never a payload whose origin is lost. A payload without a sidecar (legacy or
// hand-placed) still lists, with HasMeta=false, and sweeps by its stamp.
type RootGraveyard struct {
	root *os.Root
	dir  string
}

// NewRootGraveyard binds a graveyard folder (slash-separated, relative, inside
// root) to root. The folder need not exist yet.
func NewRootGraveyard(root *os.Root, dir string) (RootGraveyard, error) {
	if root == nil {
		return RootGraveyard{}, errors.New("storage: NewRootGraveyard requires a root")
	}
	if dir == "" {
		dir = DefaultRootGraveyardDir
	}
	if !fs.ValidPath(dir) || dir == "." {
		return RootGraveyard{}, fmt.Errorf("storage: invalid graveyard dir %q", dir)
	}
	return RootGraveyard{root: root, dir: dir}, nil
}

// Dir returns the graveyard folder relative to the root.
func (g RootGraveyard) Dir() string { return g.dir }

// RootEntryMeta is the original-path sidecar: what Phase 4 restore needs and
// what a recursive-delete confirmation shows.
type RootEntryMeta struct {
	OrigPath  string    `json:"orig_path"`
	Name      string    `json:"name"`
	IsDir     bool      `json:"is_dir"`
	Entries   int64     `json:"entries"` // filesystem entries removed, the buried top entry included
	Bytes     int64     `json:"bytes"`   // regular-file bytes beneath it
	DeletedAt time.Time `json:"deleted_at"`
}

// RootEntry is one buried payload.
type RootEntry struct {
	ID      string // bucket id
	Name    string // <iso>__<name>, the payload's name inside the bucket
	Path    string // payload path relative to the root
	Meta    RootEntryMeta
	HasMeta bool // false: no readable sidecar (legacy, or a crash before it)
}

func newBucketID() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(b[:]), nil
}

// measure counts the entries and regular-file bytes under rel (the top entry
// included) without following symlinks.
func measure(root *os.Root, rel string, top fs.FileInfo) (entries, bytes int64, err error) {
	if !top.IsDir() {
		return 1, top.Size(), nil
	}
	err = fs.WalkDir(root.FS(), rel, func(_ string, d fs.DirEntry, werr error) error {
		if werr != nil {
			return werr
		}
		entries++
		if d.Type().IsRegular() {
			info, ierr := d.Info()
			if ierr != nil {
				return ierr
			}
			bytes += info.Size()
		}
		return nil
	})
	return entries, bytes, err
}

// Bury moves rel (a file or a whole directory) into the graveyard and returns
// the entry. A missing rel is an error satisfying errors.Is(err, fs.ErrNotExist)
// (unlike the legacy Graveyard, a user-initiated delete must say so). A
// foreign-owned entry inside a sticky directory fails with the kernel's EPERM,
// wrapped, and leaves nothing behind.
func (g RootGraveyard) Bury(rel string, at time.Time) (RootEntry, error) {
	rel = path.Clean(rel)
	if !fs.ValidPath(rel) || rel == "." {
		return RootEntry{}, fmt.Errorf("storage: bury %q: invalid path", rel)
	}
	if rel == g.dir || strings.HasPrefix(rel, g.dir+"/") {
		return RootEntry{}, ErrInGraveyard
	}
	top, err := g.root.Lstat(rel)
	if err != nil {
		return RootEntry{}, fmt.Errorf("bury %s: %w", rel, err)
	}
	if at.IsZero() {
		at = time.Now().UTC()
	}
	entries, bytes, err := measure(g.root, rel, top)
	if err != nil {
		return RootEntry{}, fmt.Errorf("bury %s: measure: %w", rel, err)
	}
	id, err := newBucketID()
	if err != nil {
		return RootEntry{}, err
	}
	name := graveStamp(at) + "__" + SanitizeName(path.Base(rel))
	bucket := path.Join(g.dir, id)
	dst := path.Join(bucket, name)
	meta := RootEntryMeta{
		OrigPath: rel, Name: path.Base(rel), IsDir: top.IsDir(),
		Entries: entries, Bytes: bytes, DeletedAt: at.UTC(),
	}
	payload, err := json.Marshal(meta)
	if err != nil {
		return RootEntry{}, err
	}
	if err := g.root.MkdirAll(bucket, 0o700); err != nil {
		return RootEntry{}, fmt.Errorf("bury %s: %w", rel, err)
	}
	if err := rootWriteFileAtomic(g.root, dst+rootGraveMetaSuffix, payload, 0o600); err != nil {
		_ = g.root.RemoveAll(bucket)
		return RootEntry{}, fmt.Errorf("bury %s: sidecar: %w", rel, err)
	}
	if err := g.root.Rename(rel, dst); err != nil {
		_ = g.root.RemoveAll(bucket)
		return RootEntry{}, fmt.Errorf("bury %s: %w", rel, err)
	}
	rootSyncDir(g.root, path.Dir(rel))
	rootSyncDir(g.root, bucket)
	return RootEntry{ID: id, Name: name, Path: dst, Meta: meta, HasMeta: true}, nil
}

func isRootGraveMeta(name string) bool {
	return strings.HasSuffix(name, rootGraveMetaSuffix) || strings.HasSuffix(name, rootGraveMetaSuffix+".tmp")
}

// List returns every buried payload, oldest first. A missing graveyard is an
// empty list. A sidecar that is missing or unreadable degrades that entry to
// HasMeta=false; it never fails the listing.
func (g RootGraveyard) List() ([]RootEntry, error) {
	fsys := g.root.FS()
	buckets, err := fs.ReadDir(fsys, g.dir)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return nil, nil
		}
		return nil, err
	}
	var out []RootEntry
	for _, b := range buckets {
		if !b.IsDir() {
			continue
		}
		bucket := path.Join(g.dir, b.Name())
		ents, err := fs.ReadDir(fsys, bucket)
		if err != nil {
			continue
		}
		for _, e := range ents {
			if isRootGraveMeta(e.Name()) {
				continue
			}
			if _, _, ok := SplitVersionName(e.Name()); !ok {
				continue
			}
			ent := RootEntry{ID: b.Name(), Name: e.Name(), Path: path.Join(bucket, e.Name())}
			if raw, rerr := fs.ReadFile(fsys, ent.Path+rootGraveMetaSuffix); rerr == nil {
				ent.HasMeta = json.Unmarshal(raw, &ent.Meta) == nil
			}
			out = append(out, ent)
		}
	}
	slices.SortFunc(out, func(a, b RootEntry) int { return strings.Compare(a.Name, b.Name) })
	return out, nil
}

// Sweep prunes entries older than keepDays (the legacy retention core, so a
// buried directory goes with RemoveAll and its sidecar beside it). The count
// is of payloads. keepDays <= 0 is a no-op.
func (g RootGraveyard) Sweep(keepDays int, now time.Time) (int, error) {
	if keepDays <= 0 {
		return 0, nil
	}
	cutoff := now.UTC().Add(-time.Duration(keepDays) * 24 * time.Hour)
	return sweepStamped(rootGraveFS{g.root}, g.dir, cutoff, func(n string) bool { return !isRootGraveMeta(n) })
}

// SweepBounded is Sweep plus a size bound: after the age pass, the oldest
// buckets are removed until the recorded bytes fit under maxBytes. Entries
// with no sidecar are measured by walking. maxBytes <= 0 disables the bound.
func (g RootGraveyard) SweepBounded(keepDays int, maxBytes int64, now time.Time) (int, error) {
	pruned, err := g.Sweep(keepDays, now)
	if maxBytes <= 0 {
		return pruned, err
	}
	ents, lerr := g.List()
	if lerr != nil {
		return pruned, errors.Join(err, lerr)
	}
	sizes := make([]int64, len(ents))
	var total int64
	for i, e := range ents {
		if e.HasMeta {
			sizes[i] = e.Meta.Bytes
		} else if info, serr := g.root.Lstat(e.Path); serr == nil {
			_, sizes[i], _ = measure(g.root, e.Path, info)
		}
		total += sizes[i]
	}
	for i := 0; i < len(ents) && total > maxBytes; i++ {
		if rmErr := g.root.RemoveAll(path.Join(g.dir, ents[i].ID)); rmErr != nil && !errors.Is(rmErr, fs.ErrNotExist) {
			err = errors.Join(err, rmErr)
			continue
		}
		total -= sizes[i]
		pruned++
	}
	return pruned, err
}
