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
	"sync/atomic"
	"syscall"
	"time"
)

// DefaultRootGraveyardDir is the graveyard folder inside the confined root.
// It sits inside the same os.Root as the files it receives, so burying is one
// atomic same-filesystem rename and the root's escape protection covers it.
const DefaultRootGraveyardDir = ".graveyard"

// measureBudget bounds the synchronous walk Bury does for the entry/byte
// counts. Past it the sidecar is flagged Partial and SweepBounded completes it
// off the request path. A var so a test can lower it.
var measureBudget int64 = 100_000

// measureWalks counts directory walks, so a test can prove an operation walks a tree once.
var measureWalks atomic.Int64

const (
	rootGraveMetaSuffix = ".json"
	// orphanSidecarGrace is how long a sidecar with no bucket is left alone: a
	// Bury writes its sidecar before the rename and must never lose it to a sweep.
	orphanSidecarGrace = 10 * time.Minute
)

// ErrInGraveyard is returned when asked to bury the graveyard itself, something
// already inside it, or a directory that contains it.
var ErrInGraveyard = errors.New("storage: path is, is inside, or contains the graveyard")

// RootGraveyard is the os.Root variant of Graveyard: delete-to-trash for a
// confined tree. Layout, one bucket per burial:
//
//	<dir>/<bucketID>/<iso>__<sanitizedName>   the payload, alone in its bucket
//	<dir>/<bucketID>.json                     the original-path sidecar
//
// The sidecar lives BESIDE the bucket, not inside it, so no payload name can
// ever collide with it. The bucket/<iso>__ shape is the legacy Graveyard's, so
// retention is the one shared sweepStamped core. The sidecar is written BEFORE
// the rename: a crash leaves at worst an orphan sidecar (swept once it is old
// enough, ignored by List), never a payload whose origin is lost. A payload
// without a matching sidecar (legacy or hand-placed) still lists, with
// HasMeta=false, and sweeps by its stamp.
type RootGraveyard struct {
	root *os.Root
	dir  string

	// seams for the failure-path tests: the real os.Root operations by default.
	rename func(oldrel, newrel string) error
	link   func(oldrel, newrel string) error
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
	return RootGraveyard{root: root, dir: dir, rename: root.Rename, link: root.Link}, nil
}

// Dir returns the graveyard folder relative to the root.
func (g RootGraveyard) Dir() string { return g.dir }

// Contains reports whether rel is the graveyard or inside it.
func (g RootGraveyard) Contains(rel string) bool {
	rel = path.Clean(rel)
	return rel == g.dir || strings.HasPrefix(rel, g.dir+"/")
}

// RootEntryMeta is the original-path sidecar: what Phase 4 restore needs and
// what a recursive-delete confirmation shows.
//
// OrigPath is NOT trusted: anyone who can write inside the root can forge it.
// Phase 4 restore must re-run fs.ValidPath and the graveyard check on it and
// must never let it overwrite an existing file.
type RootEntryMeta struct {
	OrigPath  string    `json:"orig_path"`
	Name      string    `json:"name"`
	Payload   string    `json:"payload"` // <iso>__<name>: the payload this sidecar describes
	IsDir     bool      `json:"is_dir"`
	Entries   int64     `json:"entries"` // filesystem entries removed, the buried top entry included
	Bytes     int64     `json:"bytes"`   // regular-file bytes beneath it
	Partial   bool      `json:"partial"` // Entries/Bytes are lower bounds (budget hit or an unreadable subtree)
	DeletedAt time.Time `json:"deleted_at"`
}

// RootEntry is one buried payload.
type RootEntry struct {
	ID      string // bucket id
	Name    string // <iso>__<name>, the payload's name inside the bucket
	Path    string // payload path relative to the root
	Meta    RootEntryMeta
	HasMeta bool // false: no readable sidecar for this payload (legacy, or a crash before it)
}

func newBucketID() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(b[:]), nil
}

// measure counts the entries and regular-file bytes under rel (the top entry
// included) without following symlinks. It is best-effort bookkeeping and
// never fails a delete: an unreadable subtree or a hit budget (budget > 0)
// marks the result partial instead of returning an error.
func measure(root *os.Root, rel string, top fs.FileInfo, budget int64) (entries, bytes int64, partial bool) {
	if !top.IsDir() {
		return 1, top.Size(), false
	}
	measureWalks.Add(1)
	_ = fs.WalkDir(root.FS(), rel, func(_ string, d fs.DirEntry, werr error) error {
		if werr != nil {
			partial = true
			if d != nil && d.IsDir() {
				return fs.SkipDir
			}
			return nil
		}
		entries++
		if budget > 0 && entries > budget {
			partial = true
			return fs.SkipAll
		}
		if d.Type().IsRegular() {
			if info, ierr := d.Info(); ierr == nil {
				bytes += info.Size()
			} else {
				partial = true
			}
		}
		return nil
	})
	return entries, bytes, partial
}

// MeasureTree counts the entries and regular-file bytes under rel, the top entry included, the
// way a burial does, for a caller that reports what an operation touched. budget > 0 stops the
// walk after that many entries and sets partial: the numbers are then lower bounds. It never
// fails; an unreadable subtree also sets partial.
func MeasureTree(root *os.Root, rel string, top fs.FileInfo, budget int64) (entries, bytes int64, partial bool) {
	return measure(root, rel, top, budget)
}

func (g RootGraveyard) sidecarPath(id string) string { return path.Join(g.dir, id+rootGraveMetaSuffix) }

// checkDir is the one entry guard every operation runs first: the graveyard path must be absent
// or a real directory this process owns (ErrForeignGraveyard otherwise), so a link or a foreign
// folder planted at the name can never redirect a burial or a purge.
//
// The graveyard must also sit on the root's own device: a burial is one rename, and a graveyard on
// another mount would fail it with EXDEV AFTER a replace had already swapped.
func (g RootGraveyard) checkDir() error {
	if err := checkOwnedDir(g.root, g.dir); err != nil {
		return err
	}
	gi, err := g.root.Lstat(g.dir)
	if err != nil {
		return nil // absent: nothing exists to be foreign
	}
	ri, err := g.root.Lstat(".")
	if err != nil {
		return fmt.Errorf("%w: root: %v", ErrForeignGraveyard, err)
	}
	if devOf(gi) != devOf(ri) {
		return fmt.Errorf("%w: %s is on another device than the root", ErrForeignGraveyard, g.dir)
	}
	return nil
}

// Check reports whether the graveyard is safe to use (ErrForeignGraveyard otherwise), so a caller
// can refuse a replace before it swaps anything.
func (g RootGraveyard) Check() error { return g.checkDir() }

// devOf is the st_dev seam: a test stands in for a graveyard on another mount.
var devOf = func(fi fs.FileInfo) uint64 {
	if st, ok := fi.Sys().(*syscall.Stat_t); ok {
		return uint64(st.Dev)
	}
	return 0
}

// afterGraveLstat is the check-then-use seam: a test swaps the graveyard for a link right here.
var afterGraveLstat func()

// openHeld verifies the graveyard and returns it OPENED, so every removal that follows goes through
// the verified directory itself and not through a path an attacker can re-point after the check.
// The path is Lstat'd, opened, and the opened directory must be the one Lstat saw (same dev/ino),
// owned by this process. A missing graveyard returns an error satisfying fs.ErrNotExist.
// The caller closes the returned root.
func (g RootGraveyard) openHeld() (*os.Root, error) {
	if err := g.checkDir(); err != nil {
		return nil, err
	}
	want, err := g.root.Lstat(g.dir)
	if err != nil {
		return nil, err
	}
	if afterGraveLstat != nil {
		afterGraveLstat()
	}
	if !want.IsDir() || want.Mode()&fs.ModeSymlink != 0 {
		return nil, fmt.Errorf("%w: %s", ErrForeignGraveyard, g.dir)
	}
	if st, ok := want.Sys().(*syscall.Stat_t); ok && st.Uid != uint32(geteuid()) {
		return nil, fmt.Errorf("%w: %s is owned by uid %d", ErrForeignGraveyard, g.dir, st.Uid)
	}
	sub, err := g.root.OpenRoot(g.dir)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return nil, err
		}
		return nil, fmt.Errorf("%w: %s: %v", ErrForeignGraveyard, g.dir, err)
	}
	got, err := sub.Stat(".")
	if err != nil || !os.SameFile(want, got) {
		_ = sub.Close()
		return nil, fmt.Errorf("%w: %s changed while it was being opened", ErrForeignGraveyard, g.dir)
	}
	return sub, nil
}

// tmpSidecarName reports whether name is rootWriteFileAtomic's temp for a sidecar:
// <validid>.json.<8 hex>.tmp.
func tmpSidecarName(name string) bool {
	id, rest, ok := strings.Cut(name, rootGraveMetaSuffix+".")
	if !ok || !validBucketID(id) {
		return false
	}
	h, ok := strings.CutSuffix(rest, ".tmp")
	if !ok || len(h) != 8 {
		return false
	}
	for i := 0; i < len(h); i++ {
		if c := h[i]; !(c >= '0' && c <= '9' || c >= 'a' && c <= 'f') {
			return false
		}
	}
	return true
}

// ownedTopEntry reports whether a top-level graveyard entry is something this graveyard mints: a
// bucket directory named by a bucket id, its sidecar, or the sidecar's temp. A real folder that
// merely has the graveyard's name holds other things, and they are never ours to touch.
func ownedTopEntry(e fs.DirEntry) bool {
	name := e.Name()
	if id, ok := strings.CutSuffix(name, rootGraveMetaSuffix); ok {
		return !e.IsDir() && validBucketID(id)
	}
	if tmpSidecarName(name) {
		return !e.IsDir()
	}
	return validBucketID(name)
}

// ownedTopDir lists the graveyard's top level, only what ownedTopEntry accepts.
func (g RootGraveyard) ownedTopDir() ([]fs.DirEntry, error) { return ownedTopOf(g.root, g.dir) }

// ownedTopOf lists dir under r, only what ownedTopEntry accepts.
func ownedTopOf(r *os.Root, dir string) ([]fs.DirEntry, error) {
	ents, err := fs.ReadDir(r.FS(), dir)
	if err != nil {
		return nil, err
	}
	return slices.DeleteFunc(ents, func(e fs.DirEntry) bool { return !ownedTopEntry(e) }), nil
}

// ownedGraveFS is rootGraveFS over the HELD graveyard directory (its top level is "."), whose
// listing of the top level is filtered to the entries this graveyard mints, so the shared
// retention core only ever sees our buckets and removes them through the verified directory.
type ownedGraveFS struct{ rootGraveFS }

func (o ownedGraveFS) ReadDir(name string) ([]fs.DirEntry, error) {
	if name == "." {
		return ownedTopOf(o.r, ".")
	}
	return o.rootGraveFS.ReadDir(name)
}

// Bury moves rel (a file or a whole directory) into the graveyard and returns
// the entry. A missing rel is an error satisfying errors.Is(err, fs.ErrNotExist)
// (unlike the legacy Graveyard, a user-initiated delete must say so). A
// foreign-owned entry inside a sticky directory fails with the kernel's EPERM,
// wrapped, and leaves nothing behind.
func (g RootGraveyard) Bury(rel string, at time.Time) (RootEntry, error) {
	return g.bury(rel, at, false)
}

// Preserve keeps a hard-linked copy of the FILE rel in the graveyard and leaves
// rel in place. Replace uses it so the old content is recoverable while the
// replacement is one atomic rename: there is no moment the path is absent. It
// needs a filesystem with hard links; a directory is refused.
func (g RootGraveyard) Preserve(rel string, at time.Time) (RootEntry, error) {
	return g.bury(rel, at, true)
}

// Discard removes an entry's payload and sidecar (undoing a Preserve whose
// replacement failed).
func (g RootGraveyard) Discard(e RootEntry) error {
	if err := g.checkDir(); err != nil {
		return err
	}
	if !validBucketID(e.ID) {
		return ErrInvalidEntryID
	}
	held, err := g.openHeld()
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	defer held.Close()
	err = held.RemoveAll(e.ID)
	if serr := held.Remove(e.ID + rootGraveMetaSuffix); serr != nil && !errors.Is(serr, fs.ErrNotExist) {
		err = errors.Join(err, serr)
	}
	return err
}

// ErrInvalidEntryID is a Purge id that is not a bucket id this graveyard mints (32 lowercase hex).
// It is refused before any filesystem call, so a path fragment can never reach the root.
var ErrInvalidEntryID = errors.New("storage: not a graveyard entry id")

// PurgeResult is what a purge unlinked. Bytes and Entries are measured from the tree itself just
// before it is removed, never read from a sidecar (which anyone able to write the root can forge
// or leave partial). Partial marks them as lower bounds (an unreadable subtree).
type PurgeResult struct {
	Buckets int
	Entries int64
	Bytes   int64
	Partial bool
}

func validBucketID(id string) bool {
	if len(id) != 32 {
		return false
	}
	for i := 0; i < len(id); i++ {
		if c := id[i]; !(c >= '0' && c <= '9' || c >= 'a' && c <= 'f') {
			return false
		}
	}
	return true
}

// Purge removes one buried entry (its bucket and sidecar) now instead of when retention gets to
// it: the way out of a full disk, where a delete only moved bytes into the graveyard. It is
// idempotent: an id that is already gone answers a zero result and nil.
//
// It writes NOTHING before it unlinks (no sidecar rewrite, no temp or lock file), so it works on a
// disk that refuses every write. The id must be a minted bucket id; anything else is
// ErrInvalidEntryID. A bucket that is a symlink or a plain file is unlinked itself and never
// followed, so a link planted at <dir>/<id> cannot make a purge reach what it points at.
func (g RootGraveyard) Purge(id string) (PurgeResult, error) {
	if !validBucketID(id) {
		return PurgeResult{}, ErrInvalidEntryID
	}
	held, err := g.openHeld()
	if errors.Is(err, fs.ErrNotExist) {
		return PurgeResult{}, nil
	}
	if err != nil {
		return PurgeResult{}, err
	}
	defer held.Close()
	return purgeBucket(held, id)
}

// PurgeAll empties the graveyard: every bucket, sidecar and stray temp file. Same guarantees as
// Purge. A missing graveyard is a zero result.
func (g RootGraveyard) PurgeAll() (PurgeResult, error) {
	held, err := g.openHeld()
	if errors.Is(err, fs.ErrNotExist) {
		return PurgeResult{}, nil
	}
	if err != nil {
		return PurgeResult{}, err
	}
	defer held.Close()
	ents, err := ownedTopOf(held, ".")
	if err != nil {
		return PurgeResult{}, err
	}
	var total PurgeResult
	var errs error
	for _, e := range ents {
		name := e.Name()
		if !e.IsDir() {
			if rerr := held.Remove(name); rerr != nil && !errors.Is(rerr, fs.ErrNotExist) {
				errs = errors.Join(errs, rerr)
			}
			continue
		}
		res, perr := purgeBucket(held, name)
		total.Buckets += res.Buckets
		total.Entries += res.Entries
		total.Bytes += res.Bytes
		total.Partial = total.Partial || res.Partial
		errs = errors.Join(errs, perr)
	}
	return total, errs
}

// purgeBucket unlinks <id> and its sidecar inside the HELD graveyard directory. id is one path
// component: either validated by Purge or read from the directory by PurgeAll.
func purgeBucket(held *os.Root, id string) (PurgeResult, error) {
	bucket := id
	var res PurgeResult
	top, err := held.Lstat(bucket)
	switch {
	case errors.Is(err, fs.ErrNotExist):
		// Already purged or swept; a stray sidecar still goes.
	case err != nil:
		return res, fmt.Errorf("purge %s: %w", id, err)
	case top.IsDir():
		res.Entries, res.Bytes, res.Partial = measure(held, bucket, top, 0)
		if rerr := held.RemoveAll(bucket); rerr != nil && !errors.Is(rerr, fs.ErrNotExist) {
			// Report what actually went: the difference to what is left.
			left, leftBytes, _ := measure(held, bucket, top, 0)
			res.Entries -= min(res.Entries, left)
			res.Bytes -= min(res.Bytes, leftBytes)
			res.Partial = true
			return res, fmt.Errorf("purge %s: %w", id, rerr)
		}
		res.Buckets = 1
	default:
		// A symlink or a plain file where a bucket belongs: unlink the name, never the target.
		if rerr := held.Remove(bucket); rerr != nil && !errors.Is(rerr, fs.ErrNotExist) {
			return res, fmt.Errorf("purge %s: %w", id, rerr)
		}
		res.Buckets = 1
	}
	if serr := held.Remove(id + rootGraveMetaSuffix); serr != nil && !errors.Is(serr, fs.ErrNotExist) {
		return res, fmt.Errorf("purge %s: sidecar: %w", id, serr)
	}
	return res, nil
}

// NewEntryID mints a graveyard bucket id, so a caller can record where an old file will go
// durably BEFORE it moves there (see Adopt).
func NewEntryID() (string, error) { return newBucketID() }

// Adopt moves the file at from into the graveyard under the preassigned bucket id and records it
// as the entry for the original path orig. It is the second half of a Replace publish: the old
// file was swapped out to from by RENAME_EXCHANGE, and orig is the path it used to live at. It
// is idempotent: when from is already gone and the bucket exists, the earlier adoption is
// returned. Only a regular file is adopted.
func (g RootGraveyard) Adopt(id, from, orig string, at time.Time) (RootEntry, error) {
	if !validBucketID(id) {
		return RootEntry{}, fmt.Errorf("storage: adopt: invalid entry id %q", id)
	}
	if err := g.checkDir(); err != nil {
		return RootEntry{}, err
	}
	if _, err := g.root.Lstat(from); errors.Is(err, fs.ErrNotExist) {
		if meta, ok := g.readSidecar(id); ok {
			return RootEntry{ID: id, Name: meta.Payload, Path: path.Join(g.dir, id, meta.Payload), Meta: meta, HasMeta: true}, nil
		}
	}
	return g.buryAs(from, orig, id, at, false, true)
}

func (g RootGraveyard) bury(rel string, at time.Time, keep bool) (RootEntry, error) {
	return g.buryAs(rel, rel, "", at, keep, false)
}

// buryAs is bury with the entry recorded for orig (the path the payload came from) and,
// when id is not empty, a preassigned bucket id. fileOnly refuses a directory.
func (g RootGraveyard) buryAs(rel, orig, id string, at time.Time, keep, fileOnly bool) (RootEntry, error) {
	if err := g.checkDir(); err != nil {
		return RootEntry{}, err
	}
	rel = path.Clean(rel)
	if !fs.ValidPath(rel) || rel == "." {
		return RootEntry{}, fmt.Errorf("storage: bury %q: invalid path", rel)
	}
	if g.Contains(rel) || strings.HasPrefix(g.dir, rel+"/") {
		return RootEntry{}, ErrInGraveyard
	}
	top, err := g.root.Lstat(rel)
	if err != nil {
		return RootEntry{}, fmt.Errorf("bury %s: %w", rel, err)
	}
	if (keep || fileOnly) && !top.Mode().IsRegular() {
		return RootEntry{}, fmt.Errorf("storage: preserve %s: not a regular file", rel)
	}
	if at.IsZero() {
		at = time.Now().UTC()
	}
	entries, bytes, partial := measure(g.root, rel, top, measureBudget)
	if id == "" {
		var err error
		if id, err = newBucketID(); err != nil {
			return RootEntry{}, err
		}
	}
	orig = path.Clean(orig)
	payloadName := graveStamp(at) + "__" + SanitizeName(path.Base(orig))
	bucket := path.Join(g.dir, id)
	dst := path.Join(bucket, payloadName)
	meta := RootEntryMeta{
		OrigPath: orig, Name: path.Base(orig), Payload: payloadName, IsDir: top.IsDir(),
		Entries: entries, Bytes: bytes, Partial: partial, DeletedAt: at.UTC(),
	}
	raw, err := json.Marshal(meta)
	if err != nil {
		return RootEntry{}, err
	}
	if err := g.root.MkdirAll(bucket, 0o700); err != nil {
		return RootEntry{}, fmt.Errorf("bury %s: %w", rel, err)
	}
	// MkdirAll follows a link that was planted after the first check: look again before writing.
	if err := g.checkDir(); err != nil {
		return RootEntry{}, err
	}
	rootSyncDir(g.root, g.dir)
	if err := rootWriteFileAtomic(g.root, g.sidecarPath(id), raw, 0o600); err != nil {
		_ = g.root.RemoveAll(bucket)
		return RootEntry{}, fmt.Errorf("bury %s: sidecar: %w", rel, err)
	}
	move := g.rename
	if keep {
		move = g.link
	}
	merr := move(rel, dst)
	if errors.Is(merr, fs.ErrNotExist) {
		// A concurrent sweep removed the empty bucket between MkdirAll and the
		// move (rel itself was checked above). Recreate it once.
		if mkerr := g.root.MkdirAll(bucket, 0o700); mkerr == nil {
			merr = move(rel, dst)
		}
	}
	if merr != nil {
		_ = g.root.RemoveAll(bucket)
		_ = g.root.Remove(g.sidecarPath(id))
		return RootEntry{}, fmt.Errorf("bury %s: %w", rel, merr)
	}
	rootSyncDir(g.root, path.Dir(rel))
	rootSyncDir(g.root, bucket)
	rootSyncDir(g.root, g.dir)
	return RootEntry{ID: id, Name: payloadName, Path: dst, Meta: meta, HasMeta: true}, nil
}

// EntryMeta reads one entry's sidecar by its minted bucket id: what a caller that did not do the
// burial itself (a replace adopts the old file inside the kit) needs to account for it. ok is
// false for an id that is not a bucket id, a missing sidecar or an unreadable one.
func (g RootGraveyard) EntryMeta(id string) (RootEntryMeta, bool) {
	if !validBucketID(id) || g.checkDir() != nil {
		return RootEntryMeta{}, false
	}
	return g.readSidecar(id)
}

func (g RootGraveyard) readSidecar(id string) (RootEntryMeta, bool) {
	raw, err := fs.ReadFile(g.root.FS(), g.sidecarPath(id))
	if err != nil {
		return RootEntryMeta{}, false
	}
	var m RootEntryMeta
	return m, json.Unmarshal(raw, &m) == nil
}

// List returns every buried payload, oldest first. A missing graveyard is an
// empty list. A sidecar that is missing, unreadable, or describes another
// payload degrades that entry to HasMeta=false; it never fails the listing.
func (g RootGraveyard) List() ([]RootEntry, error) {
	if err := g.checkDir(); err != nil {
		return nil, err
	}
	fsys := g.root.FS()
	buckets, err := g.ownedTopDir()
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
		meta, haveMeta := g.readSidecar(b.Name())
		for _, e := range ents {
			if _, _, ok := SplitVersionName(e.Name()); !ok {
				continue
			}
			ent := RootEntry{ID: b.Name(), Name: e.Name(), Path: path.Join(bucket, e.Name())}
			if haveMeta && meta.Payload == e.Name() {
				ent.Meta, ent.HasMeta = meta, true
			}
			out = append(out, ent)
		}
	}
	slices.SortFunc(out, func(a, b RootEntry) int { return strings.Compare(a.Name, b.Name) })
	return out, nil
}

// Sweep prunes entries older than keepDays (the legacy retention core, so a
// buried directory goes with RemoveAll), then sidecars whose bucket is gone.
// The count is of payloads. keepDays <= 0 is a no-op.
func (g RootGraveyard) Sweep(keepDays int, now time.Time) (int, error) {
	if err := g.checkDir(); err != nil {
		return 0, err
	}
	if keepDays <= 0 {
		return 0, nil
	}
	held, err := g.openHeld()
	if errors.Is(err, fs.ErrNotExist) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	defer held.Close()
	cutoff := now.UTC().Add(-time.Duration(keepDays) * 24 * time.Hour)
	n, err := sweepStamped(ownedGraveFS{rootGraveFS{held}}, ".", cutoff, nil)
	return n, errors.Join(err, sweepOrphanSidecars(held, now))
}

// sweepOrphanSidecars removes <id>.json (and stray .tmp) files whose bucket no
// longer exists and that are old enough not to belong to a Bury in flight. held is the verified
// graveyard directory.
func sweepOrphanSidecars(held *os.Root, now time.Time) error {
	ents, err := ownedTopOf(held, ".")
	if err != nil {
		return err
	}
	var errs error
	for _, e := range ents {
		name := e.Name()
		if e.IsDir() {
			continue
		}
		id, isMeta := strings.CutSuffix(name, rootGraveMetaSuffix)
		// <validid>.json.<8 hex>.tmp is rootWriteFileAtomic's unique temp; ownedTopDir already
		// dropped every name that is neither it nor a <validid>.json.
		isTmp := tmpSidecarName(name)
		if !isMeta && !isTmp {
			continue
		}
		// A sidecar whose bucket exists is live; a .tmp is a crashed atomic write
		// whatever its bucket does.
		if isMeta {
			if _, serr := held.Lstat(id); serr == nil {
				continue
			}
		}
		info, ierr := e.Info()
		if ierr != nil || now.Sub(info.ModTime()) < orphanSidecarGrace {
			continue
		}
		if rerr := held.Remove(name); rerr != nil && !errors.Is(rerr, fs.ErrNotExist) {
			errs = errors.Join(errs, rerr)
		}
	}
	return errs
}

// SweepReport is what SweepBounded did and what it refused to do.
type SweepReport struct {
	Pruned    int         // payloads removed (age pass + size pass)
	Bytes     int64       // recorded bytes left in the graveyard, oversized entries excluded
	Oversized []RootEntry // entries bigger than the cap: never evicted by the size pass, aged out by time only

	// Sized is true when this pass measured the graveyard (the listing worked, whatever the cap).
	// TotalBytes is then every byte still in it, oversized entries INCLUDED: what a purge could
	// unlink, and so what a full disk can be told it may reclaim. It is a lower bound when
	// TotalPartial (an unreadable subtree). Neither field means anything while Sized is false:
	// unknown is not zero.
	Sized        bool
	TotalBytes   int64
	TotalPartial bool
}

// SweepBounded is Sweep plus a size bound: after the age pass, the oldest
// buckets are removed until the recorded bytes fit under maxBytes. maxBytes <= 0
// disables eviction only: the graveyard is still measured (Sized), and with no cap
// nothing is oversized.
//
// Policy for an entry that alone exceeds maxBytes (a user deletes a folder
// bigger than the cap): it is EXEMPT from the size pass, excluded from the
// total, and returned in Oversized so the caller can surface it. Evicting it
// would also evict every older entry for nothing, and the cap is a bound on
// history, not a reason to lose what was just deleted. It still ages out by time.
//
// Sizes come from the sidecar. A Partial sidecar is completed here (an unbudgeted
// walk, off the request path) and rewritten, so the walk happens once. A payload
// with no sidecar (legacy or hand-placed) is measured every sweep and counted as
// Partial when unreadable.
func (g RootGraveyard) SweepBounded(keepDays int, maxBytes int64, now time.Time) (SweepReport, error) {
	pruned, err := g.Sweep(keepDays, now)
	rep := SweepReport{Pruned: pruned}
	ents, lerr := g.List()
	if lerr != nil {
		return rep, errors.Join(err, lerr)
	}
	type bucketInfo struct {
		id    string
		first string // oldest payload name, for ordering
		size  int64
		ents  []RootEntry
	}
	byID := map[string]*bucketInfo{}
	var order []*bucketInfo
	var totalPartial bool
	for _, e := range ents {
		b := byID[e.ID]
		if b == nil {
			b = &bucketInfo{id: e.ID, first: e.Name}
			byID[e.ID] = b
			order = append(order, b)
		}
		b.ents = append(b.ents, e)
		sz := e.Meta.Bytes
		if !e.HasMeta || e.Meta.Partial {
			if info, serr := g.root.Lstat(e.Path); serr == nil {
				// One walk yields both the entry count and the bytes (L3).
				entries, bytes, partial := measure(g.root, e.Path, info, 0)
				sz = bytes
				totalPartial = totalPartial || partial
				if e.HasMeta && !partial {
					m := e.Meta
					m.Bytes, m.Entries, m.Partial = bytes, entries, false
					if raw, merr := json.Marshal(m); merr == nil {
						err = errors.Join(err, rootWriteFileAtomic(g.root, g.sidecarPath(e.ID), raw, 0o600))
					}
				}
			} else {
				// Gone or unreadable between List and here: its size is unknown, so the total is
				// a lower bound.
				totalPartial = true
				err = errors.Join(err, serr)
			}
		} else {
			totalPartial = totalPartial || e.Meta.Partial
		}
		b.size += sz
	}
	rep.Sized, rep.TotalPartial = true, totalPartial
	for _, b := range order {
		rep.TotalBytes += b.size
	}
	slices.SortFunc(order, func(a, b *bucketInfo) int { return strings.Compare(a.first, b.first) })
	var total int64
	live := order[:0]
	for _, b := range order {
		if maxBytes > 0 && b.size > maxBytes {
			rep.Oversized = append(rep.Oversized, b.ents...)
			continue
		}
		total += b.size
		live = append(live, b)
	}
	var held *os.Root
	if maxBytes > 0 && total > maxBytes && len(live) > 0 {
		var herr error
		if held, herr = g.openHeld(); herr != nil {
			if errors.Is(herr, fs.ErrNotExist) {
				herr = nil
			}
			rep.Bytes = total
			return rep, errors.Join(err, herr)
		}
		defer held.Close()
	}
	for _, b := range live {
		if maxBytes <= 0 || total <= maxBytes {
			break
		}
		if rmErr := held.RemoveAll(b.id); rmErr != nil && !errors.Is(rmErr, fs.ErrNotExist) {
			err = errors.Join(err, rmErr)
			continue
		}
		if serr := held.Remove(b.id + rootGraveMetaSuffix); serr != nil && !errors.Is(serr, fs.ErrNotExist) {
			err = errors.Join(err, serr)
		}
		total -= b.size
		rep.TotalBytes -= b.size
		rep.Pruned += len(b.ents)
	}
	rep.Bytes = total
	return rep, err
}
