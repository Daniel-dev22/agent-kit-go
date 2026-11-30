package storage

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path"
	"strings"
	"time"

	"golang.org/x/sys/unix"
)

// Upload session states. open: bytes are arriving. publishing: Finish chose
// Final and is renaming the part (a crash here is recovered by the part's
// recorded dev/ino). done: published; a retried Finish answers Final.
const (
	SessionOpen       = "open"
	SessionPublishing = "publishing"
	SessionDone       = "done"
)

var (
	// ErrSessionMismatch: the id exists but was opened for another target or size.
	ErrSessionMismatch = errors.New("storage: upload session belongs to another target or size")
	// ErrSessionNotFound: no record for the id.
	ErrSessionNotFound = errors.New("storage: upload session not found")
)

// UploadSession is the durable record of one upload. The offset is NOT in it
// (it is the part file's size); this holds what a restart, a retry and the
// stale-part sweep need and the part cannot say: where it is going, how big it
// was declared, what the client's precondition was, and whether it already
// published.
type UploadSession struct {
	ID         string         `json:"id"`
	Target     string         `json:"target"`
	Size       int64          `json:"size"`
	OnConflict ConflictPolicy `json:"on_conflict"`
	IfMatch    string         `json:"if_match,omitempty"` // opaque to the kit: the caller's precondition, re-checked at complete
	Created    time.Time      `json:"created"`
	State      string         `json:"state"`
	Final      string         `json:"final,omitempty"`    // set from publishing on
	PartDev    uint64         `json:"part_dev,omitempty"` // identity of the part being published
	PartIno    uint64         `json:"part_ino,omitempty"`
	// Replaced and TrashID are written BEFORE the publishing rename (with Final), so a
	// retried Finish after a lost response still knows the publish replaced a file and where
	// the old content went. They are false/empty for a Fail or Rename publish.
	Replaced bool   `json:"replaced,omitempty"`
	TrashID  string `json:"trash_id,omitempty"`
	// OldDev/OldIno are the identity of the file a Replace publish swaps out, written BEFORE the
	// swap. After the swap that file sits at the part path until it is buried; recovery tells a
	// swapped session (part path holds OldIno) from an unswapped one (it holds PartIno) by them.
	OldDev uint64 `json:"old_dev,omitempty"`
	OldIno uint64 `json:"old_ino,omitempty"`
	// Mode is the permission bits the part was created with. A part cannot be chmod'ed (no
	// fchmod under a confined seccomp profile), so a Replace carries the old file's bits by
	// creating the part with them; the record keeps them so a resume or a restart reopens the
	// part with the same mode. Nil on records written before this field existed.
	Mode *uint32 `json:"mode,omitempty"`
}

// SessionDoneError is returned by OpenOffsetStage for a session that already
// published: the caller answers its retried /complete with Final (and Session for the
// facts a retry must repeat: Replaced, TrashID, Size, IfMatch).
type SessionDoneError struct {
	Final   string
	Session UploadSession
}

func (e *SessionDoneError) Error() string { return "storage: upload already published as " + e.Final }

// UploadSessions keeps session records in one directory inside an os.Root,
// <dir>/<id>.json, each written atomically. The directory must be one the
// listing and the write routes treat as reserved.
type UploadSessions struct {
	root *os.Root
	dir  string
	// grave is where a swapped-but-unburied replace is finished by AbortSession and Sweep; nil
	// means those leave such a session alone (a retried Finish buries it).
	grave *RootGraveyard
	// beforeRemove is a test seam run between the record read and the part removal; nil in production.
	beforeRemove func()
}

// UploadSessionsOption configures NewUploadSessions.
type UploadSessionsOption func(*UploadSessions)

// WithGraveyard gives the sessions the graveyard a Replace publish buries into, so AbortSession
// and Sweep can finish a swapped-but-unburied replace instead of leaving it for a retried
// Finish that may never come.
func WithGraveyard(g *RootGraveyard) UploadSessionsOption {
	return func(u *UploadSessions) { u.grave = g }
}

// NewUploadSessions binds the record directory (slash-separated, relative).
func NewUploadSessions(root *os.Root, dir string, opts ...UploadSessionsOption) (*UploadSessions, error) {
	if root == nil {
		return nil, errors.New("storage: NewUploadSessions requires a root")
	}
	if !fs.ValidPath(dir) || dir == "." {
		return nil, fmt.Errorf("storage: invalid sessions dir %q", dir)
	}
	u := &UploadSessions{root: root, dir: dir}
	for _, o := range opts {
		o(u)
	}
	return u, nil
}

// Dir is the record directory relative to the root.
func (u *UploadSessions) Dir() string { return u.dir }

// Open records live in <id>.json; a finished one is moved to <id>.done, so the
// open-session cap counts directory entries by suffix and never reads a record.
const (
	openSuffix = ".json"
	doneSuffix = ".done"
	// DoneRetention bounds how long a finished record is kept for idempotent
	// retries of the final request; it is far shorter than the open-session TTL.
	DoneRetention = time.Hour
)

// checkDir refuses a record directory that is a link, a plain file or owned by another uid
// (ErrForeignGraveyard); an absent one is fine.
func (u *UploadSessions) checkDir() error { return checkOwnedDir(u.root, u.dir) }

func (u *UploadSessions) recordPath(id string) string { return path.Join(u.dir, id+openSuffix) }
func (u *UploadSessions) donePath(id string) string   { return path.Join(u.dir, id+doneSuffix) }

// Get returns the record, or ErrSessionNotFound. A finished record wins over a
// leftover open one (a crash between writing .done and removing .json).
func (u *UploadSessions) Get(id string) (UploadSession, error) {
	if !validUploadID(id) {
		return UploadSession{}, fmt.Errorf("storage: invalid upload id %q", id)
	}
	if err := u.checkDir(); err != nil {
		return UploadSession{}, err
	}
	raw, err := fs.ReadFile(u.root.FS(), u.donePath(id))
	if errors.Is(err, fs.ErrNotExist) {
		raw, err = fs.ReadFile(u.root.FS(), u.recordPath(id))
	}
	if errors.Is(err, fs.ErrNotExist) {
		return UploadSession{}, ErrSessionNotFound
	}
	if err != nil {
		return UploadSession{}, err
	}
	var s UploadSession
	if err := json.Unmarshal(raw, &s); err != nil {
		return UploadSession{}, fmt.Errorf("storage: upload session %s unreadable: %w", id, err)
	}
	return s, nil
}

// Put writes the record atomically and durably (file fsync, rename, dir fsync).
func (u *UploadSessions) Put(s UploadSession) error {
	if !validUploadID(s.ID) {
		return fmt.Errorf("storage: invalid upload id %q", s.ID)
	}
	raw, err := json.Marshal(s)
	if err != nil {
		return err
	}
	if err := u.checkDir(); err != nil {
		return err
	}
	if err := u.root.MkdirAll(u.dir, 0o700); err != nil {
		return err
	}
	if err := u.checkDir(); err != nil {
		return err
	}
	if s.State == SessionDone {
		// Write the finished record before dropping the open one: at every instant one of
		// them names the session, and Get prefers .done.
		if err := rootWriteFileAtomic(u.root, u.donePath(s.ID), raw, 0o600); err != nil {
			return err
		}
		if err := u.root.Remove(u.recordPath(s.ID)); err != nil && !errors.Is(err, fs.ErrNotExist) {
			return err
		}
		rootSyncDir(u.root, u.dir)
		return nil
	}
	if err := rootWriteFileAtomic(u.root, u.recordPath(s.ID), raw, 0o600); err != nil {
		return err
	}
	rootSyncDir(u.root, u.dir)
	return nil
}

// Count is how many OPEN session records exist: the caller's cap on open
// sessions. Finished (.done) records are retained only for idempotent retries
// and never count, so a long run of completed uploads cannot fill the cap.
func (u *UploadSessions) Count() (int, error) {
	if err := u.checkDir(); err != nil {
		return 0, err
	}
	ents, err := fs.ReadDir(u.root.FS(), u.dir)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return 0, nil
		}
		return 0, err
	}
	n := 0
	for _, e := range ents {
		if !e.IsDir() && strings.HasSuffix(e.Name(), openSuffix) {
			n++
		}
	}
	return n, nil
}

// Delete removes the record; a missing one is not an error.
func (u *UploadSessions) Delete(id string) error {
	if !validUploadID(id) {
		return fmt.Errorf("storage: invalid upload id %q", id)
	}
	if err := u.checkDir(); err != nil {
		return err
	}
	var errs error
	for _, p := range []string{u.recordPath(id), u.donePath(id)} {
		if err := u.root.Remove(p); err != nil && !errors.Is(err, fs.ErrNotExist) {
			errs = errors.Join(errs, err)
		}
	}
	return errs
}

// removePart removes a session's part under the part lock. A part a live request holds
// (the lock is busy) is never removed: skip is true. With checkAge, a part written to within
// maxAge (an upload is expired by its last activity, not by when it was opened) is also left
// alone. The removal happens under the lock, so it cannot race a writer that starts between
// the check and the unlink. A missing part is fine.
//
// The part may be unopenable read-write (a legacy record whose part carries 0444): the lock
// falls back to a read lock on a read-only open, which still conflicts with a writer's write
// lock, and when even that open is refused the part is unlinked unlocked, because unlink needs
// only directory write. A record must never become unsweepable or unabortable.
//
// The record was read before the lock, and a complete can mark publishing and swap in between,
// leaving the swapped-out ONLY copy of replaced content at the part path. So once the lock is
// held, removePart re-reads the record and checks the identity of what it locked (the fd, or
// the path when there is no fd): a changed record, a part path that is no longer the locked
// inode, or the swapped-out old file all mean skip, with nothing unlinked. The check and the
// unlink are under the one lock.
func (u *UploadSessions) removePart(id string, seen UploadSession, part string, checkAge bool, maxAge time.Duration, now time.Time) (skip bool, err error) {
	if u.beforeRemove != nil {
		u.beforeRemove()
	}
	f, lockType, err := openPartForRemoval(u.root, part)
	if errors.Is(err, fs.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if f != nil {
		defer f.Close()
		unlock, lerr := lockFileType(f, lockType)
		if errors.Is(lerr, ErrUploadBusy) {
			return true, nil
		}
		if lerr != nil {
			return false, lerr
		}
		defer unlock()
		if safe, verr := u.lockedPartIsSafe(id, seen, part, f); verr != nil || !safe {
			return true, verr
		}
		if checkAge {
			if fi, serr := f.Stat(); serr == nil && now.Sub(fi.ModTime()) <= maxAge {
				return true, nil
			}
		}
	} else {
		if safe, verr := u.lockedPartIsSafe(id, seen, part, nil); verr != nil || !safe {
			return true, verr
		}
		if checkAge {
			if fi, serr := u.root.Lstat(part); serr == nil && now.Sub(fi.ModTime()) <= maxAge {
				return true, nil
			}
		}
	}
	if rerr := u.root.Remove(part); rerr != nil && !errors.Is(rerr, fs.ErrNotExist) {
		return false, rerr
	}
	return false, nil
}

// lockedPartIsSafe is removePart's check under the lock (f nil when the part could not be
// opened and is judged by its path). It reports false when the record changed since it was
// read, when the part path is no longer the locked inode, or when the part is the swapped-out
// only copy of replaced content.
func (u *UploadSessions) lockedPartIsSafe(id string, seen UploadSession, part string, f *os.File) (bool, error) {
	cur, err := u.Get(id)
	if errors.Is(err, ErrSessionNotFound) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if !sameSessionFacts(seen, cur) {
		return false, nil
	}
	pfi, err := u.root.Lstat(part)
	if errors.Is(err, fs.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	dev, ino := devIno(pfi)
	if f != nil {
		ffi, ferr := f.Stat()
		if ferr != nil {
			return false, ferr
		}
		if fdev, fino := devIno(ffi); fdev != dev || fino != ino {
			return false, nil
		}
	}
	return !(cur.State == SessionPublishing && cur.OldIno != 0 && dev == cur.OldDev && ino == cur.OldIno), nil
}

// sameSessionFacts compares the fields a publish changes.
func sameSessionFacts(a, b UploadSession) bool {
	return a.State == b.State && a.Final == b.Final && a.PartDev == b.PartDev && a.PartIno == b.PartIno &&
		a.Replaced == b.Replaced && a.TrashID == b.TrashID && a.OldDev == b.OldDev && a.OldIno == b.OldIno
}

// openPartForRemoval is the open chain: read-write with a write lock, then read-only with a
// read lock, then no handle at all (nil file) when neither open is permitted.
func openPartForRemoval(root *os.Root, part string) (*os.File, int16, error) {
	f, err := root.OpenFile(part, os.O_RDWR, 0)
	if err == nil {
		return f, unix.F_WRLCK, nil
	}
	if !errors.Is(err, fs.ErrPermission) {
		return nil, 0, err
	}
	f, err = root.OpenFile(part, os.O_RDONLY, 0)
	if err == nil {
		return f, unix.F_RDLCK, nil
	}
	if !errors.Is(err, fs.ErrPermission) {
		return nil, 0, err
	}
	return nil, 0, nil
}

func (u *UploadSessions) sweepPart(s UploadSession, maxAge time.Duration, now time.Time) (skip bool, err error) {
	return u.removePart(s.ID, s, PartPath(s.Target, s.ID), true, maxAge, now)
}

// holdsOnlyOldCopy reports whether a replace swapped but has not yet buried: the file at the
// part path is then the ONLY copy of the old content and must never be removed; a retried
// Finish buries it.
func (u *UploadSessions) holdsOnlyOldCopy(s UploadSession) bool {
	if s.State != SessionPublishing || s.OldIno == 0 {
		return false
	}
	fi, err := u.root.Lstat(PartPath(s.Target, s.ID))
	if err != nil {
		return false
	}
	dev, ino := devIno(fi)
	return dev == s.OldDev && ino == s.OldIno
}

// settlePublishing runs OpenOffsetStage's recovery decision for a "publishing" record: it
// finishes the bury of an already-swapped replace and recognises a publish whose Done write was
// lost. When the session did publish, the record is rewritten as done and returned with true.
func (u *UploadSessions) settlePublishing(s UploadSession) (UploadSession, bool, error) {
	done, err := recoverPublishing(u.root, u.grave, PartPath(s.Target, s.ID), s)
	if err != nil || !done {
		return s, false, err
	}
	s.State = SessionDone
	return s, true, u.Put(s)
}

// AbortSession discards a session by id without opening it: the part is removed (no age
// check) and then the record. It works on any record, including one whose part is not
// openable read-write. ErrUploadBusy while a live request holds the part or while a swapped
// replace still needs its retried Finish and the sessions have no graveyard to finish it with;
// ErrSessionNotFound when there is no record.
//
// A session that already PUBLISHED is not abortable: a swapped replace has its bury finished, a
// publishing record whose part became the final file is recognised, and a done record is left
// alone. All three return published true with the record (Final, Replaced, TrashID for the
// caller's answer); nothing is deleted except by the age-out.
func (u *UploadSessions) AbortSession(id string) (rec UploadSession, published bool, err error) {
	s, err := u.Get(id)
	if err != nil {
		return s, false, err
	}
	if s.State == SessionDone {
		return s, true, nil
	}
	if u.holdsOnlyOldCopy(s) && u.grave == nil {
		return s, false, ErrUploadBusy
	}
	if s.State == SessionPublishing {
		if s, published, err = u.settlePublishing(s); err != nil || published {
			return s, published, err
		}
	}
	if s.State != SessionDone {
		if skip, rerr := u.removePart(id, s, PartPath(s.Target, id), false, 0, time.Time{}); rerr != nil {
			return s, false, rerr
		} else if skip {
			return s, false, ErrUploadBusy
		}
	}
	return s, false, u.Delete(id)
}

// Sweep removes open sessions idle longer than maxAge and, for a session that
// never published, its part file too. It returns how many sessions it removed.
// Idle means neither the record's Created stamp nor the part's last write is
// within maxAge, and no live request holds the part. A record that cannot be
// read is judged by its file's mtime and removed without a part (its target is
// unknown). Finished records follow DoneRetention instead.
func (u *UploadSessions) Sweep(maxAge time.Duration, now time.Time) (int, error) {
	if err := u.checkDir(); err != nil {
		return 0, err
	}
	if maxAge <= 0 {
		return 0, nil
	}
	ents, err := fs.ReadDir(u.root.FS(), u.dir)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return 0, nil
		}
		return 0, err
	}
	removed := 0
	var errs error
	for _, e := range ents {
		name := e.Name()
		if e.IsDir() {
			continue
		}
		if strings.HasSuffix(name, ".tmp") { // an atomic write's unique temp, orphaned by a crash
			if info, ierr := e.Info(); ierr == nil && now.Sub(info.ModTime()) > maxAge {
				_ = u.root.Remove(path.Join(u.dir, name))
			}
			continue
		}
		if did, isDone := strings.CutSuffix(name, doneSuffix); isDone {
			// A finished record exists only for idempotent retries: its own short
			// retention, judged by when it was written.
			if !validUploadID(did) {
				continue
			}
			if info, ierr := e.Info(); ierr == nil && now.Sub(info.ModTime()) > min(maxAge, DoneRetention) {
				if rerr := u.root.Remove(path.Join(u.dir, name)); rerr != nil && !errors.Is(rerr, fs.ErrNotExist) {
					errs = errors.Join(errs, rerr)
					continue
				}
				removed++
			}
			continue
		}
		id, ok := strings.CutSuffix(name, openSuffix)
		if !ok || !validUploadID(id) {
			continue
		}
		if _, serr := u.root.Lstat(u.donePath(id)); serr == nil {
			// Crash between writing .done and removing .json: the open record is stale.
			_ = u.root.Remove(path.Join(u.dir, name))
			continue
		}
		s, gerr := u.Get(id)
		age := now.Sub(s.Created)
		if gerr != nil {
			info, ierr := e.Info()
			if ierr != nil {
				continue
			}
			age = now.Sub(info.ModTime())
		}
		if gerr == nil && s.State == SessionDone {
			// A finished session still filed as open (legacy or crashed writer) holds a
			// cap slot: migrate it to .done now, whatever its age.
			if perr := u.Put(s); perr != nil {
				errs = errors.Join(errs, perr)
			}
			continue
		}
		if age <= maxAge {
			continue
		}
		if gerr == nil && u.holdsOnlyOldCopy(s) {
			// The publish happened; only the bury is left. Finish it when the graveyard is
			// known (the record then becomes a done one and ages out by DoneRetention),
			// otherwise leave the old file for a retried Finish.
			if u.grave != nil {
				if _, _, rerr := u.settlePublishing(s); rerr != nil {
					errs = errors.Join(errs, rerr)
				}
			}
			continue
		}
		if gerr == nil && s.State != SessionDone {
			skip, rerr := u.sweepPart(s, maxAge, now)
			if rerr != nil {
				errs = errors.Join(errs, rerr)
				continue
			}
			if skip {
				continue
			}
		}
		if rerr := u.root.Remove(path.Join(u.dir, name)); rerr != nil && !errors.Is(rerr, fs.ErrNotExist) {
			errs = errors.Join(errs, rerr)
			continue
		}
		removed++
	}
	return removed, errs
}
