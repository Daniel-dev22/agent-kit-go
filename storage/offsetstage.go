package storage

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
	"unicode/utf8"

	"golang.org/x/sys/unix"
)

// Defaults for a browser upload: a 4 MiB chunk fits a 60 s proxy read timeout
// at ~0.6 Mbit/s, and 16 GiB is the per-file cap.
const (
	DefaultUploadChunk int64 = 4 << 20
	DefaultUploadMax   int64 = 16 << 30
)

// ConflictPolicy decides what Finish does when the target already exists.
type ConflictPolicy string

const (
	ConflictFail    ConflictPolicy = "fail"    // refuse, keep the existing file
	ConflictReplace ConflictPolicy = "replace" // atomically replace a file; the old content is kept in the graveyard
	ConflictRename  ConflictPolicy = "rename"  // keep both: "name (1).ext"
)

var (
	// ErrOffsetMismatch: the write did not start at the stage's offset. The
	// caller answers 409 with OffsetError.Have and the client resumes from it.
	ErrOffsetMismatch = errors.New("storage: upload offset mismatch")
	// ErrUploadTooLarge: the body ran past the declared size or the cap.
	ErrUploadTooLarge = errors.New("storage: upload larger than declared")
	// ErrUploadIncomplete: Finish before every declared byte arrived.
	ErrUploadIncomplete = errors.New("storage: upload incomplete")
	// ErrConflict: the target exists and the policy refuses (or it is not a plain file).
	ErrConflict = errors.New("storage: target exists")
	// ErrUploadBusy: another handle (possibly in another request) is working on
	// this session right now. Retry; nothing was written.
	ErrUploadBusy = errors.New("storage: upload session busy")
	// ErrSessionGone: the part is no longer where this handle left it (aborted,
	// or its folder was deleted or replaced). Reopen the session.
	ErrSessionGone = errors.New("storage: upload part is gone")
	// ErrSessionClosed: the handle already finished or aborted.
	ErrSessionClosed = errors.New("storage: upload handle closed")
	// ErrModeMasked: the process umask removed bits from the requested file mode.
	// The stage never chmods (see openPart), so the host must run with a umask that
	// leaves the mode intact (the agent sets umask 0 once, at start).
	ErrModeMasked = errors.New("storage: process umask masked the upload mode")
	// ErrReservedPath: the target is inside a directory the caller reserved.
	ErrReservedPath = errors.New("storage: upload target is inside a reserved directory")
	// ErrTargetChanged: an outside writer replaced the target between the replace's look at it
	// and its swap (or kept doing so). Nothing was lost: the swap was undone, the session stays
	// open. The caller answers a non-retryable "changed" refusal.
	ErrTargetChanged = errors.New("storage: the target changed during the replace")
	// ErrModeNotCarried: the file being replaced has setuid, setgid or sticky bits the new
	// inode cannot be given (no chmod under the confined profile). Refused, never stripped:
	// a replace must not change a file's identity beyond its content.
	ErrModeNotCarried = errors.New("storage: the replaced file's mode bits cannot be carried")
	// ErrReplaceLinked: the target has other hard links; the swap would silently split them
	// from the new content.
	ErrReplaceLinked = errors.New("storage: the replaced file has other hard links")
	// ErrReplaceGroup: the new inode would get a different group than the file it replaces
	// (no fchown under the confined profile).
	ErrReplaceGroup = errors.New("storage: the replaced file's group cannot be carried")
)

// OffsetError carries the offset the stage actually has.
type OffsetError struct{ Have int64 }

func (e *OffsetError) Error() string {
	return "storage: upload offset mismatch: stage is at " + strconv.FormatInt(e.Have, 10)
}
func (e *OffsetError) Is(t error) bool { return t == ErrOffsetMismatch }

// OffsetOptions tunes a stage; zero values take the defaults.
type OffsetOptions struct {
	ID         string // session id; "" mints a random one. [A-Za-z0-9_-], <= 64
	OnConflict ConflictPolicy
	ChunkSize  int64       // advertised to the client; default DefaultUploadChunk
	MaxSize    int64       // per-file cap; default DefaultUploadMax
	Mode       os.FileMode // final permission bits & 0o666 (execute, setuid, sticky are ALWAYS stripped); 0 means 0o644
	IfMatch    string      // the caller's precondition, stored in the session record and handed back by Session()

	// Sessions is required: it makes resume, retry-after-lost-response and the
	// stale-part sweep possible.
	Sessions *UploadSessions
	// Graveyard is required for ConflictReplace: the replaced file is kept there.
	Graveyard *RootGraveyard
	// ReservedDirs are directories (graveyard, session folder) a target may not be in.
	ReservedDirs []string
	// Precondition, when set, runs inside a ConflictReplace Finish under the part lock,
	// right after the target is looked at and before the old file is preserved or anything
	// is swapped, so a check made here cannot race another publisher. existing is nil when
	// the target is absent. A non-nil error aborts the Finish untouched and is returned as
	// is (the session stays open). It is not consulted for Fail or Rename, which never
	// replace.
	Precondition func(existing fs.FileInfo) error
}

// OffsetStage is a sequential, offset-based resumable upload into an os.Root.
//
// The offset is the part file's size, never a counter: bytes that reached the
// file before a cut still advance it, and it survives a restart. The part
// lives at <target dir>/.<name>.part-<id>. Each Write fsyncs, so a reported
// offset is a crash-consistent one. The session record (UploadSessions) holds
// what the part cannot say and makes Finish idempotent.
//
// One session is worked by one handle at a time ACROSS handles: every
// operation takes an exclusive non-blocking flock on the part, so a second
// request racing the first gets ErrUploadBusy instead of interleaving.
//
// It is the counterpart of ChunkStage (content-addressed, path strings): that
// one needs the file's sha256 up front, this one does not.
type OffsetStage struct {
	mu     sync.Mutex
	root   *os.Root
	target string
	part   string
	rec    UploadSession
	chunk  int64
	mode   os.FileMode
	policy ConflictPolicy
	sess   *UploadSessions
	grave  *RootGraveyard
	pre    func(fs.FileInfo) error
	f      *os.File
	closed bool
	syncs  atomic.Int64            // fsyncs of the part, for the durability canaries
	syncFn func() error            // test seam; nil means f.Sync
	crash  func(step string) error // kill-at-every-step test seam; nil in production
}

const maxNameBytes = 255

// maxRenameTries bounds the " (N)" search of ConflictRename: a directory holding a thousand
// copies of one name is refused with ErrConflict rather than scanned for ten thousand.
const maxRenameTries = 1000

// PartPath is the part file's path for target and id, so a caller can sweep
// stale parts it has a record of without opening a stage.
func PartPath(target, id string) string {
	dir, base := path.Split(path.Clean(target))
	max := maxNameBytes - len(".") - len(".part-") - len(id)
	if len(base) > max {
		cut := max
		for cut > 0 && !utf8.RuneStart(base[cut]) {
			cut--
		}
		base = base[:cut]
	}
	return dir + "." + base + ".part-" + id
}

// generatedIDLen is the length of an id OpenOffsetStage mints itself: 12 random bytes, hex.
const generatedIDLen = 24

// IsPartName reports whether name is a part file of a session whose id the stage generated
// (".<name>.part-<24 hex>"). A user file that merely contains ".part-" is not one, so a lister
// can hide parts without hiding such files. A part made under a caller-supplied id of another
// shape is not recognised here; the caller that supplies ids owns that shape.
func IsPartName(name string) bool {
	i := strings.LastIndex(name, ".part-")
	if i <= 0 || name[0] != '.' || len(name)-i-len(".part-") != generatedIDLen {
		return false
	}
	for _, c := range []byte(name[i+len(".part-"):]) {
		if !(c >= '0' && c <= '9' || c >= 'a' && c <= 'f') {
			return false
		}
	}
	return true
}

// ValidUploadID reports whether id can name a session ([A-Za-z0-9_-], 1..64): a caller that
// takes the id from a URL checks it before any lookup.
func ValidUploadID(id string) bool { return validUploadID(id) }

func validUploadID(id string) bool {
	if id == "" || len(id) > 64 {
		return false
	}
	for i := 0; i < len(id); i++ {
		c := id[i]
		if !(c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '-' || c == '_') {
			return false
		}
	}
	return true
}

var stageBufPool = sync.Pool{New: func() any { b := make([]byte, 1<<20); return &b }}

// OpenOffsetStage opens (or resumes) the session for target, declared to be
// size bytes. The target's directory must already exist. A session that already
// published returns a *SessionDoneError carrying the final path.
func OpenOffsetStage(root *os.Root, target string, size int64, opts OffsetOptions) (*OffsetStage, error) {
	if root == nil {
		return nil, errors.New("storage: OpenOffsetStage requires a root")
	}
	if opts.Sessions == nil {
		return nil, errors.New("storage: OpenOffsetStage requires Sessions")
	}
	target = path.Clean(target)
	if !fs.ValidPath(target) || target == "." {
		return nil, fmt.Errorf("storage: invalid upload target %q", target)
	}
	for _, d := range opts.ReservedDirs {
		if target == d || strings.HasPrefix(target, d+"/") {
			return nil, fmt.Errorf("%w: %s", ErrReservedPath, target)
		}
	}
	if opts.ChunkSize <= 0 {
		opts.ChunkSize = DefaultUploadChunk
	}
	if opts.MaxSize <= 0 {
		opts.MaxSize = DefaultUploadMax
	}
	if opts.Mode == 0 {
		opts.Mode = 0o644
	}
	if opts.OnConflict == "" {
		opts.OnConflict = ConflictFail
	}
	switch opts.OnConflict {
	case ConflictFail, ConflictRename:
	case ConflictReplace:
		if opts.Graveyard == nil {
			return nil, errors.New("storage: ConflictReplace requires a Graveyard")
		}
	default:
		return nil, fmt.Errorf("storage: unknown conflict policy %q", opts.OnConflict)
	}
	if size < 0 || size > opts.MaxSize {
		return nil, fmt.Errorf("%w: %d bytes, cap %d", ErrUploadTooLarge, size, opts.MaxSize)
	}
	id := opts.ID
	if id == "" {
		var b [12]byte
		if _, err := rand.Read(b[:]); err != nil {
			return nil, err
		}
		id = hex.EncodeToString(b[:])
	} else if !validUploadID(id) {
		return nil, fmt.Errorf("storage: invalid upload id %q", id)
	}
	if dir, err := root.Stat(path.Dir(target)); err != nil {
		return nil, fmt.Errorf("upload %s: %w", target, err)
	} else if !dir.IsDir() {
		return nil, fmt.Errorf("upload %s: parent is not a directory", target)
	}
	part := PartPath(target, id)

	rec, err := opts.Sessions.Get(id)
	created := false
	mode := opts.Mode & 0o666
	switch {
	case errors.Is(err, ErrSessionNotFound):
		if opts.OnConflict == ConflictReplace {
			// A replace keeps the file's permissions: the part is created with the old bits.
			if fi, lerr := root.Lstat(target); lerr == nil && fi.Mode().IsRegular() {
				if fi.Mode()&(fs.ModeSetuid|fs.ModeSetgid|fs.ModeSticky) != 0 || fi.Mode().Perm()&0o600 != 0o600 { // an unreopenable part: owner rw is required
					return nil, fmt.Errorf("%w: %s", ErrModeNotCarried, target)
				}
				mode = fi.Mode().Perm()
			}
		}
		m := uint32(mode)
		rec = UploadSession{
			ID: id, Target: target, Size: size, OnConflict: opts.OnConflict,
			IfMatch: opts.IfMatch, Created: time.Now().UTC(), State: SessionOpen, Mode: &m,
		}
		if err := opts.Sessions.Put(rec); err != nil {
			return nil, fmt.Errorf("upload %s: session record: %w", target, err)
		}
		created = true
	case err != nil:
		return nil, err
	case rec.Target != target || rec.Size != size:
		return nil, fmt.Errorf("%w: %s (%d bytes)", ErrSessionMismatch, rec.Target, rec.Size)
	case rec.State == SessionDone:
		return nil, &SessionDoneError{Final: rec.Final, Session: rec}
	case rec.State == SessionPublishing:
		if done, derr := recoverPublishing(root, opts.Graveyard, part, rec); derr != nil {
			return nil, derr
		} else if done {
			return nil, &SessionDoneError{Final: rec.Final, Session: rec}
		}
	}

	if rec.Mode != nil {
		mode = os.FileMode(*rec.Mode)
	}
	st, err := openPart(root, part, size, mode, created)
	if err != nil {
		if created {
			_ = opts.Sessions.Delete(id)
		}
		return nil, fmt.Errorf("upload %s: %w", target, err)
	}
	st.target, st.rec = target, rec
	st.chunk, st.mode, st.policy = opts.ChunkSize, mode, opts.OnConflict
	st.sess, st.grave, st.pre = opts.Sessions, opts.Graveyard, opts.Precondition
	return st, nil
}

// publishedBefore decides a session left in "publishing" by a crash or a lost
// response: with the part gone, it published iff the final path is the very
// inode the part had. A different file at that path is somebody else's.
func publishedBefore(root *os.Root, part string, rec UploadSession) (bool, error) {
	if _, err := root.Lstat(part); err == nil {
		return false, nil // part still here: Finish simply runs again
	} else if !errors.Is(err, fs.ErrNotExist) {
		return false, err
	}
	fi, err := root.Lstat(rec.Final)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return false, nil
		}
		return false, err
	}
	dev, ino := devIno(fi)
	return dev == rec.PartDev && ino == rec.PartIno && ino != 0, nil
}

func devIno(fi fs.FileInfo) (dev, ino uint64) {
	if st, ok := fi.Sys().(*syscall.Stat_t); ok {
		return uint64(st.Dev), uint64(st.Ino)
	}
	return 0, 0
}

// openPart opens the part file. Only a brand-new session (create) may create it: a
// resume whose part is gone returns ErrSessionGone rather than silently restarting the
// upload at offset 0 under a record that says otherwise.
func openPart(root *os.Root, part string, size int64, mode os.FileMode, create bool) (*OffsetStage, error) {
	if fi, err := root.Lstat(part); err == nil && !fi.Mode().IsRegular() {
		return nil, fmt.Errorf("part %s is not a regular file", part)
	}
	// The part is created with its final permission bits: a path or fd chmod is a
	// syscall (fchmod/fchmodat) a confined file server's seccomp profile omits, and a
	// process-wide umask change would race across goroutines. The kernel applies the
	// process umask to this mode, so Finish verifies the result and refuses loudly
	// (ErrModeMasked) instead of publishing a narrower mode than was asked for.
	flags := os.O_RDWR
	if create {
		flags |= os.O_CREATE
	}
	f, err := root.OpenFile(part, flags, mode)
	if err != nil {
		if !create && errors.Is(err, fs.ErrNotExist) {
			return nil, ErrSessionGone
		}
		return nil, err
	}
	st := &OffsetStage{root: root, part: part, f: f}
	if err := st.verifyLinked(); err != nil {
		_ = f.Close()
		return nil, err
	}
	have, err := st.offsetLocked()
	if err != nil {
		_ = f.Close()
		return nil, err
	}
	if have > size {
		// Only a failed truncate in a previous Write leaves a part longer than the
		// declared size (the record pins the size); cut it back so the session is
		// not wedged.
		if err := f.Truncate(size); err != nil {
			_ = f.Close()
			return nil, err
		}
		if err := st.sync(); err != nil {
			_ = f.Close()
			return nil, err
		}
	}
	return st, nil
}

// ID is the session id (minted if none was given).
func (s *OffsetStage) ID() string { return s.rec.ID }

// ChunkSize is the chunk size to advertise to the client.
func (s *OffsetStage) ChunkSize() int64 { return s.chunk }

// Session is the session record this handle was opened with (IfMatch, Created...).
func (s *OffsetStage) Session() UploadSession { return s.rec }

// Syncs is how many times the part was fsynced through this handle.
func (s *OffsetStage) Syncs() int64 { return s.syncs.Load() }

func (s *OffsetStage) sync() error {
	s.syncs.Add(1)
	if s.syncFn != nil {
		return s.syncFn() // test seam: injected fsync failure
	}
	return s.f.Sync()
}

func (s *OffsetStage) offsetLocked() (int64, error) {
	fi, err := s.f.Stat()
	if err != nil {
		return 0, err
	}
	return fi.Size(), nil
}

// verifyLinked fails with ErrSessionGone unless the part path still names the
// inode this handle holds: an Abort from another handle, a deleted or replaced
// parent folder, or a planted symlink all show up here.
func (s *OffsetStage) verifyLinked() error {
	lfi, err := s.root.Lstat(s.part)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return ErrSessionGone
		}
		return err
	}
	ffi, err := s.f.Stat()
	if err != nil {
		return err
	}
	if !lfi.Mode().IsRegular() || !os.SameFile(lfi, ffi) {
		return ErrSessionGone
	}
	return nil
}

// lockPart takes the cross-handle exclusion and returns its release.
func (s *OffsetStage) lockPart() (func(), error) { return lockFile(s.f) }

// lockFile is the one implementation of the part lock: a non-blocking exclusive
// lock on f, ErrUploadBusy when another open file description holds it. Sweep
// takes the same lock, so it can never delete a part a live request is writing.
func lockFile(f *os.File) (func(), error) { return lockFileType(f, unix.F_WRLCK) }

// lockFileType takes the lock with the given type (F_WRLCK for a writer, F_RDLCK for a
// sweep that could only open the part read-only; a read lock still conflicts with a writer's
// write lock, so the busy check holds).
func lockFileType(f *os.File, typ int16) (func(), error) {
	// An open-file-description lock (F_OFD_SETLK), not flock(2): it excludes another
	// open file description in this process as well as other processes, and it needs
	// only fcntl, which a seccomp allowlist for a file server already carries.
	fd := int(f.Fd())
	lk := unix.Flock_t{Type: typ, Whence: 0, Start: 0, Len: 0}
	if err := unix.FcntlFlock(uintptr(fd), unix.F_OFD_SETLK, &lk); err != nil {
		if errors.Is(err, unix.EAGAIN) || errors.Is(err, unix.EACCES) {
			return nil, ErrUploadBusy
		}
		return nil, err
	}
	return func() {
		un := unix.Flock_t{Type: unix.F_UNLCK}
		_ = unix.FcntlFlock(uintptr(fd), unix.F_OFD_SETLK, &un)
	}, nil
}

// begin is the common prologue of every operation: handle open, cross-handle
// lock held, part still ours.
func (s *OffsetStage) begin() (release func(), err error) {
	if s.closed {
		return nil, ErrSessionClosed
	}
	release, err = s.lockPart()
	if err != nil {
		return nil, err
	}
	if err := s.verifyLinked(); err != nil {
		release()
		return nil, err
	}
	return release, nil
}

// Offset is how many bytes are on disk.
func (s *OffsetStage) Offset() (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return 0, ErrSessionClosed
	}
	return s.offsetLocked()
}

// Write appends r at offset, which must equal the stage's offset (else an
// *OffsetError, errors.Is ErrOffsetMismatch). It returns the new offset even
// on a mid-body error: whatever reached the file counts, and is fsynced, so
// the client resumes from the number returned. A failed fsync cuts the part
// back to where it was and returns that offset with the error: bytes that may
// not be durable are never reported. A body past the declared size is cut
// back to it and reported as ErrUploadTooLarge. Concurrent Writes, through one
// handle or several, never interleave: the loser gets ErrUploadBusy.
func (s *OffsetStage) Write(ctx context.Context, offset int64, r io.Reader) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	release, err := s.begin()
	if err != nil {
		return 0, err
	}
	defer release()
	have, err := s.offsetLocked()
	if err != nil {
		return 0, err
	}
	if offset != have {
		return have, &OffsetError{Have: have}
	}
	remaining := s.rec.Size - have
	bufPtr := stageBufPool.Get().(*[]byte)
	n, copyErr := io.CopyBuffer(writerOnly{io.NewOffsetWriter(s.f, have)},
		&ctxReader{ctx: ctx, r: io.LimitReader(r, remaining+1)}, *bufPtr)
	stageBufPool.Put(bufPtr)
	if n > remaining {
		n = remaining
		if terr := s.f.Truncate(s.rec.Size); terr != nil {
			return have + n, errors.Join(ErrUploadTooLarge, terr)
		}
		copyErr = ErrUploadTooLarge
	}
	// Durable before reporting: a crash after this returns cannot lose bytes
	// the client was told arrived.
	if serr := s.sync(); serr != nil {
		_ = s.f.Truncate(have)
		return have, errors.Join(serr, copyErr)
	}
	return have + n, copyErr
}

// Finish publishes the part under the target per the conflict policy and
// returns the final path (it differs from the target only under
// ConflictRename). Fail and Rename use renameat2(RENAME_NOREPLACE), which
// cannot clobber and leaves no second name behind, so two racing finishes can
// never both win and a crash cannot duplicate the file; Replace keeps the old
// content in the graveyard and swaps the part in with one atomic rename. A
// retried Finish (lost response, crash) is answered by OpenOffsetStage's
// *SessionDoneError. The handle is closed afterwards.
func (s *OffsetStage) Finish() (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	release, err := s.begin()
	if err != nil {
		return "", err
	}
	defer release()
	have, err := s.offsetLocked()
	if err != nil {
		return "", err
	}
	if have != s.rec.Size {
		return "", fmt.Errorf("%w: %d of %d bytes", ErrUploadIncomplete, have, s.rec.Size)
	}
	if err := s.sync(); err != nil {
		return "", err
	}
	fi, err := s.f.Stat()
	if err != nil {
		return "", err
	}
	if got := fi.Mode().Perm(); got != s.mode {
		return "", fmt.Errorf("%w: part is %04o, wanted %04o", ErrModeMasked, got, s.mode)
	}
	s.rec.PartDev, s.rec.PartIno = devIno(fi)
	final, err := s.publishLocked()
	if err != nil {
		return "", err
	}
	_ = s.f.Close()
	s.closed = true
	// Best effort: if this write is lost the record still says "publishing"
	// with the part's identity, and publishedBefore reaches the same answer.
	s.rec.State, s.rec.Final = SessionDone, final
	_ = s.sess.Put(s.rec)
	rootSyncDir(s.root, path.Dir(final))
	return final, nil
}

// markPublishing records the destination and the part's identity BEFORE the
// rename, so a crash after it is recoverable.
func (s *OffsetStage) markPublishing(final string) error {
	s.rec.State, s.rec.Final = SessionPublishing, final
	return s.sess.Put(s.rec)
}

func (s *OffsetStage) revertOpen() {
	s.rec.State, s.rec.Final, s.rec.Replaced, s.rec.TrashID = SessionOpen, "", false, ""
	s.rec.OldDev, s.rec.OldIno = 0, 0
	_ = s.sess.Put(s.rec)
}

func (s *OffsetStage) publishLocked() (string, error) {
	switch s.policy {
	case ConflictReplace:
		return s.replaceLocked()
	case ConflictRename:
		dir, base := path.Split(s.target)
		ext := path.Ext(base)
		stem := strings.TrimSuffix(base, ext)
		if stem == "" { // ".bashrc" has no extension
			stem, ext = base, ""
		}
		for i := 0; i <= maxRenameTries; i++ {
			cand := s.target
			if i > 0 {
				suffix := " (" + strconv.Itoa(i) + ")" + ext
				st := stem
				if over := len(st) + len(suffix) - maxNameBytes; over > 0 {
					cut := len(st) - over
					for cut > 0 && !utf8.RuneStart(st[cut]) {
						cut--
					}
					st = st[:cut]
				}
				cand = dir + st + suffix
			}
			// A taken name is skipped with one Lstat: the durable publishing record is written
			// only for a name that looks free, not once per collision.
			if _, lerr := s.root.Lstat(cand); lerr == nil {
				continue
			}
			if err := s.markPublishing(cand); err != nil {
				return "", err
			}
			err := RenameNoReplace(s.root, s.part, cand)
			if err == nil {
				return cand, nil
			}
			if !errors.Is(err, fs.ErrExist) {
				s.revertOpen()
				return "", err
			}
		}
		s.revertOpen()
		return "", fmt.Errorf("%w: no free name for %s", ErrConflict, s.target)
	default:
		if err := s.markPublishing(s.target); err != nil {
			return "", err
		}
		if err := RenameNoReplace(s.root, s.part, s.target); err != nil {
			s.revertOpen()
			if errors.Is(err, fs.ErrExist) {
				return "", fmt.Errorf("%w: %s", ErrConflict, s.target)
			}
			return "", err
		}
		return s.target, nil
	}
}

// errCrash is the test seam's simulated process death: the step returns it and the publish
// stops dead, with no revert and no cleanup, exactly the state a kill leaves behind.
var errCrash = errors.New("storage: simulated crash")

// replaceAttempts bounds the retry when the target appears or vanishes between the look at it
// and the swap (an outside writer); each attempt re-runs the precondition.
const replaceAttempts = 3

// replaceLocked publishes the part over the target with the old content kept in the graveyard,
// and never with a window in which the target is absent:
//
//  1. look at the target (precondition runs here, under the part lock);
//  2. record its identity and the graveyard id durably (State publishing);
//  3. ONE renameat2(RENAME_EXCHANGE): the target path holds the old or the new file at every
//     instant, and the old file is now at the part path;
//  4. check the swapped-out file is the one recorded in step 2 (otherwise an outside writer
//     replaced the target between 1 and 3: swap back and refuse);
//  5. move the old file into the graveyard (Adopt), where it is recoverable.
//
// A crash anywhere leaves the target holding old or new content and the old content at the part
// path or in the graveyard; OpenOffsetStage finishes step 5 for a swapped session. An absent
// target is a plain no-replace publish. A filesystem without RENAME_EXCHANGE is refused with
// ErrExchangeUnsupported: there is deliberately no two-rename fallback.
func (s *OffsetStage) replaceLocked() (string, error) {
	for attempt := 0; attempt < replaceAttempts; attempt++ {
		fi, err := s.root.Lstat(s.target)
		switch {
		case err == nil && !fi.Mode().IsRegular():
			return "", fmt.Errorf("%w: %s is not a regular file", ErrConflict, s.target)
		case err == nil:
			if s.pre != nil {
				if perr := s.pre(fi); perr != nil {
					return "", perr
				}
			}
			final, retry, perr := s.exchangeLocked(fi)
			if !retry {
				return final, perr
			}
		case errors.Is(err, fs.ErrNotExist):
			if s.pre != nil {
				if perr := s.pre(nil); perr != nil {
					return "", perr
				}
			}
			if err := s.markPublishing(s.target); err != nil {
				return "", err
			}
			rerr := RenameNoReplace(s.root, s.part, s.target)
			if rerr == nil {
				return s.target, nil
			}
			s.revertOpen()
			if !errors.Is(rerr, fs.ErrExist) {
				return "", rerr
			}
			// Someone created the target after we looked: look again.
		default:
			return "", err
		}
	}
	return "", fmt.Errorf("%w: %s kept changing under the replace", ErrTargetChanged, s.target)
}

// exchangeLocked is steps 2 to 5 for an existing regular target. retry is true when the target
// vanished before the swap (nothing was changed); the caller looks again.
func (s *OffsetStage) exchangeLocked(old fs.FileInfo) (final string, retry bool, err error) {
	// The new inode becomes the file, so everything the swap would silently change about it is
	// checked here, before anything is recorded or swapped.
	if old.Mode()&(fs.ModeSetuid|fs.ModeSetgid|fs.ModeSticky) != 0 {
		return "", false, fmt.Errorf("%w: %s", ErrModeNotCarried, s.target)
	}
	if old.Mode().Perm() != s.mode {
		return "", false, fmt.Errorf("%w: %s permissions are %04o, the upload was opened for %04o",
			ErrTargetChanged, s.target, old.Mode().Perm(), s.mode)
	}
	if st, ok := old.Sys().(*syscall.Stat_t); ok && st.Nlink > 1 {
		return "", false, fmt.Errorf("%w: %s has %d hard links", ErrReplaceLinked, s.target, st.Nlink)
	}
	if ost, ok := old.Sys().(*syscall.Stat_t); ok {
		if pfi, perr := s.f.Stat(); perr == nil {
			if pst, ok := pfi.Sys().(*syscall.Stat_t); ok && pst.Gid != ost.Gid {
				return "", false, fmt.Errorf("%w: %s is group %d, the new file would be group %d",
					ErrReplaceGroup, s.target, ost.Gid, pst.Gid)
			}
		}
	}
	// The old file is buried AFTER the swap, so an unsafe graveyard must refuse now, while a
	// refusal still leaves the target, the part and the open session untouched.
	if err := s.grave.checkDir(); err != nil {
		return "", false, err
	}
	id, err := NewEntryID()
	if err != nil {
		return "", false, err
	}
	s.rec.Replaced, s.rec.TrashID = true, id
	s.rec.OldDev, s.rec.OldIno = devIno(old)
	if err := s.markPublishing(s.target); err != nil {
		s.revertOpen()
		return "", false, err
	}
	if err := s.crashAt("marked"); err != nil {
		return "", false, err
	}
	if err := RenameExchange(s.root, s.part, s.target); err != nil {
		s.revertOpen()
		if errors.Is(err, fs.ErrNotExist) {
			return "", true, nil
		}
		return "", false, err
	}
	if err := s.crashAt("swapped"); err != nil {
		return "", false, err
	}
	got, serr := s.root.Lstat(s.part)
	if serr != nil {
		return "", false, fmt.Errorf("replace %s: reading the swapped-out file: %w", s.target, serr)
	}
	dev, ino := devIno(got)
	if dev != s.rec.OldDev || ino != s.rec.OldIno || got.Size() != old.Size() || !got.ModTime().Equal(old.ModTime()) {
		// The file we swapped out is not the one we looked at: an outside writer replaced the
		// target, or wrote to it in place (size or mtime moved, which is what the ETag
		// precondition judged), in between. Swap back (still no window) and refuse; nothing of
		// theirs is lost.
		if berr := RenameExchange(s.root, s.part, s.target); berr != nil {
			return "", false, fmt.Errorf("%w: %s: could not swap back: %v", ErrTargetChanged, s.target, berr)
		}
		s.revertOpen()
		return "", false, fmt.Errorf("%w: %s", ErrTargetChanged, s.target)
	}
	if err := s.crashAt("verified"); err != nil {
		return "", false, err
	}
	// From here the publish has happened. A failure to bury leaves the session in publishing with
	// the old file at the part path; a retried Finish finishes the bury (see recoverPublishing).
	if _, err := s.grave.Adopt(id, s.part, s.target, time.Time{}); err != nil {
		return "", false, fmt.Errorf("replace %s: keeping the old file: %w", s.target, err)
	}
	return s.target, false, nil
}

// crashAt is the kill-at-every-step test seam; nil in production.
func (s *OffsetStage) crashAt(step string) error {
	if s.crash == nil {
		return nil
	}
	return s.crash(step)
}

// recoverPublishing decides a session left in "publishing" by a crash or a lost response. For a
// Replace publish the part path tells swapped from unswapped by identity: the old file there
// means the swap happened and only the bury is left (finished here); the part's own identity
// there means nothing happened yet and Finish simply runs again.
func recoverPublishing(root *os.Root, grave *RootGraveyard, part string, rec UploadSession) (bool, error) {
	if rec.OldIno != 0 {
		if fi, err := root.Lstat(part); err == nil {
			dev, ino := devIno(fi)
			if dev == rec.OldDev && ino == rec.OldIno {
				if grave == nil {
					return false, errors.New("storage: a replace publish needs a graveyard to finish")
				}
				if _, err := grave.Adopt(rec.TrashID, part, rec.Target, time.Time{}); err != nil {
					return false, fmt.Errorf("finishing the replace of %s: %w", rec.Target, err)
				}
				return true, nil
			}
		}
	}
	return publishedBefore(root, part, rec)
}

// Abort discards the session: removes the part and the record. It refuses
// with ErrUploadBusy while another handle is writing.
func (s *OffsetStage) Abort() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return ErrSessionClosed
	}
	release, err := s.lockPart()
	if err != nil {
		return err
	}
	defer release()
	if s.verifyLinked() == nil {
		if err := s.root.Remove(s.part); err != nil && !errors.Is(err, fs.ErrNotExist) {
			return err
		}
	}
	_ = s.f.Close()
	s.closed = true
	return s.sess.Delete(s.rec.ID)
}

// Close releases the handle and keeps the part and the record, so the session
// can resume.
func (s *OffsetStage) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	s.closed = true
	return s.f.Close()
}
