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
	"unicode/utf8"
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
	ConflictReplace ConflictPolicy = "replace" // atomically replace a file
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
	// ErrConflict: the target exists and the policy refuses (or it is a directory).
	ErrConflict = errors.New("storage: target exists")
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
	Mode       os.FileMode // final permission bits; execute bits are ALWAYS stripped. default 0o644
}

// OffsetStage is a sequential, offset-based resumable upload into an os.Root.
//
// The offset is the part file's size, never a counter: bytes that reached the
// file before a cut still advance it, and it survives a restart with nothing
// persisted beside the part. The part lives at <target dir>/.<name>.part-<id>
// so Finish's rename is atomic on the same filesystem. Each Write fsyncs, so a
// reported offset is a crash-consistent one.
//
// It is the counterpart of ChunkStage (content-addressed, path strings): that
// one needs the file's sha256 up front, this one does not.
type OffsetStage struct {
	mu     sync.Mutex
	root   *os.Root
	target string
	part   string
	id     string
	size   int64
	chunk  int64
	mode   os.FileMode
	policy ConflictPolicy
	f      *os.File
}

const maxNameBytes = 255

// PartPath is the part file's path for target and id, so a caller can sweep
// stale parts it has a record of without opening a stage.
func PartPath(target, id string) string {
	dir, base := path.Split(path.Clean(target))
	max := maxNameBytes - len(".") - len(".part-") - len(id)
	if len(base) > max {
		base = base[:max]
		for !utf8.ValidString(base) {
			base = base[:len(base)-1]
		}
	}
	return dir + "." + base + ".part-" + id
}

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

// OpenOffsetStage opens (or resumes) the session for target, declared to be
// size bytes. The target's directory must already exist.
func OpenOffsetStage(root *os.Root, target string, size int64, opts OffsetOptions) (*OffsetStage, error) {
	if root == nil {
		return nil, errors.New("storage: OpenOffsetStage requires a root")
	}
	target = path.Clean(target)
	if !fs.ValidPath(target) || target == "." {
		return nil, fmt.Errorf("storage: invalid upload target %q", target)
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
	case ConflictFail, ConflictReplace, ConflictRename:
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
	f, err := root.OpenFile(part, os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		return nil, fmt.Errorf("upload %s: %w", target, err)
	}
	st := &OffsetStage{
		root: root, target: target, part: part, id: id, size: size,
		chunk: opts.ChunkSize, mode: opts.Mode &^ 0o111 & 0o666, policy: opts.OnConflict, f: f,
	}
	if have, err := st.offsetLocked(); err != nil {
		_ = f.Close()
		return nil, err
	} else if have > size {
		_ = f.Close()
		return nil, fmt.Errorf("%w: part is %d bytes, declared %d", ErrUploadTooLarge, have, size)
	}
	return st, nil
}

// ID is the session id (minted if none was given).
func (s *OffsetStage) ID() string { return s.id }

// ChunkSize is the chunk size to advertise to the client.
func (s *OffsetStage) ChunkSize() int64 { return s.chunk }

func (s *OffsetStage) offsetLocked() (int64, error) {
	fi, err := s.f.Stat()
	if err != nil {
		return 0, err
	}
	return fi.Size(), nil
}

// Offset is how many bytes are on disk.
func (s *OffsetStage) Offset() (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.offsetLocked()
}

// Write appends r at offset, which must equal the stage's offset (else an
// *OffsetError, errors.Is ErrOffsetMismatch). It returns the new offset even
// on a mid-body error: whatever reached the file counts, and is fsynced, so
// the client resumes from the number returned. A body past the declared size
// is cut back to it and reported as ErrUploadTooLarge. Concurrent Writes
// serialize; the loser sees the mismatch.
func (s *OffsetStage) Write(ctx context.Context, offset int64, r io.Reader) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	have, err := s.offsetLocked()
	if err != nil {
		return 0, err
	}
	if offset != have {
		return have, &OffsetError{Have: have}
	}
	remaining := s.size - have
	bufPtr := bufPool.Get().(*[]byte)
	n, copyErr := io.CopyBuffer(writerOnly{io.NewOffsetWriter(s.f, have)},
		&ctxReader{ctx: ctx, r: io.LimitReader(r, remaining+1)}, *bufPtr)
	bufPool.Put(bufPtr)
	if n > remaining {
		n = remaining
		if terr := s.f.Truncate(s.size); terr != nil {
			return have + n, terr
		}
		copyErr = ErrUploadTooLarge
	}
	// Durable before reporting: a crash after this returns cannot lose bytes
	// the client was told arrived.
	if serr := s.f.Sync(); serr != nil && copyErr == nil {
		copyErr = serr
	}
	return have + n, copyErr
}

// Finish publishes the part under the target per the conflict policy and
// returns the final path (it differs from the target only under
// ConflictRename). Fail and Rename use a hard link, which cannot clobber, so
// two racing finishes can never both win; Replace uses an atomic rename. The
// stage is closed afterwards.
func (s *OffsetStage) Finish() (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	have, err := s.offsetLocked()
	if err != nil {
		return "", err
	}
	if have != s.size {
		return "", fmt.Errorf("%w: %d of %d bytes", ErrUploadIncomplete, have, s.size)
	}
	if err := s.f.Chmod(s.mode); err != nil {
		return "", err
	}
	if err := s.f.Sync(); err != nil {
		return "", err
	}
	final, err := s.publishLocked()
	if err != nil {
		return "", err
	}
	_ = s.f.Close()
	rootSyncDir(s.root, path.Dir(final))
	return final, nil
}

func (s *OffsetStage) publishLocked() (string, error) {
	switch s.policy {
	case ConflictReplace:
		if fi, err := s.root.Lstat(s.target); err == nil && fi.IsDir() {
			return "", fmt.Errorf("%w: %s is a directory", ErrConflict, s.target)
		}
		if err := s.root.Rename(s.part, s.target); err != nil {
			return "", err
		}
		return s.target, nil
	case ConflictRename:
		dir, base := path.Split(s.target)
		ext := path.Ext(base)
		stem := strings.TrimSuffix(base, ext)
		for i := 0; i <= 10000; i++ {
			cand := s.target
			if i > 0 {
				cand = dir + stem + " (" + strconv.Itoa(i) + ")" + ext
			}
			err := s.root.Link(s.part, cand)
			if err == nil {
				_ = s.root.Remove(s.part)
				return cand, nil
			}
			if !errors.Is(err, fs.ErrExist) {
				return "", err
			}
		}
		return "", fmt.Errorf("%w: no free name for %s", ErrConflict, s.target)
	default:
		if err := s.root.Link(s.part, s.target); err != nil {
			if errors.Is(err, fs.ErrExist) {
				return "", fmt.Errorf("%w: %s", ErrConflict, s.target)
			}
			return "", err
		}
		_ = s.root.Remove(s.part)
		return s.target, nil
	}
}

// Abort discards the session: closes and removes the part.
func (s *OffsetStage) Abort() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	_ = s.f.Close()
	if err := s.root.Remove(s.part); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	return nil
}

// Close releases the handle and keeps the part, so the session can resume.
func (s *OffsetStage) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.f.Close()
}
