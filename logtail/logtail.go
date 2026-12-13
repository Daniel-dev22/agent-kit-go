// Package logtail is a durable, caller-driven tailer for host log files.
//
// A Tailer owns no goroutines: the caller calls Poll on its own cadence and
// Ack once the batch is safely handed on. Each Poll costs one fstat and one
// path stat per source and reads only the bytes appended since the last Poll
// (pread; no subprocess, no re-read). Between Poll and Ack two cursors differ:
//
//   - the read cursor, in memory, advances on every pread, and the bytes after
//     the last newline are carried as a partial line;
//   - the committed cursor, on disk, always sits on a line boundary and moves
//     only in Ack, after the state file is atomically written. Dropped lines
//     advance it too: it tracks what was consumed, not what was queued.
//
// Delivery is at-least-once. Poll with an unacknowledged batch returns that
// same batch again (no new read), and a restart re-reads only the span after
// the committed cursor. A file is never re-read otherwise.
package logtail

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"strconv"
	"sync"
	"syscall"
	"time"
)

var (
	// ErrStaleBatch is returned by Ack for a batch that is not the outstanding one.
	ErrStaleBatch = errors.New("logtail: batch is not the outstanding batch")
	// ErrClosed is returned after Close.
	ErrClosed = errors.New("logtail: tailer closed")
)

// SourceConfig is one tailed file.
type SourceConfig struct {
	// Name keys the durable cursor; it must be unique and stable across restarts.
	Name string
	Path string
	// Security marks a source (auth.log) that bypasses the severity floor.
	Security bool
}

// Config configures a Tailer. Zero values take the documented defaults.
type Config struct {
	// StatePath is the single durable state file for every source.
	StatePath string
	Sources   []SourceConfig

	// Classify supplies severity, program and the repeat key. Nil means every
	// line is SevUnknown with no program.
	Classify        Classifier
	MinSeverity     Severity
	DropPrograms    []string
	CollapseRepeats bool

	// RatePerSec caps lines admitted per second for the whole node (0 = no cap);
	// RateBurst is the bucket size (default ceil(RatePerSec)). Over-cap lines are
	// dropped and counted. RateExemptSecurity lets Security sources skip the cap.
	RatePerSec         float64
	RateBurst          int
	RateExemptSecurity bool

	// ReplayCapBytes bounds how much unread backlog is read after a long
	// downtime; older bytes are skipped (counted) to a line boundary. Default 8 MiB.
	ReplayCapBytes int64
	// MaxReadBytes bounds the bytes read per source per Poll. Default 1 MiB.
	MaxReadBytes int64
	// MaxLineBytes bounds a line with no newline; longer is emitted Truncated. Default 64 KiB.
	MaxLineBytes int
	// RotatedSuffixes locate a rotated file by its saved inode after a restart.
	// Default {".1"}.
	RotatedSuffixes []string

	Now func() time.Time
}

// Line is one log line. Text aliases a read buffer and is valid until the
// consumer is done with the batch; copy it to keep it.
type Line struct {
	Source string
	Dev    uint64
	Inode  uint64
	// Offset is the byte offset of the line start in the file identified by Dev/Inode.
	Offset int64
	Text   []byte
	// Repeat is 1 for a single line, N when N consecutive identical lines collapsed.
	Repeat    uint32
	Truncated bool
}

// ID is stable across restarts and rotation: it is derived from the file
// identity and the line's offset, not from the path or a counter.
func (l Line) ID() string {
	var buf [48]byte
	b := strconv.AppendUint(buf[:0], l.Dev, 16)
	b = append(b, '-')
	b = strconv.AppendUint(b, l.Inode, 16)
	b = append(b, '-')
	b = strconv.AppendUint(b, uint64(l.Offset), 16)
	return string(b)
}

type commit struct {
	name string
	st   srcState
}

// Batch is one unit of at-least-once delivery.
type Batch struct {
	Lines   []Line
	seq     uint64
	commits []commit
}

// Stats are cumulative counters, for the drop counters P2 reports and for the
// op-count assertions.
type Stats struct {
	// BytesRead counts bytes preadd for lines. TailBytesRead counts the small
	// fingerprint and alignment probes; it is separate so BytesRead can be
	// asserted equal to bytes appended.
	BytesRead, TailBytesRead                     uint64
	LinesRead, LinesEmitted                      uint64
	DroppedProgram, DroppedSeverity, DroppedRate uint64
	Collapsed                                    uint64
	DroppedByProgram                             map[string]uint64
	Truncations, Rotations, RotationGaps         uint64
	ReplayCapped, SkippedBytes                   uint64
	Redeliveries, StateWrites, StateWriteErrors  uint64
	StateResets                                  uint64
}

type reader struct {
	f       *os.File
	dev     uint64
	ino     uint64
	readOff int64
	carry   []byte
	rotated bool
}

// committed is the offset of the first byte not yet framed into a complete line.
func (r *reader) committed() int64 { return r.readOff - int64(len(r.carry)) }

type source struct {
	cfg       SourceConfig
	rd        []*reader // rd[0] is the oldest; only the last is the live file
	sawAbsent bool
	runKey    []byte
	runIdx    int
}

// Tailer tails a set of files. It is safe for concurrent use, but Poll and Ack
// are expected from one consumer.
type Tailer struct {
	mu     sync.Mutex
	cfg    Config
	f      *filter
	srcs   []*source
	state  stateFile
	out    *Batch
	seq    uint64
	stats  Stats
	closed bool
}

// New validates cfg and loads the durable state. No file is opened until Poll.
func New(cfg Config) (*Tailer, error) {
	if cfg.StatePath == "" {
		return nil, errors.New("logtail: StatePath is required")
	}
	if len(cfg.Sources) == 0 {
		return nil, errors.New("logtail: at least one source is required")
	}
	if cfg.ReplayCapBytes <= 0 {
		cfg.ReplayCapBytes = 8 << 20
	}
	if cfg.MaxReadBytes <= 0 {
		cfg.MaxReadBytes = 1 << 20
	}
	if cfg.MaxLineBytes <= 0 {
		cfg.MaxLineBytes = 64 << 10
	}
	if len(cfg.RotatedSuffixes) == 0 {
		cfg.RotatedSuffixes = []string{".1"}
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	if cfg.RatePerSec > 0 && cfg.RateBurst <= 0 {
		cfg.RateBurst = int(cfg.RatePerSec) + 1
	}
	t := &Tailer{cfg: cfg, f: newFilter(cfg)}
	t.stats.DroppedByProgram = map[string]uint64{}
	seen := make(map[string]struct{}, len(cfg.Sources))
	for _, sc := range cfg.Sources {
		if sc.Name == "" || sc.Path == "" {
			return nil, errors.New("logtail: a source needs a Name and a Path")
		}
		if _, dup := seen[sc.Name]; dup {
			return nil, fmt.Errorf("logtail: duplicate source name %q", sc.Name)
		}
		seen[sc.Name] = struct{}{}
		t.srcs = append(t.srcs, &source{cfg: sc, runIdx: -1})
	}
	st, reset, err := loadState(cfg.StatePath)
	if err != nil {
		return nil, fmt.Errorf("logtail: load state: %w", err)
	}
	t.state = st
	if reset {
		t.stats.StateResets++
	}
	return t, nil
}

// Poll returns the next batch, or nil when there is nothing to deliver. When a
// batch is outstanding (not yet acknowledged) Poll returns it again without
// reading. A non-nil batch may accompany an error from another source.
func (t *Tailer) Poll() (*Batch, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.closed {
		return nil, ErrClosed
	}
	if t.out != nil {
		t.stats.Redeliveries++
		return t.out, nil
	}
	t.f.refill(t.cfg.Now())
	b := &Batch{}
	var errs []error
	for _, s := range t.srcs {
		s.runIdx, s.runKey = -1, nil
		if err := t.pollSource(s, b); err != nil {
			errs = append(errs, err)
		}
	}
	err := errors.Join(errs...)
	if len(b.Lines) == 0 {
		// Nothing to deliver, but the cursor may still have moved (dropped
		// lines, a first-run seek, a truncation): persist it without the consumer.
		if werr := t.commitLocked(b.commits); werr != nil {
			err = errors.Join(err, werr)
		}
		return nil, err
	}
	t.seq++
	b.seq = t.seq
	t.out = b
	return b, err
}

// Ack commits the batch's cursors. If the state write fails the batch stays
// outstanding and the next Poll returns it again.
func (t *Tailer) Ack(b *Batch) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.closed {
		return ErrClosed
	}
	if b == nil || b != t.out {
		return ErrStaleBatch
	}
	if err := t.commitLocked(b.commits); err != nil {
		return err
	}
	t.out = nil
	return nil
}

// Stats returns a snapshot of the counters.
func (t *Tailer) Stats() Stats {
	t.mu.Lock()
	defer t.mu.Unlock()
	s := t.stats
	s.DroppedByProgram = make(map[string]uint64, len(t.stats.DroppedByProgram))
	for k, v := range t.stats.DroppedByProgram {
		s.DroppedByProgram[k] = v
	}
	return s
}

// Close releases every open file. The durable cursor is untouched.
func (t *Tailer) Close() error {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.closed = true
	var errs []error
	for _, s := range t.srcs {
		for _, r := range s.rd {
			errs = append(errs, r.f.Close())
		}
		s.rd = nil
	}
	return errors.Join(errs...)
}

func (t *Tailer) commitLocked(cs []commit) error {
	if len(cs) == 0 {
		return nil
	}
	next := t.state.cloneWith(cs)
	if err := writeState(t.cfg.StatePath, next); err != nil {
		t.stats.StateWriteErrors++
		return fmt.Errorf("logtail: write state: %w", err)
	}
	t.state = next
	t.stats.StateWrites++
	return nil
}

func (t *Tailer) pollSource(s *source, b *Batch) error {
	if len(s.rd) == 0 {
		if err := t.openSource(s); err != nil {
			return err
		}
		if len(s.rd) == 0 {
			return nil
		}
	} else if err := t.checkRotation(s); err != nil {
		return err
	}
	budget := t.cfg.MaxReadBytes
	var rerr error
	for len(s.rd) > 0 {
		r := s.rd[0]
		eof, err := t.readReader(s, r, &budget, b)
		if err != nil {
			rerr = err
			break
		}
		if r.rotated && eof {
			// The rotated file will not grow: its partial last line is final.
			t.flushCarry(s, r, b)
			_ = r.f.Close()
			s.rd = s.rd[1:]
			continue
		}
		break
	}
	if len(s.rd) > 0 {
		if err := t.snapshot(s, s.rd[0], b); err != nil {
			rerr = errors.Join(rerr, err)
		}
	}
	return rerr
}

// snapshot appends a commit when the source's committed cursor differs from the
// durable one. The identity/offset test comes first so an idle source costs no
// fingerprint read.
func (t *Tailer) snapshot(s *source, r *reader, b *Batch) error {
	off := r.committed()
	if cur, ok := t.state.Sources[s.cfg.Name]; ok && cur.Path == s.cfg.Path &&
		cur.Dev == r.dev && cur.Inode == r.ino && cur.Offset == off {
		return nil
	}
	n, sum, read, err := readTail(r.f, off)
	if err != nil {
		return fmt.Errorf("logtail: fingerprint %s: %w", s.cfg.Name, err)
	}
	t.stats.TailBytesRead += uint64(read)
	b.commits = append(b.commits, commit{name: s.cfg.Name, st: srcState{
		Path: s.cfg.Path, Dev: r.dev, Inode: r.ino, Offset: off, TailLen: n, TailHash: sum,
	}})
	return nil
}

func ids(fi os.FileInfo) (dev, ino uint64) {
	if st, ok := fi.Sys().(*syscall.Stat_t); ok {
		return uint64(st.Dev), uint64(st.Ino)
	}
	return 0, 0
}

// openSource opens a source for the first time in this process and decides
// where it resumes: the end of the file on the first-ever run, the saved cursor
// on a restart, and (when the inode changed while down) the rotated file's
// unread tail followed by the new file.
func (t *Tailer) openSource(s *source) error {
	st, have := t.state.Sources[s.cfg.Name]
	have = have && st.Path == s.cfg.Path
	f, err := os.Open(s.cfg.Path)
	if errors.Is(err, fs.ErrNotExist) {
		s.sawAbsent = true
		return nil
	}
	if err != nil {
		return fmt.Errorf("logtail: open %s: %w", s.cfg.Name, err)
	}
	fi, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return fmt.Errorf("logtail: stat %s: %w", s.cfg.Name, err)
	}
	dev, ino := ids(fi)
	size := fi.Size()
	live := &reader{f: f, dev: dev, ino: ino}
	switch {
	case !have:
		// First ever run seeks to END so history never floods; a file that
		// appeared after we started is new content and is read from 0.
		if s.sawAbsent {
			live.readOff = t.capStart(f, 0, size)
		} else {
			live.readOff = size
		}
	case st.Dev == dev && st.Inode == ino:
		off := st.Offset
		if off > size || !t.tailMatches(f, st) {
			t.stats.Truncations++
			off = 0
		}
		live.readOff = t.capStart(f, off, size)
	default:
		t.stats.Rotations++
		if old := t.findRotated(s, st); old != nil {
			s.rd = append(s.rd, old)
		} else {
			t.stats.RotationGaps++
		}
		live.readOff = t.capStart(f, 0, size)
	}
	s.rd = append(s.rd, live)
	return nil
}

// findRotated locates the file the saved cursor refers to, now renamed to
// path+suffix, by inode, and verifies it still ends with the committed tail.
func (t *Tailer) findRotated(s *source, st srcState) *reader {
	for _, suf := range t.cfg.RotatedSuffixes {
		f, err := os.Open(s.cfg.Path + suf)
		if err != nil {
			continue
		}
		fi, err := f.Stat()
		if err == nil {
			dev, ino := ids(fi)
			if dev == st.Dev && ino == st.Inode && st.Offset <= fi.Size() && t.tailMatches(f, st) {
				return &reader{f: f, dev: dev, ino: ino, rotated: true,
					readOff: t.capStart(f, st.Offset, fi.Size())}
			}
		}
		_ = f.Close()
	}
	return nil
}

func (t *Tailer) tailMatches(f *os.File, st srcState) bool {
	n, sum, read, err := readTail(f, st.Offset)
	t.stats.TailBytesRead += uint64(read)
	return err == nil && n == st.TailLen && sum == st.TailHash
}

// capStart applies the replay cap: when more than ReplayCapBytes are unread it
// skips ahead to a line boundary and counts the skipped bytes.
func (t *Tailer) capStart(f *os.File, off, size int64) int64 {
	if size-off <= t.cfg.ReplayCapBytes {
		return off
	}
	skipTo := size - t.cfg.ReplayCapBytes // > off >= 0, so skipTo > 0
	from := skipTo - 1                    // include the byte before: a newline there means skipTo is aligned
	window := int64(t.cfg.MaxLineBytes) + 1
	if window > size-from {
		window = size - from
	}
	buf := make([]byte, window)
	n, _ := f.ReadAt(buf, from)
	t.stats.TailBytesRead += uint64(n)
	aligned := alignToLine(buf[:n], from)
	t.stats.ReplayCapped++
	t.stats.SkippedBytes += uint64(aligned - off)
	return aligned
}

// checkRotation notices that the path now names a different file than the live
// reader holds, and queues the new file behind the old one so the old file's
// remaining tail is drained once.
func (t *Tailer) checkRotation(s *source) error {
	cur := s.rd[len(s.rd)-1]
	if cur.rotated {
		return nil
	}
	pfi, err := os.Stat(s.cfg.Path)
	if errors.Is(err, fs.ErrNotExist) {
		return nil // mid-rotation: keep draining the old file until the new one exists
	}
	if err != nil {
		return fmt.Errorf("logtail: stat %s: %w", s.cfg.Name, err)
	}
	if dev, ino := ids(pfi); dev == cur.dev && ino == cur.ino {
		return nil
	}
	f, err := os.Open(s.cfg.Path)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("logtail: open %s: %w", s.cfg.Name, err)
	}
	fi, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return fmt.Errorf("logtail: stat %s: %w", s.cfg.Name, err)
	}
	dev, ino := ids(fi)
	cur.rotated = true
	t.stats.Rotations++
	s.rd = append(s.rd, &reader{f: f, dev: dev, ino: ino, readOff: t.capStart(f, 0, fi.Size())})
	return nil
}

// readReader reads the bytes appended since the last Poll (bounded by budget),
// frames them into lines and filters. It returns whether the reader is at EOF.
func (t *Tailer) readReader(s *source, r *reader, budget *int64, b *Batch) (bool, error) {
	fi, err := r.f.Stat()
	if err != nil {
		return false, fmt.Errorf("logtail: fstat %s: %w", s.cfg.Name, err)
	}
	size := fi.Size()
	if size < r.readOff {
		// copytruncate: the file shrank under us, so start over from 0.
		t.stats.Truncations++
		r.readOff, r.carry = 0, nil
	}
	n := size - r.readOff
	if n > *budget {
		n = *budget
	}
	if n > 0 {
		buf := make([]byte, len(r.carry)+int(n))
		copy(buf, r.carry)
		nr, err := r.f.ReadAt(buf[len(r.carry):], r.readOff)
		if err != nil && !errors.Is(err, io.EOF) {
			return false, fmt.Errorf("logtail: read %s: %w", s.cfg.Name, err)
		}
		buf = buf[:len(r.carry)+nr]
		t.stats.BytesRead += uint64(nr)
		base := r.readOff - int64(len(r.carry))
		r.readOff += int64(nr)
		*budget -= int64(nr)
		consumed := feedComplete(buf, base, func(off int64, line []byte) {
			t.emit(s, r, off, line, false, b)
		})
		rest := buf[consumed:]
		if len(rest) > t.cfg.MaxLineBytes {
			t.emit(s, r, base+int64(consumed), rest, true, b)
			rest = nil
		}
		r.carry = bytes.Clone(rest)
	}
	return r.readOff >= size, nil
}

func (t *Tailer) flushCarry(s *source, r *reader, b *Batch) {
	if len(r.carry) == 0 {
		return
	}
	t.emit(s, r, r.committed(), r.carry, false, b)
	r.carry = nil
}

// emit applies the pre-queue filter: program drop list, severity floor, repeat
// collapse, then the per-node rate cap. Every drop is counted.
func (t *Tailer) emit(s *source, r *reader, off int64, line []byte, truncated bool, b *Batch) {
	t.stats.LinesRead++
	info, v := t.f.admit(s.cfg, line)
	switch v {
	case dropProgram:
		t.stats.DroppedProgram++
		t.stats.DroppedByProgram[info.Program]++
		return
	case dropSeverity:
		t.stats.DroppedSeverity++
		return
	}
	if t.f.collapse && s.runIdx >= 0 && bytes.Equal(s.runKey, info.Key) {
		b.Lines[s.runIdx].Repeat++
		t.stats.Collapsed++
		return
	}
	if !t.f.takeToken(s.cfg.Security) {
		t.stats.DroppedRate++
		return
	}
	b.Lines = append(b.Lines, Line{
		Source: s.cfg.Name, Dev: r.dev, Inode: r.ino, Offset: off,
		Text: line, Repeat: 1, Truncated: truncated,
	})
	s.runIdx, s.runKey = len(b.Lines)-1, info.Key
	t.stats.LinesEmitted++
}
