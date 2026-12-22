package journal

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/Daniel-dev22/agent-kit-go/storage"
)

var (
	// ErrStaleBatch is returned by Ack for a batch that is not the outstanding one.
	ErrStaleBatch = errors.New("journal: batch is not the outstanding batch")
	// ErrClosed is returned after Close.
	ErrClosed = errors.New("journal: reader closed")
	// ErrStateReset is returned once, by the first Poll, when the durable cursor
	// was unreadable and the reader restarted at the tail: the entries written
	// since the last acknowledged batch are not delivered. Stats.StateResets
	// counts it.
	ErrStateReset = errors.New("journal: cursor state unreadable, restarting at the tail")
	// ErrCursorInvalid is returned once, by the first Poll after a restart whose
	// saved sequence id matches no journal file: the entries between the saved
	// cursor and the oldest entry of the files found cannot be counted, so the
	// possible loss is reported rather than left to a counter. Stats.CursorInvalid
	// counts it. It is not fatal: the Poll that reports it also delivers the
	// entries it found (resumed by realtime), it is reported once, and polling
	// carries on, so a consumer must not stop on it.
	ErrCursorInvalid = errors.New("journal: saved cursor matches no journal file, resuming by realtime")
)

// DefaultFields are the journal fields decoded when Config.Fields is empty.
var DefaultFields = []string{
	"MESSAGE", "PRIORITY", "SYSLOG_IDENTIFIER", "SYSLOG_FACILITY",
	"_SYSTEMD_UNIT", "_COMM", "_PID", "_UID", "_HOSTNAME", "_TRANSPORT",
}

const (
	stateVersion = 1
	stateOnline  = 1
	// stateArchived is the header state of a file journald has closed for good: it
	// never changes again, so it is the one state that needs no refresh.
	stateArchived = 2
	maxFiles      = 256 // a journal directory holds tens of files; more is not a journal dir
	unixMicro     = uint64(time.Microsecond)
	defaultBatch  = 2000
	// defaultBatchBytes caps the value bytes of one batch: at the default entry
	// cap, 10 fields of 64 KiB could otherwise reach ~1.2 GiB.
	defaultBatchBytes = 8 << 20
	defaultValue      = 64 << 10
	defaultReplay     = 100_000
	defaultAge        = time.Hour
	// defaultGoneFiles and defaultGoneBytes cap what removed-but-unread files may
	// keep pinned: a deleted file that is still open holds its disk blocks, so an
	// unbounded set would defeat journald's vacuum and fill the root filesystem
	// when the consumer is slower than the log rate.
	defaultGoneFiles = 32
	defaultGoneBytes = 256 << 20
	// recheckEvery bounds how long a refused file that looks unchanged (same size
	// and mtime) goes without its file_id being compared: a same-size rewrite can
	// land inside one coarse mtime tick.
	recheckEvery = time.Minute
	// unitField is the journal field ExcludeUnits matches; maxExcludeUnits bounds the
	// list (it is scanned linearly per entry).
	unitField       = "_SYSTEMD_UNIT"
	maxExcludeUnits = 16
)

// Config configures a Journal. Zero values take the documented defaults.
type Config struct {
	// StatePath is the durable cursor file.
	StatePath string
	// Dirs are the journal directories (/var/log/journal/<machine-id>,
	// /run/log/journal/<machine-id>); a missing one is skipped.
	Dirs []string
	// Include are filepath.Match patterns for the files read. Default
	// {"system.journal", "system@*.journal"}: the system journal and its
	// archives; per-user journals and *~ (unclean) files are not read.
	Include []string
	// Fields are the field names decoded into Entry.Values, in order.
	Fields []string
	// ExcludeUnits are exact _SYSTEMD_UNIT values whose entries are not delivered
	// (a unit already shipped by another source, e.g. a syslog file). An excluded
	// entry still advances the cursor, so it is never replayed and never stalls a
	// Poll, and it is counted in Stats.Excluded rather than silently lost.
	// _SYSTEMD_UNIT must be one of Fields; at most maxExcludeUnits entries.
	ExcludeUnits []string
	// MaxEntries bounds the entries per Poll (default 2000).
	MaxEntries int
	// MaxBatchBytes bounds the field-value bytes of one batch (default 8 MiB).
	// The entry that crosses it is kept, so a batch always holds at least one.
	MaxBatchBytes int
	// MaxAttempts bounds the entries examined per Poll, including corrupt and
	// duplicate ones that are not returned (default 4 x MaxEntries): a damaged
	// file cannot hold the reader's lock for more than this much work. The rest
	// is examined by the next Poll.
	MaxAttempts int
	// MaxValueBytes bounds one field value (default 64 KiB); longer values are
	// truncated and counted.
	MaxValueBytes int
	// ReplayMaxEntries and ReplayMaxAge bound the backlog read after downtime:
	// older or surplus entries are skipped and counted (SkippedReplay and Gaps),
	// never silently.
	ReplayMaxEntries int
	ReplayMaxAge     time.Duration
	// MaxGoneFiles and MaxGoneBytes bound the removed files kept open to drain
	// their unread entries (default 32 files, 256 MiB). Past either, the oldest is
	// closed and its unread entries are counted as Gaps (and GoneDropped). The
	// newest is always kept.
	MaxGoneFiles int
	MaxGoneBytes int64
	Now          func() time.Time
}

// Cursor identifies a position in the journal: the sequence id and number
// order entries within one journal; the boot id and realtime are carried for
// diagnostics and as the ordering key across a sequence-id change.
type Cursor struct {
	SeqnumID string `json:"seqnum_id"`
	Seqnum   uint64 `json:"seqnum"`
	BootID   string `json:"boot_id"`
	Realtime uint64 `json:"realtime_usec"`
}

// Entry is one journal entry. Values are indexed like Config.Fields (nil when
// the entry lacks the field) and stay valid until the next Poll after the
// batch is acknowledged.
type Entry struct {
	SeqnumID  string
	Seqnum    uint64
	Realtime  uint64 // microseconds since the epoch
	Monotonic uint64
	BootID    string
	Values    [][]byte
}

// Cursor returns the position of this entry.
func (e *Entry) Cursor() Cursor {
	return Cursor{SeqnumID: e.SeqnumID, Seqnum: e.Seqnum, BootID: e.BootID, Realtime: e.Realtime}
}

// Batch is one unit of at-least-once delivery.
type Batch struct {
	Entries []Entry
	seq     uint64
	cursor  Cursor
}

// Stats are cumulative counters plus two gauges (Files, UnsupportedFiles).
type Stats struct {
	EntriesRead, EntriesEmitted uint64
	// Gaps counts entries known lost: vacuumed away behind the cursor, skipped by
	// the replay caps, dropped with a removed file over the MaxGone caps, or whose
	// data object this reader cannot decode (UnsupportedObjects). A hole in the
	// sequence numbers of one sequence id counts as a Gap only where one file ends
	// and the next begins (a file journald deleted before it was opened) and at a
	// restart (entries vacuumed while the reader was down), and then only the
	// numbers no other journal file present holds: a lower bound, exact when every
	// journal sharing the counter is still on disk. A hole inside one file is
	// another journal's entry (journald deletes whole files only), never a Gap.
	// CursorInvalid counts restarts whose saved sequence id matched no file (the
	// entries lost are unknown, so Poll also returns ErrCursorInvalid once).
	Gaps, CursorInvalid uint64
	// UnsupportedObjects counts entries dropped because a data object carried an
	// XZ/LZ4 flag the file header does not declare (each is also a Gap).
	UnsupportedObjects uint64
	// ResumeProbeErrors counts unreadable entries met while locating the resume
	// position; the search then resumes earlier, never later.
	ResumeProbeErrors uint64
	// SkippedReplay counts entries skipped by the replay caps (each is also a Gap).
	SkippedReplay uint64
	// Duplicates counts entries skipped because their sequence number was
	// already delivered (the same journal present in two directories).
	Duplicates uint64
	// Excluded counts entries skipped because their _SYSTEMD_UNIT is in
	// Config.ExcludeUnits: read, cursor advanced, not delivered.
	Excluded                  uint64
	CorruptEntries            uint64
	CorruptFiles              uint64
	FieldErrors, DecodeErrors uint64
	FieldsTruncated           uint64
	FieldsDropped             uint64
	CacheHits, Preads         uint64
	StateWrites               uint64
	StateWriteErrors          uint64
	StateResets, Redeliveries uint64
	// ScanErrors counts directory listing or stat failures other than "does not
	// exist" (a permission error delivers nothing, so it must not be silent);
	// OpenErrors counts files that could not be opened for want of permission.
	// Both are reported by Poll when the message first appears or changes.
	ScanErrors, OpenErrors uint64
	// GoneDropped counts removed files closed over the MaxGone caps, their
	// unread entries counted in Gaps.
	GoneDropped uint64
	// SeqnumSkips counts every sequence number missing between consecutively read
	// entries of one sequence id, wherever the hole falls. journald numbers system
	// and user journals from one counter, so with the default Include this is an
	// upper bound on loss (the holes are mostly user-journal entries); it is a
	// diagnostic, not a loss count. Gaps takes from it only the holes at a file
	// boundary and at a restart, less what other journals on disk account for.
	SeqnumSkips uint64
	// DecodedBytes counts bytes produced by zstd decoding (name probes included):
	// the cost of compressed fields, which a name-first probe keeps near zero for
	// the fields that are not wanted.
	DecodedBytes uint64
	// Gauges. Files counts open files (including removed ones still being
	// drained); UnsupportedFiles the files refused at open (unsupported or
	// corrupt); FilesIgnored the matching files beyond the 256-file limit.
	Files, UnsupportedFiles, FilesIgnored int
}

type stateFile struct {
	Version int    `json:"version"`
	Set     bool   `json:"set"`
	Cursor  Cursor `json:"cursor"`
}

type fileKey struct{ dev, ino uint64 }

type slot struct {
	f       *file
	next    uint64
	sorted  bool
	lastErr string // last refresh error reported: only a change is reported again
	objWarn bool   // an unsupported data object was already reported for this file
	byRT    bool   // positioned by realtime across a sequence id: see read
	checked bool   // the file's first delivered entry was compared with the one before it
}

// badFile is a refused file. A refusal for an unsupported layout (perm) holds
// for as long as the header's file_id is unchanged, however much the file
// grows; any other refusal is retried when the file grows or is replaced.
type badFile struct {
	size    int64
	mtime   time.Time
	checked time.Time // when the file_id was last compared
	id      [16]byte
	perm    bool
	retry   bool // a transient open failure (permission): retried every scan
	msg     string
}

// Journal reads the system journal across rotation with a durable cursor.
// It is safe for concurrent use; Poll and Ack are expected from one consumer.
type Journal struct {
	mu      sync.Mutex
	cfg     Config
	fields  map[string]int
	unitIdx int      // Values index of _SYSTEMD_UNIT; meaningful only when excl is non-empty
	excl    [][]byte // cfg.ExcludeUnits as bytes: a handful of units, so a linear bytes.Equal beats hashing
	files   map[fileKey]*slot
	order   []*slot
	gone    []*slot // removed files with unread entries, drained through the open fd
	bad     map[fileKey]badFile
	state   stateFile
	pos     Cursor // last delivered or skipped position
	posSet  bool
	started bool
	out     *Batch
	seq     uint64
	stats   Stats
	closed  bool
	dirty   bool // pos moved with no batch to carry it

	resetErr error // reported once by the first Poll

	scanErrs map[string]string // path -> last scan failure reported
	last     seqPos            // the last entry examined, for SeqnumSkips
}

// seqPos is a sequence position.
type seqPos struct {
	id  string
	seq uint64
	ok  bool
}

// New validates cfg and loads the durable cursor. No file is opened until Poll.
func New(cfg Config) (*Journal, error) {
	if cfg.StatePath == "" || len(cfg.Dirs) == 0 {
		return nil, errors.New("journal: StatePath and at least one directory are required")
	}
	if len(cfg.Include) == 0 {
		cfg.Include = []string{"system.journal", "system@*.journal"}
	}
	if len(cfg.Fields) == 0 {
		cfg.Fields = DefaultFields
	}
	if cfg.MaxEntries <= 0 {
		cfg.MaxEntries = defaultBatch
	}
	if cfg.MaxValueBytes <= 0 {
		cfg.MaxValueBytes = defaultValue
	}
	if cfg.MaxBatchBytes <= 0 {
		cfg.MaxBatchBytes = defaultBatchBytes
	}
	if cfg.MaxAttempts <= 0 {
		cfg.MaxAttempts = math.MaxInt // saturated: 4*MaxEntries must not wrap (int is 32 bits on 386)
		if cfg.MaxEntries <= math.MaxInt/4 {
			cfg.MaxAttempts = 4 * cfg.MaxEntries
		}
	}
	if cfg.MaxGoneFiles <= 0 {
		cfg.MaxGoneFiles = defaultGoneFiles
	}
	if cfg.MaxGoneBytes <= 0 {
		cfg.MaxGoneBytes = defaultGoneBytes
	}
	if cfg.ReplayMaxEntries <= 0 {
		cfg.ReplayMaxEntries = defaultReplay
	}
	if cfg.ReplayMaxAge <= 0 {
		cfg.ReplayMaxAge = defaultAge
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	j := &Journal{cfg: cfg, fields: make(map[string]int, len(cfg.Fields)),
		files: map[fileKey]*slot{}, bad: map[fileKey]badFile{}, scanErrs: map[string]string{}}
	for i, f := range cfg.Fields {
		if _, dup := j.fields[f]; dup {
			return nil, fmt.Errorf("journal: duplicate field %q", f)
		}
		j.fields[f] = i
	}
	if len(cfg.ExcludeUnits) > 0 {
		if len(cfg.ExcludeUnits) > maxExcludeUnits {
			return nil, fmt.Errorf("journal: %d ExcludeUnits exceeds the limit of %d", len(cfg.ExcludeUnits), maxExcludeUnits)
		}
		idx, ok := j.fields[unitField]
		if !ok {
			return nil, fmt.Errorf("journal: ExcludeUnits requires %s in Fields", unitField)
		}
		j.unitIdx = idx
		j.excl = make([][]byte, 0, len(cfg.ExcludeUnits))
		for _, u := range cfg.ExcludeUnits {
			if u == "" {
				return nil, errors.New("journal: empty ExcludeUnits entry")
			}
			j.excl = append(j.excl, []byte(u))
		}
	}
	st, reset, err := loadState(cfg.StatePath)
	if err != nil {
		return nil, fmt.Errorf("journal: load state: %w", err)
	}
	j.state = st
	if reset {
		j.stats.StateResets++
		j.resetErr = ErrStateReset
	}
	j.pos, j.posSet = st.Cursor, st.Set
	return j, nil
}

// excluded reports whether e's _SYSTEMD_UNIT is in the exclude list. An entry
// with no unit (a nil value) is never excluded.
func (j *Journal) excluded(e *Entry) bool {
	u := e.Values[j.unitIdx]
	if len(u) == 0 {
		return false
	}
	for _, x := range j.excl {
		if bytes.Equal(u, x) {
			return true
		}
	}
	return false
}

// FieldIndex returns the Values index of a configured field.
func (j *Journal) FieldIndex(name string) (int, bool) { i, ok := j.fields[name]; return i, ok }

func loadState(path string) (st stateFile, reset bool, err error) {
	raw, err := os.ReadFile(path)
	if errors.Is(err, fs.ErrNotExist) {
		return stateFile{Version: stateVersion}, false, nil
	}
	if err != nil {
		return st, false, err
	}
	var in stateFile
	if json.Unmarshal(raw, &in) != nil || in.Version != stateVersion {
		return stateFile{Version: stateVersion}, true, nil
	}
	return in, false, nil
}

// Poll returns the next batch, or nil when there is nothing to deliver. A
// batch not yet acknowledged is returned again without reading. A non-nil
// batch may accompany an error (an unsupported or corrupt file or object, or
// ErrStateReset): each error is edge-triggered, returned when the condition
// first appears or its text changes and not again while it persists, and the
// Stats counters and gauges keep reporting it.
func (j *Journal) Poll() (*Batch, error) {
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.closed {
		return nil, ErrClosed
	}
	if j.out != nil {
		j.stats.Redeliveries++
		return j.out, nil
	}
	var errs []error
	if j.resetErr != nil {
		errs = append(errs, j.resetErr)
		j.resetErr = nil
	}
	errs = append(errs, j.scan()...)
	b := &Batch{}
	var a arena
	errs = append(errs, j.read(b, &a)...)
	j.stats.Files = len(j.files) + len(j.gone)
	j.stats.UnsupportedFiles = len(j.bad)
	err := errors.Join(errs...)
	if len(b.Entries) == 0 {
		if j.dirty {
			if werr := j.commit(j.pos); werr != nil {
				err = errors.Join(err, werr)
			}
		}
		return nil, err
	}
	j.seq++
	b.seq, b.cursor = j.seq, j.pos
	j.out = b
	return b, err
}

// Ack makes the batch's cursor durable. If the write fails the batch stays
// outstanding and the next Poll returns it again.
func (j *Journal) Ack(b *Batch) error {
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.closed {
		return ErrClosed
	}
	if b == nil || b != j.out {
		return ErrStaleBatch
	}
	if err := j.commit(b.cursor); err != nil {
		return err
	}
	j.out = nil
	return nil
}

// Stats returns a snapshot of the counters.
func (j *Journal) Stats() Stats {
	j.mu.Lock()
	defer j.mu.Unlock()
	return j.stats
}

// Close releases every open file. The durable cursor is untouched.
func (j *Journal) Close() error {
	j.mu.Lock()
	defer j.mu.Unlock()
	j.closed = true
	var errs []error
	for _, s := range j.files {
		errs = append(errs, s.f.close())
	}
	for _, s := range j.gone {
		errs = append(errs, s.f.close())
	}
	j.files, j.order, j.gone = map[fileKey]*slot{}, nil, nil
	return errors.Join(errs...)
}

func (j *Journal) commit(c Cursor) error {
	next := stateFile{Version: stateVersion, Set: true, Cursor: c}
	raw, err := json.Marshal(next)
	if err == nil {
		err = storage.AtomicWriteJSONDurable(j.cfg.StatePath, raw)
	}
	if err != nil {
		j.stats.StateWriteErrors++
		return fmt.Errorf("journal: write state: %w", err)
	}
	j.state = next
	j.stats.StateWrites++
	j.dirty = false
	return nil
}

// scan opens new files, retires vanished ones and orders the set.
func (j *Journal) scan() []error {
	var errs []error
	seen := make(map[fileKey]bool, len(j.files))
	var fresh []*slot
	ignored := 0
	now := j.cfg.Now()
	for _, dir := range j.cfg.Dirs {
		ents, err := os.ReadDir(dir)
		if err != nil {
			errs = j.scanFailure(errs, dir, err)
			continue
		}
		j.scanOK(dir)
		for _, e := range ents {
			if !j.included(e.Name()) {
				continue
			}
			path := filepath.Join(dir, e.Name())
			fi, err := os.Stat(path)
			if err != nil {
				errs = j.scanFailure(errs, path, err)
				continue
			}
			j.scanOK(path)
			key, ok := keyOf(fi)
			if !ok || seen[key] {
				continue
			}
			if s := j.files[key]; s != nil {
				seen[key] = true
				// journald flips the active file OFFLINE when idle and back ONLINE on
				// append, filling a preallocated region without changing its size, so
				// only an ARCHIVED header (final) may skip the refresh.
				if s.f.hdr.state != stateArchived || fi.Size() != s.f.size {
					if rerr := j.refreshSlot(s, path); rerr != nil {
						errs = append(errs, rerr)
					}
				}
				continue
			}
			// The limit applies to opening new files only: an open file is always seen,
			// or it would be retired as vanished and reopened while its copy drains.
			if len(j.files) >= maxFiles {
				ignored++
				continue
			}
			seen[key] = true
			if b, refused := j.bad[key]; refused {
				still, nb := j.stillRefused(b, path, fi, now)
				if still {
					j.bad[key] = nb
					continue
				}
			}
			f, err := openFile(path, j.fields, j.cfg.MaxValueBytes, &j.stats)
			if err != nil {
				errs = j.refuse(errs, key, path, fi, now, err)
				continue
			}
			delete(j.bad, key)
			s := &slot{f: f}
			j.files[key] = s
			fresh = append(fresh, s)
		}
	}
	j.stats.FilesIgnored = ignored
	// A drained removed file is closed (after one more look through its descriptor);
	// a newly removed one with unread entries is kept open (its data is still
	// reachable through the descriptor) and moved out of the key map, so a new file
	// reusing its inode is a new file. The header is re-read through the descriptor
	// first: entries appended since the last refresh are still in the unlinked file.
	kept := j.gone[:0]
	for _, s := range j.gone {
		// Every removed file that journald may still write to is re-read through
		// its descriptor, drained or not: the unread count that capGone turns into
		// Gaps must include entries appended since the last look.
		if s.f.hdr.state != stateArchived {
			if rerr := j.refreshSlot(s, s.f.path); rerr != nil {
				errs = append(errs, rerr)
			}
		}
		if s.unread() == 0 {
			s.f.close()
			continue
		}
		kept = append(kept, s)
	}
	j.gone = kept
	for key, s := range j.files {
		if seen[key] {
			continue
		}
		delete(j.files, key)
		if rerr := j.refreshSlot(s, s.f.path); rerr != nil {
			errs = append(errs, rerr)
		}
		if s.sorted && s.unread() > 0 {
			j.gone = append(j.gone, s)
			continue
		}
		s.f.close()
	}
	errs = append(errs, j.capGone()...)
	for key := range j.bad {
		if !seen[key] {
			delete(j.bad, key)
		}
	}
	j.order = j.order[:0]
	for _, s := range j.files {
		j.order = append(j.order, s)
	}
	j.order = append(j.order, j.gone...)
	sort.Slice(j.order, func(a, b int) bool {
		ha, hb := j.order[a].f.hdr, j.order[b].f.hdr
		if ha.headRealtime != hb.headRealtime {
			return ha.headRealtime < hb.headRealtime
		}
		return ha.headSeqnum < hb.headSeqnum
	})
	if len(fresh) > 0 {
		errs = append(errs, j.position(fresh)...)
	}
	return errs
}

// scanFailure reports a listing or stat failure once per distinct message. A
// missing path is the documented skip (a missing directory, or a file rotated
// away between the listing and the stat); anything else, a permission error
// above all, would otherwise deliver nothing forever with no signal.
func (j *Journal) scanFailure(errs []error, path string, err error) []error {
	if errors.Is(err, fs.ErrNotExist) {
		return errs
	}
	if msg := err.Error(); j.scanErrs[path] != msg {
		j.scanErrs[path] = msg
		j.stats.ScanErrors++
		return append(errs, fmt.Errorf("journal: scan: %w", err))
	}
	return errs
}

func (j *Journal) scanOK(path string) {
	if len(j.scanErrs) > 0 {
		delete(j.scanErrs, path)
	}
}

// capGone closes the oldest removed files while more than MaxGoneFiles are held
// or they pin more than MaxGoneBytes (the newest is always kept), counting their
// unread entries as Gaps.
func (j *Journal) capGone() []error {
	if len(j.gone) <= 1 || (len(j.gone) <= j.cfg.MaxGoneFiles && j.goneBytes() <= j.cfg.MaxGoneBytes) {
		return nil
	}
	sort.Slice(j.gone, func(a, b int) bool {
		ha, hb := j.gone[a].f.hdr, j.gone[b].f.hdr
		if ha.headRealtime != hb.headRealtime {
			return ha.headRealtime < hb.headRealtime
		}
		return ha.headSeqnum < hb.headSeqnum
	})
	held := j.goneBytes()
	drop, lost := 0, uint64(0)
	for len(j.gone)-drop > 1 && (len(j.gone)-drop > j.cfg.MaxGoneFiles || held > j.cfg.MaxGoneBytes) {
		s := j.gone[drop]
		held -= s.f.size
		lost += s.unread()
		s.f.close()
		drop++
	}
	if drop == 0 {
		return nil
	}
	j.gone = append(j.gone[:0], j.gone[drop:]...)
	j.stats.GoneDropped += uint64(drop)
	j.stats.Gaps += lost
	return []error{fmt.Errorf("journal: %d removed files over the %d-file/%d-byte cap closed, %d unread entries lost", drop, j.cfg.MaxGoneFiles, j.cfg.MaxGoneBytes, lost)}
}

func (j *Journal) goneBytes() (n int64) {
	for _, s := range j.gone {
		n += s.f.size
	}
	return n
}

func (s *slot) unread() uint64 { v := s.f.visible(); return v - min(s.next, v) }

// refreshSlot refreshes an open file. A failure is reported (and counted) when
// it first appears or its text changes, not on every Poll while it persists.
func (j *Journal) refreshSlot(s *slot, path string) error {
	err := s.f.refresh()
	if err == nil {
		s.lastErr = ""
		return nil
	}
	if msg := err.Error(); msg != s.lastErr {
		s.lastErr = msg
		j.stats.CorruptFiles++
		return fmt.Errorf("%s: %w", path, err)
	}
	return nil
}

// refuse records a file that failed to open and reports the failure once per
// distinct message (a growing file or an unchanged refusal is not re-reported).
// A permission failure is its own category (OpenErrors, not CorruptFiles) and is
// retried every scan, since fixing the mode changes neither size nor mtime.
func (j *Journal) refuse(errs []error, key fileKey, path string, fi fs.FileInfo, now time.Time, err error) []error {
	perm := errors.Is(err, ErrUnsupported)
	denied := errors.Is(err, fs.ErrPermission)
	prev, had := j.bad[key]
	nb := badFile{size: fi.Size(), mtime: fi.ModTime(), checked: now, perm: perm, retry: denied, msg: err.Error()}
	if !denied {
		nb.id = j.peekFileID(path)
	}
	j.bad[key] = nb
	if had && prev.msg == err.Error() {
		return errs
	}
	switch {
	case denied:
		j.stats.OpenErrors++
	case !perm:
		j.stats.CorruptFiles++
	}
	return append(errs, err)
}

// stillRefused reports whether the refusal still applies: the file is the same
// file (header file_id) and, unless the refusal is for an unsupported layout, it
// has not grown. An unchanged file (size and mtime) costs no syscall beyond the
// stat the scan already made; the file_id is read only when the file changed, or
// as a slow backstop (recheckEvery) for a rewrite inside one mtime tick.
func (j *Journal) stillRefused(b badFile, path string, fi fs.FileInfo, now time.Time) (bool, badFile) {
	if b.retry {
		return false, b
	}
	size, mtime := fi.Size(), fi.ModTime()
	changed := size != b.size || !mtime.Equal(b.mtime)
	if !changed && now.Sub(b.checked) < recheckEvery {
		return true, b
	}
	if size != b.size && !b.perm {
		return false, b
	}
	if j.peekFileID(path) != b.id {
		return false, b
	}
	b.size, b.mtime, b.checked = size, mtime, now
	return true, b
}

// peekFileID reads the header's file_id (offset 24): one pread, the cheap check
// that a refused file was replaced by a different one under the same inode.
func (j *Journal) peekFileID(path string) (id [16]byte) {
	j.stats.Preads++
	f, err := os.Open(path)
	if err != nil {
		return id
	}
	defer f.Close()
	var b [40]byte
	if n, _ := f.ReadAt(b[:], 0); n == len(b) {
		copy(id[:], b[24:40])
	}
	return id
}

func (j *Journal) included(name string) bool {
	for _, p := range j.cfg.Include {
		if ok, _ := filepath.Match(p, name); ok {
			return true
		}
	}
	return false
}

func keyOf(fi fs.FileInfo) (fileKey, bool) {
	dev, ino, ok := devIno(fi)
	return fileKey{dev, ino}, ok
}

// position sets the read index of files seen for the first time.
//
// First run (no saved cursor): the files present at start are positioned at
// their tail so history is not replayed; a file that appears later (rotation)
// is read from its first entry. With a saved cursor, a file continues the same
// sequence (same sequence id: first entry after the saved sequence number) or
// is ordered by realtime (another sequence id).
func (j *Journal) position(fresh []*slot) []error {
	startup := !j.started
	j.started = true
	var errs []error
	cutoff := uint64(0)
	if now := j.cfg.Now(); now.After(time.Time{}) {
		if age := uint64(j.cfg.ReplayMaxAge / time.Microsecond); uint64(now.UnixMicro()) > age {
			cutoff = uint64(now.UnixMicro()) - age
		}
	}
	idMatched := false
	var oldestHead uint64
	for _, s := range j.order {
		if !contains(fresh, s) {
			continue
		}
		f := s.f
		var next uint64
		switch {
		case !j.posSet && startup:
			next = f.visible()
		case !j.posSet:
			next = 0
		case hex(f.hdr.seqnumID) == j.pos.SeqnumID:
			idMatched = true
			if oldestHead == 0 || f.hdr.headSeqnum < oldestHead {
				oldestHead = f.hdr.headSeqnum
			}
			next = f.firstAfter(j.pos.Seqnum, true)
		default:
			next = f.firstAfter(j.pos.Realtime, false)
			s.byRT = true
		}
		if j.posSet && startup && cutoff > 0 {
			if aged := f.firstAfter(cutoff, false); aged > next {
				j.stats.SkippedReplay += aged - next
				j.stats.Gaps += aged - next
				next = aged
			}
		}
		s.next, s.sorted = next, true
	}
	if startup && j.posSet {
		if !idMatched {
			j.stats.CursorInvalid++
			errs = append(errs, ErrCursorInvalid)
		} else if oldestHead > j.pos.Seqnum+1 {
			j.stats.Gaps += j.lostSeqnums(j.pos.SeqnumID, j.pos.Seqnum, oldestHead)
		}
		j.capBacklog()
	}
	if startup && !j.posSet {
		j.seekTail()
	}
	return errs
}

// lostSeqnums returns how many of the sequence numbers strictly between lo and
// hi (one sequence id) are known to be lost: the hole, less the entries of that
// sequence id that other journal files still present in the directories hold in
// it. journald numbers the system journal and every user journal from one
// counter, so a hole is not by itself a loss; whatever a present file accounts
// for is subtracted, and what remains is a lower bound that is exact when every
// journal that shared the counter is still on disk. It runs when a hole is met
// (a rotation or a restart), never per entry, and opens the files it has to.
func (j *Journal) lostSeqnums(id string, lo, hi uint64) uint64 {
	if hi <= lo+1 {
		return 0
	}
	hole := hi - lo - 1
	held := uint64(0)
	count := func(f *file) {
		if f.seqHex == id {
			held += f.firstAfter(hi-1, true) - f.firstAfter(lo, true)
		}
	}
	for _, s := range j.files {
		count(s.f)
	}
	for _, s := range j.gone {
		count(s.f)
	}
	var scratch Stats
	opened := 0
	for _, dir := range j.cfg.Dirs {
		ents, err := os.ReadDir(dir)
		if err != nil {
			continue
		}
		for _, e := range ents {
			if name := e.Name(); !strings.HasSuffix(name, ".journal") && !strings.HasSuffix(name, ".journal~") {
				continue
			}
			path := filepath.Join(dir, e.Name())
			fi, err := os.Stat(path)
			if err != nil {
				continue
			}
			if key, ok := keyOf(fi); !ok || j.files[key] != nil {
				continue
			}
			if opened++; opened > maxFiles {
				break
			}
			f, err := openFile(path, j.fields, j.cfg.MaxValueBytes, &scratch)
			if err != nil {
				continue
			}
			count(f)
			f.close()
		}
	}
	return hole - min(hole, held)
}

// capBacklog skips the oldest pending entries beyond ReplayMaxEntries.
func (j *Journal) capBacklog() {
	var pending uint64
	for _, s := range j.order {
		pending += s.f.visible() - min(s.next, s.f.visible())
	}
	over := uint64(0)
	if pending > uint64(j.cfg.ReplayMaxEntries) {
		over = pending - uint64(j.cfg.ReplayMaxEntries)
	}
	for _, s := range j.order {
		if over == 0 {
			break
		}
		left := s.f.visible() - min(s.next, s.f.visible())
		take := min(left, over)
		s.next += take
		over -= take
		j.stats.SkippedReplay += take
		j.stats.Gaps += take
	}
}

// seekTail records the newest entry as the cursor of a first run, so the very
// first launch neither replays history nor loses the entries that follow.
func (j *Journal) seekTail() {
	for i := len(j.order) - 1; i >= 0; i-- {
		f := j.order[i].f
		if n := f.visible(); n > 0 {
			if seq, rt, err := f.key(n - 1); err == nil {
				j.pos, j.posSet, j.dirty = Cursor{SeqnumID: hex(f.hdr.seqnumID), Seqnum: seq, Realtime: rt}, true, true
				return
			}
		}
	}
}

func contains(s []*slot, x *slot) bool {
	for _, v := range s {
		if v == x {
			return true
		}
	}
	return false
}

// valSlab hands out the Values slices of one batch from a few backing arrays
// instead of one allocation per entry.
type valSlab struct {
	buf  [][]byte
	off  int
	n    int
	grow int
}

func (v *valSlab) take() [][]byte {
	if len(v.buf)-v.off < v.n {
		v.grow = min(max(v.grow*2, 8), 256)
		v.buf = make([][]byte, v.n*v.grow)
		v.off = 0
	}
	s := v.buf[v.off : v.off+v.n : v.off+v.n]
	v.off += v.n
	return s
}

// release gives back the slice the last take returned, cleared, so an excluded
// entry costs no slab space and no allocation.
func (v *valSlab) release(s [][]byte) {
	clear(s)
	v.off -= v.n
}

// drop hands back everything one entry took from the arena and the slab. Every path that drops an entry
// (excluded, corrupt, unsupported, duplicate) calls it when an exclude list is configured, or the entry's
// decoded values stay held, and uncounted by MaxBatchBytes, until the batch is acknowledged. It is a method,
// not a closure over the read loop's locals: a closure capturing slab moved it to the heap and cost one
// allocation per excluded entry (TestExcludeAllDrainAllocs: 1.01 per entry, want < 0.1).
func (v *valSlab) drop(a *arena, m arenaMark, s [][]byte) {
	a.release(m)
	v.release(s)
}

// read decodes entries, in file order, into b. One Poll examines at most
// MaxAttempts entries (returned or not), returns at most MaxEntries and stops
// once MaxBatchBytes of values are held; the rest waits for the next Poll.
func (j *Journal) read(b *Batch, a *arena) []error {
	var errs []error
	slab := valSlab{n: len(j.fields)}
	track := len(j.excl) > 0
	attempts, held := 0, 0
	full := func() bool {
		return len(b.Entries) >= j.cfg.MaxEntries || held >= j.cfg.MaxBatchBytes || attempts >= j.cfg.MaxAttempts
	}
	for _, s := range j.order {
		if !s.sorted {
			continue
		}
		f := s.f
		for s.next < f.visible() && !full() {
			i := s.next
			s.next++
			attempts++
			j.stats.EntriesRead++
			// With an exclude list, remember the arena and slab position so an excluded
			// entry's decoded values are released at once instead of staying held (and
			// uncounted by MaxBatchBytes) until the batch is acknowledged.
			var amark arenaMark
			if track {
				amark = a.mark()
			}
			e := Entry{Values: slab.take()}
			if err := f.readEntry(i, a, &e); err != nil {
				if errors.Is(err, ErrUnsupported) {
					// One undecodable object loses this entry (a counted Gap), not
					// the rest of the file; the report is once per file.
					j.stats.UnsupportedObjects++
					j.stats.Gaps++
					if track {
						slab.drop(a, amark, e.Values)
					}
					if !s.objWarn {
						s.objWarn = true
						errs = append(errs, fmt.Errorf("%s: %w", f.path, err))
					}
					continue
				}
				j.stats.CorruptEntries++
				if track {
					slab.drop(a, amark, e.Values)
				}
				continue
			}
			if j.posSet && e.SeqnumID == j.pos.SeqnumID && e.Seqnum <= j.pos.Seqnum {
				j.stats.Duplicates++
				if track {
					slab.drop(a, amark, e.Values)
				}
				continue
			}
			// A file positioned by realtime across a sequence id has no seqnum to
			// dedup on until its first entry is delivered; until then an entry at or
			// before the cursor's realtime was already delivered (a probe that landed
			// early must not re-deliver it).
			if s.byRT && j.posSet && e.SeqnumID != j.pos.SeqnumID && e.Realtime <= j.pos.Realtime {
				j.stats.Duplicates++
				if track {
					slab.drop(a, amark, e.Values)
				}
				continue
			}
			if j.last.ok && j.last.id == e.SeqnumID && e.Seqnum > j.last.seq+1 {
				j.stats.SeqnumSkips += e.Seqnum - j.last.seq - 1
				if !s.checked {
					// A jump where one file ends and the next begins: journald only
					// ever deletes whole files, so the numbers between are entries
					// that no longer exist anywhere (less those held by another
					// journal, see lostSeqnums). A jump inside one file is another
					// journal's entry and is never a Gap.
					j.stats.Gaps += j.lostSeqnums(e.SeqnumID, j.last.seq, e.Seqnum)
				}
			}
			s.checked = true
			j.last = seqPos{id: e.SeqnumID, seq: e.Seqnum, ok: true}
			j.pos, j.posSet = e.Cursor(), true
			if track && j.excluded(&e) {
				// Read and positioned (never replayed), but not delivered. dirty makes a
				// Poll that delivers nothing still persist the cursor. Its values are
				// released and the chunks they came from are kept for the next entry, so a
				// run of excluded entries allocates nothing per entry.
				j.stats.Excluded++
				j.dirty = true
				slab.drop(a, amark, e.Values)
				continue
			}
			j.stats.EntriesEmitted++
			for _, v := range e.Values {
				held += len(v)
			}
			b.Entries = append(b.Entries, e)
		}
		if full() {
			break
		}
	}
	return errs
}
