package journal

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"

	"github.com/Daniel-dev22/agent-kit-go/storage"
)

var (
	// ErrStaleBatch is returned by Ack for a batch that is not the outstanding one.
	ErrStaleBatch = errors.New("journal: batch is not the outstanding batch")
	// ErrClosed is returned after Close.
	ErrClosed = errors.New("journal: reader closed")
)

// DefaultFields are the journal fields decoded when Config.Fields is empty.
var DefaultFields = []string{
	"MESSAGE", "PRIORITY", "SYSLOG_IDENTIFIER", "SYSLOG_FACILITY",
	"_SYSTEMD_UNIT", "_COMM", "_PID", "_UID", "_HOSTNAME", "_TRANSPORT",
}

const (
	stateVersion  = 1
	stateOnline   = 1
	maxFiles      = 256 // a journal directory holds tens of files; more is not a journal dir
	unixMicro     = uint64(time.Microsecond)
	defaultBatch  = 2000
	defaultValue  = 64 << 10
	defaultReplay = 100_000
	defaultAge    = time.Hour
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
	// MaxEntries bounds the entries per Poll (default 2000).
	MaxEntries int
	// MaxValueBytes bounds one field value (default 64 KiB); longer values are
	// truncated and counted.
	MaxValueBytes int
	// ReplayMaxEntries and ReplayMaxAge bound the backlog read after downtime:
	// older or surplus entries are skipped and counted, never silently.
	ReplayMaxEntries int
	ReplayMaxAge     time.Duration
	Now              func() time.Time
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
	// Gaps counts entries known lost: vacuumed away behind the cursor, or in a
	// file removed before it was read. CursorInvalid counts restarts whose
	// saved sequence id matched no file.
	Gaps, CursorInvalid uint64
	// SkippedReplay counts entries skipped by the replay caps.
	SkippedReplay uint64
	// Duplicates counts entries skipped because their sequence number was
	// already delivered (the same journal present in two directories).
	Duplicates                uint64
	CorruptEntries            uint64
	CorruptFiles              uint64
	FieldErrors, DecodeErrors uint64
	FieldsTruncated           uint64
	FieldsDropped             uint64
	CacheHits, Preads         uint64
	StateWrites               uint64
	StateWriteErrors          uint64
	StateResets, Redeliveries uint64
	// Gauges.
	Files, UnsupportedFiles int
}

type stateFile struct {
	Version int    `json:"version"`
	Set     bool   `json:"set"`
	Cursor  Cursor `json:"cursor"`
}

type fileKey struct{ dev, ino uint64 }

type slot struct {
	f      *file
	next   uint64
	sorted bool
}

// Journal reads the system journal across rotation with a durable cursor.
// It is safe for concurrent use; Poll and Ack are expected from one consumer.
type Journal struct {
	mu      sync.Mutex
	cfg     Config
	fields  map[string]int
	files   map[fileKey]*slot
	order   []*slot
	bad     map[fileKey]int64 // refused files: key -> size when refused
	state   stateFile
	pos     Cursor // last delivered or skipped position
	posSet  bool
	started bool
	out     *Batch
	seq     uint64
	stats   Stats
	closed  bool
	dirty   bool // pos moved with no batch to carry it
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
		files: map[fileKey]*slot{}, bad: map[fileKey]int64{}}
	for i, f := range cfg.Fields {
		if _, dup := j.fields[f]; dup {
			return nil, fmt.Errorf("journal: duplicate field %q", f)
		}
		j.fields[f] = i
	}
	st, reset, err := loadState(cfg.StatePath)
	if err != nil {
		return nil, fmt.Errorf("journal: load state: %w", err)
	}
	j.state = st
	if reset {
		j.stats.StateResets++
	}
	j.pos, j.posSet = st.Cursor, st.Set
	return j, nil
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
// batch may accompany an error (an unsupported or corrupt file): the error is
// returned once when the file is first seen, and Stats gauges keep reporting it.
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
	errs := j.scan()
	b := &Batch{}
	var a arena
	errs = append(errs, j.read(b, &a)...)
	j.stats.Files = len(j.files)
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
	j.files, j.order = map[fileKey]*slot{}, nil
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

// scan opens new files, closes vanished ones and orders the set.
func (j *Journal) scan() []error {
	var errs []error
	seen := make(map[fileKey]bool, len(j.files))
	var fresh []*slot
	for _, dir := range j.cfg.Dirs {
		ents, err := os.ReadDir(dir)
		if err != nil {
			continue
		}
		for _, e := range ents {
			if !j.included(e.Name()) || len(seen) >= maxFiles {
				continue
			}
			path := filepath.Join(dir, e.Name())
			fi, err := os.Stat(path)
			if err != nil {
				continue
			}
			key, ok := keyOf(fi)
			if !ok {
				continue
			}
			seen[key] = true
			if s := j.files[key]; s != nil {
				if s.f.hdr.state == stateOnline || fi.Size() != s.f.size {
					if rerr := s.f.refresh(); rerr != nil {
						j.stats.CorruptFiles++
						errs = append(errs, fmt.Errorf("%s: %w", path, rerr))
					}
				}
				continue
			}
			if size, refused := j.bad[key]; refused && size == fi.Size() {
				continue
			}
			f, err := openFile(path, j.fields, j.cfg.MaxValueBytes, &j.stats)
			if err != nil {
				j.bad[key] = fi.Size()
				if !errors.Is(err, ErrUnsupported) {
					j.stats.CorruptFiles++
				}
				errs = append(errs, err)
				continue
			}
			delete(j.bad, key)
			s := &slot{f: f}
			j.files[key] = s
			fresh = append(fresh, s)
		}
	}
	for key, s := range j.files {
		if seen[key] {
			continue
		}
		if unread := s.f.visible() - min(s.next, s.f.visible()); s.sorted && unread > 0 {
			j.stats.Gaps += unread
		}
		s.f.close()
		delete(j.files, key)
	}
	for key := range j.bad {
		if !seen[key] {
			delete(j.bad, key)
		}
	}
	j.order = j.order[:0]
	for _, s := range j.files {
		j.order = append(j.order, s)
	}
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
		var err error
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
			next, err = f.firstAfter(j.pos.Seqnum, true)
		default:
			next, err = f.firstAfter(j.pos.Realtime, false)
		}
		if err != nil {
			errs = append(errs, fmt.Errorf("%s: %w", f.path, err))
			j.stats.CorruptFiles++
			next = f.visible()
		}
		if j.posSet && startup && cutoff > 0 {
			if aged, aerr := f.firstAfter(cutoff, false); aerr == nil && aged > next {
				j.stats.SkippedReplay += aged - next
				next = aged
			}
		}
		s.next, s.sorted = next, true
	}
	if startup && j.posSet {
		if !idMatched {
			j.stats.CursorInvalid++
		} else if oldestHead > j.pos.Seqnum+1 {
			j.stats.Gaps += oldestHead - j.pos.Seqnum - 1
		}
		j.capBacklog()
	}
	if startup && !j.posSet {
		j.seekTail()
	}
	return errs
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

// read decodes entries, in file order, into b.
func (j *Journal) read(b *Batch, a *arena) []error {
	var errs []error
	for _, s := range j.order {
		if !s.sorted {
			continue
		}
		f := s.f
		for s.next < f.visible() && len(b.Entries) < j.cfg.MaxEntries {
			i := s.next
			s.next++
			j.stats.EntriesRead++
			e := Entry{Values: make([][]byte, len(j.fields))}
			if err := f.readEntry(i, a, &e); err != nil {
				if errors.Is(err, ErrUnsupported) {
					j.stats.CorruptFiles++
					j.bad[fileKey{f.dev, f.ino}] = f.size
					errs = append(errs, fmt.Errorf("%s: %w", f.path, err))
					s.next = f.visible()
					break
				}
				j.stats.CorruptEntries++
				continue
			}
			if j.posSet && e.SeqnumID == j.pos.SeqnumID && e.Seqnum <= j.pos.Seqnum {
				j.stats.Duplicates++
				continue
			}
			j.pos, j.posSet = e.Cursor(), true
			j.stats.EntriesEmitted++
			b.Entries = append(b.Entries, e)
		}
		if len(b.Entries) >= j.cfg.MaxEntries {
			break
		}
	}
	return errs
}
