// Package logtail is a durable, caller-driven tailer for host log files.
//
// A Tailer owns no goroutines: the caller calls Poll on its own cadence and
// Ack once the batch is safely handed on. Each Poll costs one fstat and one
// path stat per source and reads only the bytes appended since the last Poll
// (pread; no subprocess, no re-read); a file that has grown also costs one
// 64-byte pread to check it is still the file the cursor belongs to. Between
// Poll and Ack two cursors differ:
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
	"math"
	"os"
	"slices"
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
	// Security marks a source (auth.log) that bypasses the severity floor and
	// draws on its own, separate rate bucket.
	Security bool
	// MinSeverity overrides the tailer-wide Config.MinSeverity floor for this
	// source only. SevUnknown (the zero value) keeps the tailer floor, so an
	// existing config is unchanged. It is ignored for a Security source, which
	// is never floored.
	MinSeverity Severity
	// RecordStart opts the source into multi-line records: it reports whether a line (trailing '\r' trimmed) STARTS a
	// record; every following line that does not belongs to that record (a traceback rides on its ERROR header). Nil, the
	// zero value, keeps one Line per line, byte-identical to before. It must be cheap: it runs once per line.
	RecordStart func(line []byte) bool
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

	// PollInterval is how often the caller polls. It sizes the default rate
	// bursts (rate x interval); it is required when a rate cap is set without
	// an explicit burst.
	PollInterval time.Duration
	// RatePerSec caps lines admitted per second across non-security sources
	// (0 = no cap); RateBurst is the bucket size. The non-security sources
	// SHARE this one bucket and are served in config order, so a flood in an
	// early source (syslog) leaves a later one (kern.log) less of it: the
	// security class is isolated from them, they are not isolated from each other. The buckets refill by elapsed
	// time, so the admitted rate does not depend on the poll interval. They
	// start full after a restart (in-memory by design: a cap is a flood bound,
	// not an entitlement).
	RatePerSec float64
	RateBurst  int
	// RateSecurityPerSec/RateSecurityBurst are the separate, higher cap for
	// Security sources, so a syslog flood cannot starve auth.log and an auth
	// flood is still bounded. Default: 4 x RatePerSec when RatePerSec is set.
	RateSecurityPerSec float64
	RateSecurityBurst  int

	// ReplayCapBytes bounds how much unread backlog is read after a long
	// downtime; older bytes are skipped (counted) to a line boundary. Default 8 MiB.
	ReplayCapBytes int64
	// MaxReadBytes bounds the bytes read per source per Poll. Default 1 MiB.
	MaxReadBytes int64
	// MaxLineBytes bounds a line: a longer one is emitted once, Truncated, and
	// the rest of it skipped. Default 64 KiB.
	MaxLineBytes int
	// RotatedSuffixes locate a rotated file by its saved inode after a restart.
	// Default {".1"}.
	RotatedSuffixes []string
	// RotateGrace is how long a rotated or deleted file is kept open after it
	// reaches EOF, so lines the writer appends before it reopens the new path
	// (logrotate's HUP) are still delivered. It ends early once the new file
	// has data. Default 30 s.
	RotateGrace time.Duration
	// RecordIdle is how long an open multi-line record may sit with no new bytes before it is emitted (a quiet
	// application's last traceback). Default 2 s. Only sources with RecordStart use it.
	RecordIdle time.Duration
	// MaxRecordBytes bounds a multi-line record: a longer one is emitted once, Truncated, and the rest is skipped up to
	// the next start line. Default 256 KiB. Only sources with RecordStart use it.
	MaxRecordBytes int

	Now func() time.Time

	// Priority is the shipper-side priority/debounce table. Nil keeps every
	// line on the ordinary path.
	Priority []PriorityRule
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
	Repeat uint32
	// Truncated marks a line longer than MaxLineBytes: Text is its first
	// MaxLineBytes and the remainder was skipped.
	Truncated bool
	// Gen is the generation of the file the line came from: a per-source
	// number, strictly increasing and persisted with the cursor, assigned each
	// time a file is first seen. An inode number the filesystem hands to a
	// later file therefore never repeats an ID. 0 only for a file whose cursor
	// was saved before generations existed.
	Gen uint64

	// Marker marks a synthetic line the priority table made: `collapsed N`,
	// `dropped N` or a standing re-announcement. Repeat carries N, Text the
	// message: the rule and the ID of the first line the kit queued for the
	// episode (a downstream consumer may still drop that line, in which case the
	// ID resolves to nothing), never any log text. A marker has no file identity (Dev, Inode and
	// Offset are 0) and is not counted in Stats.LinesRead.
	Marker         bool
	MarkerRule     string
	MarkerTpl      uint64
	MarkerWindow   int64 // unix seconds: the window start, or the time of a standing marker
	MarkerStanding bool
}

// ID is stable across restarts and rotation: it is derived from the file
// identity, the file's generation and the line's offset, not from the path.
// The format is hex "dev-inode-offset", plus "-gen" when Gen is not 0; the
// first three fields are unchanged from the format that had no generation.
func (l Line) ID() string {
	if l.Marker {
		return l.markerID()
	}
	var buf [72]byte
	b := strconv.AppendUint(buf[:0], l.Dev, 16)
	b = append(b, '-')
	b = strconv.AppendUint(b, l.Inode, 16)
	b = append(b, '-')
	b = strconv.AppendUint(b, uint64(l.Offset), 16)
	if l.Gen != 0 {
		b = append(b, '-')
		b = strconv.AppendUint(b, l.Gen, 16)
	}
	return string(b)
}

// markerID is "m-<source>-<rule>-<template hex>-<window unix>", plus "-s" for a
// standing marker. The "m-" prefix cannot occur in the hex dev-inode format,
// and the window start is persisted, so a re-evaluation after a crash yields
// the same ID. It carries no line ID, so it never depends on a queued line
// that a consumer may drop.
func (l Line) markerID() string {
	b := append([]byte("m-"), l.Source...)
	b = append(b, '-')
	b = append(b, l.MarkerRule...)
	b = append(b, '-')
	b = strconv.AppendUint(b, l.MarkerTpl, 16)
	b = append(b, '-')
	b = strconv.AppendInt(b, l.MarkerWindow, 10)
	if l.MarkerStanding {
		b = append(b, "-s"...)
	}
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
	deb     []debDelta
}

// Stats are cumulative counters, for the drop counters P2 reports and for the
// op-count assertions.
type Stats struct {
	// BytesRead counts bytes pread for lines. TailBytesRead counts the small
	// fingerprint and alignment probes; it is separate so BytesRead can be
	// asserted equal to bytes appended.
	BytesRead, TailBytesRead uint64
	LinesRead, LinesEmitted  uint64
	// Drop counters. DroppedRate is the node-wide cap, DroppedRateSecurity the
	// separate security cap; DroppedBySource and DroppedByReason break every
	// drop down so no loss is silent.
	DroppedProgram, DroppedSeverity, DroppedRate, DroppedRateSecurity uint64
	Collapsed                                                         uint64
	// BypassedFloor counts lines kept below the severity floor by Info.BypassFloor and then emitted (a bypassed line
	// dropped by the repeat collapse or the rate cap is counted there instead, never twice).
	BypassedFloor    uint64
	DroppedByProgram map[string]uint64
	DroppedBySource  map[string]uint64
	DroppedByReason  map[string]uint64
	// DroppedBySourceReason is the pair, keyed "source:reason".
	DroppedBySourceReason map[string]uint64
	// GraceTimeouts counts rotated or deleted files closed because the writer
	// did not move to the new file within RotateGrace: lines it appends to the
	// old file afterwards are lost, so each one is a possible gap.
	GraceTimeouts uint64
	// Truncations are files that shrank. RotationGaps counts EVENTS, not bytes,
	// each one a place where lines may have been lost: a saved or queued file
	// that could not be found after a restart, a live file replaced or
	// truncated-and-regrown under us, or a rotation that moved the file we were
	// reading further than the configured suffixes reach (an intermediate file
	// was never opened).
	Truncations, Rotations, RotationGaps uint64
	ReplayCapped, SkippedBytes           uint64
	LongLines                            uint64
	Redeliveries, StateWrites            uint64
	StateWriteErrors, StateResets        uint64
	// Multi-line sources only (SourceConfig.RecordStart). Records counts emitted records, RecordContinuations the lines
	// joined onto an open record, RecordOrphans non-start lines with no open record (each emitted alone, never skipped),
	// RecordIdleFlushes records closed by RecordIdle, RecordsTruncated records cut at MaxRecordBytes. On such a source
	// LinesRead and LinesEmitted count records.
	Records, RecordContinuations, RecordOrphans, RecordIdleFlushes, RecordsTruncated uint64
	// RecordDiscardedLines counts complete lines dropped inside a discard span (the rest of a record that outgrew
	// MaxRecordBytes, or the body of an over-long header): the only trace of that data beyond the head's Truncated flag.
	RecordDiscardedLines uint64

	// Priority table counters. PriorityCollapsed and PriorityDropped count the
	// lines a rule held (a drop is also in DroppedByReason[ReasonPriority]);
	// markers are not lines and are counted only in PriorityMarkers, of which
	// PriorityStanding are standing re-announcements. PriorityOverflow counts
	// first lines shipped untracked because a source hit its key cap.
	// PriorityByClass counts held lines by rule class.
	PriorityCollapsed, PriorityDropped, PriorityMarkers uint64
	PriorityStanding, PriorityOverflow                  uint64
	PriorityByClass                                     map[string]uint64
}

type reader struct {
	f   *os.File
	dev uint64
	ino uint64
	// readOff is the next byte to pread. pendStart is the offset of the first
	// byte not yet part of an emitted line: the committed cursor, always on a
	// line boundary. carry holds [pendStart, readOff) when it is a partial
	// line, or its first MaxLineBytes while skipping an over-long one.
	readOff   int64
	pendStart int64
	carry     []byte
	skipping  bool
	// Multi-line records (record.go). open: carry begins with an open record's header (pendStart is its offset) and
	// carry[:scanned] has already been classified. discard: a record outgrew MaxRecordBytes, was emitted at the overflow,
	// and its remaining lines are dropped (cursor advancing) until the next start line; it is persisted (srcState.Discard).
	// longStart: the over-long line being skipped (skipping) matched RecordStart. lastData is when bytes last arrived, for
	// the idle flush.
	open, discard, longStart bool
	scanned                  int
	lastData                 time.Time
	// tailLen/tailSum fingerprint the bytes ending at readOff, to notice a live
	// file that was truncated and regrown between polls.
	tailLen    int
	tailSum    uint64
	rotated    bool
	lastGrowth time.Time
	gen        uint64
}

func (r *reader) committed() int64 { return r.pendStart }

func (r *reader) reset() {
	r.readOff, r.pendStart, r.carry, r.skipping, r.tailLen = 0, 0, nil, false, 0
	r.open, r.discard, r.longStart, r.scanned = false, false, false, 0
}

type source struct {
	cfg       SourceConfig
	rd        []*reader // rd[0] is the oldest; only the last is the live file
	sawAbsent bool
	runKey    []byte
	runIdx    int
	// lastGen is the highest generation this source has handed out or loaded.
	lastGen uint64
	idx     int // position in Config.Sources
}

// nextGen returns a generation above every one the source has used. It is
// seeded from the clock so that it also stays above any generation a lost or
// reset state file once held.
func (s *source) nextGen(now time.Time) uint64 {
	g := max(uint64(now.UnixNano()), s.lastGen+1)
	s.lastGen = g
	return g
}

// noteGen records a generation loaded from state.
func (s *source) noteGen(g uint64) { s.lastGen = max(s.lastGen, g) }

// pending lists the files queued behind rd[0], oldest first; nil when none.
func (s *source) pending() []pendRef {
	if len(s.rd) < 2 {
		return nil
	}
	out := make([]pendRef, 0, len(s.rd)-1)
	for _, r := range s.rd[1:] {
		out = append(out, pendRef{Dev: r.dev, Inode: r.ino, Gen: r.gen})
	}
	return out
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
	pr     *prio     // nil when Config.Priority is empty
	now    time.Time // the current Poll's clock, the time of every hit in it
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
	if cfg.RotateGrace <= 0 {
		cfg.RotateGrace = 30 * time.Second
	}
	if cfg.RecordIdle <= 0 {
		cfg.RecordIdle = defaultRecordIdle
	}
	if cfg.MaxRecordBytes <= 0 {
		cfg.MaxRecordBytes = defaultMaxRecordBytes
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	if cfg.RatePerSec > 0 && cfg.RateSecurityPerSec <= 0 {
		cfg.RateSecurityPerSec = 4 * cfg.RatePerSec
	}
	// Each bucket is set up from its own rate: a security-only cap
	// (RatePerSec 0) must not be left with a zero burst that drops every line.
	var err error
	if cfg.RatePerSec > 0 {
		if cfg.RateBurst, err = burstFor(cfg.RateBurst, cfg.RatePerSec, cfg.PollInterval); err != nil {
			return nil, err
		}
	}
	if cfg.RateSecurityPerSec > 0 {
		if cfg.RateSecurityBurst <= 0 && cfg.PollInterval <= 0 && cfg.RatePerSec > 0 {
			// An explicit RateBurst with no interval: scale it by the same
			// factor as the rate rather than guess an interval.
			cfg.RateSecurityBurst = int(math.Ceil(float64(cfg.RateBurst) * cfg.RateSecurityPerSec / cfg.RatePerSec))
		}
		if cfg.RateSecurityBurst, err = burstFor(cfg.RateSecurityBurst, cfg.RateSecurityPerSec, cfg.PollInterval); err != nil {
			return nil, err
		}
	}
	t := &Tailer{cfg: cfg, f: newFilter(cfg)}
	t.stats.DroppedByProgram = map[string]uint64{}
	t.stats.DroppedBySource = map[string]uint64{}
	t.stats.DroppedByReason = map[string]uint64{}
	t.stats.DroppedBySourceReason = map[string]uint64{}
	t.stats.PriorityByClass = map[string]uint64{}
	seen := make(map[string]struct{}, len(cfg.Sources))
	names := make([]string, 0, len(cfg.Sources))
	for _, sc := range cfg.Sources {
		if sc.Name == "" || sc.Path == "" {
			return nil, errors.New("logtail: a source needs a Name and a Path")
		}
		if _, dup := seen[sc.Name]; dup {
			return nil, fmt.Errorf("logtail: duplicate source name %q", sc.Name)
		}
		seen[sc.Name] = struct{}{}
		t.srcs = append(t.srcs, &source{cfg: sc, runIdx: -1, idx: len(names)})
		names = append(names, sc.Name)
	}
	if t.pr, err = compilePriority(cfg.Priority, names); err != nil {
		return nil, err
	}
	st, reset, err := loadState(cfg.StatePath)
	if err != nil {
		return nil, fmt.Errorf("logtail: load state: %w", err)
	}
	// Windows of a rule that no longer exists, an idle one, and every window
	// when no table is configured are dropped here, so the first write is clean.
	saved := st.Debounce
	st.Debounce = nil
	if t.pr != nil {
		st.Debounce = t.pr.load(saved, cfg.Now())
	}
	t.state = st
	if reset {
		t.stats.StateResets++
	}
	if len(saved) > 0 {
		// Rewrite once so a state file from before windows held no raw text (legacy "tpl" bytes) leaves the disk even
		// on a quiet source that commits nothing. A failed write is counted, never fatal: startup must not depend on it.
		var enc *debEnc
		if t.pr != nil {
			enc = &t.pr.enc
		}
		if err := writeStateEnc(cfg.StatePath, st, enc); err != nil {
			t.stats.StateWriteErrors++
		} else {
			t.stats.StateWrites++
		}
	}
	return t, nil
}

// burstFor picks the bucket size: an explicit burst, else 1.5 x rate x
// PollInterval (so a poll that runs late does not discard refill and push the
// sustained rate below the cap), else an error: guessing the interval is how a
// 50 lines/s cap silently became 5.
func burstFor(burst int, rate float64, interval time.Duration) (int, error) {
	if burst > 0 {
		return burst, nil
	}
	if interval <= 0 {
		return 0, errors.New("logtail: a rate cap needs RateBurst or PollInterval")
	}
	return max(1, int(math.Ceil(rate*interval.Seconds()*1.5))), nil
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
		// Nothing is read while a batch is outstanding, but the path is still
		// watched: a rotation that goes unobserved here can be overtaken by the
		// next one, and the file in between would never be opened.
		now := t.cfg.Now()
		var errs []error
		for _, s := range t.srcs {
			if len(s.rd) == 0 {
				continue
			}
			if err := t.checkRotation(s, now); err != nil {
				errs = append(errs, err)
			}
		}
		return t.out, errors.Join(errs...)
	}
	now := t.cfg.Now()
	t.f.refill(now)
	b := &Batch{}
	t.now = now
	if t.pr != nil {
		t.pr.tick(t, b, now)
	}
	var errs []error
	for _, s := range t.srcs {
		s.runIdx, s.runKey = -1, nil
		if err := t.pollSource(s, b, now); err != nil {
			errs = append(errs, err)
		}
	}
	err := errors.Join(errs...)
	if t.pr != nil {
		b.deb = t.pr.delta()
	}
	if len(b.Lines) == 0 {
		// Nothing to deliver, but the cursor or a window may still have moved
		// (dropped lines, a first-run seek, a truncation, a held repeat):
		// persist it without the consumer.
		if werr := t.commitLocked(b.commits, b.deb); werr != nil {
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
	if err := t.commitLocked(b.commits, b.deb); err != nil {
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
	s.DroppedByProgram = cloneCounts(t.stats.DroppedByProgram)
	s.DroppedBySource = cloneCounts(t.stats.DroppedBySource)
	s.DroppedByReason = cloneCounts(t.stats.DroppedByReason)
	s.DroppedBySourceReason = cloneCounts(t.stats.DroppedBySourceReason)
	s.PriorityByClass = cloneCounts(t.stats.PriorityByClass)
	return s
}

func cloneCounts(m map[string]uint64) map[string]uint64 {
	out := make(map[string]uint64, len(m))
	for k, v := range m {
		out[k] = v
	}
	return out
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

func (t *Tailer) commitLocked(cs []commit, deb []debDelta) error {
	if len(cs) == 0 && len(deb) == 0 {
		return nil
	}
	next := t.state.cloneWith(cs)
	next.Debounce = applyDebounce(t.state.Debounce, deb)
	var enc *debEnc
	if t.pr != nil {
		// The encoded windows are cached per key: an Ack re-encodes only the changed keys and concatenates.
		// Applying a delta twice is idempotent, so a failed write below is simply re-sent by the next Poll.
		enc = &t.pr.enc
		enc.apply(deb)
	}
	if err := writeStateEnc(t.cfg.StatePath, next, enc); err != nil {
		t.stats.StateWriteErrors++
		return fmt.Errorf("logtail: write state: %w", err)
	}
	t.state = next
	t.stats.StateWrites++
	if t.pr != nil {
		t.pr.clean(deb)
	}
	return nil
}

func (t *Tailer) pollSource(s *source, b *Batch, now time.Time) error {
	if len(s.rd) == 0 {
		if err := t.openSource(s, now); err != nil {
			return err
		}
		if len(s.rd) == 0 {
			return nil
		}
	} else if err := t.checkRotation(s, now); err != nil {
		return err
	}
	budget := t.cfg.MaxReadBytes
	var rerr error
	for len(s.rd) > 0 {
		r := s.rd[0]
		// Look at the new file BEFORE draining the old one: if the writer
		// appends to the old file between the two steps we must not close past
		// an unread line, and the order guarantees a close only follows a
		// drain that began after the new file already had data.
		newGrew := r.rotated && len(s.rd) > 1 && t.grew(s.rd[1])
		eof, nr, err := t.readReader(s, r, &budget, b)
		if err != nil {
			rerr = err
			break
		}
		if r.rotated && eof {
			if nr > 0 {
				r.lastGrowth = now
			}
			// Keep the rotated file open until the writer has moved on: the new
			// file has data (it reopened), or nothing arrived for RotateGrace.
			if newGrew || now.Sub(r.lastGrowth) >= t.cfg.RotateGrace {
				if !newGrew {
					// The writer never moved to the new file within the grace
					// (late or failed HUP, or the path was only deleted): lines it
					// still writes to this file after we close it are lost, so
					// say so instead of retiring silently.
					t.stats.GraceTimeouts++
				}
				t.retire(s, r, b)
				continue
			}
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

// grew reports whether a reader's file has bytes it has not read yet.
func (t *Tailer) grew(r *reader) bool {
	fi, err := r.f.Stat()
	return err == nil && fi.Size() > r.readOff
}

// retire closes a rotated reader that has been drained. With no successor
// (the file was deleted and not recreated) it records Drained, so a file that
// shows up later at this path is read from 0 and is not reported as a gap.
func (t *Tailer) retire(s *source, r *reader, b *Batch) {
	t.flushCarry(s, r, b)
	if len(s.rd) == 1 {
		n, sum, read, err := readTail(r.f, r.committed())
		if err != nil {
			n, sum, read = 0, 0, 0
		}
		t.stats.TailBytesRead += uint64(read)
		b.commits = append(b.commits, commit{name: s.cfg.Name, st: srcState{
			Path: s.cfg.Path, Dev: r.dev, Inode: r.ino, Offset: r.committed(),
			TailLen: n, TailHash: sum, Drained: true, Gen: r.gen,
		}})
	}
	_ = r.f.Close()
	s.rd = s.rd[1:]
}

// snapshot appends a commit when the source's committed cursor differs from the
// durable one. The identity/offset test comes first so an idle source costs no
// fingerprint read.
func (t *Tailer) snapshot(s *source, r *reader, b *Batch) error {
	off := r.committed()
	pend := s.pending()
	if cur, ok := t.state.Sources[s.cfg.Name]; ok && cur.Path == s.cfg.Path && !cur.Drained &&
		cur.Dev == r.dev && cur.Inode == r.ino && cur.Offset == off && cur.Gen == r.gen &&
		cur.Discard == r.discard && slices.Equal(cur.Pending, pend) {
		return nil
	}
	n, sum, read, err := readTail(r.f, off)
	if err != nil {
		return fmt.Errorf("logtail: fingerprint %s: %w", s.cfg.Name, err)
	}
	t.stats.TailBytesRead += uint64(read)
	b.commits = append(b.commits, commit{name: s.cfg.Name, st: srcState{
		Path: s.cfg.Path, Dev: r.dev, Inode: r.ino, Offset: off, TailLen: n, TailHash: sum,
		Gen: r.gen, Pending: pend, Discard: r.discard,
	}})
	return nil
}

func ids(fi os.FileInfo) (dev, ino uint64) {
	if st, ok := fi.Sys().(*syscall.Stat_t); ok {
		return uint64(st.Dev), uint64(st.Ino)
	}
	return 0, 0
}

// setTail fingerprints the bytes ending at the reader's offset, so the live
// path can later tell a regrown file from the one it was reading.
func (t *Tailer) setTail(r *reader) {
	n, sum, read, err := readTail(r.f, r.readOff)
	t.stats.TailBytesRead += uint64(read)
	if err != nil {
		n = 0
	}
	r.tailLen, r.tailSum = n, sum
}

// openSource opens a source for the first time in this process and decides
// where it resumes: the end of the file on the first-ever run, the saved cursor
// on a restart, and (when the inode changed while down) the rotated file's
// unread tail followed by the new file.
func (t *Tailer) openSource(s *source, now time.Time) error {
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
	if have {
		s.noteGen(st.Gen)
		for _, p := range st.Pending {
			s.noteGen(p.Gen)
		}
	}
	switch {
	case !have:
		// First ever run seeks to END so history never floods; a file that
		// appeared after we started is new content and is read from 0.
		live.gen = s.nextGen(now)
		if s.sawAbsent {
			live.readOff = t.capStart(f, 0, size)
		} else {
			live.readOff = size
		}
	case st.Dev == dev && st.Inode == ino:
		live.gen = st.Gen
		off := st.Offset
		switch {
		case off > size:
			t.stats.Truncations++
			off = 0
		case !t.tailMatches(f, st):
			// Same inode, same or larger size, different bytes: not a shrink but
			// a truncate-and-regrow, which is a possible gap like the live case.
			t.stats.RotationGaps++
			off = 0
		}
		live.readOff = t.capStart(f, off, size)
		// The discard span is only meaningful at the exact cursor it was saved at: a truncation reset or a replay-cap skip
		// lands somewhere else, where the next line starts a fresh classification.
		live.discard = st.Discard && off == st.Offset && live.readOff == off
	case st.Drained:
		// The previous file was drained and had no successor: this one is new.
		live.gen = s.nextGen(now)
		live.readOff = t.capStart(f, 0, size)
	default:
		t.stats.Rotations++
		live.gen = t.restoreChain(s, st, live, now)
		live.readOff = t.capStart(f, 0, size)
	}
	live.pendStart = live.readOff
	t.setTail(live)
	s.rd = append(s.rd, live)
	return nil
}

// restoreChain queues, oldest first, every file that was unread at the saved
// cursor: the cursor's own file (read from its committed offset), then each
// file that was queued behind it (read from its start). Each is located by
// inode among path+suffix; one that cannot be found is a counted RotationGap.
// The queue stops at the file now live at the path, whose generation is
// returned (a fresh one when it is not a file the state knew).
func (t *Tailer) restoreChain(s *source, st srcState, live *reader, now time.Time) uint64 {
	if old := t.findRotated(s, st.Dev, st.Inode, st.Gen, &st, now); old != nil {
		s.rd = append(s.rd, old)
	} else {
		t.stats.RotationGaps++
	}
	for _, p := range st.Pending {
		if p.Dev == live.dev && p.Inode == live.ino {
			return p.Gen
		}
		if r := t.findRotated(s, p.Dev, p.Inode, p.Gen, nil, now); r != nil {
			s.rd = append(s.rd, r)
		} else {
			t.stats.RotationGaps++
		}
	}
	return s.nextGen(now)
}

// findRotated locates a file now renamed to path+suffix by inode. With verify
// set it must still end with the committed tail and is read from the committed
// offset; without it the file was never read and starts at 0.
func (t *Tailer) findRotated(s *source, dev, ino, gen uint64, verify *srcState, now time.Time) *reader {
	for _, suf := range t.cfg.RotatedSuffixes {
		f, err := os.Open(s.cfg.Path + suf)
		if err != nil {
			continue
		}
		fi, err := f.Stat()
		if err == nil {
			d, i := ids(fi)
			if d == dev && i == ino && (verify == nil || (verify.Offset <= fi.Size() && t.tailMatches(f, *verify))) {
				var from int64
				if verify != nil {
					from = verify.Offset
				}
				off := t.capStart(f, from, fi.Size())
				r := &reader{f: f, dev: d, ino: i, rotated: true, readOff: off, pendStart: off, lastGrowth: now, gen: gen,
					discard: verify != nil && verify.Discard && off == from}
				t.setTail(r)
				return r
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
// reader holds, or no file at all, and marks the live reader rotated. The old
// file stays open to be drained (see RotateGrace); the new file, once it
// exists, is queued behind it.
func (t *Tailer) checkRotation(s *source, now time.Time) error {
	cur := s.rd[len(s.rd)-1] // the newest reader: nothing is queued behind it
	pfi, err := os.Stat(s.cfg.Path)
	missing := errors.Is(err, fs.ErrNotExist)
	if err != nil && !missing {
		return fmt.Errorf("logtail: stat %s: %w", s.cfg.Name, err)
	}
	if missing {
		if !cur.rotated {
			// Renamed or deleted: the writer may still hold the old file open,
			// so keep draining it until the grace ends or the new file appears.
			cur.rotated, cur.lastGrowth = true, now
			t.stats.Rotations++
		}
		return nil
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
	if !cur.rotated {
		cur.rotated, cur.lastGrowth = true, now
		t.stats.Rotations++
	}
	if t.skippedRotation(s, cur, dev, ino) {
		t.stats.RotationGaps++
	}
	off := t.capStart(f, 0, fi.Size())
	nr := &reader{f: f, dev: dev, ino: ino, readOff: off, pendStart: off, gen: s.nextGen(now)}
	t.setTail(nr)
	s.rd = append(s.rd, nr)
	return nil
}

// skippedRotation reports whether the file at the path was rotated past the
// one we hold. A single rotation leaves cur at the FIRST configured suffix that
// exists; if that file is some other one, it is a file rotated out after cur
// that we never opened, and it is lost (cur itself, still held open, may sit
// further along). A cur that is simply gone (deleted) leaves no suffix file,
// so it is not counted; a stale leftover suffix file with cur deleted is a
// false positive, which is the safe direction.
func (t *Tailer) skippedRotation(s *source, cur *reader, liveDev, liveIno uint64) bool {
	for _, suf := range t.cfg.RotatedSuffixes {
		fi, err := os.Stat(s.cfg.Path + suf)
		if err != nil {
			continue
		}
		d, i := ids(fi)
		if d == liveDev && i == liveIno {
			continue
		}
		return d != cur.dev || i != cur.ino
	}
	return false
}

// liveTailMatches checks, with one small pread, that the bytes ending at the
// reader's offset are still the ones it read. A mismatch means the file was
// truncated and regrown past our offset between polls.
func (t *Tailer) liveTailMatches(r *reader) bool {
	if r.tailLen == 0 {
		return true
	}
	buf := make([]byte, r.tailLen)
	if _, err := r.f.ReadAt(buf, r.readOff-int64(r.tailLen)); err != nil {
		return true // an I/O error is not evidence of replacement
	}
	t.stats.TailBytesRead += uint64(r.tailLen)
	return hashTail(buf) == r.tailSum
}

// readReader reads the bytes appended since the last Poll (bounded by budget),
// frames them into lines and filters. It returns whether the reader is at EOF
// and how many bytes it read.
func (t *Tailer) readReader(s *source, r *reader, budget *int64, b *Batch) (bool, int, error) {
	fi, err := r.f.Stat()
	if err != nil {
		return false, 0, fmt.Errorf("logtail: fstat %s: %w", s.cfg.Name, err)
	}
	size := fi.Size()
	switch {
	case size < r.readOff:
		// copytruncate: the file shrank under us, so start over from 0.
		t.stats.Truncations++
		t.flushFramedTruncation(s, r, b)
		r.reset()
	case size > r.readOff && !t.liveTailMatches(r):
		// Truncated and regrown past our offset: what we hold is not this file.
		t.stats.RotationGaps++
		t.flushFramedTruncation(s, r, b)
		r.reset()
	}
	n := size - r.readOff
	if n > *budget {
		n = *budget
	}
	if n <= 0 {
		if s.cfg.RecordStart != nil {
			t.idleFlush(s, r, size, b)
		}
		return r.readOff >= size, 0, nil
	}
	buf := make([]byte, len(r.carry)+int(n))
	copy(buf, r.carry)
	nr, err := r.f.ReadAt(buf[len(r.carry):], r.readOff)
	if err != nil && !errors.Is(err, io.EOF) {
		return false, 0, fmt.Errorf("logtail: read %s: %w", s.cfg.Name, err)
	}
	buf = buf[:len(r.carry)+nr]
	t.stats.BytesRead += uint64(nr)
	chunkBase := r.readOff
	r.readOff += int64(nr)
	*budget -= int64(nr)
	chunk := buf[len(r.carry):]
	if len(chunk) >= tailBytes {
		r.tailLen, r.tailSum = tailBytes, hashTail(chunk[len(chunk)-tailBytes:])
	} else if len(chunk) > 0 {
		// A short read: the chunk alone is too little to tell this file from a
		// regrown one, so fingerprint the file's bytes ending at readOff (the
		// same span setTail covers), not just the chunk.
		t.setTail(r)
	}

	if s.cfg.RecordStart != nil {
		return t.readFramed(s, r, buf, chunk, chunkBase, size, nr, b)
	}
	if r.skipping {
		i := bytes.IndexByte(chunk, '\n')
		if i < 0 {
			return r.readOff >= size, nr, nil // still inside the over-long line
		}
		// The line ended: emit its head once, flagged, and resume after it.
		t.stats.LongLines++
		t.emit(s, r, r.pendStart, r.carry, true, b)
		r.carry, r.skipping = nil, false
		r.pendStart = chunkBase + int64(i) + 1
		buf, chunk = chunk[i+1:], chunk[i+1:]
	}
	base := r.pendStart
	consumed := feedComplete(buf, base, func(off int64, line []byte) {
		if len(line) > t.cfg.MaxLineBytes {
			// A complete line inside one read can be over-long too.
			t.stats.LongLines++
			t.emit(s, r, off, line[:t.cfg.MaxLineBytes], true, b)
			return
		}
		t.emit(s, r, off, line, false, b)
	})
	r.pendStart = base + int64(consumed)
	rest := buf[consumed:]
	if len(rest) > t.cfg.MaxLineBytes {
		// Over-long line still open: hold only its head, keep the cursor at the
		// line start, and discard the rest until its newline arrives.
		r.carry, r.skipping = bytes.Clone(rest[:t.cfg.MaxLineBytes]), true
	} else {
		r.carry = bytes.Clone(rest)
	}
	return r.readOff >= size, nr, nil
}

// flushCarry emits the partial last line of a file that will not grow.
func (t *Tailer) flushCarry(s *source, r *reader, b *Batch) {
	if t.flushFramedCarry(s, r, b) {
		return
	}
	if len(r.carry) == 0 && !r.skipping {
		return
	}
	if r.skipping {
		t.stats.LongLines++
	}
	t.emit(s, r, r.pendStart, r.carry, r.skipping, b)
	r.carry, r.skipping = nil, false
	r.pendStart = r.readOff
}

func (t *Tailer) drop(src, reason string) {
	t.stats.DroppedBySource[src]++
	t.stats.DroppedByReason[reason]++
	t.stats.DroppedBySourceReason[src+":"+reason]++
}

// emit applies the pre-queue filter: program drop list, severity floor, repeat
// collapse, then the rate cap of the line's class. Every drop is counted by
// reason and by source.
func (t *Tailer) emit(s *source, r *reader, off int64, line []byte, truncated bool, b *Batch) {
	t.stats.LinesRead++
	if t.pr != nil {
		t.pr.cand.valid = false // a candidate never outlives its own line
	}
	info, v := t.f.admit(s.cfg, line)
	switch v {
	case dropProgram:
		t.stats.DroppedProgram++
		t.stats.DroppedByProgram[info.Program]++
		t.drop(s.cfg.Name, ReasonProgram)
		return
	case dropSeverity:
		t.stats.DroppedSeverity++
		t.drop(s.cfg.Name, ReasonSeverity)
		return
	}
	if t.pr != nil && !s.cfg.Security && t.pr.suppress(t, s, info.Program, info.Severity, info.Key) {
		return // a repeat inside a live episode: counted and held, ships in a marker
	}
	if t.f.collapse && s.runIdx >= 0 && bytes.Equal(s.runKey, info.Key) {
		b.Lines[s.runIdx].Repeat++
		t.stats.Collapsed++
		return
	}
	if !t.f.takeToken(s.cfg.Security) {
		if s.cfg.Security {
			t.stats.DroppedRateSecurity++
			t.drop(s.cfg.Name, ReasonRateSecurity)
		} else {
			t.stats.DroppedRate++
			t.drop(s.cfg.Name, ReasonRate)
		}
		return
	}
	b.Lines = append(b.Lines, Line{
		Source: s.cfg.Name, Dev: r.dev, Inode: r.ino, Offset: off,
		Text: line, Repeat: 1, Truncated: truncated, Gen: r.gen,
	})
	s.runIdx, s.runKey = len(b.Lines)-1, info.Key
	t.stats.LinesEmitted++
	if t.pr != nil {
		if !s.cfg.Security {
			t.pr.open(t, &b.Lines[len(b.Lines)-1]) // the line was queued: only now does its episode start
		}
	}
	// Counted here, where the line is actually kept: a below-floor line that the repeat collapse or the rate cap
	// then drops is counted by Collapsed or DroppedRate, never as a bypass too.
	if v == keepBypass {
		t.stats.BypassedFloor++
	}
}
