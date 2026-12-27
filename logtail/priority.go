package logtail

import (
	"cmp"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"time"
	"unsafe"
)

// PriorityClass labels a rule for the counters only; it does not change what
// the rule does.
type PriorityClass uint8

const (
	P0 PriorityClass = iota
	P1
	P2
	P3
)

var classNames = [...]string{"P0", "P1", "P2", "P3"}

func (c PriorityClass) String() string {
	if int(c) < len(classNames) {
		return classNames[c]
	}
	return "P?"
}

// PriorityAction is what a matching rule does to the repeats of a line.
type PriorityAction uint8

const (
	// PriorityKeep leaves the line on the ordinary path (the zero value).
	PriorityKeep PriorityAction = iota
	// PriorityCollapse ships the first line of an episode, holds its repeats and
	// ships one `collapsed N` marker per Window.
	PriorityCollapse
	// PriorityDrop ships the first line of an episode, discards its repeats and
	// ships one `dropped N` marker per Window.
	PriorityDrop
)

// ReasonPriority is the DroppedByReason key of lines a PriorityDrop rule held.
const ReasonPriority = "priority"

const (
	// defaultReemit is how long a held key stays one episode, and how often a
	// still-recurring one is re-announced.
	defaultReemit = 1800 * time.Second
	// maxDebounceKeys bounds the keys tracked per source. Sized from the replay of a real system_monitor log (283
	// keys): 1024 is 3.6x that corpus. A key over the cap ships its line and is counted in PriorityOverflow.
	// State holds no log text (an entry is about 170 B), so the cap bounds the file near 175 KB.
	maxDebounceKeys = 1024
	// minWindow and maxReemit bound a Collapse/Drop rule's cadence.
	minWindow = time.Second
	maxReemit = 24 * time.Hour
)

// PriorityRule is one row of the shipper-side priority/debounce table. The
// first rule that matches a line wins; a line no rule matches is kept as before.
type PriorityRule struct {
	// Name is required and unique: it is the key the rule's windows persist under.
	Name string
	// Logger is matched against Info.Program: exact, or a trailing-* glob.
	// Empty matches any program.
	Logger string
	// MinSev..MaxSev is the severity range the rule covers. MaxSev 0 means no
	// upper bound; MinSev 0 means no lower bound (SevUnknown lines then match).
	MinSev, MaxSev Severity
	// Class is a label for Stats.PriorityByClass.
	Class  PriorityClass
	Action PriorityAction
	// Window is the marker cadence for a held key. Required for Collapse and Drop.
	Window time.Duration
	// Reemit is how long a key stays one episode and how often a still-recurring
	// key is re-announced. Default 1800 s; must be >= Window.
	Reemit time.Duration
}

type prioRule struct {
	PriorityRule
	prefix    string
	glob      bool
	maxSev    Severity
	className string
}

// dkey identifies one held key: a struct, never a concatenated string, so the
// hot path allocates nothing.
type dkey struct {
	src, rule int
	tpl       uint64
}

type pendingKey struct {
	k     dkey
	valid bool
}

// prio is the compiled table plus the live debounce windows. The windows are
// the committed ones plus this Poll's changes: nothing is read while a batch is
// outstanding, so they never need rolling back.
type prio struct {
	rules    []prioRule
	srcNames []string
	win      map[dkey]*debounceEntry
	dirty    map[dkey]struct{}
	perSrc   []int
	buf      []byte
	cand     pendingKey
	enc      debEnc
	// next is the earliest instant a key can be due; tick skips the key scan before it. lastN is the clock at the
	// previous tick: a clock that stepped back forces a scan so the clamp runs. scanned counts keys examined by
	// scans (tests assert it does not move between due times).
	next, lastN int64
	scanned     uint64
}

func compilePriority(rules []PriorityRule, srcNames []string) (*prio, error) {
	if len(rules) == 0 {
		return nil, nil
	}
	p := &prio{
		rules:    make([]prioRule, 0, len(rules)),
		srcNames: srcNames,
		win:      map[dkey]*debounceEntry{},
		dirty:    map[dkey]struct{}{},
		perSrc:   make([]int, len(srcNames)),
	}
	seen := make(map[string]struct{}, len(rules))
	for _, r := range rules {
		if !validRuleName(r.Name) {
			return nil, fmt.Errorf("logtail: priority rule name %q must match [a-z0-9_]{1,32}", r.Name)
		}
		if _, dup := seen[r.Name]; dup {
			return nil, fmt.Errorf("logtail: duplicate priority rule name %q", r.Name)
		}
		seen[r.Name] = struct{}{}
		if r.Action > PriorityDrop || r.Class > P3 {
			return nil, fmt.Errorf("logtail: priority rule %q has an unknown action or class", r.Name)
		}
		if r.MaxSev != SevUnknown && r.MinSev > r.MaxSev {
			return nil, fmt.Errorf("logtail: priority rule %q has MinSev above MaxSev", r.Name)
		}
		if r.Action == PriorityKeep && (r.Window != 0 || r.Reemit != 0) {
			return nil, fmt.Errorf("logtail: priority rule %q keeps lines, so Window and Reemit must be unset", r.Name)
		}
		if r.Reemit <= 0 {
			r.Reemit = defaultReemit
		}
		if r.Action != PriorityKeep {
			if r.Window < minWindow {
				return nil, fmt.Errorf("logtail: priority rule %q needs a Window of at least %s", r.Name, minWindow)
			}
			if r.Reemit < r.Window {
				return nil, fmt.Errorf("logtail: priority rule %q has Reemit below Window", r.Name)
			}
			if r.Reemit > maxReemit {
				return nil, fmt.Errorf("logtail: priority rule %q has Reemit above %s", r.Name, maxReemit)
			}
		}
		c := prioRule{PriorityRule: r, maxSev: r.MaxSev, className: r.Class.String()}
		if c.maxSev == SevUnknown {
			c.maxSev = SevEmerg
		}
		if strings.HasSuffix(r.Logger, "*") {
			c.glob, c.prefix = true, strings.TrimSuffix(r.Logger, "*")
		}
		p.rules = append(p.rules, c)
	}
	return p, nil
}

// validRuleName is ^[a-z0-9_]{1,32}$: the name lands in marker IDs, which are split on '-', and in state keys.
func validRuleName(n string) bool {
	if len(n) == 0 || len(n) > 32 {
		return false
	}
	for i := 0; i < len(n); i++ {
		if c := n[i]; c != '_' && (c < '0' || c > '9') && (c < 'a' || c > 'z') {
			return false
		}
	}
	return true
}

// resolve returns the first matching rule, or -1. It allocates nothing.
func (p *prio) resolve(program string, sev Severity) int {
	for i := range p.rules {
		r := &p.rules[i]
		if sev < r.MinSev || sev > r.maxSev {
			continue
		}
		if r.Logger != "" {
			if r.glob {
				if !strings.HasPrefix(program, r.prefix) {
					continue
				}
			} else if program != r.Logger {
				continue
			}
		}
		return i
	}
	return -1
}

// unsafeString views b as a string without copying. AppendTemplate only reads
// it and keeps nothing, so the view does not outlive the call.
func unsafeString(b []byte) string { return unsafe.String(unsafe.SliceData(b), len(b)) }

// suppress runs for every admitted non-security line. It reports true when the
// line is a repeat inside a live episode and was counted and held. Otherwise it
// remembers the key so open can start the episode, but only once the line has
// really been queued.
func (p *prio) suppress(t *Tailer, s *source, program string, sev Severity, key []byte) bool {
	p.cand.valid = false
	ri := p.resolve(program, sev)
	if ri < 0 || p.rules[ri].Action == PriorityKeep {
		return false
	}
	p.buf = AppendTemplate(p.buf[:0], unsafeString(key))
	k := dkey{src: s.idx, rule: ri, tpl: uint64(TemplateID(p.buf))}
	e, ok := p.win[k]
	if !ok {
		p.cand = pendingKey{k: k, valid: true}
		return false
	}
	r := &p.rules[ri]
	n := t.now.UnixNano()
	if e.Held == 0 {
		e.Win = n
	}
	e.Held++
	e.Since++
	e.Seen = max(e.Seen, n)
	p.dirty[k] = struct{}{}
	p.next = min(p.next, e.nextDue(r))
	t.stats.PriorityByClass[r.className]++
	if r.Action == PriorityCollapse {
		t.stats.PriorityCollapsed++
	} else {
		t.stats.PriorityDropped++
		t.drop(s.cfg.Name, ReasonPriority)
	}
	return true
}

// open starts the episode for the candidate left by suppress. It is called only
// for the non-Security line that was just queued by the kit (not necessarily kept by a consumer), so a rate-dropped or
// run-collapsed first line cannot open an episode for a later line. The
// episode records the ID of that line, never its text.
func (p *prio) open(t *Tailer, first *Line) {
	if !p.cand.valid {
		return
	}
	p.cand.valid = false
	k := p.cand.k
	if p.perSrc[k.src] >= maxDebounceKeys {
		t.stats.PriorityOverflow++
		return
	}
	n := t.now.UnixNano()
	e := &debounceEntry{Ep: n, Last: n, Seen: n, First: first.ID()}
	p.win[k] = e
	p.perSrc[k.src]++
	p.dirty[k] = struct{}{}
	p.next = min(p.next, e.nextDue(&p.rules[k.rule]))
}

// tick closes windows on the Poll clock, so a quiet source still flushes its
// marker. It runs before the sources are read, so every line of this Poll sees
// the windows already closed.
//
// An episode that ended (idle for Reemit with nothing held) is deleted here and
// the delete rides the next write, so the table and the state file shrink at
// run time, not only on load.
//
// At most markerBudget markers ship per Poll. A key whose marker does not fit is
// left untouched, window start and count included, and is flushed by a later
// Poll in the same deterministic order; hits that arrive meanwhile keep adding
// to its count.
func (p *prio) tick(t *Tailer, b *Batch, now time.Time) {
	n := now.UnixNano()
	stepped := n < p.lastN
	p.lastN = n // before the empty-table return, so a step back across an empty table is still seen
	if len(p.win) == 0 {
		return
	}
	if n < p.next && !stepped {
		return // nothing can be due yet: no per-key work
	}
	var due []dueKey
	next := int64(math.MaxInt64)
	for k, e := range p.win {
		p.scanned++
		r := &p.rules[k.rule]
		// A clock that stepped back leaves times in the future; clamp them or the window would stall.
		if e.Ep > n || e.Last > n || e.Seen > n || e.Win > n {
			e.Ep, e.Last, e.Seen = min(e.Ep, n), min(e.Last, n), min(e.Seen, n)
			e.Win = min(e.Win, n)
			p.dirty[k] = struct{}{} // so the file stops carrying the future timestamps
		}
		d := dueKey{k: k, closed: e.Held > 0 && n-e.Win >= int64(r.Window), standing: e.standingDue(n, r)}
		switch {
		case d.closed || d.standing:
			due = append(due, d)
		case e.Held == 0 && n-e.Seen >= int64(r.Reemit):
			p.evict(k)
		default:
			next = min(next, e.nextDue(r))
		}
	}
	p.next = next
	if len(due) == 0 {
		return
	}
	slices.SortFunc(due, func(a, c dueKey) int {
		return cmp.Or(cmp.Compare(p.srcNames[a.k.src], p.srcNames[c.k.src]), cmp.Compare(a.k.rule, c.k.rule), cmp.Compare(a.k.tpl, c.k.tpl))
	})
	budget := p.markerBudget(t)
	shipped := 0
	for _, d := range due {
		e, r := p.win[d.k], &p.rules[d.k.rule]
		if d.closed && shipped < budget {
			verb := "collapsed"
			if r.Action == PriorityDrop {
				verb = "dropped"
			}
			b.Lines = append(b.Lines, p.marker(d.k, e, e.Held, e.Win/int64(time.Second), false, verb+" "+strconv.FormatUint(e.Held, 10), ""))
			e.Held, e.Win = 0, 0
			p.dirty[d.k] = struct{}{}
			shipped++
		}
		if d.standing && shipped < budget {
			// An announcement, so Repeat is 1: the hits since the last standing marker are already inside the
			// collapsed/dropped markers.
			b.Lines = append(b.Lines, p.marker(d.k, e, 1, n/int64(time.Second), true, "still held",
				", held for "+fmtHeld(time.Duration(n-e.Ep))))
			e.Last, e.Since = n, 0
			t.stats.PriorityStanding++
			p.dirty[d.k] = struct{}{}
			shipped++
		}
		if e.Held == 0 && n-e.Seen >= int64(r.Reemit) && !e.standingDue(n, r) {
			p.evict(d.k)
			continue
		}
		p.next = min(p.next, e.nextDue(r)) // a key whose marker did not fit stays due now
	}
	t.stats.PriorityMarkers += uint64(shipped)
}

// maxMarkersPerPoll bounds the markers one Poll adds to a batch. A marker is
// well under 1 KiB (a rule name, an ID and a short head), so a
// full Poll adds well under 256 KiB, inside the 1 MiB a source may read per Poll.
const maxMarkersPerPoll = 256

// markerBudget is the most markers this Poll may ship. Markers draw no token,
// since a marker stands for lines the table already held, but with a rate cap
// they never outnumber one bucket's burst: a flood of closing windows cannot
// ship faster than the cap would have admitted the lines themselves.
func (p *prio) markerBudget(t *Tailer) int {
	if t.f.normal.rate > 0 {
		return min(maxMarkersPerPoll, max(1, int(t.f.normal.burst)))
	}
	return maxMarkersPerPoll
}

// dueKey is a key with a marker to ship this Poll.
type dueKey struct {
	k                dkey
	closed, standing bool
}

func (e *debounceEntry) standingDue(n int64, r *prioRule) bool {
	return e.Seen > e.Last && n-e.Last >= int64(r.Reemit)
}

func (p *prio) evict(k dkey) {
	delete(p.win, k)
	p.perSrc[k.src]--
	p.dirty[k] = struct{}{}
}

func (e *debounceEntry) nextDue(r *prioRule) int64 {
	d := int64(math.MaxInt64)
	if e.Held > 0 {
		d = e.Win + int64(r.Window)
	}
	if e.Seen > e.Last {
		d = min(d, e.Last+int64(r.Reemit))
	}
	if e.Held == 0 {
		d = min(d, e.Seen+int64(r.Reemit))
	}
	return d
}

// marker builds "<head> (rule <name>, first <ID>)<tail>". The text carries the rule and the ID of the episode's
// first line the kit queued (a downstream consumer may still drop it, in which case the ID resolves to nothing),
// never any log text. A key loaded from an old file has no First and omits it.
func (p *prio) marker(k dkey, e *debounceEntry, n uint64, window int64, standing bool, head, tail string) Line {
	r := p.rules[k.rule].Name
	text := make([]byte, 0, len(head)+len(r)+len(e.First)+len(tail)+16)
	text = append(append(append(text, head...), " (rule "...), r...)
	if e.First != "" {
		text = append(append(text, ", first "...), e.First...)
	}
	text = append(append(text, ')'), tail...)
	return Line{
		Source: p.srcNames[k.src], Text: text, Repeat: uint32(min(n, 1<<32-1)),
		Marker: true, MarkerRule: p.rules[k.rule].Name, MarkerTpl: k.tpl, MarkerWindow: window,
		MarkerStanding: standing,
	}
}

// fmtHeld renders a duration the way the Python LogDebouncer does: 1h02m, 3m05s.
func fmtHeld(d time.Duration) string {
	s := int64(d / time.Second)
	switch {
	case s >= 3600:
		return fmt.Sprintf("%dh%02dm", s/3600, s%3600/60)
	case s >= 60:
		return fmt.Sprintf("%dm%02ds", s/60, s%60)
	}
	return fmt.Sprintf("%ds", s)
}
