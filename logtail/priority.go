package logtail

import (
	"cmp"
	"errors"
	"fmt"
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
	// keys, 75 KB of state at about 264 B per key, rewritten whole on every Ack): 1024 is 3.6x that corpus and
	// caps the state file near 270 KB. A key over the cap ships its line and is counted in PriorityOverflow.
	maxDebounceKeys = 1024
	// maxTplText bounds the template text kept per key (state size and marker text).
	maxTplText = 256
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
		if r.Name == "" {
			return nil, errors.New("logtail: a priority rule needs a Name")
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
		if r.Reemit <= 0 {
			r.Reemit = defaultReemit
		}
		if r.Action != PriorityKeep {
			if r.Window <= 0 {
				return nil, fmt.Errorf("logtail: priority rule %q needs a Window", r.Name)
			}
			if r.Reemit < r.Window {
				return nil, fmt.Errorf("logtail: priority rule %q has Reemit below Window", r.Name)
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
// after the line passed the rate cap, so a rate-dropped first line cannot hide
// its repeats.
func (p *prio) open(t *Tailer) {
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
	tpl := p.buf
	if len(tpl) > maxTplText {
		tpl = tpl[:maxTplText]
	}
	p.win[k] = &debounceEntry{Ep: n, Last: n, Seen: n, Tpl: string(tpl)}
	p.perSrc[k.src]++
	p.dirty[k] = struct{}{}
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
	if len(p.win) == 0 {
		return
	}
	n := now.UnixNano()
	var due []dueKey
	for k, e := range p.win {
		r := &p.rules[k.rule]
		d := dueKey{k: k, closed: e.Held > 0 && n-e.Win >= int64(r.Window), standing: e.standingDue(n, r)}
		switch {
		case d.closed || d.standing:
			due = append(due, d)
		case e.Held == 0 && n-e.Seen >= int64(r.Reemit):
			p.evict(k)
		}
	}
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
			b.Lines = append(b.Lines, p.marker(d.k, e, e.Held, e.Win/int64(time.Second), false,
				verb+" "+strconv.FormatUint(e.Held, 10)))
			e.Held, e.Win = 0, 0
			p.dirty[d.k] = struct{}{}
			shipped++
		}
		if d.standing && shipped < budget {
			b.Lines = append(b.Lines, p.marker(d.k, e, e.Since, n/int64(time.Second), true,
				"still held, held for "+fmtHeld(time.Duration(n-e.Ep))))
			e.Last, e.Since = n, 0
			t.stats.PriorityStanding++
			p.dirty[d.k] = struct{}{}
			shipped++
		}
		if e.Held == 0 && n-e.Seen >= int64(r.Reemit) && !e.standingDue(n, r) {
			p.evict(d.k)
		}
	}
	t.stats.PriorityMarkers += uint64(shipped)
}

// maxMarkersPerPoll bounds the markers one Poll adds to a batch. A marker is
// well under 1 KiB (its text is capped at maxTplText plus a short head), so a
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
	k               dkey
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

func (p *prio) marker(k dkey, e *debounceEntry, n uint64, window int64, standing bool, head string) Line {
	return Line{
		Source: p.srcNames[k.src], Text: []byte(head + ": " + e.Tpl), Repeat: uint32(min(n, 1<<32-1)),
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
