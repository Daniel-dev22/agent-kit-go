package logtail

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/Daniel-dev22/agent-kit-go/logtemplate"
)

// prioClassify reads "<program> <LEVEL> <message>". The message is the repeat
// key; a message containing BYPASS asks to bypass the severity floor.
func prioClassify(_ string, line []byte) Info {
	prog, rest, _ := bytes.Cut(line, []byte(" "))
	lvl, msg, _ := bytes.Cut(rest, []byte(" "))
	var sev Severity
	switch string(lvl) {
	case "DEBUG":
		sev = SevDebug
	case "INFO":
		sev = SevInfo
	case "WARN":
		sev = SevWarning
	case "ERR":
		sev = SevErr
	}
	return Info{Program: string(prog), Severity: sev, Key: msg, BypassFloor: bytes.Contains(msg, []byte("BYPASS"))}
}

var prioT0 = time.Unix(1_800_000_000, 0)

type prioEnv struct {
	t     *testing.T
	cfg   Config
	tl    *Tailer
	clk   *fakeClock
	path  string
	state string
}

func defaultRules() []PriorityRule {
	return []PriorityRule{{Name: "r", Logger: "app", Class: P2, Action: PriorityCollapse, Window: 60 * time.Second}}
}

func newPrioEnv(t *testing.T, rules []PriorityRule, mut func(*Config)) *prioEnv {
	t.Helper()
	dir := t.TempDir()
	e := &prioEnv{t: t, clk: &fakeClock{t: prioT0}, path: filepath.Join(dir, "syslog"), state: filepath.Join(dir, "state.json")}
	appendTo(t, e.path, "init\n")
	e.cfg = Config{
		StatePath: e.state, Sources: []SourceConfig{{Name: "syslog", Path: e.path}},
		Classify: prioClassify, Priority: rules, Now: e.clk.now,
	}
	if mut != nil {
		mut(&e.cfg)
	}
	e.open()
	e.feed() // first run seeks to the end
	return e
}

func (e *prioEnv) open() {
	e.t.Helper()
	tl, err := New(e.cfg)
	if err != nil {
		e.t.Fatal(err)
	}
	e.t.Cleanup(func() { _ = tl.Close() })
	e.tl = tl
}

func (e *prioEnv) reopen() {
	e.t.Helper()
	if err := e.tl.Close(); err != nil {
		e.t.Fatal(err)
	}
	e.open()
}

// poll polls without acknowledging and returns the batch lines with their text copied.
func (e *prioEnv) poll() (*Batch, []Line) {
	e.t.Helper()
	b, err := e.tl.Poll()
	if err != nil {
		e.t.Fatal(err)
	}
	if b == nil {
		return nil, nil
	}
	out := make([]Line, len(b.Lines))
	for i, l := range b.Lines {
		l.Text = bytes.Clone(l.Text)
		out[i] = l
	}
	return b, out
}

// feed appends the lines to the source, polls once and acknowledges.
func (e *prioEnv) feed(lines ...string) []Line {
	e.t.Helper()
	if len(lines) > 0 {
		appendTo(e.t, e.path, strings.Join(lines, "\n")+"\n")
	}
	b, out := e.poll()
	if b != nil {
		if err := e.tl.Ack(b); err != nil {
			e.t.Fatal(err)
		}
	}
	return out
}

func split(ls []Line) (plain, markers []Line) {
	for _, l := range ls {
		if l.Marker {
			markers = append(markers, l)
		} else {
			plain = append(plain, l)
		}
	}
	return plain, markers
}

func conn(n int) string { return "app WARN conn refused from 10.0.0." + strconv.Itoa(n) }

func TestPriorityResolveFirstMatchByClass(t *testing.T) {
	rules := []PriorityRule{
		{Name: "p0", Logger: "kernel", MinSev: SevErr, Class: P0},
		{Name: "p1", Logger: "app-*", MinSev: SevWarning, MaxSev: SevWarning, Class: P1, Action: PriorityCollapse, Window: time.Minute},
		{Name: "p2", Logger: "app-*", Class: P2, Action: PriorityCollapse, Window: time.Minute},
		{Name: "p3", MaxSev: SevInfo, Class: P3, Action: PriorityDrop, Window: time.Minute},
	}
	p, err := compilePriority(rules, []string{"s"})
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		prog  string
		sev   Severity
		want  int
		class string
	}{
		{"kernel", SevErr, 0, "P0"},
		{"kernel", SevInfo, 3, "P3"},
		{"app-web", SevWarning, 1, "P1"},
		{"app-web", SevErr, 2, "P2"},
		{"app-web", SevInfo, 2, "P2"},
		{"app", SevWarning, -1, ""}, // the glob needs the "app-" prefix; WARN is above the P3 range
		{"other", SevErr, -1, ""},
		{"other", SevDebug, 3, "P3"},
		{"other", SevUnknown, 3, "P3"},
	} {
		got := p.resolve(c.prog, c.sev)
		if got != c.want {
			t.Errorf("%s/%d: rule %d, want %d", c.prog, c.sev, got, c.want)
			continue
		}
		if got >= 0 && p.rules[got].className != c.class {
			t.Errorf("%s/%d: class %s, want %s", c.prog, c.sev, p.rules[got].className, c.class)
		}
	}
}

func TestPriorityRuleValidation(t *testing.T) {
	for name, rules := range map[string][]PriorityRule{
		"no name":        {{Action: PriorityKeep}},
		"duplicate name": {{Name: "a"}, {Name: "a"}},
		"no window":      {{Name: "a", Action: PriorityCollapse}},
		"reemit<window":  {{Name: "a", Action: PriorityDrop, Window: time.Hour, Reemit: time.Minute}},
		"sev range":      {{Name: "a", MinSev: SevErr, MaxSev: SevInfo}},
		"bad action":     {{Name: "a", Action: 9}},
		"upper name":     {{Name: "Abc"}},
		"dash name":      {{Name: "a-b"}},
		"long name":      {{Name: strings.Repeat("a", 33)}},
		"window<1s":      {{Name: "a", Action: PriorityCollapse, Window: 999 * time.Millisecond}},
		"reemit>24h":     {{Name: "a", Action: PriorityCollapse, Window: time.Minute, Reemit: 24*time.Hour + time.Second}},
		"keep window":    {{Name: "a", Window: time.Minute}},
		"keep reemit":    {{Name: "a", Reemit: time.Minute}},
	} {
		if _, err := compilePriority(rules, []string{"s"}); err == nil {
			t.Errorf("%s: want an error", name)
		}
	}
}

func TestPriorityCollapseWindowMarker(t *testing.T) {
	e := newPrioEnv(t, defaultRules(), nil)
	got := e.feed(conn(1), conn(2), conn(3), conn(4), conn(5))
	if len(got) != 1 || got[0].Marker || string(got[0].Text) != conn(1) {
		t.Fatalf("first poll shipped %v, want only the first line", texts(&Batch{Lines: got}))
	}
	st := e.tl.Stats()
	if st.LinesRead != 5 || st.LinesEmitted != 1 || st.PriorityCollapsed != 4 || st.PriorityByClass["P2"] != 4 {
		t.Fatalf("stats after window opens: %+v", st)
	}
	if got := e.feed(); got != nil {
		t.Fatalf("window still open, got %v", got)
	}
	e.clk.advance(61 * time.Second)
	plain, markers := split(e.feed())
	if len(plain) != 0 || len(markers) != 1 {
		t.Fatalf("want exactly one marker, got %d plain %d markers", len(plain), len(markers))
	}
	m := markers[0]
	if m.Repeat != 4 || !strings.HasPrefix(string(m.Text), "collapsed 4 (rule r, first ") || m.MarkerRule != "r" || m.Source != "syslog" {
		t.Fatalf("marker %+v text %q", m, m.Text)
	}
	if id := m.ID(); !strings.HasPrefix(id, "m-syslog-r-") || !strings.HasSuffix(id, "-"+strconv.FormatInt(prioT0.Unix(), 10)) {
		t.Fatalf("marker ID %q", id)
	}
	st = e.tl.Stats()
	if st.LinesRead != 5 || st.PriorityMarkers != 1 {
		t.Fatalf("markers must not count as lines read: %+v", st)
	}
	if got := e.feed(); got != nil {
		t.Fatalf("marker shipped twice: %v", got)
	}
	// Still one episode: a repeat after the window closed is held, and the
	// next window's marker has a different ID.
	e.clk.advance(time.Second)
	if got := e.feed(conn(9)); got != nil {
		t.Fatalf("repeat inside the episode shipped: %v", got)
	}
	e.clk.advance(61 * time.Second)
	_, markers = split(e.feed())
	if len(markers) != 1 || markers[0].Repeat != 1 || markers[0].ID() == m.ID() {
		t.Fatalf("second marker %+v", markers)
	}
}

func TestPriorityDropWindowMarker(t *testing.T) {
	rules := []PriorityRule{{Name: "d", Logger: "app", Class: P3, Action: PriorityDrop, Window: 30 * time.Second}}
	e := newPrioEnv(t, rules, nil)
	got := e.feed(conn(1), conn(2), conn(3))
	if len(got) != 1 {
		t.Fatalf("shipped %d, want the first line only", len(got))
	}
	st := e.tl.Stats()
	if st.PriorityDropped != 2 || st.DroppedByReason[ReasonPriority] != 2 || st.DroppedBySourceReason["syslog:priority"] != 2 || st.PriorityByClass["P3"] != 2 {
		t.Fatalf("drop counters: %+v", st)
	}
	e.clk.advance(31 * time.Second)
	_, markers := split(e.feed())
	if len(markers) != 1 || markers[0].Repeat != 2 || !strings.HasPrefix(string(markers[0].Text), "dropped 2 (rule d, first ") {
		t.Fatalf("markers %+v", markers)
	}
}

func TestPriorityRateDroppedFirstLineDoesNotOpenWindow(t *testing.T) {
	e := newPrioEnv(t, defaultRules(), func(c *Config) { c.RatePerSec, c.RateBurst = 1, 1 })
	alpha, beta := "app WARN alpha failed 1", "app WARN beta failed 2"
	got := e.feed(alpha, beta)
	if len(got) != 1 || string(got[0].Text) != alpha {
		t.Fatalf("shipped %v", texts(&Batch{Lines: got}))
	}
	if st := e.tl.Stats(); st.DroppedRate != 1 || st.PriorityCollapsed != 0 {
		t.Fatalf("the rate-dropped line must not open a window: %+v", st)
	}
	e.clk.advance(2 * time.Second)
	got = e.feed(beta, beta)
	if len(got) != 1 || string(got[0].Text) != beta {
		t.Fatalf("beta must ship once its token is back, got %v", texts(&Batch{Lines: got}))
	}
	if st := e.tl.Stats(); st.PriorityCollapsed != 1 {
		t.Fatalf("beta's repeat is held now: %+v", st)
	}
}

func TestPriorityStandingReemitAndNoFlap(t *testing.T) {
	e := newPrioEnv(t, defaultRules(), nil)
	var plain, standing int
	var text string
	for i := 0; i <= 19; i++ {
		p, markers := split(e.feed(conn(i)))
		plain += len(p)
		for _, m := range markers {
			if m.MarkerStanding {
				standing++
				text = string(m.Text)
				if !strings.HasSuffix(m.ID(), "-s") {
					t.Fatalf("standing ID %q", m.ID())
				}
			}
		}
		e.clk.advance(100 * time.Second)
	}
	if plain != 1 || standing != 1 || !strings.HasPrefix(text, "still held (rule r, first ") || !strings.HasSuffix(text, "), held for 30m00s") {
		t.Fatalf("plain %d standing %d text %q", plain, standing, text)
	}
	if st := e.tl.Stats(); st.PriorityStanding != 1 {
		t.Fatalf("PriorityStanding %d", st.PriorityStanding)
	}

	// A key that recurs about once per Window must not flap: one episode, one shipped line.
	e = newPrioEnv(t, defaultRules(), nil)
	plain = 0
	for i := 0; i < 15; i++ {
		p, _ := split(e.feed(conn(i)))
		plain += len(p)
		e.clk.advance(70 * time.Second)
	}
	if plain != 1 {
		t.Fatalf("flapping: %d lines shipped for one episode", plain)
	}
}

func TestPriorityEpisodeEndsAfterIdleGap(t *testing.T) {
	e := newPrioEnv(t, defaultRules(), nil)
	if got := e.feed(conn(1)); len(got) != 1 {
		t.Fatal("first line must ship")
	}
	e.clk.advance(1700 * time.Second) // gap below Reemit: still the same episode
	if got, _ := split(e.feed(conn(2))); len(got) != 0 {
		t.Fatalf("a recurrence inside Reemit shipped: %v", got)
	}
	e.clk.advance(1800 * time.Second) // idle for Reemit: the episode is over
	if got, _ := split(e.feed(conn(3))); len(got) != 1 {
		t.Fatalf("a recurrence after the idle gap must ship again, got %d", len(got))
	}
	if len(e.tl.pr.win) != 1 {
		t.Fatalf("windows %d, want one fresh episode", len(e.tl.pr.win))
	}
}

func TestPrioritySecurityNeverCollapsed(t *testing.T) {
	dir := t.TempDir()
	auth := filepath.Join(dir, "auth")
	appendTo(t, auth, "init\n")
	e := newPrioEnv(t, defaultRules(), func(c *Config) {
		c.Sources = append(c.Sources, SourceConfig{Name: "auth", Path: auth, Security: true})
	})
	e.feed() // the auth source seeks to its end on the first poll
	appendTo(t, auth, conn(1)+"\n"+conn(1)+"\n"+conn(1)+"\n")
	got := e.feed()
	if len(got) != 3 {
		t.Fatalf("a Security source shipped %d of 3 identical lines", len(got))
	}
	if st := e.tl.Stats(); st.PriorityCollapsed != 0 || st.PriorityDropped != 0 || len(e.tl.pr.win) != 0 {
		t.Fatalf("a Security line touched the table: %+v", st)
	}
}

func TestPriorityRestartDoesNotReshipStandingKey(t *testing.T) {
	e := newPrioEnv(t, defaultRules(), nil)
	if got := e.feed(conn(1), conn(2)); len(got) != 1 {
		t.Fatal("first line must ship, repeat must be held")
	}
	e.reopen()
	e.clk.advance(10 * time.Second)
	if got := e.feed(conn(3)); got != nil {
		t.Fatalf("a restart re-shipped a held key: %v", texts(&Batch{Lines: got}))
	}
	e.clk.advance(61 * time.Second)
	_, markers := split(e.feed())
	if len(markers) != 1 || markers[0].Repeat != 2 {
		t.Fatalf("the count must span the restart (1 before, 1 after), got %+v", markers)
	}
}

func TestPriorityCrashBetweenPollAndAck(t *testing.T) {
	e := newPrioEnv(t, defaultRules(), nil)
	appendTo(t, e.path, conn(1)+"\n"+conn(2)+"\n")
	_, first := e.poll() // no Ack: the process dies here
	e.reopen()
	_, again := e.poll()
	if len(first) != 1 || len(again) != 1 || first[0].ID() != again[0].ID() || !bytes.Equal(first[0].Text, again[0].Text) {
		t.Fatalf("re-evaluation differs: %v vs %v", first, again)
	}

	// A marker batch that was never acknowledged is rebuilt with the same ID and count.
	e = newPrioEnv(t, defaultRules(), nil)
	e.feed(conn(1), conn(2), conn(3))
	e.clk.advance(61 * time.Second)
	_, m1 := e.poll()
	e.reopen()
	_, m2 := e.poll()
	if len(m1) != 1 || len(m2) != 1 || m1[0].ID() != m2[0].ID() || m1[0].Repeat != 2 || m2[0].Repeat != 2 {
		t.Fatalf("marker after a crash: %+v vs %+v", m1, m2)
	}
}

func TestPriorityStateSanitisedOnLoad(t *testing.T) {
	e := newPrioEnv(t, defaultRules(), nil)
	e.feed(conn(1), conn(2))
	if len(e.tl.state.Debounce["r"]) != 1 {
		t.Fatalf("window not committed with the batch: %+v", e.tl.state.Debounce)
	}

	// An unknown rule name is dropped.
	e.cfg.Priority = []PriorityRule{{Name: "renamed", Logger: "app", Action: PriorityCollapse, Window: time.Minute}}
	e.reopen()
	if len(e.tl.pr.win) != 0 || e.tl.state.Debounce != nil {
		t.Fatalf("a window of an unknown rule survived: %+v", e.tl.state.Debounce)
	}
	if got := e.feed(conn(3)); len(got) != 1 {
		t.Fatal("the key must ship fresh under the renamed rule")
	}

	// A table removed altogether: no windows carried, and the state file stops carrying them.
	e.cfg.Priority = nil
	e.reopen()
	e.feed(conn(4))
	st, _, err := loadState(e.state)
	if err != nil || st.Debounce != nil {
		t.Fatalf("state %+v err %v", st.Debounce, err)
	}
}

func TestPriorityFutureTimestampsClampedAndIdleExpired(t *testing.T) {
	e := newPrioEnv(t, defaultRules(), nil)
	e.feed(conn(1), conn(2))
	e.feed("app WARN second template with other words")
	st, _, err := loadState(e.state)
	if err != nil || len(st.Debounce["r"]) != 2 {
		t.Fatalf("state %+v err %v", st.Debounce, err)
	}
	now := e.clk.now().UnixNano()
	i := 0
	for k, ent := range st.Debounce["r"] {
		if i == 0 { // an hour ahead: the clock stepped back
			ent.Ep, ent.Last, ent.Seen, ent.Win = now+3.6e12, now+3.6e12, now+3.6e12, now+3.6e12
		} else { // idle past twice Reemit
			ent.Seen, ent.Held, ent.Since, ent.Win = now-int64(4000*time.Second), 0, 0, 0 // nothing owed: expires
		}
		st.Debounce["r"][k] = ent
		i++
	}
	if err := writeState(e.state, st); err != nil {
		t.Fatal(err)
	}
	e.reopen()
	if len(e.tl.pr.win) != 1 {
		t.Fatalf("windows %d, want the idle one expired", len(e.tl.pr.win))
	}
	for _, w := range e.tl.pr.win {
		if w.Ep > now || w.Last > now || w.Seen > now || w.Win > now {
			t.Fatalf("future timestamps not clamped: %+v", w)
		}
	}
}

func TestPriorityKeyCapShipsAndCounts(t *testing.T) {
	e := newPrioEnv(t, defaultRules(), nil)
	e.tl.pr.perSrc[0] = maxDebounceKeys
	if got := e.feed(conn(1)); len(got) != 1 {
		t.Fatal("an untracked first line must still ship")
	}
	if st := e.tl.Stats(); st.PriorityOverflow != 1 || len(e.tl.pr.win) != 0 {
		t.Fatalf("overflow %d windows %d", st.PriorityOverflow, len(e.tl.pr.win))
	}
}

// invariant is the accounting identity: every line read is exactly one of
// emitted, collapsed or dropped. Markers are not lines and are outside it.
func invariant(st Stats) (sum uint64) {
	return st.LinesEmitted + st.Collapsed + st.PriorityCollapsed + st.DroppedProgram + st.DroppedSeverity +
		st.DroppedRate + st.DroppedRateSecurity + st.PriorityDropped
}

func TestPriorityAccountingInvariant(t *testing.T) {
	long := "app WARN " + strings.Repeat("x", 80)
	lines := []string{
		"noisy WARN dropped by program",
		"app DEBUG below the floor",
		"app DEBUG BYPASS below the floor but kept",
		"app INFO steady", "app INFO steady", "app INFO steady",
		long,
		"app ERR boom 1", "app ERR boom 2", "app ERR boom 3", "app ERR other thing 4",
		"app ERR rate victim 5", "app ERR rate victim six 6", "app ERR yet another 7",
	}
	for name, rules := range map[string][]PriorityRule{
		"unmodified paths": nil,
		"with a table": {
			{Name: "boom", Logger: "app", MinSev: SevErr, Class: P1, Action: PriorityCollapse, Window: time.Minute},
			{Name: "low", Logger: "app", MaxSev: SevInfo, Class: P3, Action: PriorityDrop, Window: time.Minute},
		},
	} {
		t.Run(name, func(t *testing.T) {
			e := newPrioEnv(t, rules, func(c *Config) {
				c.MinSeverity, c.DropPrograms, c.CollapseRepeats = SevInfo, []string{"noisy"}, true
				c.MaxLineBytes, c.RatePerSec, c.RateBurst = 40, 1, 5
			})
			e.feed(lines...)
			e.clk.advance(2 * time.Second)
			e.feed(lines...)
			e.clk.advance(61 * time.Second)
			e.feed()
			st := e.tl.Stats()
			if st.LinesRead != uint64(2*len(lines)) {
				t.Fatalf("LinesRead %d, want %d", st.LinesRead, 2*len(lines))
			}
			if got := invariant(st); got != st.LinesRead {
				t.Fatalf("accounting identity broken: %d accounted for %d read: %+v", got, st.LinesRead, st)
			}
			if st.BypassedFloor == 0 || st.LongLines == 0 || st.DroppedRate == 0 {
				t.Fatalf("the cases did not run: %+v", st)
			}
		})
	}
}

func TestPriorityTemplateIDMatchesLogtemplate(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("..", "logtemplate", "testdata", "template_golden.tsv"))
	if err != nil {
		t.Fatal(err)
	}
	var inputs []string
	for _, row := range strings.Split(string(raw), "\n") {
		cols := strings.Split(row, "\t")
		if strings.HasPrefix(row, "#") || len(cols) != 3 || cols[0] != "ops" {
			continue
		}
		in, err := strconv.Unquote(cols[1])
		if err != nil || strings.ContainsAny(in, "\n\r") || strings.TrimSpace(in) != in || in == "" {
			continue
		}
		if inputs = append(inputs, in); len(inputs) == 5 {
			break
		}
	}
	if len(inputs) != 5 {
		t.Fatalf("found %d golden inputs", len(inputs))
	}
	for i, in := range inputs {
		t.Run(fmt.Sprint(i), func(t *testing.T) {
			e := newPrioEnv(t, defaultRules(), func(c *Config) {
				c.Classify = func(string, []byte) Info { return Info{Program: "app", Severity: SevWarning} }
			})
			e.feed(in, in)
			e.clk.advance(61 * time.Second)
			_, markers := split(e.feed())
			want := uint64(logtemplate.TemplateID(logtemplate.AppendTemplate(nil, in)))
			if len(markers) != 1 || markers[0].MarkerTpl != want {
				t.Fatalf("marker %+v, want template id %x", markers, want)
			}
		})
	}
}

func TestPriorityAllocs(t *testing.T) {
	line := []byte("app WARN conn refused from 10.0.0.1")
	run := func(t *testing.T, rules []PriorityRule) float64 {
		e := newPrioEnv(t, rules, func(c *Config) { c.Classify = nil })
		tl := e.tl
		tl.now = e.clk.now()
		b := &Batch{Lines: make([]Line, 0, 4)}
		r := &reader{}
		return testing.AllocsPerRun(200, func() {
			b.Lines = b.Lines[:0]
			tl.srcs[0].runIdx = -1
			tl.emit(tl.srcs[0], r, 0, line, false, b)
		})
	}
	if n := run(t, nil); n != 0 {
		t.Errorf("emit with no Priority allocates %v per line, want 0", n)
	}
	// With a table, a held repeat (every run after the first opens nothing) is free too.
	rules := []PriorityRule{{Name: "any", Class: P3, Action: PriorityCollapse, Window: time.Minute}}
	if n := run(t, rules); n != 0 {
		t.Errorf("a held repeat allocates %v per line, want 0", n)
	}
}

// oldEntry and oldState are the wire shape the previous encoder produced
// (encoding/json over map[string]map[string]entry), the reference the
// hand-written encoder must match byte for byte.
type oldEntry struct {
	Ep    int64  `json:"ep"`
	Last  int64  `json:"last"`
	Seen  int64  `json:"seen"`
	Win   int64  `json:"win,omitempty"`
	Held  uint64 `json:"held,omitempty"`
	Since uint64 `json:"since,omitempty"`
	First string `json:"first,omitempty"`
}

type oldState struct {
	Version  int                            `json:"version"`
	Sources  map[string]srcState            `json:"sources"`
	Debounce map[string]map[string]oldEntry `json:"debounce,omitempty"`
}

func wireFixture(tpls []string) (map[string]debounceSrc, map[string]map[string]oldEntry) {
	nd, od := map[string]debounceSrc{}, map[string]map[string]oldEntry{}
	i := 0
	for _, rule := range []string{"r1", "rule<2>&"} {
		nd[rule], od[rule] = debounceSrc{}, map[string]oldEntry{}
		for _, src := range []string{"syslog", `kern|odd"name`, "auth"} {
			for _, h := range []uint64{0, 9, 0x10, 0xff, 1 << 63, ^uint64(0)} {
				e := debounceEntry{Ep: int64(i) + 1, Last: int64(i) * 7, Seen: -int64(i), First: tpls[i%len(tpls)]}
				if i%2 == 0 {
					e.Win, e.Held = 1_800_000_000_000_000_000+int64(i), uint64(i)+1
				}
				if i%3 == 0 {
					e.Since = uint64(i) + 2
				}
				nd[rule][dbKey{src: src, tpl: h}] = e
				od[rule][src+"|"+strconv.FormatUint(h, 16)] = oldEntry(e)
				i++
			}
		}
	}
	return nd, od
}

func TestPriorityWireShapeUnchanged(t *testing.T) {
	valid := []string{"plain tpl", `quote " back \\ <b>&amp;`, "ctl \x01\x1f\n\r\t\b\f del\x7f", "uni \u00e9\u4e16 \u2028 \u2029", ""}
	for name, tpls := range map[string][]string{"valid": valid, "invalid utf8": append([]string{"bad \xff\xfe utf8"}, valid...)} {
		t.Run(name, func(t *testing.T) {
			nd, od := wireFixture(tpls)
			src := map[string]srcState{"syslog": {Path: "/var/log/syslog", Offset: 5}}
			got, err := json.Marshal(stateFile{Version: 1, Sources: src, Debounce: nd})
			if err != nil {
				t.Fatal(err)
			}
			want, err := json.Marshal(oldState{Version: 1, Sources: src, Debounce: od})
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(got, want) {
				t.Fatalf("encoders differ:\nnew %.300s\nold %.300s", got, want)
			}
			if name != "valid" {
				return // an invalid byte decodes to U+FFFD, so it cannot round-trip
			}
			path := filepath.Join(t.TempDir(), "state.json")
			if err := os.WriteFile(path, want, 0o644); err != nil {
				t.Fatal(err)
			}
			st, reset, err := loadState(path)
			if err != nil || reset || !reflect.DeepEqual(st.Debounce, nd) {
				t.Fatalf("an old-encoder file did not load back: reset=%v err=%v", reset, err)
			}
		})
	}
}

func TestPriorityEvictionShrinksStateAtRuntime(t *testing.T) {
	e := newPrioEnv(t, defaultRules(), nil)
	lines := make([]string, 5000)
	for i := range lines {
		lines[i] = "app WARN " + uniqWord(i) + " failed"
	}
	e.feed(lines...)
	st := e.tl.Stats()
	if len(e.tl.pr.win) != maxDebounceKeys || st.PriorityOverflow != uint64(len(lines)-maxDebounceKeys) || st.LinesEmitted != 5000 {
		t.Fatalf("tracked %d overflow %d emitted %d", len(e.tl.pr.win), st.PriorityOverflow, st.LinesEmitted)
	}
	big, err := os.Stat(e.state)
	if err != nil {
		t.Fatal(err)
	}
	e.clk.advance(1800 * time.Second)
	if got := e.feed(); got != nil {
		t.Fatalf("an ended episode with nothing held must not ship: %v", got)
	}
	small, err := os.Stat(e.state)
	if err != nil {
		t.Fatal(err)
	}
	disk, _, err := loadState(e.state)
	if err != nil {
		t.Fatal(err)
	}
	if len(e.tl.pr.win) != 0 || e.tl.pr.perSrc[0] != 0 || len(e.tl.pr.dirty) != 0 || e.tl.state.Debounce != nil || disk.Debounce != nil || small.Size() >= big.Size()/10 {
		t.Fatalf("not evicted: tracked %d perSrc %d dirty %d memory %d disk %d bytes %d -> %d",
			len(e.tl.pr.win), e.tl.pr.perSrc[0], len(e.tl.pr.dirty), len(e.tl.state.Debounce), len(disk.Debounce), big.Size(), small.Size())
	}
	if got := e.feed(lines[0]); len(got) != 1 {
		t.Fatal("after eviction the key starts a new episode and ships")
	}
}

func TestPriorityMarkersAreBoundedPerPoll(t *testing.T) {
	for _, c := range []struct {
		name string
		keys int // per source, two sources
		mut  func(*Config)
		max  int
	}{
		{"2000 closes at once", 1000, nil, maxMarkersPerPoll}, // 1000 per source stays under maxDebounceKeys
		{"under a rate cap", 300, func(c *Config) { c.RatePerSec, c.RateBurst = 1000, 100000 }, 7},
	} {
		t.Run(c.name, func(t *testing.T) {
			kern := filepath.Join(t.TempDir(), "kern")
			appendTo(t, kern, "init\n")
			e := newPrioEnv(t, defaultRules(), func(cfg *Config) {
				cfg.Sources = append(cfg.Sources, SourceConfig{Name: "kern", Path: kern})
				if c.mut != nil {
					c.mut(cfg)
				}
			})
			e.feed()
			var body strings.Builder
			for i := 0; i < c.keys; i++ {
				w := "app WARN " + uniqWord(i) + " failed\n"
				body.WriteString(w + w)
			}
			appendTo(t, e.path, body.String())
			appendTo(t, kern, body.String())
			e.feed()
			if st := e.tl.Stats(); st.PriorityCollapsed != uint64(2*c.keys) || len(e.tl.pr.win) != 2*c.keys {
				t.Fatalf("setup: %+v tracked %d", st, len(e.tl.pr.win))
			}
			if c.mut != nil {
				e.tl.f.normal.burst = 7 // the cap bites only now: ingest above needed every line admitted
			}
			e.clk.advance(61 * time.Second)
			ids, total, polls := map[string]struct{}{}, uint64(0), 0
			for {
				_, ls := e.poll()
				if ls == nil {
					break
				}
				polls++
				for _, l := range ls {
					if !l.Marker {
						t.Fatalf("a plain line %q in a marker poll", l.Text)
					}
					ids[l.ID()] = struct{}{}
					total += uint64(l.Repeat)
				}
				if len(ls) > c.max {
					t.Fatalf("poll %d carried %d markers, bound %d", polls, len(ls), c.max)
				}
				if err := e.tl.Ack(e.tl.out); err != nil {
					t.Fatal(err)
				}
			}
			if len(ids) != 2*c.keys || total != uint64(2*c.keys) || polls < 2*c.keys/c.max {
				t.Fatalf("markers %d (want %d) held counted %d polls %d", len(ids), 2*c.keys, total, polls)
			}
			t.Logf("%d markers over %d polls, bound %d", len(ids), polls, c.max)
		})
	}
}

const (
	secretPEM  = "MIIEvQIBADANBgkqhkiG9w0BAQEFAASCBKcwggSjAgEAAoIBAQC7VJTUt9Us8cKj"
	secretPass = "hunter2"
)

var markerRe = regexp.MustCompile(`^((collapsed|dropped) [0-9]+ \(rule [a-z0-9_]{1,32}(, first [0-9a-f-]+)?\)|still held \(rule [a-z0-9_]{1,32}(, first [0-9a-f-]+)?\), held for [0-9hms]+)$`)

// TestPriorityNoRawTextInStateOrMarkers proves a secret in a held line reaches neither the state file nor a marker.
func TestPriorityNoRawTextInStateOrMarkers(t *testing.T) {
	for _, action := range []PriorityAction{PriorityCollapse, PriorityDrop} {
		t.Run(fmt.Sprint(action), func(t *testing.T) {
			rules := []PriorityRule{{Name: "r", Logger: "app", Class: P2, Action: action, Window: 60 * time.Second}}
			e := newPrioEnv(t, rules, nil)
			pem, pw := "app WARN "+secretPEM, "app WARN login password="+secretPass
			var firstIDs []string
			for _, l := range e.feed(pem, pem, pem, pw, pw) {
				firstIDs = append(firstIDs, l.ID())
			}
			if len(firstIDs) != 2 {
				t.Fatalf("shipped %d first lines, want 2", len(firstIDs))
			}
			e.clk.advance(61 * time.Second)
			_, markers := split(e.feed())
			if len(markers) != 2 {
				t.Fatalf("markers %d, want 2", len(markers))
			}
			for _, m := range markers {
				txt := string(m.Text)
				if !markerRe.MatchString(txt) || strings.Contains(txt, secretPEM) || strings.Contains(txt, secretPass) {
					t.Fatalf("marker text %q", txt)
				}
				id := txt[strings.LastIndex(txt, "first ")+len("first ") : strings.LastIndex(txt, ")")]
				if !slices.Contains(firstIDs, id) {
					t.Fatalf("marker first %q is not the ID of a queued first line %v", id, firstIDs)
				}
			}
			raw, err := os.ReadFile(e.state)
			if err != nil {
				t.Fatal(err)
			}
			if bytes.Contains(raw, []byte(secretPEM)) || bytes.Contains(raw, []byte(secretPass)) || bytes.Contains(raw, []byte(`"tpl"`)) {
				t.Fatalf("state carries raw text: %s", raw)
			}
			m, err := json.Marshal(e.tl.state)
			if err != nil || bytes.Contains(m, []byte(secretPass)) {
				t.Fatalf("marshalled state %s err %v", m, err)
			}
		})
	}
}

func TestPriorityStandingMarkerShape(t *testing.T) {
	e := newPrioEnv(t, defaultRules(), nil)
	for i := 0; i <= 19; i++ {
		_, markers := split(e.feed(conn(i)))
		for _, m := range markers {
			if m.MarkerStanding {
				if !markerRe.MatchString(string(m.Text)) || m.Repeat != 1 {
					t.Fatalf("standing marker %q repeat %d", m.Text, m.Repeat)
				}
				return
			}
		}
		e.clk.advance(100 * time.Second)
	}
	t.Fatal("no standing marker")
}

func TestPriorityOldTplStateLoads(t *testing.T) {
	e := newPrioEnv(t, defaultRules(), nil)
	e.feed(conn(1), conn(2))
	st, _, _ := loadState(e.state)
	raw, _ := json.Marshal(st)
	old := bytes.Replace(raw, []byte(`"first":`), []byte(`"tpl":"old text","first":`), 1)
	if bytes.Equal(old, raw) {
		t.Fatal("fixture not rewritten")
	}
	if err := os.WriteFile(e.state, old, 0o644); err != nil {
		t.Fatal(err)
	}
	e.reopen()
	if len(e.tl.pr.win) != 1 {
		t.Fatalf("windows %d", len(e.tl.pr.win))
	}
	e.clk.advance(61 * time.Second)
	_, markers := split(e.feed())
	if len(markers) != 1 || !markerRe.MatchString(string(markers[0].Text)) {
		t.Fatalf("markers %+v", markers)
	}
}

func TestPriorityMarkerWithoutFirstOmitsIt(t *testing.T) {
	e := newPrioEnv(t, defaultRules(), nil)
	e.feed(conn(1), conn(2))
	for _, w := range e.tl.pr.win {
		w.First = ""
	}
	e.clk.advance(61 * time.Second)
	_, markers := split(e.feed())
	if len(markers) != 1 || string(markers[0].Text) != "collapsed 1 (rule r)" {
		t.Fatalf("markers %+v", markers)
	}
}

// A rate-dropped or run-collapsed first line must not let a later line (a Security one included) open the episode.
func TestPriorityCandidateNeverOutlivesItsLine(t *testing.T) {
	dir := t.TempDir()
	auth := filepath.Join(dir, "auth")
	appendTo(t, auth, "init\n")
	e := newPrioEnv(t, defaultRules(), func(c *Config) {
		c.RatePerSec, c.RateBurst = 1, 1
		c.Sources = append(c.Sources, SourceConfig{Name: "auth", Path: auth, Security: true})
	})
	e.feed()
	appendTo(t, auth, "app WARN sec line\n")
	appendTo(t, e.path, "app WARN first ok 1\napp WARN rate victim two\n")
	e.feed()
	for _, w := range e.tl.pr.win {
		if w.First == "" {
			t.Fatalf("episode without a first ID")
		}
	}
	if len(e.tl.pr.win) != 1 {
		t.Fatalf("windows %d: only the queued non-security line may open an episode", len(e.tl.pr.win))
	}
}

func TestPriorityLoadKeepsOwedKeys(t *testing.T) {
	e := newPrioEnv(t, defaultRules(), nil)
	e.feed(conn(1), conn(2))
	e.reopen()
	e.clk.advance(10 * time.Hour) // far past 2*Reemit with a held hit
	e.reopen()
	if len(e.tl.pr.win) != 1 {
		t.Fatalf("a key with held hits expired on load: %d", len(e.tl.pr.win))
	}
	_, markers := split(e.feed())
	if len(markers) != 1 || markers[0].Repeat != 1 {
		t.Fatalf("owed marker not shipped: %+v", markers)
	}
}

func TestPriorityClockStepBackDoesNotStallWindow(t *testing.T) {
	e := newPrioEnv(t, defaultRules(), nil)
	e.feed(conn(1), conn(2))
	e.clk.advance(-2 * time.Hour)
	e.feed() // clamps
	e.clk.advance(61 * time.Second)
	_, markers := split(e.feed())
	if len(markers) != 1 {
		t.Fatalf("window stalled after a backward step: %+v", markers)
	}
}

func TestPriorityTickSkipsScanBetweenDueTimes(t *testing.T) {
	rules := []PriorityRule{{Name: "r", Logger: "app", Class: P2, Action: PriorityCollapse, Window: time.Hour, Reemit: 2 * time.Hour}}
	e := newPrioEnv(t, rules, nil)
	var lines []string
	for i := 0; i < 283; i++ {
		lines = append(lines, "app WARN "+uniqWord(i)+" failed", "app WARN "+uniqWord(i)+" failed")
	}
	e.feed(lines...)
	e.feed() // one scan settles next-due
	before := e.tl.pr.scanned
	for i := 0; i < 50; i++ {
		e.clk.advance(time.Second)
		e.feed()
	}
	if got := e.tl.pr.scanned - before; got != 0 {
		t.Fatalf("tick scanned %d keys between due times", got)
	}
	e.clk.advance(time.Hour)
	if _, markers := split(e.feed()); len(markers) == 0 || e.tl.pr.scanned == before {
		t.Fatalf("a due window must scan and ship: %d markers", len(markers))
	}
}

func TestPriorityLoadStateBadDebounceKeepsCursors(t *testing.T) {
	path := filepath.Join(t.TempDir(), "state.json")
	good := `{"version":1,"sources":{"syslog":{"path":"/x","offset":42}},"debounce":%s}`
	for _, deb := range []string{`"garbage"`, `{"r":{"a|1":{"ep":"x"}}}`, `[1]`} {
		if err := os.WriteFile(path, []byte(fmt.Sprintf(good, deb)), 0o644); err != nil {
			t.Fatal(err)
		}
		st, reset, err := loadState(path)
		if err != nil || !reset || st.Sources["syslog"].Offset != 42 || st.Debounce != nil {
			t.Fatalf("%s: state %+v reset %v err %v", deb, st, reset, err)
		}
	}
}

// The cached encoder must write the bytes encoding/json writes for the same state, whatever the delta sequence.
func TestPriorityEncoderCacheMatchesJSON(t *testing.T) {
	var enc debEnc
	base := map[string]debounceSrc(nil)
	src := map[string]srcState{"syslog": {Path: "/p", Offset: 5}}
	for round := 0; round < 60; round++ {
		var deb []debDelta
		for j := 0; j < 7; j++ {
			i := (round*7 + j*13) % 40
			rule := []string{"r1", "r<2>", "r3"}[i%3]
			d := debDelta{rule: rule, key: dbKey{src: []string{"syslog", "kern"}[i%2], tpl: uint64(i) * 0x9e3779b97f4a7c15}}
			if round%5 == 4 && j%2 == 0 {
				d.del = true
			} else {
				d.e = debounceEntry{Ep: int64(round), Last: int64(j), Seen: int64(i), Held: uint64(j), First: fmt.Sprintf("1-%x-%x", i, round)}
			}
			deb = append(deb, d)
		}
		base = applyDebounce(base, deb)
		enc.apply(deb)
		want, err := json.Marshal(stateFile{Version: 1, Sources: src, Debounce: base})
		if err != nil {
			t.Fatal(err)
		}
		plain, _ := json.Marshal(stateFile{Version: 1, Sources: src})
		if got := enc.splice(plain); !bytes.Equal(got, want) {
			t.Fatalf("round %d:\nenc  %s\njson %s", round, got, want)
		}
	}
}

func TestPriorityTickClockStepAcrossEmptyTable(t *testing.T) {
	e := newPrioEnv(t, defaultRules(), nil)
	e.feed() // empty table at prioT0, lastN recorded
	e.clk.advance(200 * time.Second)
	e.feed(conn(1)) // an episode opens at T0+200
	open := e.clk.now()
	e.clk.advance(-50 * time.Second)
	e.feed() // T0+150: a step back, the entry must be clamped
	for _, w := range e.tl.pr.win {
		if w.Ep > e.clk.now().UnixNano() || w.Seen > e.clk.now().UnixNano() {
			t.Fatalf("not clamped: %+v (opened %v, now %v)", w, open, e.clk.now())
		}
	}
	if len(e.tl.pr.win) != 1 {
		t.Fatalf("windows %d", len(e.tl.pr.win))
	}
}

func TestPriorityTickStepAcrossEmptyTableUpdatesLastN(t *testing.T) {
	rules := defaultRules()
	p, err := compilePriority(rules, []string{"syslog"})
	if err != nil {
		t.Fatal(err)
	}
	p.tick(nil, nil, time.Unix(0, 200))
	if p.lastN != 200 {
		t.Fatalf("lastN %d: the empty-table return skipped it", p.lastN)
	}
}

func TestPriorityClampMarksKeyDirty(t *testing.T) {
	e := newPrioEnv(t, defaultRules(), nil)
	e.feed(conn(1), conn(2))
	for _, w := range e.tl.pr.win {
		w.Seen = e.clk.now().UnixNano() + int64(time.Hour)
	}
	e.clk.advance(-time.Second)
	b, _ := e.poll()
	if b != nil {
		t.Fatalf("unexpected batch")
	}
	// The poll with no lines committed the delta: the file no longer holds the future timestamp.
	st, _, err := loadState(e.state)
	if err != nil {
		t.Fatal(err)
	}
	for _, ent := range st.Debounce["r"] {
		if ent.Seen > e.clk.now().UnixNano() {
			t.Fatalf("file keeps a future timestamp: %+v", ent)
		}
	}
}

func TestPriorityLegacyTplLeavesDiskAtStartup(t *testing.T) {
	e := newPrioEnv(t, defaultRules(), nil)
	e.feed(conn(1), conn(2))
	raw, err := os.ReadFile(e.state)
	if err != nil {
		t.Fatal(err)
	}
	legacy := bytes.Replace(raw, []byte(`"first":`), []byte(`"tpl":"password=hunter2","first":`), 1)
	if bytes.Equal(legacy, raw) {
		t.Fatal("fixture not rewritten")
	}
	if err := os.WriteFile(e.state, legacy, 0o644); err != nil {
		t.Fatal(err)
	}
	before, _, _ := loadState(e.state)
	e.reopen()
	if got := e.feed(); got != nil { // an idle source: no commit from Poll
		t.Fatalf("idle poll shipped %v", got)
	}
	disk, err := os.ReadFile(e.state)
	if err != nil || bytes.Contains(disk, []byte(`"tpl"`)) || bytes.Contains(disk, []byte("hunter2")) {
		t.Fatalf("legacy text still on disk: %s err %v", disk, err)
	}
	after, _, _ := loadState(e.state)
	if !reflect.DeepEqual(before.Sources, after.Sources) || !reflect.DeepEqual(before.Debounce, after.Debounce) {
		t.Fatalf("cursors or windows changed:\n%+v\n%+v", before, after)
	}
	if st := e.tl.Stats(); st.StateWrites == 0 || st.StateWriteErrors != 0 {
		t.Fatalf("stats %+v", st)
	}
	// No saved debounce section: no write at startup.
	e2 := newPrioEnv(t, defaultRules(), nil)
	if st := e2.tl.Stats(); st.StateWrites > 1 {
		t.Fatalf("wrote with nothing saved: %+v", st)
	}
}
