package logtail

import (
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// floorTestLine is the BypassFloor policy: the line prefix names the case.
func floorTestLine(_ string, line []byte) Info {
	s := string(line)
	switch {
	case strings.HasPrefix(s, "plain "):
		return Info{Severity: SevInfo}
	case strings.HasPrefix(s, "info "):
		return Info{Severity: SevInfo, BypassFloor: true}
	case strings.HasPrefix(s, "err "):
		return Info{Severity: SevErr, BypassFloor: true}
	case strings.HasPrefix(s, "avahi "):
		return Info{Program: "avahi-daemon", Severity: SevInfo, BypassFloor: true}
	}
	return Info{}
}

// floorTailer builds a tailer with a Warning floor, one ordinary source and one
// Security source, and consumes the first-run seed so the next Poll sees only
// lines appended by the test. mut adjusts the Config before New.
func floorTailer(t *testing.T, mut func(*Config)) (*Tailer, string, string) {
	t.Helper()
	dir := t.TempDir()
	path, authPath := filepath.Join(dir, "syslog"), filepath.Join(dir, "auth.log")
	appendTo(t, path, "seed\n")
	appendTo(t, authPath, "seed\n")
	cfg := Config{
		StatePath: filepath.Join(dir, "state.json"),
		Sources: []SourceConfig{
			{Name: "syslog", Path: path},
			{Name: "auth", Path: authPath, Security: true},
		},
		Classify:    floorTestLine,
		MinSeverity: SevWarning,
	}
	if mut != nil {
		mut(&cfg)
	}
	tl, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = tl.Close() })
	if b, err := tl.Poll(); err != nil || b != nil {
		t.Fatalf("seed poll: %v %v", b, err)
	}
	return tl, path, authPath
}

// floorPoll appends body to path and returns the next batch, nil if none. The
// batch is not acked: the test ends with it in hand.
func floorPoll(t *testing.T, tl *Tailer, path, body string) *Batch {
	t.Helper()
	appendTo(t, path, body)
	b, err := tl.Poll()
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestBypassFloorKeepsBelowFloorLine(t *testing.T) {
	tl, path, _ := floorTailer(t, nil)
	b := floorPoll(t, tl, path, "info a\n")
	if got := texts(b); !equal(got, []string{"info a"}) {
		t.Fatalf("delivered %v, want [info a]", got)
	}
	if s := tl.Stats(); s.BypassedFloor != 1 || s.DroppedSeverity != 0 {
		t.Fatalf("BypassedFloor=%d DroppedSeverity=%d, want 1/0", s.BypassedFloor, s.DroppedSeverity)
	}
}

// Negative control: the same severity without BypassFloor is dropped, which
// proves the floor is real in this fixture.
func TestBelowFloorWithoutBypassDropped(t *testing.T) {
	tl, path, _ := floorTailer(t, nil)
	if b := floorPoll(t, tl, path, "plain a\n"); b != nil {
		t.Fatalf("delivered %v, want nothing", texts(b))
	}
	if s := tl.Stats(); s.DroppedSeverity != 1 || s.BypassedFloor != 0 {
		t.Fatalf("DroppedSeverity=%d BypassedFloor=%d, want 1/0", s.DroppedSeverity, s.BypassedFloor)
	}
}

// A line at the floor is not below it, so BypassFloor does not count it.
func TestBypassFloorAtOrAboveNotCounted(t *testing.T) {
	tl, path, _ := floorTailer(t, nil)
	b := floorPoll(t, tl, path, "err a\n")
	if got := texts(b); !equal(got, []string{"err a"}) {
		t.Fatalf("delivered %v, want [err a]", got)
	}
	if s := tl.Stats(); s.BypassedFloor != 0 || s.DroppedSeverity != 0 {
		t.Fatalf("BypassedFloor=%d DroppedSeverity=%d, want 0/0", s.BypassedFloor, s.DroppedSeverity)
	}
}

// BypassFloor never overrides the program drop list.
func TestBypassFloorKeepsProgramDrop(t *testing.T) {
	tl, path, _ := floorTailer(t, func(c *Config) {
		c.DropPrograms = []string{"avahi-daemon"}
	})
	if b := floorPoll(t, tl, path, "avahi a\n"); b != nil {
		t.Fatalf("delivered %v, want nothing", texts(b))
	}
	if s := tl.Stats(); s.DroppedProgram != 1 || s.BypassedFloor != 0 {
		t.Fatalf("DroppedProgram=%d BypassedFloor=%d, want 1/0", s.DroppedProgram, s.BypassedFloor)
	}
}

// BypassFloor never overrides the rate cap: 100 bypassed lines against a burst
// of 10 at a fixed clock deliver 10 and drop 90 as rate.
func TestBypassFloorKeepsRateCap(t *testing.T) {
	now := time.Unix(1_700_000_000, 0)
	tl, path, _ := floorTailer(t, func(c *Config) {
		c.RatePerSec = 10
		c.RateBurst = 10
		c.Now = func() time.Time { return now }
	})
	var sb strings.Builder
	for i := range 100 {
		sb.WriteString("info " + itoaTest(i) + "\n")
	}
	b := floorPoll(t, tl, path, sb.String())
	if b == nil || len(b.Lines) != 10 {
		t.Fatalf("delivered %d lines, want exactly 10", len(b.Lines))
	}
	if s := tl.Stats(); s.DroppedRate != 90 || s.DroppedByReason[ReasonRate] != 90 {
		t.Fatalf("DroppedRate=%d byReason=%d, want 90/90", s.DroppedRate, s.DroppedByReason[ReasonRate])
	}
}

// A Security source has no floor, so BypassFloor changes nothing there.
func TestBypassFloorSecurityUnchanged(t *testing.T) {
	tl, _, authPath := floorTailer(t, nil)
	b := floorPoll(t, tl, authPath, "info c\n")
	if got := texts(b); !equal(got, []string{"info c"}) {
		t.Fatalf("delivered %v, want [info c]", got)
	}
	if s := tl.Stats(); s.BypassedFloor != 0 || s.DroppedSeverity != 0 {
		t.Fatalf("BypassedFloor=%d DroppedSeverity=%d, want 0/0", s.BypassedFloor, s.DroppedSeverity)
	}
}

// Repeat collapse still applies to bypassed lines: two identical bypassed lines
// become one Line with Repeat 2. Only the emitted line counts as bypassed; the
// collapsed repeat is counted by Collapsed.
func TestBypassFloorRepeatCollapse(t *testing.T) {
	tl, path, _ := floorTailer(t, func(c *Config) {
		c.CollapseRepeats = true
	})
	b := floorPoll(t, tl, path, "info r\ninfo r\n")
	if b == nil || len(b.Lines) != 1 {
		t.Fatalf("batch %v, want one collapsed line", texts(b))
	}
	if b.Lines[0].Repeat != 2 {
		t.Fatalf("repeat %d, want 2", b.Lines[0].Repeat)
	}
	if s := tl.Stats(); s.Collapsed != 1 || s.BypassedFloor != 1 {
		t.Fatalf("Collapsed=%d BypassedFloor=%d, want 1/1", s.Collapsed, s.BypassedFloor)
	}
}

// BypassedFloor is counted where the line is emitted, not where it is admitted.
func TestBypassFloorCountedWhereEmitted(t *testing.T) {
	now := time.Unix(1_700_000_000, 0)
	rateCap := func(c *Config) {
		c.RatePerSec = 10
		c.RateBurst = 10
		c.Now = func() time.Time { return now }
	}
	// Ten admitted error lines drain the burst, so the bypass line after them is
	// rate-capped.
	var capped strings.Builder
	for i := range 10 {
		capped.WriteString("err " + itoaTest(i) + "\n")
	}
	capped.WriteString("info over\n")
	cases := []struct {
		name          string
		mut           func(*Config)
		body          string
		wantDelivered int
		wantEmitted   uint64
		wantBypassed  uint64
		wantCollapsed uint64
		wantRate      uint64
	}{
		{
			name:          "emitted bypass line",
			body:          "info a\n",
			wantDelivered: 1,
			wantEmitted:   1,
			wantBypassed:  1,
		},
		{
			name:          "rate-capped bypass line",
			mut:           rateCap,
			body:          capped.String(),
			wantDelivered: 10,
			wantEmitted:   10,
			wantRate:      1,
		},
		{
			name: "bypass repeat collapsed",
			mut: func(c *Config) {
				c.CollapseRepeats = true
			},
			body:          "info r\ninfo r\n",
			wantDelivered: 1,
			wantEmitted:   1,
			wantBypassed:  1,
			wantCollapsed: 1,
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			tl, path, _ := floorTailer(t, c.mut)
			b := floorPoll(t, tl, path, c.body)
			got := 0
			if b != nil {
				got = len(b.Lines)
			}
			if got != c.wantDelivered {
				t.Fatalf("delivered %d lines, want %d", got, c.wantDelivered)
			}
			s := tl.Stats()
			if s.LinesEmitted != c.wantEmitted || s.BypassedFloor != c.wantBypassed ||
				s.Collapsed != c.wantCollapsed || s.DroppedRate != c.wantRate {
				t.Fatalf("LinesEmitted=%d BypassedFloor=%d Collapsed=%d DroppedRate=%d, want %d/%d/%d/%d",
					s.LinesEmitted, s.BypassedFloor, s.Collapsed, s.DroppedRate,
					c.wantEmitted, c.wantBypassed, c.wantCollapsed, c.wantRate)
			}
		})
	}
}

// The zero Info keeps BypassFloor off, so an existing Classifier that never sets
// it is unaffected.
func TestBypassFloorZeroValueOff(t *testing.T) {
	if (Info{}).BypassFloor {
		t.Fatal("zero Info must not bypass the floor")
	}
}
