package logtail

import (
	"path/filepath"
	"testing"
)

// pollBySource seeds each source, appends the same two lines to every one, polls once and returns the delivered
// texts per source plus the DroppedSeverity counter.
func pollBySource(t *testing.T, tailerFloor Severity, srcs []SourceConfig) (map[string][]string, uint64) {
	t.Helper()
	dir := t.TempDir()
	for i := range srcs {
		srcs[i].Path = filepath.Join(dir, srcs[i].Name)
		appendTo(t, srcs[i].Path, "seed\n")
	}
	tl, err := New(Config{
		StatePath: filepath.Join(dir, "state.json"), Sources: srcs,
		Classify: classifyTestLine, MinSeverity: tailerFloor,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = tl.Close() })
	if b, err := tl.Poll(); err != nil || b != nil {
		t.Fatalf("seed poll: %v %v", b, err)
	}
	for _, s := range srcs {
		appendTo(t, s.Path, "DBG a\nERR b\n")
	}
	b, err := tl.Poll()
	if err != nil || b == nil {
		t.Fatalf("poll: %v %v", b, err)
	}
	got := map[string][]string{}
	for _, l := range b.Lines {
		got[l.Source] = append(got[l.Source], string(l.Text))
	}
	if err := tl.Ack(b); err != nil {
		t.Fatal(err)
	}
	return got, tl.Stats().DroppedSeverity
}

// Zero SourceConfig.MinSeverity keeps the tailer-wide floor, whatever the other sources set.
func TestSourceMinSeverityZeroKeepsTailerFloor(t *testing.T) {
	got, dropped := pollBySource(t, SevWarning, []SourceConfig{{Name: "plain"}})
	if !equal(got["plain"], []string{"ERR b"}) || dropped != 1 {
		t.Fatalf("got %v dropped=%d, want [ERR b] and 1", got, dropped)
	}
}

// A source floor BELOW the tailer floor admits lines only that source would otherwise lose; a sibling is unaffected.
func TestSourceMinSeverityLowersFloorForThatSourceOnly(t *testing.T) {
	got, dropped := pollBySource(t, SevWarning, []SourceConfig{
		{Name: "rulebook", MinSeverity: SevDebug},
		{Name: "syslog"},
	})
	if !equal(got["rulebook"], []string{"DBG a", "ERR b"}) || !equal(got["syslog"], []string{"ERR b"}) || dropped != 1 {
		t.Fatalf("got %v dropped=%d, want rulebook both, syslog [ERR b], 1 dropped", got, dropped)
	}
}

// A source floor ABOVE the tailer floor drops more for that source: the override is a replacement, not a minimum.
func TestSourceMinSeverityRaisesFloor(t *testing.T) {
	got, dropped := pollBySource(t, SevDebug, []SourceConfig{
		{Name: "quiet", MinSeverity: SevErr},
		{Name: "loud"},
	})
	if !equal(got["quiet"], []string{"ERR b"}) || !equal(got["loud"], []string{"DBG a", "ERR b"}) || dropped != 1 {
		t.Fatalf("got %v dropped=%d, want quiet [ERR b], loud both, 1 dropped", got, dropped)
	}
}

// A Security source is never floored, even when it carries a MinSeverity.
func TestSourceMinSeveritySecurityStillBypasses(t *testing.T) {
	got, dropped := pollBySource(t, SevWarning, []SourceConfig{{Name: "auth", Security: true, MinSeverity: SevErr}})
	if !equal(got["auth"], []string{"DBG a", "ERR b"}) || dropped != 0 {
		t.Fatalf("got %v dropped=%d, want both lines and 0 dropped", got, dropped)
	}
}
