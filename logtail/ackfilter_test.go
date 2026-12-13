package logtail

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// classifyTestLine is the test policy: "avahi " is a program to drop, "ERR "
// and "DBG " set severity, and a "HH:MM text" line keys on its text so that
// repeats collapse across timestamps.
func classifyTestLine(_ string, line []byte) Info {
	switch {
	case strings.HasPrefix(string(line), "avahi "):
		return Info{Program: "avahi-daemon"}
	case strings.HasPrefix(string(line), "ERR "):
		return Info{Severity: SevErr}
	case strings.HasPrefix(string(line), "DBG "):
		return Info{Severity: SevDebug}
	}
	if len(line) > 6 {
		return Info{Key: line[6:]}
	}
	return Info{}
}

func itoaTest(i int) string {
	if i == 0 {
		return "0"
	}
	var b []byte
	for ; i > 0; i /= 10 {
		b = append([]byte{byte('0' + i%10)}, b...)
	}
	return string(b)
}

// fakeClock is the injected Config.Now: rate buckets refill only when a test
// advances it, so every assertion is independent of wall time.
type fakeClock struct{ t time.Time }

func (c *fakeClock) now() time.Time          { return c.t }
func (c *fakeClock) advance(d time.Duration) { c.t = c.t.Add(d) }

// A failed Ack must leave the batch outstanding: the next Poll redelivers the
// same batch without reading, and a retry after the fault clears commits it.
func TestAckFailureRedelivery(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root ignores directory permissions")
	}
	dir := t.TempDir()
	sub := filepath.Join(dir, "sub")
	if err := os.MkdirAll(sub, 0o700); err != nil {
		t.Fatal(err)
	}
	path, state := filepath.Join(dir, "syslog"), filepath.Join(sub, "state.json")
	appendTo(t, path, "seed\n")
	tl := newTailer(t, state, path, nil)
	if got := pollAck(t, tl); got != nil {
		t.Fatalf("seed poll returned %v", got)
	}

	appendTo(t, path, "a\n")
	b, err := tl.Poll()
	if err != nil || b == nil {
		t.Fatalf("poll: %v %v", b, err)
	}
	if err := os.Chmod(sub, 0o500); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(sub, 0o700) })
	if err := tl.Ack(b); err == nil {
		t.Fatal("ack into read-only state dir must fail")
	}
	before := tl.Stats().BytesRead
	again, err := tl.Poll()
	if err != nil {
		t.Fatal(err)
	}
	if again != b {
		t.Fatal("failed ack must redeliver the same batch")
	}
	if n := tl.Stats().BytesRead; n != before {
		t.Fatalf("redelivery read %d bytes", n-before)
	}
	if s := tl.Stats(); s.Redeliveries != 1 || s.StateWriteErrors != 1 {
		t.Fatalf("redeliveries=%d stateWriteErrors=%d, want 1/1", s.Redeliveries, s.StateWriteErrors)
	}

	if err := os.Chmod(sub, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := tl.Ack(b); err != nil {
		t.Fatal(err)
	}
	if got := pollAck(t, tl); got != nil {
		t.Fatalf("poll after commit returned %v", got)
	}
}

func TestAckStale(t *testing.T) {
	dir := t.TempDir()
	path, state := filepath.Join(dir, "syslog"), filepath.Join(dir, "state.json")
	appendTo(t, path, "seed\n")
	tl := newTailer(t, state, path, nil)
	if err := tl.Ack(nil); !errors.Is(err, ErrStaleBatch) {
		t.Fatalf("ack(nil) = %v, want ErrStaleBatch", err)
	}

	pollAck(t, tl)
	appendTo(t, path, "a\n")
	b, err := tl.Poll()
	if err != nil || b == nil {
		t.Fatalf("poll: %v %v", b, err)
	}
	if err := tl.Ack(b); err != nil {
		t.Fatal(err)
	}
	if err := tl.Ack(b); !errors.Is(err, ErrStaleBatch) {
		t.Fatalf("re-ack of committed batch = %v, want ErrStaleBatch", err)
	}
}

// Dropped lines are consumed: they advance the committed cursor, so a restart
// does not read them again.
func TestDroppedLinesAdvanceCursor(t *testing.T) {
	dir := t.TempDir()
	path, state := filepath.Join(dir, "syslog"), filepath.Join(dir, "state.json")
	mut := func(c *Config) {
		c.Classify = classifyTestLine
		c.DropPrograms = []string{"avahi-daemon"}
	}
	appendTo(t, path, "seed\n")
	tl := newTailer(t, state, path, mut)
	if got := pollAck(t, tl); got != nil {
		t.Fatalf("seed poll returned %v", got)
	}

	appendTo(t, path, "avahi x\navahi x\navahi x\n")
	if got := pollAck(t, tl); got != nil {
		t.Fatalf("all-dropped poll returned %v", got)
	}
	if s := tl.Stats(); s.DroppedProgram != 3 || s.DroppedByProgram["avahi-daemon"] != 3 {
		t.Fatalf("dropped=%d byProgram=%d, want 3/3", s.DroppedProgram, s.DroppedByProgram["avahi-daemon"])
	}
	_ = tl.Close()

	tl2 := newTailer(t, state, path, mut)
	if got := pollAck(t, tl2); got != nil {
		t.Fatalf("restart re-delivered dropped lines: %v", got)
	}
	if n := tl2.Stats().BytesRead; n != 0 {
		t.Fatalf("restart read %d bytes of dropped lines, want 0", n)
	}
}

// The severity floor drops low-severity lines from ordinary sources but never
// from a Security source.
func TestSeverityFloorSecurityBypass(t *testing.T) {
	dir := t.TempDir()
	path, authPath := filepath.Join(dir, "syslog"), filepath.Join(dir, "auth.log")
	appendTo(t, path, "seed\n")
	appendTo(t, authPath, "seed\n")
	tl, err := New(Config{
		StatePath: filepath.Join(dir, "state.json"),
		Sources: []SourceConfig{
			{Name: "syslog", Path: path},
			{Name: "auth", Path: authPath, Security: true},
		},
		Classify:    classifyTestLine,
		MinSeverity: SevWarning,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = tl.Close() })
	if b, err := tl.Poll(); err != nil || b != nil {
		t.Fatalf("seed poll: %v %v", b, err)
	}

	appendTo(t, path, "DBG a\nERR b\n")
	appendTo(t, authPath, "DBG c\n")
	b, err := tl.Poll()
	if err != nil || b == nil {
		t.Fatalf("poll: %v %v", b, err)
	}
	bySrc := map[string][]string{}
	for _, l := range b.Lines {
		bySrc[l.Source] = append(bySrc[l.Source], string(l.Text))
	}
	if len(bySrc) != 2 || !equal(bySrc["syslog"], []string{"ERR b"}) || !equal(bySrc["auth"], []string{"DBG c"}) {
		t.Fatalf("delivered %v, want syslog [ERR b] and auth [DBG c]", bySrc)
	}
	if err := tl.Ack(b); err != nil {
		t.Fatal(err)
	}
	if n := tl.Stats().DroppedSeverity; n != 1 {
		t.Fatalf("DroppedSeverity=%d, want 1", n)
	}
}

func TestRepeatCollapse(t *testing.T) {
	dir := t.TempDir()
	path, state := filepath.Join(dir, "syslog"), filepath.Join(dir, "state.json")
	mut := func(c *Config) {
		c.CollapseRepeats = true
		c.Classify = classifyTestLine
	}
	appendTo(t, path, "seed\n")
	tl := newTailer(t, state, path, mut)
	if got := pollAck(t, tl); got != nil {
		t.Fatalf("seed poll returned %v", got)
	}

	appendTo(t, path, "10:01 x\n10:02 x\n10:03 x\n10:04 y\n")
	b, err := tl.Poll()
	if err != nil || b == nil {
		t.Fatalf("poll: %v %v", b, err)
	}
	if got := texts(b); !equal(got, []string{"10:01 x", "10:04 y"}) {
		t.Fatalf("got %v", got)
	}
	if b.Lines[0].Repeat != 3 || b.Lines[1].Repeat != 1 {
		t.Fatalf("repeats %d/%d, want 3/1", b.Lines[0].Repeat, b.Lines[1].Repeat)
	}
	if n := tl.Stats().Collapsed; n != 2 {
		t.Fatalf("Collapsed=%d, want 2", n)
	}
	if err := tl.Ack(b); err != nil {
		t.Fatal(err)
	}
}

// A flood past the node rate cap is dropped and counted, and the dropped lines
// are consumed rather than replayed after a restart.
func TestRateCapFlood(t *testing.T) {
	dir := t.TempDir()
	path, state := filepath.Join(dir, "syslog"), filepath.Join(dir, "state.json")
	now := time.Unix(1_700_000_000, 0)
	mut := func(c *Config) {
		c.RatePerSec = 10
		c.RateBurst = 10
		c.Now = func() time.Time { return now }
	}
	appendTo(t, path, "seed\n")
	tl := newTailer(t, state, path, mut)
	if got := pollAck(t, tl); got != nil {
		t.Fatalf("seed poll returned %v", got)
	}

	var sb strings.Builder
	for i := range 1000 {
		sb.WriteString(itoaTest(i))
		sb.WriteByte('\n')
	}
	appendTo(t, path, sb.String())
	b, err := tl.Poll()
	if err != nil || b == nil {
		t.Fatalf("poll: %v %v", b, err)
	}
	if len(b.Lines) != 10 {
		t.Fatalf("delivered %d lines, want exactly 10", len(b.Lines))
	}
	s := tl.Stats()
	if s.DroppedRate != 990 || s.DroppedByReason[ReasonRate] != 990 || s.DroppedBySource["syslog"] != 990 {
		t.Fatalf("DroppedRate=%d byReason=%d bySource=%d, want 990 each", s.DroppedRate, s.DroppedByReason[ReasonRate], s.DroppedBySource["syslog"])
	}
	if err := tl.Ack(b); err != nil {
		t.Fatal(err)
	}
	_ = tl.Close()

	tl2 := newTailer(t, state, path, mut)
	if got := pollAck(t, tl2); got != nil {
		t.Fatalf("restart re-delivered flooded lines: %v", got)
	}
	if n := tl2.Stats().BytesRead; n != 0 {
		t.Fatalf("restart read %d bytes of flooded lines, want 0", n)
	}
}

// Security sources draw on their own bucket (default 4x the ordinary rate), so a
// flood on ordinary sources cannot starve security lines and vice versa.
func TestSecurityBucketSeparate(t *testing.T) {
	dir := t.TempDir()
	path, authPath := filepath.Join(dir, "syslog"), filepath.Join(dir, "auth.log")
	clk := &fakeClock{t: time.Unix(1_700_000_000, 0)}
	appendTo(t, path, "seed\n")
	appendTo(t, authPath, "seed\n")
	tl, err := New(Config{
		StatePath: filepath.Join(dir, "state.json"),
		Sources: []SourceConfig{
			{Name: "syslog", Path: path},
			{Name: "auth", Path: authPath, Security: true},
		},
		RatePerSec:   10,
		RateBurst:    10,
		PollInterval: time.Second,
		Now:          clk.now,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = tl.Close() })
	if b, err := tl.Poll(); err != nil || b != nil {
		t.Fatalf("seed poll: %v %v", b, err)
	}

	var sys, aud strings.Builder
	for i := range 100 {
		sys.WriteString("s" + itoaTest(i) + "\n")
		aud.WriteString("a" + itoaTest(i) + "\n")
	}
	appendTo(t, path, sys.String())
	appendTo(t, authPath, aud.String())
	b, err := tl.Poll()
	if err != nil || b == nil {
		t.Fatalf("poll: %v %v", b, err)
	}
	counts := map[string]int{}
	for _, l := range b.Lines {
		counts[l.Source]++
	}
	// Security bucket: 4 x 10 = 40/s, burst 1.5 x 40 x 1s = 60 (explicit RateBurst
	// 10 for the normal bucket stays 10).
	if counts["syslog"] != 10 || counts["auth"] != 60 {
		t.Fatalf("delivered syslog=%d auth=%d, want 10/60", counts["syslog"], counts["auth"])
	}
	s := tl.Stats()
	if s.DroppedRate != 90 || s.DroppedRateSecurity != 40 {
		t.Fatalf("DroppedRate=%d DroppedRateSecurity=%d, want 90/40", s.DroppedRate, s.DroppedRateSecurity)
	}
	if s.DroppedBySource["syslog"] != 90 || s.DroppedBySource["auth"] != 40 {
		t.Fatalf("DroppedBySource=%v, want syslog 90 auth 40", s.DroppedBySource)
	}
	if s.DroppedByReason[ReasonRate] != 90 || s.DroppedByReason[ReasonRateSecurity] != 40 {
		t.Fatalf("DroppedByReason=%v, want rate 90 rate_security 40", s.DroppedByReason)
	}
	if err := tl.Ack(b); err != nil {
		t.Fatal(err)
	}
}

// Buckets refill by elapsed time x rate, capped at burst: 10s at 50/s refills
// exactly 500 tokens, not one more or less.
func TestRateRefillsByElapsedTime(t *testing.T) {
	dir := t.TempDir()
	path, state := filepath.Join(dir, "syslog"), filepath.Join(dir, "state.json")
	clk := &fakeClock{t: time.Unix(1_700_000_000, 0)}
	mut := func(c *Config) {
		c.RatePerSec = 50
		c.PollInterval = 10 * time.Second
		c.Now = clk.now
	}
	appendTo(t, path, "seed\n")
	tl := newTailer(t, state, path, mut)
	if got := pollAck(t, tl); got != nil {
		t.Fatalf("seed poll returned %v", got)
	}

	var sb strings.Builder
	for i := range 1000 {
		sb.WriteString("a" + itoaTest(i) + "\n")
	}
	appendTo(t, path, sb.String())
	b, err := tl.Poll()
	// Default burst is 1.5 x rate x PollInterval = 750.
	if err != nil || b == nil || len(b.Lines) != 750 {
		t.Fatalf("cycle 1 poll: %v %v, want exactly 750 lines", b, err)
	}
	if err := tl.Ack(b); err != nil {
		t.Fatal(err)
	}

	clk.advance(10 * time.Second)
	sb.Reset()
	for i := range 1000 {
		sb.WriteString("b" + itoaTest(i) + "\n")
	}
	appendTo(t, path, sb.String())
	b, err = tl.Poll()
	if err != nil || b == nil || len(b.Lines) != 500 {
		t.Fatalf("cycle 2 poll: %v %v, want exactly 500 lines after 10s refill", b, err)
	}
	if err := tl.Ack(b); err != nil {
		t.Fatal(err)
	}
}

func TestRateConfigNeedsBurstOrInterval(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "syslog")
	appendTo(t, path, "seed\n")
	src := []SourceConfig{{Name: "syslog", Path: path}}
	if _, err := New(Config{StatePath: filepath.Join(dir, "state.json"), Sources: src, RatePerSec: 10}); err == nil {
		t.Fatal("RatePerSec without RateBurst or PollInterval must fail")
	}
	tl, err := New(Config{StatePath: filepath.Join(dir, "state2.json"), Sources: src, RatePerSec: 10, PollInterval: time.Second})
	if err != nil {
		t.Fatalf("RatePerSec with PollInterval must succeed: %v", err)
	}
	t.Cleanup(func() { _ = tl.Close() })
}

// Stats must return copies of its maps: a caller mutating the result must not
// change what a later Stats call reports.
func TestStatsMapsAreCopies(t *testing.T) {
	dir := t.TempDir()
	path, state := filepath.Join(dir, "syslog"), filepath.Join(dir, "state.json")
	clk := &fakeClock{t: time.Unix(1_700_000_000, 0)}
	mut := func(c *Config) {
		c.RatePerSec = 10
		c.RateBurst = 10
		c.Now = clk.now
	}
	appendTo(t, path, "seed\n")
	tl := newTailer(t, state, path, mut)
	if got := pollAck(t, tl); got != nil {
		t.Fatalf("seed poll returned %v", got)
	}
	var sb strings.Builder
	for i := range 100 {
		sb.WriteString("a" + itoaTest(i) + "\n")
	}
	appendTo(t, path, sb.String())
	b, err := tl.Poll()
	if err != nil || b == nil {
		t.Fatalf("poll: %v %v", b, err)
	}
	if err := tl.Ack(b); err != nil {
		t.Fatal(err)
	}

	first := tl.Stats()
	want, wantReason := first.DroppedBySource["syslog"], first.DroppedByReason[ReasonRate]
	first.DroppedBySource["syslog"] = 9999
	first.DroppedByReason[ReasonRate] = 9999
	second := tl.Stats()
	if second.DroppedBySource["syslog"] != want || second.DroppedByReason[ReasonRate] != wantReason {
		t.Fatalf("caller mutation leaked into Stats: bySource=%d byReason=%d, want %d/%d",
			second.DroppedBySource["syslog"], second.DroppedByReason[ReasonRate], want, wantReason)
	}
}

func TestNewValidation(t *testing.T) {
	dir := t.TempDir()
	state := filepath.Join(dir, "state.json")
	one := SourceConfig{Name: "syslog", Path: filepath.Join(dir, "syslog")}
	if _, err := New(Config{Sources: []SourceConfig{one}}); err == nil {
		t.Fatal("empty StatePath must fail")
	}
	if _, err := New(Config{StatePath: state}); err == nil {
		t.Fatal("zero sources must fail")
	}
	dup := []SourceConfig{one, {Name: "syslog", Path: filepath.Join(dir, "other")}}
	if _, err := New(Config{StatePath: state, Sources: dup}); err == nil {
		t.Fatal("duplicate source names must fail")
	}
}
