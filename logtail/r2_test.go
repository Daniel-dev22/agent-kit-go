package logtail

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// sustainedLines returns n lines "<prefix>NNNN\n" in one string, so a test can
// append a whole burst with a single write.
func sustainedLines(prefix string, n int) string {
	var sb strings.Builder
	for i := range n {
		fmt.Fprintf(&sb, "%s%04d\n", prefix, i)
	}
	return sb.String()
}

// A security-only configuration (RatePerSec 0) must still deliver: each bucket
// is built from its own rate, so auth.log is admitted under RateSecurityPerSec.
func TestSecurityOnlyBucketDelivers(t *testing.T) {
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
		RateSecurityPerSec: 200,
		PollInterval:       10 * time.Second,
		Now:                clk.now,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = tl.Close() })
	if got := pollAck(t, tl); got != nil {
		t.Fatalf("first-ever run must seek to END, got %v", got)
	}

	appendTo(t, authPath, "a1\na2\na3\na4\na5\n")
	b, err := tl.Poll()
	if err != nil || b == nil {
		t.Fatalf("poll: %v %v", b, err)
	}
	if len(b.Lines) != 5 {
		t.Fatalf("delivered %d lines, want 5", len(b.Lines))
	}
	for _, l := range b.Lines {
		if l.Source != "auth" {
			t.Fatalf("delivered source %q, want auth", l.Source)
		}
	}
	if s := tl.Stats(); s.DroppedRateSecurity != 0 {
		t.Fatalf("DroppedRateSecurity=%d, want 0", s.DroppedRateSecurity)
	}
	if err := tl.Ack(b); err != nil {
		t.Fatal(err)
	}
}

// A rotated file that gets no data within RotateGrace is closed and counted.
func TestGraceTimeoutIsCounted(t *testing.T) {
	dir := t.TempDir()
	path, state := filepath.Join(dir, "syslog"), filepath.Join(dir, "state.json")
	clk := &fakeClock{t: time.Unix(1_700_000_000, 0)}
	tl := seedTailer(t, path, state, func(c *Config) { c.Now = clk.now })

	if err := os.Rename(path, path+".1"); err != nil {
		t.Fatal(err)
	}
	if got := pollAck(t, tl); got != nil {
		t.Fatalf("poll during grace: got %v, want nil", got)
	}
	clk.advance(31 * time.Second)
	if got := pollAck(t, tl); got != nil {
		t.Fatalf("poll after grace: got %v, want nil", got)
	}
	if s := tl.Stats(); s.GraceTimeouts != 1 {
		t.Fatalf("GraceTimeouts=%d, want 1", s.GraceTimeouts)
	}
}

// A new file that starts growing inside RotateGrace is not a grace timeout.
func TestGraceNoTimeoutWhenNewFileGrows(t *testing.T) {
	dir := t.TempDir()
	path, state := filepath.Join(dir, "syslog"), filepath.Join(dir, "state.json")
	clk := &fakeClock{t: time.Unix(1_700_000_000, 0)}
	tl := seedTailer(t, path, state, func(c *Config) { c.Now = clk.now })

	if err := os.Rename(path, path+".1"); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte("n\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if got := pollAck(t, tl); !equal(got, []string{"n"}) {
		t.Fatalf("got %v, want [n]", got)
	}
	if s := tl.Stats(); s.GraceTimeouts != 0 {
		t.Fatalf("GraceTimeouts=%d, want 0", s.GraceTimeouts)
	}
}

// A late poll keeps the sustained rate: the first poll admits the 1.5x burst
// (50/s x 10s interval), and after 10.5s of refill exactly 525 tokens remain.
func TestLatePollKeepsSustainedRate(t *testing.T) {
	dir := t.TempDir()
	path, state := filepath.Join(dir, "syslog"), filepath.Join(dir, "state.json")
	clk := &fakeClock{t: time.Unix(1_700_000_000, 0)}
	tl := seedTailer(t, path, state, func(c *Config) {
		c.RatePerSec = 50
		c.PollInterval = 10 * time.Second
		c.Now = clk.now
	})

	appendTo(t, path, sustainedLines("l", 1000))
	if got := pollAck(t, tl); len(got) != 750 {
		t.Fatalf("first poll delivered %d lines, want 750", len(got))
	}

	clk.advance(10500 * time.Millisecond)
	appendTo(t, path, sustainedLines("m", 1000))
	if got := pollAck(t, tl); len(got) != 525 {
		t.Fatalf("late poll delivered %d lines, want 525", len(got))
	}
}

// Two non-security sources share one bucket, consumed in config order: syslog
// drains the 5 tokens, so syslog loses 5 and kern loses all 10. The per-source,
// per-reason counter must attribute each drop to its source.
func TestDroppedBySourceReasonSharedBucket(t *testing.T) {
	dir := t.TempDir()
	path, kernPath := filepath.Join(dir, "syslog"), filepath.Join(dir, "kern.log")
	clk := &fakeClock{t: time.Unix(1_700_000_000, 0)}
	appendTo(t, path, "seed\n")
	appendTo(t, kernPath, "seed\n")
	tl, err := New(Config{
		StatePath: filepath.Join(dir, "state.json"),
		Sources: []SourceConfig{
			{Name: "syslog", Path: path},
			{Name: "kern", Path: kernPath},
		},
		RatePerSec: 5,
		RateBurst:  5,
		Now:        clk.now,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = tl.Close() })
	if got := pollAck(t, tl); got != nil {
		t.Fatalf("first-ever run must seek to END, got %v", got)
	}

	appendTo(t, path, sustainedLines("s", 10))
	appendTo(t, kernPath, sustainedLines("k", 10))
	b, err := tl.Poll()
	if err != nil {
		t.Fatal(err)
	}
	if b != nil {
		if err := tl.Ack(b); err != nil {
			t.Fatal(err)
		}
	}
	s := tl.Stats()
	if s.DroppedBySourceReason["syslog:rate"] != 5 || s.DroppedBySourceReason["kern:rate"] != 10 {
		t.Fatalf("DroppedBySourceReason=%v, want syslog:rate 5 kern:rate 10", s.DroppedBySourceReason)
	}
	if s.DroppedByReason[ReasonRate] != 15 {
		t.Fatalf("DroppedByReason[rate]=%d, want 15", s.DroppedByReason[ReasonRate])
	}
}
