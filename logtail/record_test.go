package logtail

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"
)

// Multi-line record framing tests (record.go). They drive the Tailer the way restart_test.go and rotation_test.go do, with a
// fake clock so the RecordIdle flush is deterministic.

const (
	recHeader = "2026-12-24 10:00:00 ERROR boom\n"
	recTB     = "Traceback (most recent call last):\n"
	recFrame  = "  File \"a.py\", line 1, in <module>\n    x()\n"
	recExc    = "ValueError: x\n"
	recNext   = "2026-12-24 10:00:01 INFO next\n"
)

var recTime = time.Date(2026, 12, 24, 10, 0, 0, 0, time.UTC)

// recClock is the fake Config.Now clock; it only moves when a test advances it.
type recClock struct{ now time.Time }

func (c *recClock) Now() time.Time { return c.now }

// isRecordStart is the start matcher: a line that begins with 4 digits and '-' (e.g. 2026-12-24 ...).
func isRecordStart(line []byte) bool {
	if len(line) < 5 || line[4] != '-' {
		return false
	}
	for _, c := range line[:4] {
		if c < '0' || c > '9' {
			return false
		}
	}
	return true
}

// recTailer is newTailer for a framed source on the fake clock with RecordIdle 2 s.
func recTailer(t *testing.T, state, path string, clk *recClock, mut func(*Config)) *Tailer {
	t.Helper()
	return newTailer(t, state, path, func(c *Config) {
		c.Sources[0].RecordStart = isRecordStart
		c.Now = clk.Now
		c.RecordIdle = 2 * time.Second
		if mut != nil {
			mut(c)
		}
	})
}

// recSeed is seedTailer for a framed source: the first-ever poll seeks to END.
func recSeed(t *testing.T, path, state string, clk *recClock, mut func(*Config)) *Tailer {
	t.Helper()
	appendTo(t, path, "seed\n")
	tl := recTailer(t, state, path, clk, mut)
	if got := pollAck(t, tl); got != nil {
		t.Fatalf("first-ever run must seek to END, got %v", got)
	}
	return tl
}

// recLines polls once, copies each record out of the read buffer and acks the batch.
func recLines(t *testing.T, tl *Tailer) []Line {
	t.Helper()
	b, err := tl.Poll()
	if err != nil {
		t.Fatal(err)
	}
	if b == nil {
		return nil
	}
	out := make([]Line, len(b.Lines))
	for i, l := range b.Lines {
		l.Text = append([]byte(nil), l.Text...)
		out[i] = l
	}
	if err := tl.Ack(b); err != nil {
		t.Fatal(err)
	}
	return out
}

func recStrings(lines []Line) []string {
	out := make([]string, len(lines))
	for i, l := range lines {
		out[i] = string(l.Text)
	}
	return out
}

func recPath(t *testing.T) (string, string) {
	t.Helper()
	dir := t.TempDir()
	return filepath.Join(dir, "syslog"), filepath.Join(dir, "state.json")
}

func TestRecordJoinTraceback(t *testing.T) {
	path, state := recPath(t)
	clk := &recClock{now: recTime}
	tl := recSeed(t, path, state, clk, nil)

	appendTo(t, path, recHeader+recTB+recFrame+recExc+recNext)
	got := recLines(t, tl)
	if len(got) != 1 {
		t.Fatalf("got %d lines %q, want exactly one record", len(got), recStrings(got))
	}
	want := strings.TrimSuffix(recHeader+recTB+recFrame+recExc, "\n")
	if string(got[0].Text) != want {
		t.Fatalf("record text %q, want %q", got[0].Text, want)
	}
	if n := tl.Stats().RecordContinuations; n != 4 {
		t.Fatalf("RecordContinuations=%d, want 4 (Traceback, two frame lines, ValueError)", n)
	}
}

func TestRecordJoinAcrossReadBoundary(t *testing.T) {
	path, state := recPath(t)
	clk := &recClock{now: recTime}
	tl := recSeed(t, path, state, clk, nil)

	st, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	hdrOff := st.Size() // the header is the first byte appended after the seed
	sys := st.Sys().(*syscall.Stat_t)

	// Split mid-line, then at a line boundary, then mid-way into the next record's start.
	appendTo(t, path, recHeader+recTB[:10])
	if got := recLines(t, tl); got != nil {
		t.Fatalf("open record must not emit mid-line, got %q", recStrings(got))
	}
	appendTo(t, path, recTB[10:]+recFrame)
	if got := recLines(t, tl); got != nil {
		t.Fatalf("open record must not emit at a line boundary, got %q", recStrings(got))
	}
	appendTo(t, path, recExc+recNext)
	got := recLines(t, tl)
	if len(got) != 1 {
		t.Fatalf("got %d lines %q, want one record", len(got), recStrings(got))
	}
	want := strings.TrimSuffix(recHeader+recTB+recFrame+recExc, "\n")
	if string(got[0].Text) != want {
		t.Fatalf("split record text %q, want the one-shot text %q", got[0].Text, want)
	}
	if got[0].Offset != hdrOff {
		t.Fatalf("Offset=%d, want the header offset %d", got[0].Offset, hdrOff)
	}
	// The ID is file identity + header offset: the one-shot case from the same file yields the same ID.
	dev, ino := uint64(sys.Dev), uint64(sys.Ino)
	if got[0].Dev != dev || got[0].Inode != ino {
		t.Fatalf("Dev/Inode=%x/%x, want %x/%x", got[0].Dev, got[0].Inode, dev, ino)
	}
	if prefix := fmt.Sprintf("%x-%x-%x", dev, ino, hdrOff); !strings.HasPrefix(got[0].ID(), prefix) {
		t.Fatalf("ID %q does not start with %q", got[0].ID(), prefix)
	}
}

func TestRecordTornFinalLine(t *testing.T) {
	path, state := recPath(t)
	clk := &recClock{now: recTime}
	tl := recSeed(t, path, state, clk, nil)

	// "one" is closed only by a COMPLETE next start line, so the torn "tw" holds it back.
	appendTo(t, path, "2026-12-24 INFO one\n2026-12-24 INFO tw")
	if got := recLines(t, tl); got != nil {
		t.Fatalf("torn start line must not close a record, got %q", recStrings(got))
	}
	appendTo(t, path, "o\n")
	if got := recStrings(recLines(t, tl)); !equal(got, []string{"2026-12-24 INFO one"}) {
		t.Fatalf("after newline: got %q, want [one]", got)
	}

	// The torn continuation of "two" is not emitted by an idle flush: only its complete lines are.
	appendTo(t, path, "  cont")
	if got := recLines(t, tl); got != nil {
		t.Fatalf("torn line emitted before its newline: %q", recStrings(got))
	}
	clk.now = clk.now.Add(3 * time.Second)
	if got := recStrings(recLines(t, tl)); !equal(got, []string{"2026-12-24 INFO two"}) {
		t.Fatalf("idle flush must emit only complete lines: got %q", got)
	}
	appendTo(t, path, "ext\n")
	if got := recStrings(recLines(t, tl)); !equal(got, []string{"  context"}) {
		t.Fatalf("late torn remainder: got %q, want orphan [  context]", got)
	}
}

func TestRecordChainedExceptionWithBlankLine(t *testing.T) {
	path, state := recPath(t)
	clk := &recClock{now: recTime}
	tl := recSeed(t, path, state, clk, nil)

	chain := recHeader +
		recTB + "  File \"a\", line 1\n" + "KeyError: 'k'\n" +
		"\n" +
		"During handling of the above exception, another exception occurred:\n" +
		"\n" +
		recTB + "  File \"b\", line 2\n" + recExc
	appendTo(t, path, chain+recNext)
	got := recLines(t, tl)
	if len(got) != 1 {
		t.Fatalf("got %d lines %q, want one record", len(got), recStrings(got))
	}
	if want := strings.TrimSuffix(chain, "\n"); string(got[0].Text) != want {
		t.Fatalf("chained record text %q, want %q", got[0].Text, want)
	}
}

func TestRecordNextStartClosesRecord(t *testing.T) {
	path, state := recPath(t)
	clk := &recClock{now: recTime}
	tl := recSeed(t, path, state, clk, nil)

	appendTo(t, path, "2026-12-24 INFO a\n  cont a\n2026-12-24 INFO b\n  cont b\n")
	first := recStrings(recLines(t, tl))
	if !equal(first, []string{"2026-12-24 INFO a\n  cont a"}) {
		t.Fatalf("first poll: got %q, want record a only (b is open)", first)
	}
	appendTo(t, path, "2026-12-24 INFO c\n")
	second := recStrings(recLines(t, tl))
	if !equal(second, []string{"2026-12-24 INFO b\n  cont b"}) {
		t.Fatalf("second poll: got %q, want record b only (c is open)", second)
	}
}

func TestRecordIdleFlushThenLateContinuation(t *testing.T) {
	path, state := recPath(t)
	clk := &recClock{now: recTime}
	tl := recSeed(t, path, state, clk, nil)

	appendTo(t, path, recHeader+"  frame\n")
	if got := recLines(t, tl); got != nil {
		t.Fatalf("open record must wait for RecordIdle, got %q", recStrings(got))
	}
	clk.now = clk.now.Add(3 * time.Second)
	got := recStrings(recLines(t, tl))
	if want := []string{strings.TrimSuffix(recHeader+"  frame\n", "\n")}; !equal(got, want) {
		t.Fatalf("idle flush: got %q, want %q", got, want)
	}
	if n := tl.Stats().RecordIdleFlushes; n != 1 {
		t.Fatalf("RecordIdleFlushes=%d, want 1", n)
	}
	_ = tl.Close()

	// The flushed record's cursor is durable: a restart does not re-emit it.
	tl2 := recTailer(t, state, path, clk, nil)
	if got := recLines(t, tl2); got != nil {
		t.Fatalf("restart re-emitted a flushed record: %q", recStrings(got))
	}
	if n := tl2.Stats().BytesRead; n != 0 {
		t.Fatalf("restart read %d bytes, want 0", n)
	}

	// A continuation that arrives after the flush has no open record: it is an orphan, emitted alone, and no byte is lost.
	const late = "  late\n"
	appendTo(t, path, late)
	if got := recStrings(recLines(t, tl2)); !equal(got, []string{"  late"}) {
		t.Fatalf("late continuation: got %q, want its own line", got)
	}
	if n := tl2.Stats().RecordOrphans; n != 1 {
		t.Fatalf("RecordOrphans=%d, want 1", n)
	}
	if n := tl2.Stats().BytesRead; n != uint64(len(late)) {
		t.Fatalf("BytesRead=%d, want %d", n, len(late))
	}
}

func TestRecordFirstRunOrphans(t *testing.T) {
	path, state := recPath(t)
	clk := &recClock{now: recTime}
	tl := recSeed(t, path, state, clk, nil)

	appendTo(t, path, "  orphan one\n  orphan two\n2026-12-24 INFO s\n")
	got := recStrings(recLines(t, tl))
	if !equal(got, []string{"  orphan one", "  orphan two"}) {
		t.Fatalf("got %q, want both orphans each as its own line", got)
	}
	if n := tl.Stats().RecordOrphans; n != 2 {
		t.Fatalf("RecordOrphans=%d, want 2", n)
	}
}

func TestRecordCapOverflow(t *testing.T) {
	path, state := recPath(t)
	clk := &recClock{now: recTime}
	tl := recSeed(t, path, state, clk, func(c *Config) { c.MaxRecordBytes = 1024 })

	// One record of about 5 KiB: its truncated head is emitted AT THE OVERFLOW (nothing is held), the rest is dropped line by
	// line up to the next start line.
	body := strings.Repeat("  "+strings.Repeat("y", 100)+"\n", 50)
	head := "2026-12-24 10:00:00 ERROR big\n"
	appendTo(t, path, head+body)
	got := recLines(t, tl)
	if len(got) != 1 {
		t.Fatalf("got %d lines, want the truncated head emitted at the overflow", len(got))
	}
	if !got[0].Truncated || len(got[0].Text) != 1024 || !strings.HasPrefix(string(got[0].Text), head) {
		t.Fatalf("head: truncated=%v len=%d, want truncated 1024-byte head", got[0].Truncated, len(got[0].Text))
	}

	appendTo(t, path, recNext+"  cont\n2026-12-24 10:00:02 INFO after\n")
	got = recLines(t, tl)
	if len(got) != 1 {
		t.Fatalf("got %d lines, want only the next record (the span after the head is dropped)", len(got))
	}
	if got[0].Truncated || string(got[0].Text) != "2026-12-24 10:00:01 INFO next\n  cont" {
		t.Fatalf("next record not intact: truncated=%v text=%q", got[0].Truncated, got[0].Text)
	}
	if n := tl.Stats().RecordsTruncated; n != 1 {
		t.Fatalf("RecordsTruncated=%d, want 1", n)
	}
}

func TestRecordCapSplitStartLine(t *testing.T) {
	path, state := recPath(t)
	clk := &recClock{now: recTime}
	tl := recSeed(t, path, state, clk, func(c *Config) { c.MaxRecordBytes = 1024 })

	body := strings.Repeat("  "+strings.Repeat("y", 100)+"\n", 50)
	appendTo(t, path, "2026-12-24 10:00:00 ERROR big\n"+body)
	got := recLines(t, tl)
	if len(got) != 1 || !got[0].Truncated {
		t.Fatalf("want the truncated head emitted at the overflow, got %q", recStrings(got))
	}

	// The next record's start line is split across two reads while the tailer is in its discard span.
	appendTo(t, path, "  more\n2026-12-24 INF")
	if got := recLines(t, tl); got != nil {
		t.Fatalf("a discard span must emit nothing, got %q", recStrings(got))
	}
	appendTo(t, path, "O second\n  cont\n2026-12-24 INFO after\n")
	got = recLines(t, tl)
	if len(got) != 1 {
		t.Fatalf("got %d lines, want the split-start record only", len(got))
	}
	if string(got[0].Text) != "2026-12-24 INFO second\n  cont" {
		t.Fatalf("split start line lost or mangled: %q", got[0].Text)
	}
}

func TestRecordNoFramerByteIdentical(t *testing.T) {
	path, state := recPath(t)
	appendTo(t, path, "seed\n")
	tl := newTailer(t, state, path, nil)
	if got := pollAck(t, tl); got != nil {
		t.Fatalf("first-ever run must seek to END, got %v", got)
	}

	appendTo(t, path, "2026-12-24 ERROR a\n  Traceback\nfoo\nbar\n")
	if got := pollAck(t, tl); !equal(got, []string{"2026-12-24 ERROR a", "  Traceback", "foo", "bar"}) {
		t.Fatalf("unframed source: got %v, want one Line per line", got)
	}
	if st := tl.Stats(); st.Records != 0 || st.RecordContinuations != 0 {
		t.Fatalf("unframed source touched framer counters: Records=%d Continuations=%d", st.Records, st.RecordContinuations)
	}
}

func TestRecordOpCountBytesRead(t *testing.T) {
	path, state := recPath(t)
	clk := &recClock{now: recTime}
	tl := recSeed(t, path, state, clk, nil)

	chunks := []string{
		recHeader + recTB[:12],
		recTB[12:] + recFrame,
		recExc + recNext,
		"  orphan\n",
		"2026-12-24 10:00:05 WARN tail\n  partial",
	}
	total := 0
	for _, c := range chunks {
		appendTo(t, path, c)
		total += len(c)
		_ = recLines(t, tl)
	}
	clk.now = clk.now.Add(3 * time.Second)
	_ = recLines(t, tl) // idle flush of the open WARN record

	if n := tl.Stats().BytesRead; n != uint64(total) {
		t.Fatalf("BytesRead=%d, want %d bytes appended", n, total)
	}
}
