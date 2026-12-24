package logtail

import (
	"fmt"
	"os"
	"strings"
	"testing"
	"time"
)

// Cursor and bound tests for multi-line record framing (record.go). They reuse the record_test.go helpers and drive the
// Tailer through Poll/Ack the same way. A record's size is measured on its complete lines, excluding the final newline.

// cursorRecord returns a record whose complete lines, excluding the final newline, are exactly n bytes: a start header
// ("2026-12-24 ERROR x", 18 bytes) and one padded continuation line. Its trailing newline is included. n must be >= 21.
func cursorRecord(n int) string {
	return "2026-12-24 ERROR x\n  " + strings.Repeat("y", n-21) + "\n"
}

// countingStart wraps isRecordStart and counts every classification.
func countingStart(calls *int) func([]byte) bool {
	return func(line []byte) bool {
		*calls++
		return isRecordStart(line)
	}
}

func TestRecordCursorExactMaxNotTruncated(t *testing.T) {
	path, state := recPath(t)
	clk := &recClock{now: recTime}
	tl := recSeed(t, path, state, clk, func(c *Config) { c.MaxRecordBytes = 1024 })

	appendTo(t, path, cursorRecord(1024)+recNext)
	got := recLines(t, tl)
	if len(got) != 1 {
		t.Fatalf("got %d lines %q, want one record", len(got), recStrings(got))
	}
	if got[0].Truncated {
		t.Fatalf("a record of exactly MaxRecordBytes must not be truncated")
	}
	if len(got[0].Text) != 1024 {
		t.Fatalf("record length %d, want 1024", len(got[0].Text))
	}
	if n := tl.Stats().RecordsTruncated; n != 0 {
		t.Fatalf("RecordsTruncated=%d, want 0", n)
	}

	path2, state2 := recPath(t)
	tl2 := recSeed(t, path2, state2, clk, func(c *Config) { c.MaxRecordBytes = 1024 })
	appendTo(t, path2, cursorRecord(1025)+recNext)
	got = recLines(t, tl2)
	if len(got) != 1 || !got[0].Truncated {
		t.Fatalf("a record of MaxRecordBytes+1: got %q truncated=%v, want one truncated record", recStrings(got), len(got) == 1 && got[0].Truncated)
	}
	if len(got[0].Text) != 1024 {
		t.Fatalf("truncated record length %d, want 1024", len(got[0].Text))
	}
}

func TestRecordCursorPartialTailNotCounted(t *testing.T) {
	path, state := recPath(t)
	clk := &recClock{now: recTime}
	tl := recSeed(t, path, state, clk, func(c *Config) { c.MaxRecordBytes = 1024 })

	// 1000 complete bytes, then a 100-byte line with no newline: the partial line must not count toward the bound.
	appendTo(t, path, cursorRecord(1000)+strings.Repeat("z", 100))
	if got := recLines(t, tl); got != nil {
		t.Fatalf("open record with a partial tail emitted %q", recStrings(got))
	}
	if n := tl.Stats().RecordsTruncated; n != 0 {
		t.Fatalf("RecordsTruncated=%d before the line completes, want 0", n)
	}

	// Completing the line makes the record 1000+1+100 = 1101 bytes: it overflows at this poll.
	appendTo(t, path, "\n")
	got := recLines(t, tl)
	if len(got) != 1 || !got[0].Truncated {
		t.Fatalf("after completing the line: got %q, want one truncated record", recStrings(got))
	}
	if len(got[0].Text) != 1024 {
		t.Fatalf("truncated record length %d, want 1024", len(got[0].Text))
	}
	if n := tl.Stats().RecordsTruncated; n != 1 {
		t.Fatalf("RecordsTruncated=%d, want 1", n)
	}
}

func TestRecordCursorMatcherCalledOncePerLine(t *testing.T) {
	t.Run("one_per_poll", func(t *testing.T) {
		path, state := recPath(t)
		clk := &recClock{now: recTime}
		var calls int
		tl := recSeed(t, path, state, clk, func(c *Config) { c.Sources[0].RecordStart = countingStart(&calls) })
		calls = 0

		appendTo(t, path, recHeader)
		recLines(t, tl)
		for i := 0; i < 30; i++ {
			appendTo(t, path, fmt.Sprintf("  line %d\n", i))
			recLines(t, tl)
		}
		if calls != 31 {
			t.Fatalf("matcher calls=%d after 31 complete lines, want 31 (once per line, not a triangular number)", calls)
		}
	})

	t.Run("split_lines", func(t *testing.T) {
		path, state := recPath(t)
		clk := &recClock{now: recTime}
		var calls int
		tl := recSeed(t, path, state, clk, func(c *Config) { c.Sources[0].RecordStart = countingStart(&calls) })
		calls = 0

		appendTo(t, path, recHeader)
		recLines(t, tl)
		appendTo(t, path, "  ab")
		recLines(t, tl)
		if calls != 1 {
			t.Fatalf("matcher calls=%d while a line is partial, want 1 (the header only)", calls)
		}
		appendTo(t, path, "cd\n")
		recLines(t, tl)
		if calls != 2 {
			t.Fatalf("matcher calls=%d after the split line completes, want 2", calls)
		}
		appendTo(t, path, "  q\n")
		recLines(t, tl)
		if calls != 3 {
			t.Fatalf("matcher calls=%d, want 3 (header, the split line once, and '  q')", calls)
		}
	})
}

func TestRecordCursorRetireTornFinalLine(t *testing.T) {
	path, state := recPath(t)
	clk := &recClock{now: recTime}
	tl := recSeed(t, path, state, clk, nil)

	appendTo(t, path, recHeader+"  line\n  half")
	if got := recLines(t, tl); got != nil {
		t.Fatalf("open record with a torn tail emitted %q before rotation", recStrings(got))
	}
	if err := os.Rename(path, path+".1"); err != nil {
		t.Fatal(err)
	}
	if got := recLines(t, tl); got != nil {
		t.Fatalf("rotation inside grace emitted %q", recStrings(got))
	}

	clk.now = clk.now.Add(31 * time.Second)
	got := recStrings(recLines(t, tl))
	want := []string{"2026-12-24 10:00:00 ERROR boom\n  line", "  half"}
	if !equal(got, want) {
		t.Fatalf("retired torn tail: got %q, want the complete record then '  half' as its own record", got)
	}
	st := tl.Stats()
	if st.Records != 2 {
		t.Fatalf("Records=%d, want 2", st.Records)
	}
	if st.RecordOrphans != 1 {
		t.Fatalf("RecordOrphans=%d, want 1 (the torn tail)", st.RecordOrphans)
	}
}

func TestRecordCursorOverLongStartStraddlesReads(t *testing.T) {
	path, state := recPath(t)
	clk := &recClock{now: recTime}
	var calls int
	tl := recSeed(t, path, state, clk, func(c *Config) {
		c.MaxLineBytes = 64
		c.Sources[0].RecordStart = countingStart(&calls)
	})
	calls = 0

	// An over-long start line with no newline yet: nothing is emitted, its first 64 bytes are classified once.
	appendTo(t, path, "2026-12-24 "+strings.Repeat("x", 100))
	if got := recLines(t, tl); got != nil {
		t.Fatalf("unterminated over-long start emitted %q", recStrings(got))
	}

	// Its newline arrives with a body line, then two more starts. The head is emitted truncated, the body is dropped,
	// and the next record is intact.
	appendTo(t, path, "tail\n  body\n"+recNext+"2026-12-24 10:00:02 INFO n2\n")
	got := recLines(t, tl)
	if len(got) != 2 {
		t.Fatalf("got %q, want the truncated head then the intact next record", recStrings(got))
	}
	if !got[0].Truncated || string(got[0].Text) != "2026-12-24 "+strings.Repeat("x", 53) {
		t.Fatalf("head: truncated=%v text %q, want the first 64 bytes, truncated", got[0].Truncated, got[0].Text)
	}
	if got[1].Truncated || string(got[1].Text) != strings.TrimSuffix(recNext, "\n") {
		t.Fatalf("next record: truncated=%v text %q, want intact %q", got[1].Truncated, got[1].Text, strings.TrimSuffix(recNext, "\n"))
	}

	// Classified: the over-long head (1), '  body', recNext and n2 (3). The skipped 'tail' tail is never classified.
	if calls != 4 {
		t.Fatalf("matcher calls=%d, want 4 (3 complete lines plus 1 over-long head)", calls)
	}
}

func TestRecordCursorOverLongOrphanTruncated(t *testing.T) {
	path, state := recPath(t)
	clk := &recClock{now: recTime}
	tl := recSeed(t, path, state, clk, func(c *Config) { c.MaxLineBytes = 64 })
	base := tl.Stats().BytesRead

	long := "  " + strings.Repeat("y", 200)
	appendTo(t, path, long)
	if got := recLines(t, tl); got != nil {
		t.Fatalf("unterminated over-long orphan emitted %q", recStrings(got))
	}
	checkCarry := func(appended int) {
		t.Helper()
		if n := len(tl.srcs[0].rd[0].carry); n > 64 {
			t.Fatalf("carry len=%d while the line is still arriving, want <= 64", n)
		}
		if got := tl.Stats().BytesRead - base; got != uint64(appended) {
			t.Fatalf("BytesRead delta=%d, want %d (bytes appended)", got, appended)
		}
	}
	checkCarry(len(long))

	appendTo(t, path, strings.Repeat("y", 100))
	if got := recLines(t, tl); got != nil {
		t.Fatalf("still unterminated, emitted %q", recStrings(got))
	}
	checkCarry(len(long) + 100)

	appendTo(t, path, strings.Repeat("y", 50)+"\n")
	got := recLines(t, tl)
	if len(got) != 1 {
		t.Fatalf("got %d lines, want the orphan emitted once", len(got))
	}
	if !got[0].Truncated || len(got[0].Text) != 64 {
		t.Fatalf("orphan: truncated=%v len=%d, want truncated len 64", got[0].Truncated, len(got[0].Text))
	}
	if want := "  " + strings.Repeat("y", 62); string(got[0].Text) != want {
		t.Fatalf("orphan text %q, want %q", got[0].Text, want)
	}
	if n := tl.Stats().RecordOrphans; n != 1 {
		t.Fatalf("RecordOrphans=%d, want 1", n)
	}
	checkCarry(len(long) + 100 + 51)
}

func TestRecordCursorDiscardPersistsAcrossRestart(t *testing.T) {
	path, state := recPath(t)
	clk := &recClock{now: recTime}
	mut := func(c *Config) { c.MaxRecordBytes = 1024 }
	tl := recSeed(t, path, state, clk, mut)

	appendTo(t, path, cursorRecord(1100))
	if got := recLines(t, tl); len(got) != 1 {
		t.Fatalf("overflow: got %d lines, want the truncated head once", len(got))
	}
	saved, err := os.ReadFile(state)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(saved), `"discard":true`) {
		t.Fatalf("state after overflow+ack lacks discard:true: %s", saved)
	}
	_ = tl.Close()

	tl2 := recTailer(t, state, path, clk, mut)
	appendTo(t, path, "  a\n  b\n  c\n")
	if got := recLines(t, tl2); got != nil {
		t.Fatalf("restarted discard span emitted %q", recStrings(got))
	}
	if n := tl2.Stats().RecordOrphans; n != 0 {
		t.Fatalf("RecordOrphans=%d after restart, want 0", n)
	}

	appendTo(t, path, "2026-12-24 ERROR after\n"+recNext)
	if got := recStrings(recLines(t, tl2)); !equal(got, []string{"2026-12-24 ERROR after"}) {
		t.Fatalf("after the discard ends: got %q, want the next record", got)
	}
	saved, err = os.ReadFile(state)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(saved), "discard") {
		t.Fatalf("state still has discard after the span ended: %s", saved)
	}
}

func TestRecordCursorDiscardNotAppliedAfterCapSkip(t *testing.T) {
	path, state := recPath(t)
	clk := &recClock{now: recTime}
	mut := func(c *Config) { c.MaxRecordBytes = 1024 }
	tl := recSeed(t, path, state, clk, mut)

	appendTo(t, path, cursorRecord(1100))
	recLines(t, tl)
	saved, err := os.ReadFile(state)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(saved), `"discard":true`) {
		t.Fatalf("precondition: state lacks discard:true: %s", saved)
	}
	_ = tl.Close()

	// Enough unread bytes to exceed the restarted reader's replay cap, so capStart skips ahead of the saved cursor.
	appendTo(t, path, strings.Repeat("  f\n", 100))
	tl2 := recTailer(t, state, path, clk, func(c *Config) {
		c.MaxRecordBytes = 1024
		c.ReplayCapBytes = 100
	})
	recLines(t, tl2)
	if n := tl2.Stats().ReplayCapped; n == 0 {
		t.Fatalf("ReplayCapped=0, the replay cap did not skip")
	}
	if tl2.srcs[0].rd[0].discard {
		t.Fatalf("discard survived a replay-cap skip, want false")
	}
}

func TestRecordCursorLoadStateIgnoresUnknownField(t *testing.T) {
	_, state := recPath(t)
	raw := fmt.Sprintf(`{"version":%d,"sources":{"syslog":{"path":"/var/log/syslog","dev":1,"inode":2,"offset":42,"tail_len":0,"tail_hash":0,"future_field":"x"}}}`, stateVersion)
	if err := os.WriteFile(state, []byte(raw), 0o644); err != nil {
		t.Fatal(err)
	}
	st, reset, err := loadState(state)
	if err != nil {
		t.Fatalf("loadState: %v", err)
	}
	if reset {
		t.Fatalf("an unknown key reset the state; a rollback would replay from zero")
	}
	src, ok := st.Sources["syslog"]
	if !ok || src.Offset != 42 || src.Path != "/var/log/syslog" {
		t.Fatalf("loaded source %+v ok=%v, want offset 42 at /var/log/syslog", src, ok)
	}
}
