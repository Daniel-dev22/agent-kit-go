package logtail

import (
	"strings"
	"testing"
)

// Round-2 record framing regressions. Each test pins one boundary the r1 review found: the MaxRecordBytes comparison at
// exactly the bound, a CRLF line split across reads, the CR that is not content at exactly the bound, and the discard
// counter for the lines dropped after an overflow.

func TestRecordR2ExactMaxOpenNotEmitted(t *testing.T) {
	// A header of 115 bytes then nine 100-byte continuations, each preceded by its newline: 115 + 9*101 = 1024 bytes.
	cont := "  " + strings.Repeat("y", 98)
	head := func(n int) string { return "2026-12-24 10:00:00 ERROR " + strings.Repeat("h", n-26) }
	body := strings.Repeat("\n"+cont, 9)

	t.Run("exactly 1024 stays open until the next start", func(t *testing.T) {
		exact := head(115) + body
		if len(exact) != 1024 {
			t.Fatalf("test setup: record is %d bytes, want 1024", len(exact))
		}
		path, state := recPath(t)
		clk := &recClock{now: recTime}
		tl := recSeed(t, path, state, clk, func(c *Config) { c.MaxRecordBytes = 1024 })

		appendTo(t, path, exact+"\n")
		if got := recLines(t, tl); len(got) != 0 {
			t.Fatalf("a record at exactly MaxRecordBytes must stay open, got %q", recStrings(got))
		}
		appendTo(t, path, recNext)
		got := recLines(t, tl)
		if len(got) != 1 || got[0].Truncated || len(got[0].Text) != 1024 {
			t.Fatalf("got %d records, want one untruncated 1024-byte record", len(got))
		}
		if string(got[0].Text) != exact {
			t.Fatalf("record text differs from the 1024-byte content")
		}
	})

	t.Run("1025 bytes is emitted truncated at that poll", func(t *testing.T) {
		over := head(116) + body
		if len(over) != 1025 {
			t.Fatalf("test setup: record is %d bytes, want 1025", len(over))
		}
		path, state := recPath(t)
		clk := &recClock{now: recTime}
		tl := recSeed(t, path, state, clk, func(c *Config) { c.MaxRecordBytes = 1024 })

		appendTo(t, path, over+"\n")
		got := recLines(t, tl)
		if len(got) != 1 || !got[0].Truncated || len(got[0].Text) != 1024 {
			t.Fatalf("got %d records, want one truncated 1024-byte record at the overflow poll", len(got))
		}
	})
}

func TestRecordR2CRLFSplitIsNotOverLong(t *testing.T) {
	hdr := "2026-12-24 10:00:00 ERROR boom\n"
	cont := "  " + strings.Repeat("c", 62) // 64 content bytes
	mut := func(c *Config) { c.MaxLineBytes = 64 }

	// Split: the CR of a 64-byte line arrives before its LF. The CR is the line ending, not content, so the line is
	// exactly MaxLineBytes and must not be treated as over-long.
	path1, state1 := recPath(t)
	clk1 := &recClock{now: recTime}
	split := recSeed(t, path1, state1, clk1, mut)
	appendTo(t, path1, hdr+cont+"\r")
	if got := recLines(t, split); len(got) != 0 {
		t.Fatalf("a 64-byte line with its CR pending must not emit, got %q", recStrings(got))
	}
	appendTo(t, path1, "\n"+recNext)
	got1 := recLines(t, split)

	// Whole: the same bytes in one append.
	path2, state2 := recPath(t)
	clk2 := &recClock{now: recTime}
	whole := recSeed(t, path2, state2, clk2, mut)
	appendTo(t, path2, hdr+cont+"\r\n"+recNext)
	got2 := recLines(t, whole)

	if len(got1) != 1 || len(got2) != 1 {
		t.Fatalf("split run emitted %d records, whole run %d, want 1 each", len(got1), len(got2))
	}
	if got1[0].Truncated || got2[0].Truncated {
		t.Fatalf("record truncated: split=%v whole=%v, want neither", got1[0].Truncated, got2[0].Truncated)
	}
	if string(got1[0].Text) != string(got2[0].Text) {
		t.Fatalf("split text %q differs from whole text %q", got1[0].Text, got2[0].Text)
	}
}

func TestRecordR2CRLFExactMaxNotTruncated(t *testing.T) {
	// A CRLF record: every line ends "\r\n", so the content's final "\r" is the line ending and is not content. The
	// content is built to the exact target length before the trailing CRLF.
	record := func(n int) string {
		head := "2026-12-24 10:00:00 ERROR crlf\r\n"
		return head + "  " + strings.Repeat("y", n-len(head)-2) + "\r\n"
	}
	content := func(n int) string { return record(n)[:n] }

	t.Run("content of exactly 1024 is not truncated", func(t *testing.T) {
		path, state := recPath(t)
		clk := &recClock{now: recTime}
		tl := recSeed(t, path, state, clk, func(c *Config) { c.MaxRecordBytes = 1024 })
		appendTo(t, path, record(1024)+recNext)
		got := recLines(t, tl)
		if len(got) != 1 || got[0].Truncated {
			t.Fatalf("got %d records truncated=%v, want one untruncated record", len(got), len(got) == 1 && got[0].Truncated)
		}
		if len(got[0].Text) != 1024 || string(got[0].Text) != content(1024) {
			t.Fatalf("text len=%d, want the 1024-byte content", len(got[0].Text))
		}
		if strings.HasSuffix(string(got[0].Text), "\r") {
			t.Fatalf("text ends with a CR, which is the line ending and not content")
		}
	})

	t.Run("content of 1025 is truncated", func(t *testing.T) {
		path, state := recPath(t)
		clk := &recClock{now: recTime}
		tl := recSeed(t, path, state, clk, func(c *Config) { c.MaxRecordBytes = 1024 })
		appendTo(t, path, record(1025)+recNext)
		got := recLines(t, tl)
		if len(got) != 1 || !got[0].Truncated || len(got[0].Text) != 1024 {
			t.Fatalf("got %d records, want one truncated 1024-byte record", len(got))
		}
	})
}

func TestRecordR2DiscardedLinesCounted(t *testing.T) {
	t.Run("lines dropped after an overflow are counted", func(t *testing.T) {
		path, state := recPath(t)
		clk := &recClock{now: recTime}
		tl := recSeed(t, path, state, clk, func(c *Config) { c.MaxRecordBytes = 1024 })
		body := strings.Repeat("  "+strings.Repeat("y", 100)+"\n", 50)
		appendTo(t, path, "2026-12-24 10:00:00 ERROR big\n"+body)
		if got := recLines(t, tl); len(got) != 1 || !got[0].Truncated {
			t.Fatalf("want the truncated head emitted at the overflow, got %q", recStrings(got))
		}

		appendTo(t, path, "  one\n  two\n  three\n")
		if got := recLines(t, tl); len(got) != 0 {
			t.Fatalf("a discard span must emit nothing, got %q", recStrings(got))
		}
		// The record (29-byte header plus 103 bytes per body line) crosses 1024 bytes at body line 10, so the 40 body
		// lines that arrived after it in the SAME read are discarded too: 40 + the 3 appended here. The count does not
		// depend on how the bytes were split across reads (record_bound_test.go pins that for every split point).
		if n := tl.Stats().RecordDiscardedLines; n != 43 {
			t.Fatalf("RecordDiscardedLines=%d, want 43", n)
		}
	})

	t.Run("body of an over-long header is counted", func(t *testing.T) {
		path, state := recPath(t)
		clk := &recClock{now: recTime}
		tl := recSeed(t, path, state, clk, func(c *Config) { c.MaxLineBytes = 64 })
		over := "2026-12-24 10:00:00 ERROR " + strings.Repeat("h", 100)
		appendTo(t, path, over+"\n  body one\n  body two\n"+recNext)
		got := recLines(t, tl)
		if len(got) != 1 || !got[0].Truncated {
			t.Fatalf("got %q, want the over-long head as one truncated record", recStrings(got))
		}
		if string(got[0].Text) != over[:64] {
			t.Fatalf("head text %q, want the first 64 bytes of the header", got[0].Text)
		}
		if n := tl.Stats().RecordDiscardedLines; n != 2 {
			t.Fatalf("RecordDiscardedLines=%d, want 2", n)
		}
	})
}
