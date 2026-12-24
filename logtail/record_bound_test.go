package logtail

import (
	"fmt"
	"strings"
	"testing"
	"time"
)

// Tests for the per-line MaxRecordBytes bound in frameRecords (record.go). The bound is measured on complete lines after
// EVERY line, so the count of lines dropped into the discard span must not depend on how the bytes were read: one write, one
// line per write, or any two-way split, and a restart mid-record must not change the emitted sequence.

// boundEvent is the emitted identity of one record: what a consumer sees, independent of how the bytes were read. It is
// (Offset, Gen) rather than Line.ID(): the ID embeds the file's dev-inode, which differs between two test runs that each
// create their own file, while Offset and Gen are the file-relative identity the restart contract is written in.
type boundEvent struct {
	Offset    int64
	Gen       uint64
	Text      string
	Truncated bool
}

// boundCounters is the framing counter set that must agree across read chunking and restarts.
type boundCounters struct {
	Records              uint64
	RecordContinuations  uint64
	RecordOrphans        uint64
	RecordsTruncated     uint64
	RecordDiscardedLines uint64
}

func boundCountersOf(st Stats) boundCounters {
	return boundCounters{
		Records:              st.Records,
		RecordContinuations:  st.RecordContinuations,
		RecordOrphans:        st.RecordOrphans,
		RecordsTruncated:     st.RecordsTruncated,
		RecordDiscardedLines: st.RecordDiscardedLines,
	}
}

func (c boundCounters) add(o boundCounters) boundCounters {
	return boundCounters{
		Records:              c.Records + o.Records,
		RecordContinuations:  c.RecordContinuations + o.RecordContinuations,
		RecordOrphans:        c.RecordOrphans + o.RecordOrphans,
		RecordsTruncated:     c.RecordsTruncated + o.RecordsTruncated,
		RecordDiscardedLines: c.RecordDiscardedLines + o.RecordDiscardedLines,
	}
}

// pollBoundEvents polls once, appends every emitted record to out and acks the batch.
func pollBoundEvents(t *testing.T, tl *Tailer, out []boundEvent) []boundEvent {
	t.Helper()
	for _, l := range recLines(t, tl) {
		out = append(out, boundEvent{Offset: l.Offset, Gen: l.Gen, Text: string(l.Text), Truncated: l.Truncated})
	}
	return out
}

// boundFlush advances the fake clock past RecordIdle and polls twice, so the open record ships in every run.
func boundFlush(t *testing.T, tl *Tailer, clk *recClock, out []boundEvent) []boundEvent {
	t.Helper()
	clk.now = clk.now.Add(3 * time.Second)
	out = pollBoundEvents(t, tl, out)
	clk.now = clk.now.Add(3 * time.Second)
	return pollBoundEvents(t, tl, out)
}

func TestRecordSingleReadOverBound(t *testing.T) {
	const maxRecord = 1024
	const contLines = 40
	header := recHeader // "2026-12-24 10:00:00 ERROR boom\n"
	hdrContent := len(strings.TrimSuffix(header, "\n"))
	cont := strings.Repeat("c", 60) + "\n"
	second := "2026-12-24 10:00:01 INFO next\n"

	// The crossing line is the first continuation whose bytes, measured the way frameRecords measures them (header content,
	// then each newline and line content, without the crossing line's own newline), exceed MaxRecordBytes.
	acc, cross := hdrContent, 0
	for j := 1; j <= contLines; j++ {
		acc += 1 + 60
		if acc > maxRecord {
			cross = j
			break
		}
	}
	if cross == 0 {
		t.Fatal("test stream never crosses MaxRecordBytes")
	}
	wantCont := uint64(cross)                // continuations up to and including the crossing line (header excluded)
	wantDiscard := uint64(contLines - cross) // lines after the crossing line, dropped into the discard span

	path, state := recPath(t)
	clk := &recClock{now: recTime}
	tl := recSeed(t, path, state, clk, func(c *Config) { c.MaxRecordBytes = maxRecord })

	appendTo(t, path, header+strings.Repeat(cont, contLines)+second)
	var events []boundEvent
	events = pollBoundEvents(t, tl, events)
	events = boundFlush(t, tl, clk, events)

	if len(events) != 2 {
		t.Fatalf("got %d records, want exactly 2 (the bounded head once, then the next record): %+v", len(events), events)
	}
	head := events[0]
	if !head.Truncated {
		t.Fatalf("record 1 not Truncated")
	}
	if len(head.Text) != maxRecord {
		t.Fatalf("record 1 Text length %d, want MaxRecordBytes %d", len(head.Text), maxRecord)
	}
	if !strings.HasPrefix(head.Text, strings.TrimSuffix(header, "\n")+"\n") {
		t.Fatalf("record 1 does not start with its header: %q", head.Text[:hdrContent])
	}
	if events[1].Truncated || events[1].Text != strings.TrimSuffix(second, "\n") {
		t.Fatalf("record 2 not intact: %+v", events[1])
	}

	st := tl.Stats()
	if st.RecordsTruncated != 1 {
		t.Fatalf("RecordsTruncated=%d, want 1", st.RecordsTruncated)
	}
	if st.RecordContinuations != wantCont {
		t.Fatalf("RecordContinuations=%d, want %d (lines up to and including the crossing line, minus the header)", st.RecordContinuations, wantCont)
	}
	if st.RecordDiscardedLines != wantDiscard {
		t.Fatalf("RecordDiscardedLines=%d, want %d (lines after the crossing line)", st.RecordDiscardedLines, wantDiscard)
	}
	if st.RecordOrphans != 0 {
		t.Fatalf("RecordOrphans=%d, want 0", st.RecordOrphans)
	}
}

// chunkStream covers the framing paths: an orphan, a record whose body crosses MaxRecordBytes, a normal multi-line record,
// a record closed by a later start line, and the last record, which only the idle flush closes. MaxRecordBytes 256 makes
// the bound fire inside the stream.
var chunkStream = "  stray orphan\n" +
	recHeader + strings.Repeat(strings.Repeat("c", 60)+"\n", 6) +
	"2026-12-24 10:00:01 INFO next\n" + recFrame +
	"2026-12-24 10:00:02 WARN after\n" + recTB + recExc +
	"2026-12-24 10:00:03 ERROR short\n" + recExc

// crlfStream is chunkStream's CRLF twin: every line ends "\r\n", and one continuation line (62 bytes) is longer than
// MaxLineBytes 40 (crlfMut), so the over-long path runs inside an open record. It is split at every byte offset too.
var crlfStream = "stray orphan\r\n" +
	"2026-12-24 10:00:00 ERROR boom\r\n" +
	"  short frame\r\n" +
	"  " + strings.Repeat("L", 60) + "\r\n" +
	"  after long\r\n" +
	"2026-12-24 10:00:01 INFO next\r\n" +
	"Traceback (most recent call last):\r\n" +
	"  File \"a.py\", line 1, in <module>\r\n" +
	"ValueError: x\r\n" +
	"2026-12-24 10:00:02 ERROR short\r\n" +
	"ValueError: y\r\n"

func chunkMut(c *Config) { c.MaxRecordBytes = 256 }

func crlfMut(c *Config) {
	c.MaxRecordBytes = 256
	c.MaxLineBytes = 40
}

// chunkLayout is one way of delivering a stream: every piece is one write followed by one poll.
type chunkLayout struct {
	name   string
	pieces []string
	// restartAt are the poll indexes after which the restart test rebuilds the Tailer. A two-way split restarts only after
	// its first poll (the one that leaves the open record in carry): every later restart replays the same bytes, and the
	// no-restart arm is TestRecordChunkInvariance's job. The restart matrix is the expensive part (about 2.4 ms per run).
	restartAt []int
}

// chunkLayouts returns the one-line-per-write layout and every two-way split of stream at a byte offset.
func chunkLayouts(stream string) []chunkLayout {
	var perLine []string
	for line := range strings.SplitAfterSeq(stream, "\n") {
		if line != "" {
			perLine = append(perLine, line)
		}
	}
	// Poll i is the i-th write's poll; the two idle-flush polls follow the writes, so the one-line layout restarts after all of them.
	every := make([]int, len(perLine)+2)
	for i := range every {
		every[i] = i
	}
	layouts := []chunkLayout{{name: "one line per write", pieces: perLine, restartAt: every}}
	for k := 1; k < len(stream); k++ {
		layouts = append(layouts, chunkLayout{name: fmt.Sprintf("split at byte %d", k), pieces: []string{stream[:k], stream[k:]}, restartAt: []int{0}})
	}
	return layouts
}

// chunkRun delivers the pieces (one poll after each write), flushes, and returns the events and counters.
func chunkRun(t *testing.T, mut func(*Config), pieces []string) ([]boundEvent, boundCounters) {
	t.Helper()
	path, state := recPath(t)
	clk := &recClock{now: recTime}
	tl := recSeed(t, path, state, clk, mut)
	var events []boundEvent
	for _, p := range pieces {
		appendTo(t, path, p)
		events = pollBoundEvents(t, tl, events)
	}
	events = boundFlush(t, tl, clk, events)
	return events, boundCountersOf(tl.Stats())
}

// checkChunkInvariance requires every layout of stream to emit the events and counters of the whole-write run. wantTruncated
// is the baseline's RecordsTruncated, so the stream is known to exercise the bound.
func checkChunkInvariance(t *testing.T, stream string, mut func(*Config), wantTruncated uint64) {
	t.Helper()
	wantEvents, wantCounts := chunkRun(t, mut, []string{stream})
	if wantCounts.RecordsTruncated != wantTruncated || wantCounts.RecordDiscardedLines == 0 {
		t.Fatalf("baseline does not exercise the bound: %+v", wantCounts)
	}

	// Parallel: each layout owns its TempDir, Tailer and state file, and one layout costs ~15 ms of file and state I/O, so
	// the hundreds of split points run inside the time budget only when they overlap.
	for _, v := range chunkLayouts(stream) {
		t.Run(v.name, func(t *testing.T) {
			t.Parallel()
			events, counts := chunkRun(t, mut, v.pieces)
			if fmt.Sprint(events) != fmt.Sprint(wantEvents) {
				t.Fatalf("events differ from whole-write run:\n got %+v\nwant %+v", events, wantEvents)
			}
			if counts != wantCounts {
				t.Fatalf("counters differ from whole-write run:\n got %+v\nwant %+v", counts, wantCounts)
			}
		})
	}
}

func TestRecordChunkInvariance(t *testing.T) {
	checkChunkInvariance(t, chunkStream, chunkMut, 1)
}

func TestRecordChunkInvarianceCRLF(t *testing.T) {
	checkChunkInvariance(t, crlfStream, crlfMut, 1)
}

// restartRun is chunkRun with the Tailer dropped and rebuilt right after poll restartAt (-1 never restarts). It returns the
// events and the counters summed across every Tailer lifetime.
func restartRun(t *testing.T, mut func(*Config), pieces []string, restartAt int) ([]boundEvent, boundCounters) {
	t.Helper()
	path, state := recPath(t)
	clk := &recClock{now: recTime}
	tl := recSeed(t, path, state, clk, mut)
	var events []boundEvent
	var counts boundCounters
	poll := 0
	step := func() {
		events = pollBoundEvents(t, tl, events)
		if poll == restartAt {
			counts = counts.add(boundCountersOf(tl.Stats()))
			_ = tl.Close()
			tl = recTailer(t, state, path, clk, mut)
		}
		poll++
	}
	for _, p := range pieces {
		appendTo(t, path, p)
		step()
	}
	clk.now = clk.now.Add(3 * time.Second)
	step()
	clk.now = clk.now.Add(3 * time.Second)
	step()
	return events, counts.add(boundCountersOf(tl.Stats()))
}

// TestRecordRestartEquivalenceCounters compares the emitted sequence and the summed counters across lifetimes, for the
// whole-write run and every layout of chunkStream (one line per write and every two-way split), with and without a restart
// after each poll. RecordContinuations is left out on purpose: it counts frame work, and a restart legitimately re-frames an
// open record's carry, so it is per lifetime by design (all stats are in-memory per process). TestRecordChunkInvariance still
// asserts it for one lifetime.
//
// The two-way splits are what make this discriminating. A restart after the first write leaves the open record in carry, and
// the second write then carries the bound crossing plus further lines in ONE read. A once-per-buffer bound would count those
// lines as continuations, while the per-line bound discards them, so the summed RecordDiscardedLines differ.
func TestRecordRestartEquivalenceCounters(t *testing.T) {
	wantEvents, wantCounts := restartRun(t, chunkMut, []string{chunkStream}, -1)
	wantCounts.RecordContinuations = 0

	for _, v := range chunkLayouts(chunkStream) {
		t.Run(v.name, func(t *testing.T) {
			t.Parallel()
			for _, restartAt := range v.restartAt {
				events, counts := restartRun(t, chunkMut, v.pieces, restartAt)
				counts.RecordContinuations = 0
				// Errorf, not Fatalf: every restart point is reported so the set of points that differ is visible in one run.
				if fmt.Sprint(events) != fmt.Sprint(wantEvents) {
					t.Errorf("restart after poll %d: events differ:\n got %+v\nwant %+v", restartAt, events, wantEvents)
				}
				if counts != wantCounts {
					t.Errorf("restart after poll %d: counters summed over both lifetimes differ:\n got %+v\nwant %+v", restartAt, counts, wantCounts)
				}
			}
		})
	}
}

// crlfRecord builds a CRLF record whose content, measured as the bound measures it (every byte before the final line
// ending), is exactly n bytes: a header line and one continuation line.
func crlfRecord(n int) string {
	head := "2026-12-24 10:00:00 ERROR crlf\r\n"
	return head + "  " + strings.Repeat("y", n-len(head)-2) + "\r\n"
}

// TestRecordCRLFExactMax pins the CRLF boundary at MaxRecordBytes: a record whose content is exactly the bound stays open
// with no start line after it, and the lines that follow it in a later write are not dropped as discarded.
func TestRecordCRLFExactMax(t *testing.T) {
	const maxRecord = 1024
	content := crlfRecord(maxRecord)[:maxRecord]
	mut := func(c *Config) { c.MaxRecordBytes = maxRecord }

	t.Run("closed intact by the next start line", func(t *testing.T) {
		path, state := recPath(t)
		clk := &recClock{now: recTime}
		tl := recSeed(t, path, state, clk, mut)

		appendTo(t, path, crlfRecord(maxRecord))
		if got := recLines(t, tl); len(got) != 0 {
			t.Fatalf("a CRLF record at exactly MaxRecordBytes must stay open until a start line, got %q", recStrings(got))
		}
		appendTo(t, path, recNext)
		got := recLines(t, tl)
		if len(got) != 1 || got[0].Truncated || string(got[0].Text) != content {
			t.Fatalf("got %d records truncated=%v, want one intact untruncated %d-byte record", len(got), len(got) == 1 && got[0].Truncated, maxRecord)
		}
		if st := tl.Stats(); st.RecordDiscardedLines != 0 {
			t.Fatalf("RecordDiscardedLines=%d, want 0", st.RecordDiscardedLines)
		}
	})

	t.Run("one continuation in a later write crosses the bound and is not discarded", func(t *testing.T) {
		path, state := recPath(t)
		clk := &recClock{now: recTime}
		tl := recSeed(t, path, state, clk, mut)

		appendTo(t, path, crlfRecord(maxRecord))
		if got := recLines(t, tl); len(got) != 0 {
			t.Fatalf("a CRLF record at exactly MaxRecordBytes must stay open, got %q", recStrings(got))
		}
		appendTo(t, path, "  tail\r\n")
		got := recLines(t, tl)
		if len(got) != 1 || !got[0].Truncated || string(got[0].Text) != content {
			t.Fatalf("got %d records, want one %d-byte record truncated at the crossing line", len(got), maxRecord)
		}
		// Two continuations: the record's own content line, then the crossing line. Neither is a discard.
		if st := tl.Stats(); st.RecordDiscardedLines != 0 || st.RecordContinuations != 2 {
			t.Fatalf("RecordDiscardedLines=%d RecordContinuations=%d, want 0 and 2: the crossing line is a continuation, not a discard", st.RecordDiscardedLines, st.RecordContinuations)
		}
	})
}
