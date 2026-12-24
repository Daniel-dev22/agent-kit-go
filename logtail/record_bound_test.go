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

// chunkStream covers every framing path: an orphan, a record whose body crosses MaxRecordBytes, a normal multi-line
// record, a record flushed by the idle timer and a lone header. MaxRecordBytes 256 makes the bound fire inside the stream.
var chunkStream = "  stray orphan\n" +
	recHeader + strings.Repeat(strings.Repeat("c", 60)+"\n", 6) +
	"2026-12-24 10:00:01 INFO next\n" + recFrame +
	"2026-12-24 10:00:02 WARN after\n" + recTB + recExc +
	"2026-12-24 10:00:03 ERROR short\n" + recExc

func chunkMut(c *Config) { c.MaxRecordBytes = 256 }

// chunkRun delivers chunkStream in the given pieces (one poll after each write), flushes, and returns the events and counters.
func chunkRun(t *testing.T, pieces []string) ([]boundEvent, boundCounters) {
	t.Helper()
	path, state := recPath(t)
	clk := &recClock{now: recTime}
	tl := recSeed(t, path, state, clk, chunkMut)
	var events []boundEvent
	for _, p := range pieces {
		appendTo(t, path, p)
		events = pollBoundEvents(t, tl, events)
	}
	events = boundFlush(t, tl, clk, events)
	return events, boundCountersOf(tl.Stats())
}

func TestRecordChunkInvariance(t *testing.T) {
	wantEvents, wantCounts := chunkRun(t, []string{chunkStream})
	if wantCounts.RecordsTruncated != 1 || wantCounts.RecordDiscardedLines == 0 {
		t.Fatalf("baseline does not exercise the bound: %+v", wantCounts)
	}

	var perLine []string
	for line := range strings.SplitAfterSeq(chunkStream, "\n") {
		if line != "" {
			perLine = append(perLine, line)
		}
	}

	variants := []struct {
		name   string
		pieces []string
	}{
		{name: "one line per write", pieces: perLine},
	}
	for k := 1; k < len(chunkStream); k++ {
		variants = append(variants, struct {
			name   string
			pieces []string
		}{name: fmt.Sprintf("split at byte %d", k), pieces: []string{chunkStream[:k], chunkStream[k:]}})
	}

	// Parallel: each variant owns its TempDir, Tailer and state file, and one variant costs ~15 ms of file and state I/O, so
	// the ~600 split points run inside the 2 s budget only when they overlap.
	for _, v := range variants {
		t.Run(v.name, func(t *testing.T) {
			t.Parallel()
			events, counts := chunkRun(t, v.pieces)
			if fmt.Sprint(events) != fmt.Sprint(wantEvents) {
				t.Fatalf("events differ from whole-write run:\n got %+v\nwant %+v", events, wantEvents)
			}
			if counts != wantCounts {
				t.Fatalf("counters differ from whole-write run:\n got %+v\nwant %+v", counts, wantCounts)
			}
		})
	}
}

// restartRun is chunkRun with the Tailer dropped and rebuilt right after poll restartAt (-1 never restarts). It returns the
// events and the counters summed across every Tailer lifetime.
func restartRun(t *testing.T, pieces []string, restartAt int) ([]boundEvent, boundCounters) {
	t.Helper()
	path, state := recPath(t)
	clk := &recClock{now: recTime}
	tl := recSeed(t, path, state, clk, chunkMut)
	var events []boundEvent
	var counts boundCounters
	poll := 0
	step := func() {
		events = pollBoundEvents(t, tl, events)
		if poll == restartAt {
			counts = counts.add(boundCountersOf(tl.Stats()))
			_ = tl.Close()
			tl = recTailer(t, state, path, clk, chunkMut)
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

// TestRecordRestartEquivalenceCounters compares the emitted sequence and the summed counters across lifetimes. RecordContinuations
// is left out on purpose: it counts frame work, and a restart legitimately re-frames an open record's carry, so it is per
// lifetime by design (all stats are in-memory per process). TestRecordChunkInvariance still asserts it for one lifetime.
func TestRecordRestartEquivalenceCounters(t *testing.T) {
	var perLine []string
	for line := range strings.SplitAfterSeq(chunkStream, "\n") {
		if line != "" {
			perLine = append(perLine, line)
		}
	}
	wantEvents, wantCounts := restartRun(t, perLine, -1)
	wantCounts.RecordContinuations = 0

	for k := range len(perLine) + 2 {
		events, counts := restartRun(t, perLine, k)
		counts.RecordContinuations = 0
		// Errorf, not Fatalf: every restart point is reported so the set of points that differ is visible in one run.
		if fmt.Sprint(events) != fmt.Sprint(wantEvents) {
			t.Errorf("restart after poll %d: events differ:\n got %+v\nwant %+v", k, events, wantEvents)
		}
		if counts != wantCounts {
			t.Errorf("restart after poll %d: counters summed over both lifetimes differ:\n got %+v\nwant %+v", k, counts, wantCounts)
		}
	}
}
