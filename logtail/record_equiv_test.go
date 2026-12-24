package logtail

import (
	"fmt"
	"os"
	"slices"
	"strings"
	"testing"
	"time"
)

// Restart equivalence for multi-line records. A script is a list of appends, clock advances, truncations and polls (every
// poll acks). The uninterrupted run is the baseline. For every poll index k the script runs again, and right after poll k's
// Ack the Tailer is dropped and rebuilt on the same path, state file and clock. Every run must emit exactly the baseline
// sequence of (Offset, Gen, Text, Truncated): a restart may not re-read, drop, re-frame differently or re-classify a line.

type eqKind int

const (
	eqKAppend eqKind = iota
	eqKAdvance
	eqKTruncate
	eqKPoll
)

type eqOp struct {
	kind eqKind
	data string
	d    time.Duration
}

type eqEvent struct {
	Offset    int64
	Gen       uint64
	Text      string
	Truncated bool
}

func eqAppend(s string) eqOp         { return eqOp{kind: eqKAppend, data: s} }
func eqAdvance(d time.Duration) eqOp { return eqOp{kind: eqKAdvance, d: d} }
func eqTruncate() eqOp               { return eqOp{kind: eqKTruncate} }
func eqPoll() eqOp                   { return eqOp{kind: eqKPoll} }

// eqLine is a 100-byte line including its newline.
func eqLine(c byte) string { return strings.Repeat(string(c), 99) + "\n" }

func eqPollCount(script []eqOp) int {
	n := 0
	for _, op := range script {
		if op.kind == eqKPoll {
			n++
		}
	}
	return n
}

// eqTruncateFollows reports whether a truncate step sits between poll k and the next poll.
func eqTruncateFollows(script []eqOp, k int) bool {
	poll := 0
	for _, op := range script {
		switch {
		case op.kind == eqKPoll:
			if poll > k {
				return false
			}
			poll++
		case op.kind == eqKTruncate && poll == k+1:
			return true
		}
	}
	return false
}

// eqRun executes script once. restartAt is the poll index after which the Tailer is dropped and rebuilt; -1 never restarts.
func eqRun(t *testing.T, script []eqOp, mut func(*Config), restartAt int) []eqEvent {
	t.Helper()
	path, state := recPath(t)
	clk := &recClock{now: recTime}
	tl := recSeed(t, path, state, clk, mut)
	var out []eqEvent
	poll := 0
	for _, op := range script {
		switch op.kind {
		case eqKAppend:
			appendTo(t, path, op.data)
		case eqKAdvance:
			clk.now = clk.now.Add(op.d)
		case eqKTruncate:
			if err := os.Truncate(path, 0); err != nil {
				t.Fatal(err)
			}
		case eqKPoll:
			for _, l := range recLines(t, tl) {
				out = append(out, eqEvent{Offset: l.Offset, Gen: l.Gen, Text: string(l.Text), Truncated: l.Truncated})
			}
			if poll == restartAt {
				_ = tl.Close()
				tl = recTailer(t, state, path, clk, mut)
			}
			poll++
		}
	}
	return out
}

func eqHasTruncated(evs []eqEvent) bool {
	for _, e := range evs {
		if e.Truncated {
			return true
		}
	}
	return false
}

func eqFormat(evs []eqEvent) string {
	var sb strings.Builder
	for _, e := range evs {
		fmt.Fprintf(&sb, "\n  {off=%d gen=%d trunc=%t text=%q}", e.Offset, e.Gen, e.Truncated, e.Text)
	}
	return sb.String()
}

func TestRecordRestartEquivalence(t *testing.T) {
	const (
		nextStart = "2026-12-24 10:00:01 INFO next\n"
		afterLine = "2026-12-24 10:00:02 WARN after\n"
		padded    = "2026-12-24 10:00:05 ERROR " + "pppppppppppppppppppppppppppppppppp" + "\n"
	)
	bigOrphan := "  " + strings.Repeat("o", 100) + "\n"
	bigStart := "2026-12-24 10:00:09 ERROR " + strings.Repeat("L", 100) + "\n"
	// Every script ends with two (advance 3s, poll) pairs so the last open record is flushed by the idle timer in every run.
	tail := []eqOp{eqAdvance(3 * time.Second), eqPoll(), eqAdvance(3 * time.Second), eqPoll()}
	withTail := func(ops ...eqOp) []eqOp { return append(ops, tail...) }

	capMax1024 := func(c *Config) { c.MaxRecordBytes = 1024 }
	capLine64 := func(c *Config) { c.MaxLineBytes = 64 }

	cases := []struct {
		name          string
		mut           func(*Config)
		script        []eqOp
		wantTruncated bool
	}{
		{
			name: "overflow+discard",
			mut:  capMax1024,
			script: withTail(
				eqAppend(recHeader+strings.Repeat(eqLine('x'), 50)), eqPoll(),
				eqAppend(eqLine('y')), eqPoll(),
				eqAppend(eqLine('z')), eqPoll(),
				eqAppend(eqLine('w')), eqPoll(),
				eqAppend(nextStart), eqPoll(),
				eqAppend(recFrame), eqPoll(),
				eqAppend(afterLine), eqPoll(),
			),
			wantTruncated: true,
		},
		{
			name: "overflow with partial last line",
			mut:  capMax1024,
			script: withTail(
				eqAppend(recHeader+strings.Repeat(eqLine('x'), 8)+strings.Repeat("q", 40)), eqPoll(),
				eqAppend(strings.Repeat("q", 200)+"\n"), eqPoll(),
				eqAppend(eqLine('y')), eqPoll(),
				eqAppend(eqLine('z')), eqPoll(),
				eqAppend(nextStart), eqPoll(),
				eqAppend(recFrame), eqPoll(),
				eqAppend(afterLine), eqPoll(),
			),
			wantTruncated: true,
		},
		{
			name: "over-long non-start continuation with MaxLineBytes 64",
			mut:  capLine64,
			script: withTail(
				eqAppend(recHeader+recTB), eqPoll(),
				eqAppend(strings.Repeat("c", 80)), eqPoll(),
				eqAppend(strings.Repeat("c", 70)+"\n"), eqPoll(),
				eqAppend(strings.Repeat("y", 30)+"\n"), eqPoll(),
				eqAppend(strings.Repeat("z", 30)+"\n"), eqPoll(),
				eqAppend(nextStart), eqPoll(),
				eqAppend(afterLine), eqPoll(),
			),
			wantTruncated: true,
		},
		{
			name: "idle flush",
			script: withTail(
				eqAppend(recHeader+recTB), eqPoll(),
				eqAdvance(3*time.Second), eqPoll(),
				eqPoll(),
				eqAdvance(3*time.Second), eqPoll(),
				eqAppend(recFrame), eqPoll(),
				eqAppend(nextStart), eqPoll(),
			),
		},
		{
			name: "copytruncate while a record is open",
			script: withTail(
				eqAppend(recHeader+recTB+recFrame), eqPoll(),
				eqTruncate(), eqAppend(padded), eqPoll(),
				eqAppend(recFrame), eqPoll(),
				eqAppend(nextStart), eqPoll(),
			),
		},
		{
			name: "over-long lines",
			mut:  capLine64,
			script: withTail(
				eqAppend(bigOrphan[:80]), eqPoll(),
				eqAppend(bigOrphan[80:]), eqPoll(),
				eqAppend(bigStart[:80]), eqPoll(),
				eqAppend(bigStart[80:]), eqPoll(),
				eqAppend(recFrame), eqPoll(),
				eqAppend(nextStart), eqPoll(),
			),
			wantTruncated: true,
		},
		{
			name: "plain multi-poll traceback join",
			script: withTail(
				eqAppend(recHeader), eqPoll(),
				eqAppend(recTB), eqPoll(),
				eqAppend(recFrame), eqPoll(),
				eqAppend(recExc), eqPoll(),
				eqAppend(nextStart), eqPoll(),
			),
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			base := eqRun(t, tc.script, tc.mut, -1)
			if len(base) == 0 {
				t.Fatal("baseline emitted nothing; the equivalence check would pass vacuously")
			}
			if tc.wantTruncated && !eqHasTruncated(base) {
				t.Fatalf("baseline has no Truncated record; the stream does not exercise the bounded path:%s", eqFormat(base))
			}
			for k := range eqPollCount(tc.script) {
				if eqTruncateFollows(tc.script, k) {
					// A restart right before a truncation re-reads only AFTER the file shrank: the open record's bytes are
					// gone while the process is down and nothing can emit them. That loss is inherent, not a framing
					// difference (documented in the handoff), so the position is not comparable.
					continue
				}
				got := eqRun(t, tc.script, tc.mut, k)
				if !slices.Equal(got, base) {
					t.Fatalf("restart after poll %d changed the emitted sequence\n got:%s\nwant:%s", k, eqFormat(got), eqFormat(base))
				}
			}
		})
	}
}
