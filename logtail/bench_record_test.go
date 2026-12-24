package logtail

import (
	"os"
	"strings"
	"testing"
)

// benchTraceback is one 10-line Python traceback record (~330 B), the shape P3.2 joins.
var benchTraceback = "2026-12-24 10:00:00,123 - app.worker - ERROR - job failed\n" +
	"Traceback (most recent call last):\n" +
	strings.Repeat("  File \"/srv/app/worker.py\", line 42, in run\n    self.step()\n", 3) +
	"ValueError: bad value\n"

// benchPollAppend ingests 20 tracebacks (200 lines) per cycle. framed=false is the per-line path on the SAME bytes, the
// baseline the framed cost is read against; framed=true opts the source into records.
func benchPollAppend(b *testing.B, framed bool) {
	path, state := benchFile(b)
	var mut func(*Config)
	if framed {
		mut = func(c *Config) { c.Sources[0].RecordStart = framedStart }
	}
	tl := newTailer(b, state, path, mut)
	if _, err := tl.Poll(); err != nil {
		b.Fatal(err)
	}
	chunk := []byte(strings.Repeat(benchTraceback, 20))
	f, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		b.Fatal(err)
	}
	defer f.Close()
	b.ReportAllocs()
	b.SetBytes(int64(len(chunk)))
	var cpu int64
	for i := 0; i < b.N; i++ {
		b.StopTimer()
		if _, err := f.Write(chunk); err != nil {
			b.Fatal(err)
		}
		b.StartTimer()
		c0 := cpuNanos(b)
		bt, err := tl.Poll()
		if err != nil || bt == nil || len(bt.Lines) == 0 {
			b.Fatalf("poll: %v %v", bt, err)
		}
		if err := tl.Ack(bt); err != nil {
			b.Fatal(err)
		}
		cpu += cpuNanos(b) - c0
	}
	b.ReportMetric(float64(cpu)/float64(b.N), "cpu-ns/op")
	if got, want := tl.Stats().BytesRead, uint64(b.N)*uint64(len(chunk)); got != want {
		b.Fatalf("BytesRead %d != appended %d", got, want)
	}
}

func BenchmarkPollAppend20TracebacksPerLine(b *testing.B) { benchPollAppend(b, false) }
func BenchmarkPollAppend20TracebacksFramed(b *testing.B)  { benchPollAppend(b, true) }

// BenchmarkPollOpenRecordSpansPolls is the worst case for the carry: one record stays open across many polls, so every poll
// re-copies it (bounded by MaxRecordBytes). 40 continuation lines are appended per cycle; a start line closes the record
// every 40 cycles (~50 KB, well under the 256 KiB bound).
func BenchmarkPollOpenRecordSpansPolls(b *testing.B) {
	path, state := benchFile(b)
	tl := newTailer(b, state, path, func(c *Config) { c.Sources[0].RecordStart = framedStart })
	if _, err := tl.Poll(); err != nil {
		b.Fatal(err)
	}
	f, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		b.Fatal(err)
	}
	defer f.Close()
	if _, err := f.WriteString("2026-12-24 10:00:00,000 - app.worker - ERROR - long\n"); err != nil {
		b.Fatal(err)
	}
	cont := []byte(strings.Repeat("  File \"/srv/app/worker.py\", line 42, in run\n", 40))
	var appended uint64 = uint64(len("2026-12-24 10:00:00,000 - app.worker - ERROR - long\n"))
	b.ReportAllocs()
	b.SetBytes(int64(len(cont)))
	var cpu int64
	for i := 0; i < b.N; i++ {
		b.StopTimer()
		w := cont
		if i%40 == 39 {
			w = append(append([]byte{}, cont...), "2026-12-24 10:00:01,000 - app.worker - ERROR - next\n"...)
		}
		if _, err := f.Write(w); err != nil {
			b.Fatal(err)
		}
		appended += uint64(len(w))
		b.StartTimer()
		c0 := cpuNanos(b)
		bt, err := tl.Poll()
		if err != nil {
			b.Fatal(err)
		}
		if bt != nil {
			if err := tl.Ack(bt); err != nil {
				b.Fatal(err)
			}
		}
		cpu += cpuNanos(b) - c0
	}
	b.ReportMetric(float64(cpu)/float64(b.N), "cpu-ns/op")
	if got := tl.Stats().BytesRead; got != appended {
		b.Fatalf("BytesRead %d != appended %d", got, appended)
	}
}
