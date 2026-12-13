package logtail

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
)

// A realistic ~120-byte syslog line.
var benchLine = "2026-12-13T10:00:00.123456+00:00 nuc01 systemd[1]: Started Session 1234 of User daniel, a realistic line of host log text.\n"

const benchPreexisting = 5 << 20 // bytes already in the file before the tailer starts

func benchFile(b testing.TB) (path, state string) {
	dir := b.TempDir()
	path, state = filepath.Join(dir, "syslog"), filepath.Join(dir, "state.json")
	big := strings.Repeat(benchLine, benchPreexisting/len(benchLine))
	if err := os.WriteFile(path, []byte(big), 0o644); err != nil {
		b.Fatal(err)
	}
	return path, state
}

// The op-count control: a poll of an idle large file reads zero line bytes, no
// matter how big the file is, and an append is read exactly once.
func TestIdlePollReadsNothingOnLargeFile(t *testing.T) {
	path, state := benchFile(t)
	tl := newTailer(t, state, path, nil)
	pollAck(t, tl) // first run seeks to END of the 5 MiB file
	for i := 0; i < 100; i++ {
		if got := pollAck(t, tl); got != nil {
			t.Fatalf("idle poll returned %d lines", len(got))
		}
	}
	if n := tl.Stats().BytesRead; n != 0 {
		t.Fatalf("100 idle polls of a %d-byte file read %d bytes", benchPreexisting, n)
	}
	chunk := strings.Repeat(benchLine, 200)
	appendTo(t, path, chunk)
	pollAck(t, tl)
	if n := tl.Stats().BytesRead; n != uint64(len(chunk)) {
		t.Fatalf("read %d bytes for %d appended", n, len(chunk))
	}
}

// cpuNanos is this process's user+sys CPU time.
func cpuNanos(b testing.TB) int64 {
	var ru syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &ru); err != nil {
		b.Fatal(err)
	}
	return ru.Utime.Nano() + ru.Stime.Nano()
}

// BenchmarkPollIdle is the steady-state cost of a cycle with nothing new: the
// stat gate only (fstat + path stat per source).
func BenchmarkPollIdle(b *testing.B) {
	path, state := benchFile(b)
	tl := newTailer(b, state, path, nil)
	if _, err := tl.Poll(); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if bt, err := tl.Poll(); err != nil || bt != nil {
			b.Fatal("idle poll produced work", err)
		}
	}
}

// BenchmarkPollAppend200 is a cycle that ingests 200 new lines (~24 KB): pread,
// framing, filter, and the durable cursor write on Ack (one fsync).
func BenchmarkPollAppend200(b *testing.B) {
	path, state := benchFile(b)
	tl := newTailer(b, state, path, nil)
	if _, err := tl.Poll(); err != nil {
		b.Fatal(err)
	}
	chunk := []byte(strings.Repeat(benchLine, 200))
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
		if err != nil || bt == nil || len(bt.Lines) != 200 {
			b.Fatalf("poll: %v %v", bt, err)
		}
		if err := tl.Ack(bt); err != nil {
			b.Fatal(err)
		}
		cpu += cpuNanos(b) - c0
	}
	// ns/op above is wall time and includes the Ack fsync (I/O wait); cpu-ns/op
	// is user+sys CPU only, the figure that scales to a Pi.
	b.ReportMetric(float64(cpu)/float64(b.N), "cpu-ns/op")
	if got, want := tl.Stats().BytesRead, uint64(b.N)*uint64(len(chunk)); got != want {
		b.Fatalf("BytesRead %d != appended %d", got, want)
	}
}

// BenchmarkNaiveRereadBaseline is what a poller without a durable cursor does
// each cycle: read the whole file and frame it (the re-read the package exists
// to avoid), on the same 5 MiB file. This is the "before".
func BenchmarkNaiveRereadBaseline(b *testing.B) {
	path, _ := benchFile(b)
	b.ReportAllocs()
	b.SetBytes(benchPreexisting)
	var n int
	c0 := cpuNanos(b)
	for i := 0; i < b.N; i++ {
		data, err := os.ReadFile(path)
		if err != nil {
			b.Fatal(err)
		}
		n = bytes.Count(data, []byte{'\n'})
	}
	b.ReportMetric(float64(cpuNanos(b)-c0)/float64(b.N), "cpu-ns/op")
	if n == 0 {
		b.Fatal("no lines")
	}
}

// BenchmarkInMemoryOffsetBaseline is the log-api pattern with no durability: an
// int64 offset held in memory; each cycle stats the file and reads only the bytes
// past the offset. No state file and no fsync, so it is the floor the durable
// cursor (BenchmarkPollAppend200) is measured against.
func BenchmarkInMemoryOffsetBaseline(b *testing.B) {
	path, _ := benchFile(b)
	f, err := os.OpenFile(path, os.O_APPEND|os.O_RDWR, 0o644)
	if err != nil {
		b.Fatal(err)
	}
	defer f.Close()
	st, err := os.Stat(path)
	if err != nil {
		b.Fatal(err)
	}
	offset := st.Size()
	chunk := []byte(strings.Repeat(benchLine, 200))
	buf := make([]byte, len(chunk))
	lines := 0
	count := func(int64, []byte) { lines++ }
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
		fi, err := os.Stat(path)
		if err != nil {
			b.Fatal(err)
		}
		if n := fi.Size() - offset; n != int64(len(buf)) {
			b.Fatalf("appended %d bytes, want %d", n, len(buf))
		}
		if _, err := f.ReadAt(buf, offset); err != nil {
			b.Fatal(err)
		}
		lines = 0
		feedComplete(buf, offset, count)
		offset += int64(len(buf))
		cpu += cpuNanos(b) - c0
		if lines != 200 {
			b.Fatalf("framed %d lines, want 200", lines)
		}
	}
	b.ReportMetric(float64(cpu)/float64(b.N), "cpu-ns/op")
}

// BenchmarkRestartLogapiReread is log-api on a restart: with no cursor it opens
// the 5 MiB file, reads only the last 1 MiB window, aligns to a line boundary and
// frames that window. The cost of restarting without durable state.
func BenchmarkRestartLogapiReread(b *testing.B) {
	path, _ := benchFile(b)
	const window = 1 << 20
	buf := make([]byte, window)
	lines := 0
	count := func(int64, []byte) { lines++ }
	b.ReportAllocs()
	b.SetBytes(window)
	var cpu int64
	for i := 0; i < b.N; i++ {
		c0 := cpuNanos(b)
		f, err := os.Open(path)
		if err != nil {
			b.Fatal(err)
		}
		fi, err := f.Stat()
		if err != nil {
			f.Close()
			b.Fatal(err)
		}
		from := fi.Size() - window
		if _, err := f.ReadAt(buf, from); err != nil {
			f.Close()
			b.Fatal(err)
		}
		f.Close()
		aligned := alignToLine(buf, from)
		lines = 0
		feedComplete(buf[aligned-from:], aligned, count)
		cpu += cpuNanos(b) - c0
		if lines == 0 {
			b.Fatal("no lines framed")
		}
	}
	b.ReportMetric(float64(cpu)/float64(b.N), "cpu-ns/op")
}

// BenchmarkRestartLogtailResume is a logtail restart with a durable cursor: the
// state file is seeded to END once, then each iteration builds a fresh Tailer
// from it and polls. The resume must read nothing, however big the file is.
func BenchmarkRestartLogtailResume(b *testing.B) {
	path, state := benchFile(b)
	cfg := Config{StatePath: state, Sources: []SourceConfig{{Name: "syslog", Path: path}}}
	seed, err := New(cfg)
	if err != nil {
		b.Fatal(err)
	}
	if _, err := seed.Poll(); err != nil {
		b.Fatal(err)
	}
	if err := seed.Close(); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	var cpu int64
	for i := 0; i < b.N; i++ {
		c0 := cpuNanos(b)
		tl, err := New(cfg)
		if err != nil {
			b.Fatal(err)
		}
		bt, err := tl.Poll()
		if err != nil || bt != nil {
			b.Fatal("resume produced work", err)
		}
		if n := tl.Stats().BytesRead; n != 0 {
			b.Fatalf("resume read %d bytes", n)
		}
		if err := tl.Close(); err != nil {
			b.Fatal(err)
		}
		cpu += cpuNanos(b) - c0
	}
	b.ReportMetric(float64(cpu)/float64(b.N), "cpu-ns/op")
}
