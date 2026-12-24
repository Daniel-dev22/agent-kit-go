package logtail

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// uniqWord returns the i-th distinct word over g..z. Those letters are not hex
// digits, so the template normaliser keeps every word as it is and each i is its
// own template.
func uniqWord(i int) string {
	const letters = "ghijklmnopqrstuvwxyz"
	b := []byte{'w'}
	for n := i + 1; n > 0; n /= len(letters) {
		n--
		b = append(b, letters[n%len(letters)])
	}
	return string(b)
}

// BenchmarkAckDebounce measures one Poll + Ack that touches ~5 of K tracked
// keys, with the real durable state write. K = 1024 is the per-source cap (maxDebounceKeys).
func BenchmarkAckDebounce(b *testing.B) {
	// perAck is the lines (distinct keys, so all dirty) one Ack carries: 5 is a quiet host, 100 is the otel-agent
	// replay shape (283 held keys, 100 lines per Ack).
	for _, c := range []struct{ k, perAck int }{{100, 5}, {500, 5}, {1024, 5}, {283, 100}} {
		k, perAck := c.k, c.perAck
		b.Run(fmt.Sprintf("K=%d/lines=%d", k, perAck), func(b *testing.B) {
			dir := b.TempDir()
			path, state := filepath.Join(dir, "syslog"), filepath.Join(dir, "state.json")
			if err := os.WriteFile(path, []byte("init\n"), 0o644); err != nil {
				b.Fatal(err)
			}
			clk := &fakeClock{t: time.Unix(1_800_000_000, 0)}
			tl, err := New(Config{
				StatePath: state, Sources: []SourceConfig{{Name: "syslog", Path: path}},
				Classify: prioClassify, Now: clk.now,
				Priority: []PriorityRule{{Name: "r", Logger: "app", Class: P2, Action: PriorityCollapse, Window: time.Hour, Reemit: 24 * time.Hour}},
			})
			if err != nil {
				b.Fatal(err)
			}
			defer tl.Close()
			f, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0o644)
			if err != nil {
				b.Fatal(err)
			}
			defer f.Close()
			ack := func() {
				bt, err := tl.Poll()
				if err != nil {
					b.Fatal(err)
				}
				if bt != nil {
					if err := tl.Ack(bt); err != nil {
						b.Fatal(err)
					}
				}
			}
			ack() // first run seeks to the end
			for i := 0; i < k; i++ {
				if _, err := f.WriteString("app WARN " + uniqWord(i) + " failed\n"); err != nil {
					b.Fatal(err)
				}
			}
			ack()
			if got := len(tl.pr.win); got != k {
				b.Fatalf("tracked %d keys, want %d", got, k)
			}
			lines := make([]string, k)
			for i := range lines {
				lines[i] = "app WARN " + uniqWord(i) + " failed\n"
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				for j := 0; j < perAck; j++ {
					if _, err := f.WriteString(lines[(i*perAck+j)%k]); err != nil {
						b.Fatal(err)
					}
				}
				ack()
			}
			b.StopTimer()
			fi, err := os.Stat(state)
			if err != nil {
				b.Fatal(err)
			}
			b.ReportMetric(float64(fi.Size()), "state-bytes")
			b.ReportMetric(float64(fi.Size())/float64(k), "state-B/key")
		})
	}
}
