package journal

import (
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"
)

const (
	benchEntries   = 20_000
	benchMaxFile   = 32 << 20 // disk written per sub-benchmark is bounded by this
	benchStateJSON = `{"version":1,"set":true,"cursor":{"seqnum_id":"05000000000000000000000000000000","seqnum":0}}`
)

// benchMessage is deterministic, 100-400 bytes, so runs are comparable.
func benchMessage(i int) string {
	n := 100 + (i*37)%301
	b := make([]byte, 0, n+12)
	b = append(b, "entry "...)
	b = strconv.AppendInt(b, int64(i), 10)
	b = append(b, ' ')
	for k := 0; len(b) < n; k++ {
		b = append(b, 'a'+byte((i+k)%26))
	}
	return string(b)
}

// BenchmarkJournalRead drains a 20k-entry synthetic journal from the start
// cursor with a fresh Journal and state file per iteration.
func BenchmarkJournalRead(b *testing.B) {
	for _, tc := range []struct {
		name string
		zstd bool
		real bool // every MESSAGE is its own object holding a real zstd CLI frame
	}{{"plain", false, false}, {"zstd", true, false}, {"zstd-real", true, true}} {
		b.Run(tc.name, func(b *testing.B) {
			dir := b.TempDir()
			s := newJ(true, tc.zstd, 5, 1, 1_000_000)
			if tc.real {
				s.uniqueMsg = realMessageFrame
			}
			var msgBytes int64
			for i := 0; i < benchEntries; i++ {
				m := benchMessage(i)
				if tc.real {
					m = realBody
				}
				msgBytes += int64(len(m))
				s.add(m)
			}
			path := filepath.Join(dir, "system.journal")
			s.write(b, path)
			fi, err := os.Stat(path)
			if err != nil {
				b.Fatal(err)
			}
			if fi.Size() > benchMaxFile {
				b.Fatalf("bench journal is %d bytes, cap %d", fi.Size(), benchMaxFile)
			}
			last := uint64(1_000_000 + (benchEntries-1)*1000)
			now := func() time.Time { return time.UnixMicro(int64(last)) }
			stateDir := b.TempDir()

			b.SetBytes(msgBytes)
			b.ReportAllocs()
			b.ResetTimer()
			var entries int
			var decoded uint64
			for i := 0; i < b.N; i++ {
				b.StopTimer()
				state := filepath.Join(stateDir, "state-"+strconv.Itoa(i)+".json")
				if err := os.WriteFile(state, []byte(benchStateJSON), 0o600); err != nil {
					b.Fatal(err)
				}
				b.StartTimer()
				j, err := New(Config{StatePath: state, Dirs: []string{dir}, Fields: []string{"MESSAGE"},
					ReplayMaxEntries: benchEntries * 2, ReplayMaxAge: 24 * time.Hour, Now: now})
				if err != nil {
					b.Fatal(err)
				}
				entries = 0
				for {
					batch, err := j.Poll()
					if err != nil {
						b.Fatal(err)
					}
					if batch == nil {
						break
					}
					entries += len(batch.Entries)
					if err := j.Ack(batch); err != nil {
						b.Fatal(err)
					}
				}
				decoded = j.Stats().DecodedBytes
				j.Close()
				if entries != benchEntries {
					b.Fatalf("drained %d entries, want %d", entries, benchEntries)
				}
			}
			b.ReportMetric(float64(entries), "entries/op")
			b.ReportMetric(float64(decoded)/float64(entries), "decodedB/entry")
		})
	}
}
