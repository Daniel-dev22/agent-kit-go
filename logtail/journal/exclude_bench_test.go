package journal

import (
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"
)

// BenchmarkJournalReadExclude drains the BenchmarkJournalRead journal with
// Config.ExcludeUnits set, to price the per-entry unit check. Sub-benchmark
// names are stable so runs compare with benchstat.
func BenchmarkJournalReadExclude(b *testing.B) {
	k3s := func(int) string { return "k3s.service" }
	mixed := func(n int) string {
		if n%2 == 0 {
			return "k3s.service"
		}
		return "other.service"
	}
	for _, tc := range []struct {
		name    string
		unitOf  func(int) string
		exclude []string
		want    int
	}{
		{"none", k3s, nil, benchEntries},
		{"one_miss", k3s, []string{"other.service"}, benchEntries},
		{"three_miss", k3s, []string{"a.service", "b.service", "c.service"}, benchEntries},
		{"one_hit_all", k3s, []string{"k3s.service"}, 0},
		{"mixed_half", mixed, []string{"k3s.service"}, benchEntries / 2},
	} {
		b.Run(tc.name, func(b *testing.B) {
			benchExcludeRun(b, tc.unitOf, tc.exclude, tc.want)
		})
	}
}

// benchExcludeRun writes the synthetic journal once, then drains it from the
// start cursor with a fresh Journal and state file per iteration, asserting
// that exactly want entries survive the exclusion.
func benchExcludeRun(b *testing.B, unitOf func(int) string, exclude []string, want int) {
	dir := b.TempDir()
	s := newJ(true, false, 5, 1, 1_000_000)
	s.unitOf = unitOf
	var msgBytes int64
	for i := 0; i < benchEntries; i++ {
		m := benchMessage(i)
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
	for i := 0; i < b.N; i++ {
		b.StopTimer()
		state := filepath.Join(stateDir, "state-"+strconv.Itoa(i)+".json")
		if err := os.WriteFile(state, []byte(benchStateJSON), 0o600); err != nil {
			b.Fatal(err)
		}
		b.StartTimer()
		j, err := New(Config{StatePath: state, Dirs: []string{dir}, Fields: DefaultFields,
			ExcludeUnits: exclude, ReplayMaxEntries: benchEntries * 2, ReplayMaxAge: 24 * time.Hour, Now: now})
		if err != nil {
			b.Fatal(err)
		}
		entries := 0
		// Poll returns nil whenever it delivers nothing, even when it read, excluded
		// and advanced past entries, so drain until a Poll reads nothing new.
		for {
			before := j.Stats().EntriesRead
			batch, err := j.Poll()
			if err != nil {
				b.Fatal(err)
			}
			if batch != nil {
				entries += len(batch.Entries)
				if err := j.Ack(batch); err != nil {
					b.Fatal(err)
				}
			}
			if j.Stats().EntriesRead == before {
				break
			}
		}
		j.Close()
		if entries != want {
			b.Fatalf("delivered %d entries, want %d", entries, want)
		}
	}
	b.ReportMetric(float64(want), "entries/op")
}
