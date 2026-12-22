package journal

import (
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"testing"
	"time"
)

// TestExcludeAllDrainAllocs drains the benchmark-sized journal with every entry
// excluded (the BenchmarkJournalReadExclude one_hit_all shape). Excluded entries
// must not allocate per entry: the arena and value slab keep the chunks they took
// for the next entry instead of dropping one 64 KiB chunk per excluded entry.
func TestExcludeAllDrainAllocs(t *testing.T) {
	if raceEnabled {
		t.Skip("allocation counts are not valid under the race detector (run without -race)")
	}
	dir := t.TempDir()
	s := newJ(true, false, 5, 1, 1_000_000)
	s.unitOf = func(int) string { return "k3s.service" }
	for i := 0; i < benchEntries; i++ {
		s.add(benchMessage(i))
	}
	path := filepath.Join(dir, "system.journal")
	s.write(t, path)

	last := uint64(1_000_000 + (benchEntries-1)*1000)
	now := func() time.Time { return time.UnixMicro(int64(last)) }
	state := filepath.Join(t.TempDir(), "state.json")
	if err := os.WriteFile(state, []byte(benchStateJSON), 0o600); err != nil {
		t.Fatal(err)
	}
	j, err := New(Config{StatePath: state, Dirs: []string{dir}, Fields: DefaultFields,
		ExcludeUnits: []string{"k3s.service"}, ReplayMaxEntries: benchEntries * 2, ReplayMaxAge: 24 * time.Hour, Now: now})
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()

	// A Poll that delivers nothing returns nil even when it read and excluded many
	// entries and advanced the cursor, so nil does not mean the end of the journal.
	// Drain until a Poll reads nothing new.
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	delivered := 0
	readBefore := uint64(0)
	for {
		batch, err := j.Poll()
		if err != nil {
			t.Fatal(err)
		}
		if batch != nil {
			delivered += len(batch.Entries)
			if err := j.Ack(batch); err != nil {
				t.Fatal(err)
			}
			continue
		}
		read := j.Stats().EntriesRead
		if read == readBefore {
			break
		}
		readBefore = read
	}
	runtime.ReadMemStats(&after)

	st := j.Stats()
	if delivered != 0 {
		t.Fatalf("delivered %d entries, want 0", delivered)
	}
	if st.Excluded != benchEntries {
		t.Fatalf("Stats.Excluded = %d, want %d", st.Excluded, benchEntries)
	}
	if st.EntriesEmitted != 0 {
		t.Fatalf("Stats.EntriesEmitted = %d, want 0", st.EntriesEmitted)
	}
	perEntry := float64(after.Mallocs-before.Mallocs) / benchEntries
	t.Logf("allocs per excluded entry: %s", strconv.FormatFloat(perEntry, 'f', 4, 64))
	if perEntry >= 0.1 {
		t.Fatalf("allocs per excluded entry = %.4f, want < 0.1", perEntry)
	}
}

// TestArenaRelease covers the arena mark/release contract: a release in the same
// chunk rewinds the length and keeps the chunk; a release across a chunk boundary
// keeps the new chunk, empty, so the next copy does not allocate.
func TestArenaRelease(t *testing.T) {
	t.Run("same_chunk_rewinds", func(t *testing.T) {
		var a arena
		a.copy([]byte("0123456789"))
		first := &a.cur[0]
		m := a.mark()
		a.copy([]byte("abcdefghij"))
		a.release(m)
		if len(a.cur) != 10 {
			t.Fatalf("len after release = %d, want 10", len(a.cur))
		}
		if &a.cur[0] != first {
			t.Fatal("release in the same chunk changed the chunk")
		}
	})

	t.Run("new_chunk_kept_empty", func(t *testing.T) {
		var a arena
		m := a.mark()
		a.copy([]byte("0123456789"))
		a.release(m)
		if len(a.cur) != 0 {
			t.Fatalf("len after release = %d, want 0", len(a.cur))
		}
		if cap(a.cur) < 64<<10 {
			t.Fatalf("cap after release = %d, want >= %d", cap(a.cur), 64<<10)
		}
		v := []byte("0123456789")
		if allocs := testing.AllocsPerRun(100, func() {
			a.copy(v)
			a.release(m)
		}); allocs != 0 {
			t.Fatalf("copy after release allocates %v per run, want 0", allocs)
		}
	})
}

// TestValSlabReleaseReuses checks that a released slab slice is handed out again
// by the next take, cleared.
func TestValSlabReleaseReuses(t *testing.T) {
	v := valSlab{n: 3}
	s1 := v.take()
	s1[0] = []byte("x")
	s1[2] = []byte("y")
	v.release(s1)
	s2 := v.take()
	if len(s2) != 3 {
		t.Fatalf("take returned %d values, want 3", len(s2))
	}
	if &s2[0] != &s1[0] {
		t.Fatal("take after release did not reuse the backing slice")
	}
	for i, val := range s2 {
		if val != nil {
			t.Fatalf("value %d not cleared after release: %q", i, val)
		}
	}
}
