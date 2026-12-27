package intentq

import (
	"context"
	"database/sql"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	_ "modernc.org/sqlite"
)

// benchClock is a fixed, hand-advanced clock for benchmarks (bench-local so this
// file compiles alone next to any version of the existing test files).
type benchClock struct{ t time.Time }

func (c *benchClock) now() time.Time { return c.t }

// benchQueue opens a fresh file-backed queue (WAL + busy_timeout, the production
// shape) in a temp dir. The returned db is for benchmark setup SQL only.
func benchQueue(b testing.TB, mod func(*Config)) (*Queue, *sql.DB, *benchClock) {
	b.Helper()
	c := &benchClock{t: time.Unix(1_000_000, 0)}
	cfg := Config{Table: "intents", DefaultTTL: time.Hour, Now: c.now}
	if mod != nil {
		mod(&cfg)
	}
	db, err := sql.Open("sqlite", filepath.Join(b.TempDir(), "q.db")+"?_pragma=journal_mode(WAL)&_pragma=busy_timeout(5000)&_pragma=synchronous(NORMAL)")
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = db.Close() })
	q, err := New(context.Background(), db, cfg)
	if err != nil {
		b.Fatal(err)
	}
	return q, db, c
}

func BenchmarkEnqueueNew(b *testing.B) {
	ctx := context.Background()
	q, _, _ := benchQueue(b, nil)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_, _, created, err := q.Enqueue(ctx, Item{Key: fmt.Sprintf("new-%d", i), Kind: "clear"})
		if err != nil || !created {
			b.Fatalf("enqueue new key %d: created=%v err=%v", i, created, err)
		}
	}
}

func BenchmarkEnqueueDedupe(b *testing.B) {
	ctx := context.Background()
	q, _, _ := benchQueue(b, nil)
	if _, _, created, err := q.Enqueue(ctx, Item{Key: "same", Kind: "clear"}); err != nil || !created {
		b.Fatalf("seed enqueue: created=%v err=%v", created, err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_, _, created, err := q.Enqueue(ctx, Item{Key: "same", Kind: "clear"})
		if err != nil || created {
			b.Fatalf("dedupe enqueue %d: created=%v err=%v", i, created, err)
		}
	}
}

func BenchmarkPruneIdle(b *testing.B) {
	ctx := context.Background()
	q, _, _ := benchQueue(b, func(c *Config) { c.Retention = time.Hour })
	for i := 0; i < 1000; i++ {
		if _, _, _, err := q.Enqueue(ctx, Item{Key: fmt.Sprintf("idle-%d", i), Kind: "clear"}); err != nil {
			b.Fatal(err)
		}
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		n, err := q.Prune(ctx)
		if err != nil || n != 0 {
			b.Fatalf("prune idle %d: deleted=%d err=%v", i, n, err)
		}
	}
}

func BenchmarkPruneDelete100(b *testing.B) {
	ctx := context.Background()
	q, db, clk := benchQueue(b, func(c *Config) { c.Retention = time.Hour })
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		b.StopTimer()
		for j := 0; j < 100; j++ {
			if _, _, _, err := q.Enqueue(ctx, Item{Key: fmt.Sprintf("del-%d-%d", i, j), Kind: "clear"}); err != nil {
				b.Fatal(err)
			}
		}
		// Terminal and older than Retention: Prune must delete these by age.
		old := clk.t.Add(-2 * time.Hour).UnixMilli()
		if _, err := db.ExecContext(ctx, `UPDATE intents SET state='done', updated_ms=? WHERE state='pending'`, old); err != nil {
			b.Fatal(err)
		}
		b.StartTimer()
		n, err := q.Prune(ctx)
		if err != nil || n != 100 {
			b.Fatalf("prune delete100 %d: deleted=%d err=%v", i, n, err)
		}
	}
}
