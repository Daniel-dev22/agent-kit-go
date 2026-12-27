package intentq

import (
	"context"
	"fmt"
	"testing"
	"time"
)

// benchAttemptedClock advances the clock 2s and returns an Attempted time 1s before
// the new now: after the watermark (set when the queue was created) and not after now,
// so the watermark check passes and the insert is taken on the Attempted path.
func benchAttemptedClock(clk *benchClock) time.Time {
	clk.t = clk.t.Add(2 * time.Second)
	return clk.t.Add(-time.Second)
}

func BenchmarkEnqueueAttemptedNew(b *testing.B) {
	ctx := context.Background()
	q, _, clk := benchQueue(b, nil)
	attempted := benchAttemptedClock(clk)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_, _, created, err := q.Enqueue(ctx, Item{Key: fmt.Sprintf("att-new-%d", i), Kind: "clear", Attempted: attempted})
		if err != nil || !created {
			b.Fatalf("attempted enqueue new key %d: created=%v err=%v", i, created, err)
		}
	}
}

func BenchmarkEnqueueAttemptedDedupe(b *testing.B) {
	ctx := context.Background()
	q, _, clk := benchQueue(b, nil)
	attempted := benchAttemptedClock(clk)
	if _, _, created, err := q.Enqueue(ctx, Item{Key: "att-same", Kind: "clear", Attempted: attempted}); err != nil || !created {
		b.Fatalf("seed attempted enqueue: created=%v err=%v", created, err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_, _, created, err := q.Enqueue(ctx, Item{Key: "att-same", Kind: "clear", Attempted: attempted})
		if err != nil || created {
			b.Fatalf("attempted dedupe enqueue %d: created=%v err=%v", i, created, err)
		}
	}
}
