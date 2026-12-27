package intentq

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

var pruneEpoch = time.Unix(1_000_000, 0)

// prAttempt enqueues with Attempted set and requires a usable result.
func prAttempt(t *testing.T, q *Queue, key string, at time.Time) (int64, bool) {
	t.Helper()
	id, _, created, err := q.Enqueue(context.Background(), Item{Key: key, Kind: "clear", Attempted: at})
	if err != nil {
		t.Fatalf("attempted enqueue %s at %v: %v", key, at, err)
	}
	return id, created
}

// prRefuse asserts the enqueue is refused with ErrMaybePruned and stores no row.
func prRefuse(t *testing.T, q *Queue, key string, at time.Time) {
	t.Helper()
	id, st, created, err := q.Enqueue(context.Background(), Item{Key: key, Kind: "clear", Attempted: at})
	if !errors.Is(err, ErrMaybePruned) {
		t.Fatalf("attempted enqueue %s at %v: want ErrMaybePruned, got id=%d state=%q created=%v err=%v", key, at, id, st, created, err)
	}
	if id != 0 || created {
		t.Fatalf("refused enqueue %s returned id=%d created=%v", key, id, created)
	}
	if n := prRows(t, q, key); n != 0 {
		t.Fatalf("refused enqueue %s left %d row(s)", key, n)
	}
}

func prRows(t *testing.T, q *Queue, key string) int {
	t.Helper()
	var n int
	if err := q.db.QueryRow(`SELECT COUNT(*) FROM intents WHERE key=?`, key).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func prThrough(t *testing.T, q *Queue) int64 {
	t.Helper()
	var v int64
	if err := q.db.QueryRow(`SELECT through_ms FROM intents_pruned WHERE id=1`).Scan(&v); err != nil {
		t.Fatal(err)
	}
	return v
}

// prFinishDone claims the oldest pending row (which must be id) and finishes it Done.
func prFinishDone(t *testing.T, q *Queue, id int64) {
	t.Helper()
	ctx := context.Background()
	got, err := q.Claim(ctx, "w", time.Minute)
	if err != nil || got == nil || got.ID != id {
		t.Fatalf("claim: want id %d, got %+v err=%v", id, got, err)
	}
	if err := q.Finish(ctx, id, "w", Done, "ok"); err != nil {
		t.Fatal(err)
	}
}

func TestPrunedAttemptedAtOrBeforeWatermarkRefused(t *testing.T) {
	c := &clock{t: pruneEpoch}
	q := newQ(t, filepath.Join(t.TempDir(), "q.db"), c, nil)
	c.advance(time.Minute)
	cases := []struct {
		name string
		at   time.Time
	}{
		{"equal to watermark", pruneEpoch},
		{"before watermark", pruneEpoch.Add(-time.Second)},
	}
	for i, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			prRefuse(t, q, fmt.Sprintf("k%d", i), tc.at)
		})
	}
}

func TestPrunedAttemptedAfterWatermarkCreatedOnce(t *testing.T) {
	c := &clock{t: pruneEpoch}
	q := newQ(t, filepath.Join(t.TempDir(), "q.db"), c, nil)
	c.advance(time.Minute)
	at := pruneEpoch.Add(30 * time.Second)
	id1, created1 := prAttempt(t, q, "k", at)
	if !created1 {
		t.Fatal("first attempted enqueue after the watermark must create")
	}
	id2, created2 := prAttempt(t, q, "k", at)
	if created2 || id2 != id1 {
		t.Fatalf("resend must return the same id: id=%d/%d created=%v", id1, id2, created2)
	}
}

func TestPrunedDoneThenPrunedRefusesResend(t *testing.T) {
	ctx := context.Background()
	c := &clock{t: pruneEpoch}
	q := newQ(t, filepath.Join(t.TempDir(), "q.db"), c, func(cfg *Config) { cfg.Retention = time.Minute })
	c.advance(time.Minute)
	at := pruneEpoch.Add(30 * time.Second)
	id, created := prAttempt(t, q, "k", at)
	if !created {
		t.Fatal("attempted enqueue must create")
	}
	prFinishDone(t, q, id)
	c.advance(10 * time.Minute)
	if n, err := q.Prune(ctx); err != nil || n != 1 {
		t.Fatalf("prune: n=%d err=%v", n, err)
	}
	if n := prRows(t, q, "k"); n != 0 {
		t.Fatalf("row survived prune: %d", n)
	}
	prRefuse(t, q, "k", at)
}

func TestPrunedAttemptedLaterThanNowRefused(t *testing.T) {
	c := &clock{t: pruneEpoch}
	q := newQ(t, filepath.Join(t.TempDir(), "q.db"), c, nil)
	// Age the database past maxAttemptSkew so that "no row" is known to mean never queued.
	c.advance(maxAttemptSkew + time.Minute)
	prRefuseAs(t, q, "k", c.now().Add(time.Second), ErrAttemptAhead)
}

func TestPrunedClockStepBackBeforeFinishStillRefused(t *testing.T) {
	ctx := context.Background()
	c := &clock{t: pruneEpoch}
	q := newQ(t, filepath.Join(t.TempDir(), "q.db"), c, func(cfg *Config) { cfg.Retention = time.Minute })
	c.advance(time.Minute)
	at := pruneEpoch.Add(30 * time.Second)
	id, created := prAttempt(t, q, "k", at)
	if !created {
		t.Fatal("attempted enqueue must create")
	}
	got, err := q.Claim(ctx, "w", time.Minute)
	if err != nil || got == nil || got.ID != id {
		t.Fatalf("claim: got %+v err=%v", got, err)
	}
	c.t = pruneEpoch.Add(10 * time.Second) // clock steps back below the attempt
	if err := q.Finish(ctx, id, "w", Done, "ok"); err != nil {
		t.Fatal(err)
	}
	c.t = pruneEpoch.Add(10 * time.Minute)
	if n, err := q.Prune(ctx); err != nil || n != 1 {
		t.Fatalf("prune: n=%d err=%v", n, err)
	}
	prRefuse(t, q, "k", at)
}

func TestPrunedRawDeleteMovesWatermarkForwardOnly(t *testing.T) {
	c := &clock{t: pruneEpoch}
	q := newQ(t, filepath.Join(t.TempDir(), "q.db"), c, nil)
	seed := prThrough(t, q)
	c.advance(time.Minute)
	if _, _, _, err := q.Enqueue(context.Background(), Item{Key: "old", Kind: "clear"}); err != nil {
		t.Fatal(err)
	}
	c.advance(time.Minute)
	if _, _, _, err := q.Enqueue(context.Background(), Item{Key: "new", Kind: "clear"}); err != nil {
		t.Fatal(err)
	}
	if _, err := q.db.Exec(`DELETE FROM intents WHERE key='new'`); err != nil {
		t.Fatal(err)
	}
	newer := ms(c.now())
	if got := prThrough(t, q); got != newer || got <= seed {
		t.Fatalf("after deleting newer row: through=%d want %d (seed %d)", got, newer, seed)
	}
	if _, err := q.db.Exec(`DELETE FROM intents WHERE key='old'`); err != nil {
		t.Fatal(err)
	}
	if got := prThrough(t, q); got != newer {
		t.Fatalf("watermark went backwards after deleting older row: through=%d want %d", got, newer)
	}
}

func TestPrunedRestartDoesNotReseedAndDedupes(t *testing.T) {
	path := filepath.Join(t.TempDir(), "q.db")
	c := &clock{t: pruneEpoch}
	q1 := newQ(t, path, c, nil)
	seed := prThrough(t, q1)
	c.advance(time.Minute)
	at := pruneEpoch.Add(30 * time.Second)
	id1, created := prAttempt(t, q1, "crash", at) // crash-recent row
	if !created {
		t.Fatal("attempted enqueue must create")
	}
	c.advance(time.Minute)
	q2 := newQ(t, path, c, nil) // restart
	if got := prThrough(t, q2); got != seed {
		t.Fatalf("restart re-seeded the watermark: through=%d want %d", got, seed)
	}
	id2, created2 := prAttempt(t, q2, "crash", at)
	if created2 || id2 != id1 {
		t.Fatalf("crash-recent row must dedupe after restart: id=%d/%d created=%v", id1, id2, created2)
	}
	at2 := pruneEpoch.Add(90 * time.Second)
	id3, created3 := prAttempt(t, q2, "fresh", at2)
	if !created3 {
		t.Fatal("resend with no row and attempted after the watermark must create")
	}
	id4, created4 := prAttempt(t, q2, "fresh", at2)
	if created4 || id4 != id3 {
		t.Fatalf("fresh key must be created exactly once: id=%d/%d created=%v", id3, id4, created4)
	}
}

func TestPrunedUpgradedAndFreshDBSeedAtNow(t *testing.T) {
	c := &clock{t: pruneEpoch}
	path := filepath.Join(t.TempDir(), "q.db")
	q := newQ(t, path, c, nil)
	if _, err := q.db.Exec(`DROP TRIGGER intents_pruned_mark`); err != nil {
		t.Fatal(err)
	}
	if _, err := q.db.Exec(`DROP TABLE intents_pruned`); err != nil {
		t.Fatal(err)
	}
	c.advance(time.Hour)
	q2 := newQ(t, path, c, nil) // upgrade
	if got, want := prThrough(t, q2), ms(c.now()); got != want {
		t.Fatalf("upgraded watermark: through=%d want now %d", got, want)
	}
	var trig int
	if err := q2.db.QueryRow(`SELECT COUNT(*) FROM sqlite_master WHERE type='trigger' AND name='intents_pruned_mark'`).Scan(&trig); err != nil {
		t.Fatal(err)
	}
	if trig != 1 {
		t.Fatalf("upgrade did not recreate the prune trigger: count=%d", trig)
	}
	prRefuse(t, q2, "old", pruneEpoch.Add(30*time.Second))

	fresh := newQ(t, filepath.Join(t.TempDir(), "fresh.db"), c, nil)
	if got, want := prThrough(t, fresh), ms(c.now()); got != want {
		t.Fatalf("fresh watermark: through=%d want now %d", got, want)
	}
	prRefuse(t, fresh, "old", pruneEpoch.Add(30*time.Second))
}

func TestPrunedMissingWatermarkRowRefusesAttempted(t *testing.T) {
	c := &clock{t: pruneEpoch}
	q := newQ(t, filepath.Join(t.TempDir(), "q.db"), c, nil)
	c.advance(time.Minute)
	if _, err := q.db.Exec(`DELETE FROM intents_pruned`); err != nil {
		t.Fatal(err)
	}
	prRefuse(t, q, "k", pruneEpoch.Add(30*time.Second))
}

func TestPrunedDedupeHitBumpsUpdatedSoPruneCoversAttempt(t *testing.T) {
	ctx := context.Background()
	c := &clock{t: pruneEpoch}
	q := newQ(t, filepath.Join(t.TempDir(), "q.db"), c, func(cfg *Config) { cfg.Retention = time.Minute })
	c.advance(time.Minute) // row created at +1m
	id, _, _, err := q.Enqueue(ctx, Item{Key: "k", Kind: "clear"})
	if err != nil {
		t.Fatal(err)
	}
	prFinishDone(t, q, id)
	at := pruneEpoch.Add(65 * time.Second) // after the row's creation, before now
	c.advance(10 * time.Second)
	id2, created := prAttempt(t, q, "k", at) // dedupe hit on an older row
	if created || id2 != id {
		t.Fatalf("dedupe hit: id=%d/%d created=%v", id, id2, created)
	}
	c.advance(10 * time.Minute)
	if n, err := q.Prune(ctx); err != nil || n != 1 {
		t.Fatalf("prune: n=%d err=%v", n, err)
	}
	prRefuse(t, q, "k", at)
}

func TestPrunedConcurrentPruneNeverRecreatesKey(t *testing.T) {
	ctx := context.Background()
	c := &clock{t: pruneEpoch}
	q := newQ(t, filepath.Join(t.TempDir(), "q.db"), c, nil)
	const (
		rounds    = 4
		keys      = 32
		resenders = 4
	)
	var (
		createdTotal     atomic.Int64
		refused, existed atomic.Int64
	)
	// resend has every resender submit all keys with the round's Attempted, each starting at a different key.
	resend := func(t *testing.T, at time.Time, created []atomic.Int64) {
		var wg sync.WaitGroup
		for w := 0; w < resenders; w++ {
			wg.Add(1)
			go func(w int) {
				defer wg.Done()
				for j := 0; j < keys; j++ {
					i := (j + w*keys/resenders) % keys
					_, _, ok, err := q.Enqueue(ctx, Item{Key: fmt.Sprintf("k%d", i), Kind: "clear", Attempted: at})
					switch {
					case errors.Is(err, ErrMaybePruned):
						refused.Add(1)
					case err != nil:
						t.Errorf("enqueue k%d: %v", i, err)
					case ok:
						created[i].Add(1)
						createdTotal.Add(1)
					default:
						existed.Add(1)
					}
				}
			}(w)
		}
		wg.Wait()
	}
	// Run at least `rounds`, then keep going until the pruner has won a race once
	// (a resend refused with ErrMaybePruned) or 30s pass. Checked in aggregate below.
	deadline := time.Now().Add(30 * time.Second)
	for r := 0; r < rounds || (refused.Load() == 0 && time.Now().Before(deadline)); r++ {
		// The clock moves only between rounds, while no goroutine is running. The attempt is
		// 30s after the previous round's now, which is at or after the watermark that round left.
		c.advance(time.Minute)
		at := c.now().Add(-30 * time.Second)

		// Phase 1: each key is created by exactly one of the resenders, then finished Done.
		first := make([]atomic.Int64, keys)
		resend(t, at, first)
		finished := 0
		for {
			got, err := q.Claim(ctx, "w", time.Minute)
			if err != nil {
				t.Fatal(err)
			}
			if got == nil {
				break
			}
			if err := q.Finish(ctx, got.ID, "w", Done, "ok"); err != nil {
				t.Fatal(err)
			}
			finished++
		}
		if finished != keys {
			t.Fatalf("round %d: finished %d rows, want %d", r, finished, keys)
		}

		// Phase 2: the pruner deletes the Done rows while the resenders resend the same Attempted.
		resent := make([]atomic.Int64, keys)
		stop := make(chan struct{})
		var pruner sync.WaitGroup
		pruner.Add(1)
		go func() {
			defer pruner.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				if _, err := q.db.ExecContext(ctx, `DELETE FROM intents WHERE state='done'`); err != nil {
					t.Errorf("prune delete: %v", err)
					return
				}
			}
		}()
		resend(t, at, resent)
		close(stop)
		pruner.Wait()

		// Drain the rows the pruner did not reach, so every round starts with no rows.
		if _, err := q.db.Exec(`DELETE FROM intents WHERE state='done'`); err != nil {
			t.Fatal(err)
		}
		for i := 0; i < keys; i++ {
			if n := first[i].Load() + resent[i].Load(); n != 1 {
				t.Errorf("round %d key k%d created %d times for one attempt (first send %d, resend %d)",
					r, i, n, first[i].Load(), resent[i].Load())
			}
		}
	}
	if createdTotal.Load() == 0 {
		t.Fatal("no attempted enqueue created a row: the race was never exercised")
	}
	if refused.Load() == 0 {
		t.Fatal("the pruner never won the race: no resend was refused with ErrMaybePruned in 30s")
	}
	t.Logf("created=%d refused=%d existing=%d", createdTotal.Load(), refused.Load(), existed.Load())
}

func TestPrunedZeroAttemptedUnchangedWithFutureWatermark(t *testing.T) {
	ctx := context.Background()
	c := &clock{t: pruneEpoch}
	q := newQ(t, filepath.Join(t.TempDir(), "q.db"), c, nil)
	c.advance(time.Minute)
	if _, err := q.db.Exec(`UPDATE intents_pruned SET through_ms=?`, ms(c.now().Add(time.Hour))); err != nil {
		t.Fatal(err)
	}
	id, st, created, err := q.Enqueue(ctx, Item{Key: "z", Kind: "clear"})
	if err != nil || !created || st != Pending {
		t.Fatalf("zero Attempted must create as before: id=%d state=%q created=%v err=%v", id, st, created, err)
	}
	id2, _, created2, err := q.Enqueue(ctx, Item{Key: "z", Kind: "clear"})
	if err != nil || created2 || id2 != id {
		t.Fatalf("zero Attempted resend: id=%d/%d created=%v err=%v", id, id2, created2, err)
	}
}
