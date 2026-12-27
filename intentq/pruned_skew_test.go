package intentq

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"
)

// An older binary (after a rollback) writes updated_ms without MAX, so it can end
// below created_ms; the watermark must still cover the row's attempt.
func TestPrunedWatermarkCoversCreatedUnderALoweredUpdated(t *testing.T) {
	c := &clock{t: pruneEpoch}
	q := newQ(t, filepath.Join(t.TempDir(), "q.db"), c, func(cfg *Config) { cfg.Retention = time.Hour })
	c.advance(time.Minute)
	at := c.now()
	if _, created := prAttempt(t, q, "k", at); !created {
		t.Fatal("first attempt not created")
	}
	if _, err := q.db.Exec(`UPDATE intents SET state='done', updated_ms=?`, ms(at.Add(-30*time.Second))); err != nil {
		t.Fatal(err)
	}
	c.advance(2 * time.Hour)
	if n, err := q.Prune(context.Background()); err != nil || n != 1 {
		t.Fatalf("prune: n=%d err=%v", n, err)
	}
	prRefuse(t, q, "k", at)
}

// prRefuseAs asserts the enqueue is refused with want and stores no row.
func prRefuseAs(t *testing.T, q *Queue, key string, at time.Time, want error) {
	t.Helper()
	id, st, created, err := q.Enqueue(context.Background(), Item{Key: key, Kind: "clear", Attempted: at})
	if !errors.Is(err, want) {
		t.Fatalf("attempted enqueue %s at %v: want %v, got id=%d state=%q created=%v err=%v", key, at, want, id, st, created, err)
	}
	if id != 0 || created {
		t.Fatalf("refused enqueue %s returned id=%d created=%v", key, id, created)
	}
	if n := prRows(t, q, key); n != 0 {
		t.Fatalf("refused enqueue %s left %d row(s)", key, n)
	}
}

// prRow enqueues key k with subject s at the clock's time and returns its id.
func prRow(t *testing.T, q *Queue) int64 {
	t.Helper()
	id, _, created, err := q.Enqueue(context.Background(), Item{Key: "k", Kind: "clear", Subject: "s"})
	if err != nil || !created {
		t.Fatalf("plain enqueue: created=%v err=%v", created, err)
	}
	return id
}

// prClaim claims the oldest pending row, which must be id, under owner w.
func prClaim(t *testing.T, q *Queue, id int64) {
	t.Helper()
	got, err := q.Claim(context.Background(), "w", time.Minute)
	if err != nil || got == nil || got.ID != id {
		t.Fatalf("claim: want id %d, got %+v err=%v", id, got, err)
	}
}

func prSetUpdated(t *testing.T, q *Queue, v time.Time) {
	t.Helper()
	if _, err := q.db.Exec(`UPDATE intents SET updated_ms=?`, ms(v)); err != nil {
		t.Fatal(err)
	}
}

func prUpdated(t *testing.T, q *Queue, key string) int64 {
	t.Helper()
	var v int64
	if err := q.db.QueryRow(`SELECT updated_ms FROM intents WHERE key=?`, key).Scan(&v); err != nil {
		t.Fatal(err)
	}
	return v
}

func TestPrunedDedupeHitSurvivesClockStepBack(t *testing.T) {
	ctx := context.Background()
	c := &clock{t: pruneEpoch}
	q := newQ(t, filepath.Join(t.TempDir(), "q.db"), c, func(cfg *Config) { cfg.Retention = time.Hour })
	c.advance(100 * time.Second)
	id, _, created, err := q.Enqueue(ctx, Item{Key: "k", Kind: "clear"})
	if err != nil || !created {
		t.Fatalf("plain enqueue: created=%v err=%v", created, err)
	}
	at := pruneEpoch.Add(150 * time.Second)
	c.t = pruneEpoch.Add(150 * time.Second)
	if id2, created2 := prAttempt(t, q, "k", at); created2 || id2 != id {
		t.Fatalf("dedupe hit at +150s: id=%d/%d created=%v", id, id2, created2)
	}
	c.t = pruneEpoch.Add(140 * time.Second)
	if id3, created3 := prAttempt(t, q, "k", at); created3 || id3 != id {
		t.Fatalf("resend after clock step back: id=%d/%d created=%v", id, id3, created3)
	}
	prFinishDone(t, q, id)
	c.advance(2 * time.Hour)
	if n, err := q.Prune(ctx); err != nil || n != 1 {
		t.Fatalf("prune: n=%d err=%v", n, err)
	}
	prRefuse(t, q, "k", at)
}

func TestPrunedWritersNeverLowerUpdated(t *testing.T) {
	ctx := context.Background()
	cases := []struct {
		name  string
		setup func(t *testing.T, q *Queue, c *clock) int64
		write func(q *Queue, c *clock, id int64) (bool, error)
	}{
		{
			name: "Claim",
			setup: func(t *testing.T, q *Queue, c *clock) int64 {
				return prRow(t, q)
			},
			write: func(q *Queue, c *clock, id int64) (bool, error) {
				got, err := q.Claim(ctx, "w", time.Minute)
				return got != nil && got.ID == id, err
			},
		},
		{
			name: "Finish",
			setup: func(t *testing.T, q *Queue, c *clock) int64 {
				id := prRow(t, q)
				prClaim(t, q, id)
				return id
			},
			write: func(q *Queue, c *clock, id int64) (bool, error) {
				err := q.Finish(ctx, id, "w", Done, "ok")
				return err == nil, err
			},
		},
		{
			name: "Defer",
			setup: func(t *testing.T, q *Queue, c *clock) int64 {
				id := prRow(t, q)
				prClaim(t, q, id)
				return id
			},
			write: func(q *Queue, c *clock, id int64) (bool, error) {
				err := q.Defer(ctx, id, "w", c.now().Add(time.Minute), "wait")
				return err == nil, err
			},
		},
		{
			name: "RecoverExpiredLease",
			setup: func(t *testing.T, q *Queue, c *clock) int64 {
				id := prRow(t, q)
				prClaim(t, q, id)
				c.advance(2 * time.Minute)
				return id
			},
			write: func(q *Queue, c *clock, id int64) (bool, error) {
				out, err := q.Recover(ctx)
				return len(out) == 1 && out[0].ID == id && out[0].State == Uncertain, err
			},
		},
		{
			name: "RecoverExpiredTTL",
			setup: func(t *testing.T, q *Queue, c *clock) int64 {
				id := prRow(t, q)
				c.advance(2 * time.Hour)
				return id
			},
			write: func(q *Queue, c *clock, id int64) (bool, error) {
				out, err := q.Recover(ctx)
				return len(out) == 1 && out[0].ID == id && out[0].State == Expired, err
			},
		},
		{
			name: "Wake",
			setup: func(t *testing.T, q *Queue, c *clock) int64 {
				id := prRow(t, q)
				if _, err := q.db.Exec(`UPDATE intents SET next_ms=?`, ms(c.now().Add(time.Hour))); err != nil {
					t.Fatal(err)
				}
				return id
			},
			write: func(q *Queue, c *clock, id int64) (bool, error) {
				n, err := q.Wake(ctx, "s")
				return n == 1, err
			},
		},
		{
			name: "WakeAll",
			setup: func(t *testing.T, q *Queue, c *clock) int64 {
				id := prRow(t, q)
				if _, err := q.db.Exec(`UPDATE intents SET next_ms=?`, ms(c.now().Add(time.Hour))); err != nil {
					t.Fatal(err)
				}
				return id
			},
			write: func(q *Queue, c *clock, id int64) (bool, error) {
				n, err := q.WakeAll(ctx)
				return n == 1, err
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := &clock{t: pruneEpoch}
			q := newQ(t, filepath.Join(t.TempDir(), "q.db"), c, nil)
			id := tc.setup(t, q, c)
			want := c.now().Add(time.Hour)
			prSetUpdated(t, q, want)
			changed, err := tc.write(q, c, id)
			if err != nil {
				t.Fatal(err)
			}
			if !changed {
				t.Fatal("writer changed no row")
			}
			if got := prUpdated(t, q, "k"); got != ms(want) {
				t.Fatalf("updated_ms=%d want %d: writer lowered the prune watermark input", got, ms(want))
			}
		})
	}
}

func TestPrunedAttemptSkewBound(t *testing.T) {
	ctx := context.Background()
	c := &clock{t: pruneEpoch}
	q := newQ(t, filepath.Join(t.TempDir(), "q.db"), c, nil)
	id := prRow(t, q)
	before := prUpdated(t, q, "k")
	far := c.now().Add(25 * time.Hour)
	if _, _, created, err := q.Enqueue(ctx, Item{Key: "k", Kind: "clear", Attempted: far}); !errors.Is(err, ErrMaybePruned) || created {
		t.Fatalf("25h ahead: created=%v err=%v want ErrMaybePruned", created, err)
	}
	if got := prUpdated(t, q, "k"); got != before {
		t.Fatalf("25h refusal moved updated_ms from %d to %d", before, got)
	}
	near := c.now().Add(23 * time.Hour)
	if id2, created := prAttempt(t, q, "k", near); created || id2 != id {
		t.Fatalf("23h ahead: id=%d/%d created=%v want existing row", id, id2, created)
	}
	if got := prUpdated(t, q, "k"); got != ms(near) {
		t.Fatalf("23h attempt: updated_ms=%d want %d", got, ms(near))
	}

	// Separate queue: a refused 25h attempt must not hold back the prune or the watermark.
	c2 := &clock{t: pruneEpoch}
	q2 := newQ(t, filepath.Join(t.TempDir(), "q2.db"), c2, func(cfg *Config) { cfg.Retention = time.Hour })
	id3 := prRow(t, q2)
	if _, _, created, err := q2.Enqueue(ctx, Item{Key: "k", Kind: "clear", Attempted: c2.now().Add(25 * time.Hour)}); !errors.Is(err, ErrMaybePruned) || created {
		t.Fatalf("separate queue 25h ahead: created=%v err=%v", created, err)
	}
	prClaim(t, q2, id3)
	if err := q2.Finish(ctx, id3, "w", Done, "ok"); err != nil {
		t.Fatal(err)
	}
	c2.advance(2 * time.Hour)
	if n, err := q2.Prune(ctx); err != nil || n != 1 {
		t.Fatalf("prune after refused 25h attempt: n=%d err=%v", n, err)
	}
	c2.advance(time.Minute)
	if _, _, created, err := q2.Enqueue(ctx, Item{Key: "other", Kind: "clear", Attempted: c2.now()}); err != nil || !created {
		t.Fatalf("unrelated attempt after prune: created=%v err=%v", created, err)
	}
}

func TestPrunedAheadOfClockIsRetryable(t *testing.T) {
	c := &clock{t: pruneEpoch}
	q := newQ(t, filepath.Join(t.TempDir(), "q.db"), c, nil)
	// Age the database past maxAttemptSkew so the refusal is ErrAttemptAhead, not ErrMaybePruned.
	c.advance(maxAttemptSkew + time.Hour)
	at := c.now().Add(time.Second)
	prRefuseAs(t, q, "k", at, ErrAttemptAhead)
	c.advance(2 * time.Second)
	if _, created := prAttempt(t, q, "k", at); !created {
		t.Fatal("same Attempted after the clock caught up must create")
	}
}

// A row created at or after the attempt already covers it, even when the clock has stepped
// back more than maxAttemptSkew and the attempt is far ahead of it: nothing is written.
func TestPrunedExistingRowCoveringAttemptSurvivesLargeStepBack(t *testing.T) {
	c := &clock{t: pruneEpoch}
	q := newQ(t, filepath.Join(t.TempDir(), "q.db"), c, nil)
	c.advance(25 * time.Hour)
	id := prRow(t, q)
	before := prUpdated(t, q, "k")
	c.advance(-(maxAttemptSkew + time.Hour)) // clock now sits 25h before the row's creation
	id2, created := prAttempt(t, q, "k", pruneEpoch.Add(25*time.Hour))
	if created || id2 != id {
		t.Fatalf("covered attempt after step back: id=%d/%d created=%v want existing row", id, id2, created)
	}
	if got := prUpdated(t, q, "k"); got != before {
		t.Fatalf("covered attempt moved updated_ms from %d to %d", before, got)
	}
}

// The skew bound is inclusive: an attempt exactly maxAttemptSkew ahead is accepted or waited
// for, and one millisecond past it is ErrMaybePruned. Checked with no row and with an older row.
func TestPrunedSkewBoundaryIsInclusive(t *testing.T) {
	ctx := context.Background()
	newAged := func(t *testing.T, withRow bool) (*Queue, *clock) {
		c := &clock{t: pruneEpoch}
		q := newQ(t, filepath.Join(t.TempDir(), "q.db"), c, nil)
		c.advance(maxAttemptSkew + time.Hour)
		if withRow {
			prRow(t, q)
		}
		return q, c
	}
	t.Run("no row", func(t *testing.T) {
		q, c := newAged(t, false)
		prRefuseAs(t, q, "k", c.now().Add(maxAttemptSkew), ErrAttemptAhead)
		prRefuseAs(t, q, "k2", c.now().Add(maxAttemptSkew+time.Millisecond), ErrMaybePruned)
	})
	t.Run("older row", func(t *testing.T) {
		q, c := newAged(t, true)
		if _, created := prAttempt(t, q, "k", c.now().Add(maxAttemptSkew)); created {
			t.Fatal("older row at the skew boundary must return the existing row")
		}
		if _, _, created, err := q.Enqueue(ctx, Item{Key: "k", Kind: "clear", Attempted: c.now().Add(maxAttemptSkew + time.Millisecond)}); !errors.Is(err, ErrMaybePruned) || created {
			t.Fatalf("older row one ms past the boundary: created=%v err=%v want ErrMaybePruned", created, err)
		}
	})
}

// A database recreated just before an accepted attempt has lost the row that accepted it.
// Resending the same Attempted must be refused and must not insert a row.
func TestPrunedRecreatedDatabaseRefusesResendOfAcceptedAttempt(t *testing.T) {
	c := &clock{t: pruneEpoch}
	q := newQ(t, filepath.Join(t.TempDir(), "q.db"), c, nil)
	c.advance(maxAttemptSkew + time.Hour)
	at := c.now()
	if _, created := prAttempt(t, q, "k", at); !created {
		t.Fatal("accepted attempt must create")
	}
	c2 := &clock{t: at.Add(-time.Second)}
	q2 := newQ(t, filepath.Join(t.TempDir(), "recreated.db"), c2, nil)
	prRefuse(t, q2, "k", at)
}

// Control: an aged database refuses an attempt ahead of the clock, then stores exactly one
// row once the clock passes it.
func TestPrunedAgedDatabaseInsertsOnceAfterClockCatchesUp(t *testing.T) {
	c := &clock{t: pruneEpoch}
	q := newQ(t, filepath.Join(t.TempDir(), "q.db"), c, nil)
	c.advance(maxAttemptSkew + time.Hour)
	at := c.now().Add(time.Second)
	prRefuseAs(t, q, "k", at, ErrAttemptAhead)
	c.advance(2 * time.Second)
	if _, created := prAttempt(t, q, "k", at); !created {
		t.Fatal("attempt after the clock caught up must create")
	}
	if _, created := prAttempt(t, q, "k", at); created {
		t.Fatal("resend after the insert must not create a second row")
	}
	if n := prRows(t, q, "k"); n != 1 {
		t.Fatalf("rows after attempt and resend: %d want 1", n)
	}
}

// "Ahead" is retryable only for an attempt strictly more than maxAttemptSkew after the
// database was opened.
func TestPrunedAheadNeedsAnAgeStrictlyOverTheSkew(t *testing.T) {
	c := &clock{t: pruneEpoch}
	q := newQ(t, filepath.Join(t.TempDir(), "q.db"), c, nil)
	c.advance(maxAttemptSkew - time.Second)
	at := pruneEpoch.Add(maxAttemptSkew)
	prRefuseAs(t, q, "k", at, ErrMaybePruned)
	prRefuseAs(t, q, "k", at.Add(time.Millisecond), ErrAttemptAhead)
}

// Reopening an existing database must leave opened_ms as first written.
func TestPrunedReopenKeepsOpenedMs(t *testing.T) {
	path := filepath.Join(t.TempDir(), "q.db")
	newQ(t, path, &clock{t: pruneEpoch}, nil)
	q := newQ(t, path, &clock{t: pruneEpoch.Add(time.Hour)}, nil)
	var opened int64
	if err := q.db.QueryRow(`SELECT opened_ms FROM intents_pruned WHERE id=1`).Scan(&opened); err != nil {
		t.Fatal(err)
	}
	if opened != ms(pruneEpoch) {
		t.Fatalf("reopen moved opened_ms to %d want %d", opened, ms(pruneEpoch))
	}
}

func TestPrunedWatermarkBeatsAhead(t *testing.T) {
	c := &clock{t: pruneEpoch}
	q := newQ(t, filepath.Join(t.TempDir(), "q.db"), c, nil)
	if _, err := q.db.Exec(`UPDATE intents_pruned SET through_ms=?`, ms(c.now().Add(time.Hour))); err != nil {
		t.Fatal(err)
	}
	prRefuseAs(t, q, "k", c.now().Add(time.Second), ErrMaybePruned)

	c2 := &clock{t: pruneEpoch}
	q2 := newQ(t, filepath.Join(t.TempDir(), "q2.db"), c2, nil)
	if _, err := q2.db.Exec(`DELETE FROM intents_pruned`); err != nil {
		t.Fatal(err)
	}
	prRefuseAs(t, q2, "k", c2.now().Add(time.Second), ErrMaybePruned)
}
