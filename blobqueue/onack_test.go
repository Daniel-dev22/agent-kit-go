package blobqueue

import (
	"context"
	"testing"
)

// OnAck must fire exactly once for an ack the queue applied and never for one it discarded, through a REAL
// Queue: this is the contract that lets a consumer count outcomes without re-implementing Ack validation.
func TestOnAckFiresOnlyForAppliedAcks(t *testing.T) {
	i := func(v int) *int { return &v }
	type want struct {
		fires, accepted, duplicate, dead, held int
		rowsLeft                               int64
	}
	cases := []struct {
		name string
		ack  func(seqs []uint64) Ack
		want want
	}{
		{"clean", func(s []uint64) Ack { return NewAck(4, 0) }, want{1, 4, 0, 0, 0, 0}},
		{"duplicates", func(s []uint64) Ack { return NewAck(1, 3) }, want{1, 1, 3, 0, 0, 0}},
		{"dead", func(s []uint64) Ack {
			return NewAck(2, 0, Rejection{Seq: s[0], Code: "schema"}, Rejection{Seq: s[1], Code: "schema"})
		}, want{1, 2, 0, 2, 0, 0}},
		{"held", func(s []uint64) Ack { return NewAck(3, 0, Rejection{Seq: s[0], Code: "busy", Retryable: true}) }, want{1, 3, 0, 0, 1, 1}},
		{"mixed", func(s []uint64) Ack {
			return NewAck(2, 0, Rejection{Seq: s[0], Code: "busy", Retryable: true}, Rejection{Seq: s[1], Code: "schema"})
		}, want{1, 2, 0, 1, 1, 1}},
		{"all held", func(s []uint64) Ack {
			return NewAck(0, 0, Rejection{s[0], "b", true}, Rejection{s[1], "b", true}, Rejection{s[2], "b", true}, Rejection{s[3], "b", true})
		}, want{1, 0, 0, 0, 4, 4}},
		{"nil counts", func(s []uint64) Ack { return Ack{} }, want{0, 0, 0, 0, 0, 4}},
		{"nil duplicate", func(s []uint64) Ack { return Ack{Accepted: i(4)} }, want{0, 0, 0, 0, 0, 4}},
		{"shortfall", func(s []uint64) Ack { return NewAck(3, 0) }, want{0, 0, 0, 0, 0, 4}},
		{"overcount", func(s []uint64) Ack { return NewAck(5, 0) }, want{0, 0, 0, 0, 0, 4}},
		{"negative", func(s []uint64) Ack { return NewAck(-1, 5) }, want{0, 0, 0, 0, 0, 4}},
		{"foreign seq", func(s []uint64) Ack { return NewAck(3, 0, Rejection{Seq: 9999, Code: "x"}) }, want{0, 0, 0, 0, 0, 4}},
		{"repeated seq", func(s []uint64) Ack {
			return NewAck(2, 0, Rejection{Seq: s[0], Code: "x"}, Rejection{Seq: s[0], Code: "x"})
		}, want{0, 0, 0, 0, 0, 4}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var outs []AckOutcome
			q, _ := newQ(t, Config{OnAck: func(o AckOutcome) { outs = append(outs, o) }})
			seqs := enq(t, q, 4, 10)
			rec := &recorder{ack: func([]Item) (Ack, error) { return tc.ack(seqs), nil }}
			_, _ = q.drainOnce(context.Background(), rec.send)
			if len(outs) != tc.want.fires {
				t.Fatalf("OnAck fired %d times, want %d", len(outs), tc.want.fires)
			}
			if tc.want.fires == 1 {
				o := outs[0]
				if o.Accepted != tc.want.accepted || o.Duplicate != tc.want.duplicate || len(o.Dead) != tc.want.dead || len(o.Held) != tc.want.held {
					t.Fatalf("outcome %+v, want %+v", o, tc.want)
				}
			}
			if got := q.Stats(context.Background()).Rows; got != tc.want.rowsLeft {
				t.Fatalf("rows left %d, want %d", got, tc.want.rowsLeft)
			}
		})
	}
}

// A valid ack whose delete fails is resent, so it must not be counted: the resend would count it again.
func TestOnAckSilentWhenDeleteFails(t *testing.T) {
	fired := 0
	q, _ := newQ(t, Config{OnAck: func(AckOutcome) { fired++ }})
	enq(t, q, 3, 10)
	rec := &recorder{}
	send := func(ctx context.Context, frame []byte) (Ack, error) {
		a, err := rec.send(ctx, frame)
		_ = q.db.Close() // the receiver stored the batch, then the local delete cannot run
		return a, err
	}
	if _, err := q.drainOnce(context.Background(), send); err == nil {
		t.Fatal("a failed delete must surface as an error so the batch is held and resent")
	}
	if fired != 0 {
		t.Fatalf("OnAck fired %d times for an ack that was not applied", fired)
	}
}
