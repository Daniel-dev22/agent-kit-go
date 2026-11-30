package storage

import (
	"errors"
	"syscall"
	"testing"
)

// The stage never chmods (a confined host may forbid fchmod), so a umask that strips
// bits from the requested mode must fail Finish loudly and publish nothing, instead of
// quietly shipping a narrower mode. Not parallel: umask is process-wide.
func TestOffsetStageFinishRefusesMaskedMode(t *testing.T) {
	r, dir := newTestRoot(t)
	old := syscall.Umask(0o077)
	st := mustStage(t, r, "m.txt", 2, OffsetOptions{ID: "mk", Mode: 0o644})
	syscall.Umask(old)
	putAll(t, st, "hi")
	_, err := st.Finish()
	if !errors.Is(err, ErrModeMasked) {
		t.Fatalf("Finish under umask 077 = %v, want ErrModeMasked", err)
	}
	if _, serr := r.Lstat("m.txt"); serr == nil {
		t.Fatalf("masked upload was published into %s", dir)
	}
}
