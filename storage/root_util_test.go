package storage

import (
	"bytes"
	"os"
	"path/filepath"
	"sync"
	"testing"
)

// Concurrent writers of one file each get their own temp: the survivor is exactly one writer's
// payload, never an interleaving, and no temp is left behind.
func TestRootWriteFileAtomicConcurrentWritersDoNotShareATemp(t *testing.T) {
	r, dir := newTestRoot(t)
	const writers = 32
	payloads := make([][]byte, writers)
	for i := range payloads {
		payloads[i] = bytes.Repeat([]byte{byte('a' + i%26)}, 256<<10)
	}
	var wg sync.WaitGroup
	for i := 0; i < writers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := rootWriteFileAtomic(r, "rec.json", payloads[i], 0o600); err != nil {
				t.Errorf("writer %d: %v", i, err)
			}
		}()
	}
	wg.Wait()
	got, err := os.ReadFile(filepath.Join(dir, "rec.json"))
	if err != nil {
		t.Fatal(err)
	}
	whole := false
	for _, p := range payloads {
		if bytes.Equal(got, p) {
			whole = true
		}
	}
	if !whole {
		t.Fatalf("rec.json is %d bytes and matches no single writer's payload", len(got))
	}
	if left, _ := filepath.Glob(filepath.Join(dir, "*.tmp")); len(left) != 0 {
		t.Fatalf("temps left behind: %v", left)
	}
}
