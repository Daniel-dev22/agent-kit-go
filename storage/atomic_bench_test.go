package storage

import (
	"bytes"
	"path/filepath"
	"testing"
)

// A 600-byte cursor-sized state payload, the size the logtail state file is
// written at on every Ack.
var atomicBenchPayload = bytes.Repeat([]byte("x"), 600)

// BenchmarkAtomicWriteJSON is the tmp+fsync+rename state write, with no
// parent-directory sync.
func BenchmarkAtomicWriteJSON(b *testing.B) {
	dst := filepath.Join(b.TempDir(), "state.json")
	b.ReportAllocs()
	b.SetBytes(int64(len(atomicBenchPayload)))
	for i := 0; i < b.N; i++ {
		if err := AtomicWriteJSON(dst, atomicBenchPayload); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkAtomicWriteJSONDurable is the same write plus the parent-directory
// fsync that makes the rename itself durable, so the difference between the two
// benchmarks is the cost of that directory sync.
func BenchmarkAtomicWriteJSONDurable(b *testing.B) {
	dst := filepath.Join(b.TempDir(), "state.json")
	b.ReportAllocs()
	b.SetBytes(int64(len(atomicBenchPayload)))
	for i := 0; i < b.N; i++ {
		if err := AtomicWriteJSONDurable(dst, atomicBenchPayload); err != nil {
			b.Fatal(err)
		}
	}
}
