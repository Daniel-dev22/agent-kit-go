package storage

import (
	"context"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"testing"
)

// Upload benchmarks. OFFSETSTAGE_BENCH_BYTES sets the file size (default
// 64 MiB; the Pi rig runs 4 GiB) and OFFSETSTAGE_BENCH_DIR the directory to
// write under (default b.TempDir(); point it at the SSD on the rig).

func benchSize(b *testing.B) int64 {
	if v := os.Getenv("OFFSETSTAGE_BENCH_BYTES"); v != "" {
		n, err := strconv.ParseInt(v, 10, 64)
		if err != nil || n <= 0 {
			b.Fatalf("OFFSETSTAGE_BENCH_BYTES=%q", v)
		}
		return n
	}
	return 64 << 20
}

func benchDir(b *testing.B) string {
	if d := os.Getenv("OFFSETSTAGE_BENCH_DIR"); d != "" {
		dir, err := os.MkdirTemp(d, "offsetbench")
		if err != nil {
			b.Fatal(err)
		}
		b.Cleanup(func() { _ = os.RemoveAll(dir) })
		return dir
	}
	return b.TempDir()
}

// patternReader serves n bytes from a fixed block: no hashing or RNG cost in
// the measured path, so the benchmark isolates the stage and the disk.
type patternReader struct {
	block []byte
	left  int64
}

func (p *patternReader) Read(buf []byte) (int, error) {
	if p.left <= 0 {
		return 0, io.EOF
	}
	n := min(int64(len(buf)), p.left, int64(len(p.block)))
	copy(buf[:n], p.block[:n])
	p.left -= n
	return int(n), nil
}

var benchBlock = payload(1<<20, 7)

// BenchmarkOffsetStageUploadCutResume uploads size bytes in 4 MiB chunks, with
// the connection cut a third of the way into the chunk that crosses the halfway
// point, the agent "restarted" (stage closed, reopened) and the upload resumed
// from the reported offset. That is the real cost of a resumed upload.
func BenchmarkOffsetStageUploadCutResume(b *testing.B) {
	size := benchSize(b)
	dir := benchDir(b)
	root, err := os.OpenRoot(dir)
	if err != nil {
		b.Fatal(err)
	}
	defer root.Close()
	ctx := context.Background()
	b.SetBytes(size)
	b.ReportAllocs()
	sessions, err := NewUploadSessions(root, ".uploads")
	if err != nil {
		b.Fatal(err)
	}
	for i := 0; i < b.N; i++ {
		id := "bench" + strconv.Itoa(i) // a published session id is spent
		open := func() *OffsetStage {
			st, err := OpenOffsetStage(root, "big.bin", size, OffsetOptions{ID: id, Sessions: sessions})
			if err != nil {
				b.Fatal(err)
			}
			return st
		}
		st := open()
		chunk := st.ChunkSize()
		cut := false
		for off := int64(0); off < size; {
			n := min(chunk, size-off)
			body := io.Reader(&patternReader{block: benchBlock, left: n})
			if !cut && off+n > size/2 {
				cut = true
				body = &cutReader{data: benchBlock, n: int(min(n/3, int64(len(benchBlock))))}
				got, err := st.Write(ctx, off, body)
				if err == nil {
					b.Fatal("cut write did not fail")
				}
				_ = st.Close()
				st = open()
				if have, _ := st.Offset(); have != got {
					b.Fatalf("resumed at %d, want %d", have, got)
				}
				off = got
				continue
			}
			got, err := st.Write(ctx, off, body)
			if err != nil {
				b.Fatal(err)
			}
			off = got
		}
		if _, err := st.Finish(); err != nil {
			b.Fatal(err)
		}
		if err := os.Remove(filepath.Join(dir, "big.bin")); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkCopyToFileAtomicBaseline is the existing streaming path moving the
// same bytes (one stream, one fsync at the end): the floor the offset stage's
// per-chunk fsync is measured against.
func BenchmarkCopyToFileAtomicBaseline(b *testing.B) {
	size := benchSize(b)
	dir := benchDir(b)
	ctx := context.Background()
	b.SetBytes(size)
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		dst := filepath.Join(dir, "big.bin")
		if _, _, err := CopyToFileAtomic(ctx, &patternReader{block: benchBlock, left: size}, dst, nil); err != nil {
			b.Fatal(err)
		}
		if err := os.Remove(dst); err != nil {
			b.Fatal(err)
		}
	}
}
