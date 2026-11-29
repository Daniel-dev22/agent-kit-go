package storage

import (
	"bytes"
	"context"
	"errors"
	"io"
	"math/rand/v2"
	"os"
	"path"
	"strings"
	"sync"
	"testing"
)

func newTestRoot(t *testing.T) (*os.Root, string) {
	t.Helper()
	dir := t.TempDir()
	r, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatalf("OpenRoot: %v", err)
	}
	t.Cleanup(func() { _ = r.Close() })
	return r, dir
}

func payload(n int, seed uint64) []byte {
	b := make([]byte, n)
	rng := rand.New(rand.NewPCG(seed, seed))
	for i := range b {
		b[i] = byte(rng.Uint32())
	}
	return b
}

// cutReader yields data[:n] then fails, like a connection dropped mid-body.
type cutReader struct {
	data []byte
	n    int
	pos  int
}

var errCut = errors.New("connection cut")

func (c *cutReader) Read(p []byte) (int, error) {
	if c.pos >= c.n {
		return 0, errCut
	}
	end := min(c.pos+len(p), c.n)
	n := copy(p, c.data[c.pos:end])
	c.pos += n
	return n, nil
}

func mustStage(t *testing.T, r *os.Root, target string, size int64, o OffsetOptions) *OffsetStage {
	t.Helper()
	st, err := OpenOffsetStage(r, target, size, o)
	if err != nil {
		t.Fatalf("OpenOffsetStage(%s): %v", target, err)
	}
	return st
}

// The interrupted-upload gate: bytes that reached the file before a cut still
// advance the offset, a restart resumes from the file's size, a wrong offset
// is a 409-shaped error carrying the real one, and the finished bytes match.
func TestOffsetStageInterruptedUploadResumes(t *testing.T) {
	r, dir := newTestRoot(t)
	data := payload(3<<20+12345, 1)
	const cut = 1<<20 + 777
	ctx := context.Background()

	st := mustStage(t, r, "movie.bin", int64(len(data)), OffsetOptions{ID: "sess1"})
	n, err := st.Write(ctx, 0, &cutReader{data: data, n: cut})
	if !errors.Is(err, errCut) || n != cut {
		t.Fatalf("cut write = (%d, %v), want (%d, errCut)", n, err, cut)
	}
	_ = st.Close() // agent restart: nothing but the part file survives

	st = mustStage(t, r, "movie.bin", int64(len(data)), OffsetOptions{ID: "sess1"})
	if off, _ := st.Offset(); off != cut {
		t.Fatalf("resumed offset = %d, want %d", off, cut)
	}
	_, err = st.Write(ctx, 0, bytes.NewReader(data))
	var oe *OffsetError
	if !errors.Is(err, ErrOffsetMismatch) || !errors.As(err, &oe) || oe.Have != cut {
		t.Fatalf("stale-offset write err = %v, want OffsetError{Have:%d}", err, cut)
	}
	if _, err := st.Finish(); !errors.Is(err, ErrUploadIncomplete) {
		t.Fatalf("early Finish err = %v, want ErrUploadIncomplete", err)
	}
	n, err = st.Write(ctx, cut, bytes.NewReader(data[cut:]))
	if err != nil || n != int64(len(data)) {
		t.Fatalf("resume write = (%d, %v)", n, err)
	}
	final, err := st.Finish()
	if err != nil || final != "movie.bin" {
		t.Fatalf("Finish = (%q, %v)", final, err)
	}
	got, _ := os.ReadFile(path.Join(dir, "movie.bin"))
	if !bytes.Equal(got, data) {
		t.Fatalf("finished bytes differ (len %d vs %d)", len(got), len(data))
	}
	if _, err := os.Stat(path.Join(dir, PartPath("movie.bin", "sess1"))); !os.IsNotExist(err) {
		t.Fatalf("part file left behind: %v", err)
	}
}

func TestOffsetStageRefusesPastDeclaredSize(t *testing.T) {
	r, dir := newTestRoot(t)
	data := payload(1000, 2)
	st := mustStage(t, r, "a.bin", 600, OffsetOptions{ID: "s"})
	n, err := st.Write(context.Background(), 0, bytes.NewReader(data))
	if !errors.Is(err, ErrUploadTooLarge) || n != 600 {
		t.Fatalf("oversize write = (%d, %v), want (600, ErrUploadTooLarge)", n, err)
	}
	fi, _ := os.Stat(path.Join(dir, PartPath("a.bin", "s")))
	if fi.Size() != 600 {
		t.Fatalf("part not cut back to declared size: %d", fi.Size())
	}
	if _, err := OpenOffsetStage(r, "b.bin", DefaultUploadMax+1, OffsetOptions{}); !errors.Is(err, ErrUploadTooLarge) {
		t.Fatalf("over-cap open err = %v", err)
	}
}

// Conflict matrix: policy x what already sits at the target.
func TestOffsetStageConflictMatrix(t *testing.T) {
	type want struct {
		final string // "" = an error is expected
		body  string // body at `final`
		keep  string // body expected to remain at the original target ("" = n/a)
	}
	cases := []struct {
		name     string
		policy   ConflictPolicy
		existing string // "", "file", "dir"
		want     want
	}{
		{"fail/none", ConflictFail, "", want{final: "t.txt", body: "NEW"}},
		{"fail/file", ConflictFail, "file", want{keep: "OLD"}},
		{"fail/dir", ConflictFail, "dir", want{}},
		{"replace/none", ConflictReplace, "", want{final: "t.txt", body: "NEW"}},
		{"replace/file", ConflictReplace, "file", want{final: "t.txt", body: "NEW"}},
		{"replace/dir", ConflictReplace, "dir", want{}},
		{"rename/none", ConflictRename, "", want{final: "t.txt", body: "NEW"}},
		{"rename/file", ConflictRename, "file", want{final: "t (1).txt", body: "NEW", keep: "OLD"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r, dir := newTestRoot(t)
			switch tc.existing {
			case "file":
				_ = os.WriteFile(path.Join(dir, "t.txt"), []byte("OLD"), 0o644)
			case "dir":
				_ = os.Mkdir(path.Join(dir, "t.txt"), 0o755)
			}
			st := mustStage(t, r, "t.txt", 3, OffsetOptions{ID: "m", OnConflict: tc.policy})
			if _, err := st.Write(context.Background(), 0, strings.NewReader("NEW")); err != nil {
				t.Fatal(err)
			}
			final, err := st.Finish()
			if tc.want.final == "" {
				if !errors.Is(err, ErrConflict) {
					t.Fatalf("err = %v, want ErrConflict", err)
				}
				if tc.existing == "dir" {
					if fi, _ := os.Stat(path.Join(dir, "t.txt")); !fi.IsDir() {
						t.Fatal("existing directory was clobbered")
					}
				}
			} else {
				if err != nil || final != tc.want.final {
					t.Fatalf("Finish = (%q, %v), want %q", final, err, tc.want.final)
				}
				if b, _ := os.ReadFile(path.Join(dir, final)); string(b) != tc.want.body {
					t.Fatalf("body at %s = %q, want %q", final, b, tc.want.body)
				}
			}
			if tc.want.keep != "" {
				if b, _ := os.ReadFile(path.Join(dir, "t.txt")); string(b) != tc.want.keep {
					t.Fatalf("original clobbered: %q", b)
				}
			}
		})
	}
}

func TestOffsetStageRenameWalksPastTakenNames(t *testing.T) {
	r, dir := newTestRoot(t)
	for _, n := range []string{"t.txt", "t (1).txt", "t (2).txt"} {
		_ = os.WriteFile(path.Join(dir, n), []byte("x"), 0o644)
	}
	st := mustStage(t, r, "t.txt", 1, OffsetOptions{ID: "w", OnConflict: ConflictRename})
	_, _ = st.Write(context.Background(), 0, strings.NewReader("N"))
	if final, err := st.Finish(); err != nil || final != "t (3).txt" {
		t.Fatalf("Finish = (%q, %v), want t (3).txt", final, err)
	}
}

// Several finishes racing for one name: exactly one wins (a hard link cannot clobber).
func TestOffsetStageRacingFinishOneWinner(t *testing.T) {
	r, dir := newTestRoot(t)
	const n = 8
	var wg sync.WaitGroup
	var mu sync.Mutex
	wins, conflicts := 0, 0
	for i := range n {
		wg.Add(1)
		go func() {
			defer wg.Done()
			st, err := OpenOffsetStage(r, "race.txt", 1, OffsetOptions{ID: "r" + string(rune('a'+i))})
			if err != nil {
				t.Error(err)
				return
			}
			_, _ = st.Write(context.Background(), 0, strings.NewReader(string(rune('a'+i))))
			_, err = st.Finish()
			mu.Lock()
			defer mu.Unlock()
			switch {
			case err == nil:
				wins++
			case errors.Is(err, ErrConflict):
				conflicts++
			default:
				t.Errorf("unexpected err: %v", err)
			}
		}()
	}
	wg.Wait()
	if wins != 1 || conflicts != n-1 {
		t.Fatalf("wins=%d conflicts=%d, want 1 and %d", wins, conflicts, n-1)
	}
	if b, _ := os.ReadFile(path.Join(dir, "race.txt")); len(b) != 1 {
		t.Fatalf("racing result corrupted: %q", b)
	}
}

// Mode stripping at the kit level: an upload can never become executable.
func TestOffsetStageStripsExecuteBits(t *testing.T) {
	r, dir := newTestRoot(t)
	st := mustStage(t, r, "x.sh", 2, OffsetOptions{ID: "m", Mode: 0o4755})
	_, _ = st.Write(context.Background(), 0, strings.NewReader("#!"))
	if _, err := st.Finish(); err != nil {
		t.Fatal(err)
	}
	fi, _ := os.Stat(path.Join(dir, "x.sh"))
	if fi.Mode() != 0o644 {
		t.Fatalf("mode = %v, want -rw-r--r--", fi.Mode())
	}
}

func TestOffsetStageConfinement(t *testing.T) {
	r, dir := newTestRoot(t)
	outside := t.TempDir()
	_ = os.Symlink(outside, path.Join(dir, "link"))
	for _, tgt := range []string{"../escape", "/abs", "link/escape", "nope/x"} {
		if _, err := OpenOffsetStage(r, tgt, 1, OffsetOptions{ID: "c"}); err == nil {
			t.Errorf("target %q accepted", tgt)
		}
	}
	if es, _ := os.ReadDir(outside); len(es) != 0 {
		t.Fatalf("wrote outside the root: %v", es)
	}
}

func TestPartPathFitsNameLimit(t *testing.T) {
	long := strings.Repeat("é", 200) + ".bin" // multi-byte, 404 bytes
	const id = "0123456789abcdef01234567"
	if base := path.Base(PartPath("d/"+long, id)); len(base) > 255 {
		t.Fatalf("part name %d bytes", len(base))
	}
	r, _ := newTestRoot(t)
	_ = r.Mkdir("d", 0o755)
	_ = mustStage(t, r, "d/"+long, 1, OffsetOptions{ID: id}).Close()
}

func TestOffsetStageAbortRemovesPart(t *testing.T) {
	r, dir := newTestRoot(t)
	st := mustStage(t, r, "z.bin", 4, OffsetOptions{ID: "ab"})
	_, _ = st.Write(context.Background(), 0, io.LimitReader(strings.NewReader("zzzz"), 2))
	if err := st.Abort(); err != nil {
		t.Fatal(err)
	}
	if es, _ := os.ReadDir(dir); len(es) != 0 {
		t.Fatalf("abort left %v", es)
	}
}
