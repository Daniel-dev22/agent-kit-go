package storage

import (
	"bytes"
	"context"
	"errors"
	"io"
	"io/fs"
	"math/rand/v2"
	"os"
	"path"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

const (
	testSessionsDir = ".uploads"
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

// withEnv fills the required collaborators (session store, graveyard, reserved
// dirs) so a test states only what it varies.
func withEnv(t *testing.T, r *os.Root, o OffsetOptions) OffsetOptions {
	t.Helper()
	if o.Sessions == nil {
		s, err := NewUploadSessions(r, testSessionsDir)
		if err != nil {
			t.Fatal(err)
		}
		o.Sessions = s
	}
	if o.Graveyard == nil {
		g, err := NewRootGraveyard(r, "")
		if err != nil {
			t.Fatal(err)
		}
		o.Graveyard = &g
	}
	if o.ReservedDirs == nil {
		o.ReservedDirs = []string{DefaultRootGraveyardDir, testSessionsDir}
	}
	return o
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

// gateReader blocks its first Read until released, holding a Write open.
type gateReader struct {
	started chan struct{}
	release chan struct{}
	once    sync.Once
}

func newGate() *gateReader {
	return &gateReader{started: make(chan struct{}), release: make(chan struct{})}
}

func (g *gateReader) Read(p []byte) (int, error) {
	g.once.Do(func() { close(g.started) })
	<-g.release
	return 0, io.EOF
}

func mustStage(t *testing.T, r *os.Root, target string, size int64, o OffsetOptions) *OffsetStage {
	t.Helper()
	st, err := OpenOffsetStage(r, target, size, withEnv(t, r, o))
	if err != nil {
		t.Fatalf("OpenOffsetStage(%s): %v", target, err)
	}
	t.Cleanup(func() { _ = st.Close() })
	return st
}

func putAll(t *testing.T, st *OffsetStage, body string) {
	t.Helper()
	if _, err := st.Write(context.Background(), 0, strings.NewReader(body)); err != nil {
		t.Fatal(err)
	}
}

// The interrupted-upload gate: bytes that reached the file before a cut still
// advance the offset, a restart resumes from the file's size, a wrong offset
// is a 409-shaped error carrying the real one, and the finished bytes match.
func TestOffsetStageInterruptedUploadResumes(t *testing.T) {
	r, dir := newTestRoot(t)
	data := payload(3<<20+12345, 1)
	const cut = 1<<20 + 777
	ctx := context.Background()
	o := withEnv(t, r, OffsetOptions{ID: "sess1"})

	st := mustStage(t, r, "movie.bin", int64(len(data)), o)
	n, err := st.Write(ctx, 0, &cutReader{data: data, n: cut})
	if !errors.Is(err, errCut) || n != cut {
		t.Fatalf("cut write = (%d, %v), want (%d, errCut)", n, err, cut)
	}
	_ = st.Close() // agent restart: the part file and the session record survive

	st = mustStage(t, r, "movie.bin", int64(len(data)), o)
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
	if _, err := OpenOffsetStage(r, "b.bin", DefaultUploadMax+1, withEnv(t, r, OffsetOptions{})); !errors.Is(err, ErrUploadTooLarge) {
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
		{"rename/dir", ConflictRename, "dir", want{final: "t (1).txt", body: "NEW"}},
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
			putAll(t, st, "NEW")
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
				// a refused Finish leaves the session resumable, not published
				if rec, _ := st.sess.Get("m"); rec.State == SessionDone || rec.State == SessionPublishing {
					t.Fatalf("refused finish left state %q", rec.State)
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

// Replace never destroys: the old content is recoverable from the graveyard
// with its original path, and the target is never absent.
func TestOffsetStageReplaceKeepsOldInGraveyard(t *testing.T) {
	r, dir := newTestRoot(t)
	_ = os.WriteFile(path.Join(dir, "t.txt"), []byte("OLD"), 0o644)
	st := mustStage(t, r, "t.txt", 3, OffsetOptions{ID: "rp", OnConflict: ConflictReplace})
	putAll(t, st, "NEW")
	if _, err := st.Finish(); err != nil {
		t.Fatal(err)
	}
	if b, _ := os.ReadFile(path.Join(dir, "t.txt")); string(b) != "NEW" {
		t.Fatalf("target = %q", b)
	}
	list, err := st.grave.List()
	if err != nil || len(list) != 1 {
		t.Fatalf("graveyard = (%v, %v), want the replaced file", list, err)
	}
	if b, _ := os.ReadFile(path.Join(dir, list[0].Path)); string(b) != "OLD" {
		t.Fatalf("graveyard body = %q, want OLD", b)
	}
	if !list[0].HasMeta || list[0].Meta.OrigPath != "t.txt" || list[0].Meta.Bytes != 3 {
		t.Fatalf("sidecar = %+v", list[0].Meta)
	}
}

func TestOffsetStageReplaceRequiresGraveyard(t *testing.T) {
	r, _ := newTestRoot(t)
	s, _ := NewUploadSessions(r, testSessionsDir)
	_, err := OpenOffsetStage(r, "t.txt", 1, OffsetOptions{Sessions: s, OnConflict: ConflictReplace})
	if err == nil {
		t.Fatal("replace accepted without a graveyard")
	}
}

func TestOffsetStageRenameWalksPastTakenNames(t *testing.T) {
	r, dir := newTestRoot(t)
	for _, n := range []string{"t.txt", "t (1).txt", "t (2).txt"} {
		_ = os.WriteFile(path.Join(dir, n), []byte("x"), 0o644)
	}
	st := mustStage(t, r, "t.txt", 1, OffsetOptions{ID: "w", OnConflict: ConflictRename})
	putAll(t, st, "N")
	if final, err := st.Finish(); err != nil || final != "t (3).txt" {
		t.Fatalf("Finish = (%q, %v), want t (3).txt", final, err)
	}
}

// A directory that already holds every " (N)" name up to the bound is a conflict, found by
// probing, not by writing a durable publishing record per taken name.
func TestOffsetStageRenameSearchIsBounded(t *testing.T) {
	r, dir := newTestRoot(t)
	_ = os.WriteFile(path.Join(dir, "t.txt"), []byte("x"), 0o644)
	for i := 1; i <= maxRenameTries; i++ {
		_ = os.WriteFile(path.Join(dir, "t ("+strconv.Itoa(i)+").txt"), []byte("x"), 0o644)
	}
	st := mustStage(t, r, "t.txt", 1, OffsetOptions{ID: "full", OnConflict: ConflictRename})
	putAll(t, st, "N")
	if _, err := st.Finish(); !errors.Is(err, ErrConflict) {
		t.Fatalf("Finish = %v, want ErrConflict once every name up to the bound is taken", err)
	}
	if _, err := os.Stat(path.Join(dir, "t ("+strconv.Itoa(maxRenameTries+1)+").txt")); err == nil {
		t.Fatal("the search went past the bound")
	}
}

func TestOffsetStageRenameNaming(t *testing.T) {
	r, dir := newTestRoot(t)
	_ = os.WriteFile(path.Join(dir, ".bashrc"), []byte("x"), 0o644)
	st := mustStage(t, r, ".bashrc", 1, OffsetOptions{ID: "d", OnConflict: ConflictRename})
	putAll(t, st, "N")
	if final, err := st.Finish(); err != nil || final != ".bashrc (1)" {
		t.Fatalf("dotfile Finish = (%q, %v), want \".bashrc (1)\"", final, err)
	}
	// A name at the 255-byte limit still finds a free name instead of ENAMETOOLONG.
	long := strings.Repeat("a", 251) + ".txt"
	_ = os.WriteFile(path.Join(dir, long), []byte("x"), 0o644)
	st = mustStage(t, r, long, 1, OffsetOptions{ID: "e", OnConflict: ConflictRename})
	putAll(t, st, "N")
	final, err := st.Finish()
	if err != nil || len(final) > maxNameBytes || final == long {
		t.Fatalf("long Finish = (%q, %v)", final, err)
	}
}

// Several finishes racing for one name: exactly one wins (RENAME_NOREPLACE cannot clobber).
func TestOffsetStageRacingFinishOneWinner(t *testing.T) {
	r, dir := newTestRoot(t)
	const n = 8
	o := withEnv(t, r, OffsetOptions{})
	var wg sync.WaitGroup
	var mu sync.Mutex
	wins, conflicts := 0, 0
	for i := range n {
		wg.Add(1)
		go func() {
			defer wg.Done()
			oo := o
			oo.ID = "r" + string(rune('a'+i))
			st, err := OpenOffsetStage(r, "race.txt", 1, oo)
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
	for _, tc := range []struct {
		in, want os.FileMode
	}{{0o4755, 0o644}, {0o755, 0o644}, {0o600, 0o600}, {0o664, 0o664}, {0, 0o644}} {
		r, dir := newTestRoot(t)
		st := mustStage(t, r, "x.sh", 2, OffsetOptions{ID: "m", Mode: tc.in})
		putAll(t, st, "#!")
		if _, err := st.Finish(); err != nil {
			t.Fatal(err)
		}
		if fi, _ := os.Stat(path.Join(dir, "x.sh")); fi.Mode() != tc.want {
			t.Fatalf("mode %o -> %v, want %v", tc.in, fi.Mode(), tc.want)
		}
	}
}

func TestOffsetStageConfinement(t *testing.T) {
	r, dir := newTestRoot(t)
	outside := t.TempDir()
	_ = os.Symlink(outside, path.Join(dir, "link"))
	for _, tgt := range []string{"../escape", "/abs", "link/escape", "nope/x"} {
		if _, err := OpenOffsetStage(r, tgt, 1, withEnv(t, r, OffsetOptions{ID: "c"})); err == nil {
			t.Errorf("target %q accepted", tgt)
		}
	}
	if es, _ := os.ReadDir(outside); len(es) != 0 {
		t.Fatalf("wrote outside the root: %v", es)
	}
}

func TestOffsetStageRefusesReservedDirs(t *testing.T) {
	r, _ := newTestRoot(t)
	_ = r.Mkdir(DefaultRootGraveyardDir, 0o755)
	for _, tgt := range []string{".graveyard/x", ".uploads/y"} {
		if _, err := OpenOffsetStage(r, tgt, 1, withEnv(t, r, OffsetOptions{ID: "q"})); !errors.Is(err, ErrReservedPath) {
			t.Errorf("target %q err = %v, want ErrReservedPath", tgt, err)
		}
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

// An invalid-UTF-8 name must neither collapse to an empty base nor split a rune.
func TestPartPathInvalidAndSplitUTF8(t *testing.T) {
	bad := strings.Repeat("\xff", 300)
	if base := path.Base(PartPath(bad, "id")); !strings.HasPrefix(base, ".\xff") || len(base) > 255 {
		t.Fatalf("invalid-UTF-8 part name collapsed or too long: %d bytes", len(base))
	}
	edge := strings.Repeat("a", 243) + "é" + "tail" // the cut lands inside the 2-byte rune
	base := path.Base(PartPath(edge, "0123456789"))
	for _, r := range base {
		if r == '�' {
			t.Fatalf("cut split a rune: %q", base)
		}
	}
}

func TestOffsetStageAbortRemovesPartAndRecord(t *testing.T) {
	r, dir := newTestRoot(t)
	st := mustStage(t, r, "z.bin", 4, OffsetOptions{ID: "ab"})
	_, _ = st.Write(context.Background(), 0, io.LimitReader(strings.NewReader("zzzz"), 2))
	if err := st.Abort(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(path.Join(dir, PartPath("z.bin", "ab"))); !os.IsNotExist(err) {
		t.Fatalf("part left: %v", err)
	}
	if _, err := st.sess.Get("ab"); !errors.Is(err, ErrSessionNotFound) {
		t.Fatalf("record left: %v", err)
	}
	if _, err := st.Write(context.Background(), 0, strings.NewReader("x")); !errors.Is(err, ErrSessionClosed) {
		t.Fatalf("write after abort err = %v", err)
	}
}

// A Finish whose response was lost is answered, not wedged or duplicated.
func TestOffsetStageFinishIsIdempotent(t *testing.T) {
	r, dir := newTestRoot(t)
	o := withEnv(t, r, OffsetOptions{ID: "idem", OnConflict: ConflictRename})
	st := mustStage(t, r, "t.txt", 3, o)
	putAll(t, st, "NEW")
	final, err := st.Finish()
	if err != nil {
		t.Fatal(err)
	}
	// the client retries: same id, same declaration
	_, err = OpenOffsetStage(r, "t.txt", 3, o)
	var done *SessionDoneError
	if !errors.As(err, &done) || done.Final != final {
		t.Fatalf("retry err = %v, want SessionDoneError{%s}", err, final)
	}
	if es, _ := os.ReadDir(dir); len(es) != 2 { // t.txt + .uploads
		t.Fatalf("retry left stray files: %v", es)
	}
	// a different declaration for the same id is a mismatch, never "done"
	if _, err := OpenOffsetStage(r, "t.txt", 99, o); !errors.Is(err, ErrSessionMismatch) {
		t.Fatalf("mismatch err = %v", err)
	}
}

// Crash between the rename and the "done" record: the record still says
// "publishing" with the part's identity, and recovery recognises its own inode.
func TestOffsetStageRecoversPublishingCrash(t *testing.T) {
	r, dir := newTestRoot(t)
	o := withEnv(t, r, OffsetOptions{ID: "crash"})
	st := mustStage(t, r, "t.txt", 3, o)
	putAll(t, st, "NEW")
	final, err := st.Finish()
	if err != nil {
		t.Fatal(err)
	}
	rec, _ := st.sess.Get("crash")
	rec.State = SessionPublishing // as if the final Put never landed
	if err := st.sess.Put(rec); err != nil {
		t.Fatal(err)
	}
	// the crash happened before the finished record was written: only the open one exists
	if err := os.Remove(path.Join(dir, testSessionsDir, "crash.done")); err != nil {
		t.Fatal(err)
	}
	_, err = OpenOffsetStage(r, "t.txt", 3, o)
	var done *SessionDoneError
	if !errors.As(err, &done) || done.Final != final {
		t.Fatalf("recovery err = %v, want SessionDoneError", err)
	}
	// Somebody else's file at the path is NOT this upload, and the part is gone: a
	// resume never recreates it, so the session is gone (the client starts a new one).
	// Keep our inode allocated (a second link) while the name is removed. Recovery
	// recognises its upload by dev+inode, and a filesystem hands a just-freed inode
	// number to the very next file it creates, so without this the "stranger" below
	// is sometimes given OUR inode number and is rightly (by that identity) taken
	// for our upload: the intermittent failure seen under load.
	if err := os.Link(path.Join(dir, "t.txt"), path.Join(dir, "keep-our-inode")); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(path.Join(dir, "t.txt")); err != nil {
		t.Fatal(err)
	}
	_ = os.WriteFile(path.Join(dir, "t.txt"), []byte("STRANGER"), 0o644)
	_, err = OpenOffsetStage(r, "t.txt", 3, o)
	if errors.As(err, &done) {
		t.Fatalf("stranger at final was taken for our upload: %v", err)
	}
	if !errors.Is(err, ErrSessionGone) {
		t.Fatalf("stranger at final err = %v, want ErrSessionGone", err)
	}
}

// Two handles on one session (two requests): they never interleave. The loser
// is refused, Abort is refused while a write is in flight, and an Abort that
// does land makes the other handle's next Write fail instead of writing into
// an unlinked inode.
func TestOffsetStageTwoHandlesExcludeEachOther(t *testing.T) {
	r, _ := newTestRoot(t)
	o := withEnv(t, r, OffsetOptions{ID: "two"})
	a := mustStage(t, r, "t.bin", 10, o)
	b := mustStage(t, r, "t.bin", 10, o)

	gate := newGate()
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		_, _ = a.Write(context.Background(), 0, gate)
	}()
	<-gate.started
	if _, err := b.Write(context.Background(), 0, strings.NewReader("zz")); !errors.Is(err, ErrUploadBusy) {
		t.Fatalf("second handle write err = %v, want ErrUploadBusy", err)
	}
	if err := b.Abort(); !errors.Is(err, ErrUploadBusy) {
		t.Fatalf("abort during write err = %v, want ErrUploadBusy", err)
	}
	if _, err := b.Finish(); !errors.Is(err, ErrUploadBusy) {
		t.Fatalf("finish during write err = %v, want ErrUploadBusy", err)
	}
	close(gate.release)
	wg.Wait()

	if err := b.Abort(); err != nil {
		t.Fatal(err)
	}
	if _, err := a.Write(context.Background(), 0, strings.NewReader("zz")); !errors.Is(err, ErrSessionGone) {
		t.Fatalf("write after the other handle aborted err = %v, want ErrSessionGone", err)
	}
}

// Burying the folder that holds an in-flight part must stop the handle writing
// into the trash.
func TestOffsetStageFolderBuriedUnderIt(t *testing.T) {
	r, dir := newTestRoot(t)
	_ = os.Mkdir(path.Join(dir, "d"), 0o755)
	st := mustStage(t, r, "d/t.bin", 4, OffsetOptions{ID: "bd"})
	if _, err := st.Write(context.Background(), 0, io.LimitReader(strings.NewReader("zzzz"), 2)); err != nil && !errors.Is(err, io.EOF) {
		t.Fatal(err)
	}
	if _, err := st.grave.Bury("d", time.Time{}); err != nil {
		t.Fatal(err)
	}
	if _, err := st.Write(context.Background(), 2, strings.NewReader("zz")); !errors.Is(err, ErrSessionGone) {
		t.Fatalf("write into buried folder err = %v, want ErrSessionGone", err)
	}
}

// A failed fsync must not report bytes that may not be durable: the part is cut
// back and the offset answered is the old one.
func TestOffsetStageSyncFailureTruncatesBack(t *testing.T) {
	r, dir := newTestRoot(t)
	st := mustStage(t, r, "t.bin", 8, OffsetOptions{ID: "sf"})
	putAll(t, st, "abcd")
	errSync := errors.New("EIO")
	st.syncFn = func() error { return errSync }
	n, err := st.Write(context.Background(), 4, strings.NewReader("efgh"))
	if !errors.Is(err, errSync) || n != 4 {
		t.Fatalf("Write = (%d, %v), want (4, EIO)", n, err)
	}
	if fi, _ := os.Stat(path.Join(dir, PartPath("t.bin", "sf"))); fi.Size() != 4 {
		t.Fatalf("part size %d, want 4 (cut back to the last durable offset)", fi.Size())
	}
}

// The durability seam counts every fsync, so a deleted Sync is a red test.
func TestOffsetStageFsyncsEveryWriteAndFinish(t *testing.T) {
	r, _ := newTestRoot(t)
	st := mustStage(t, r, "t.bin", 6, OffsetOptions{ID: "fs"})
	_, _ = st.Write(context.Background(), 0, strings.NewReader("abc"))
	_, _ = st.Write(context.Background(), 3, strings.NewReader("def"))
	if got := st.Syncs(); got != 2 {
		t.Fatalf("syncs after 2 writes = %d, want 2", got)
	}
	if _, err := st.Finish(); err != nil {
		t.Fatal(err)
	}
	if got := st.Syncs(); got != 3 {
		t.Fatalf("syncs after Finish = %d, want 3", got)
	}
}

func TestOffsetStageWriteHonoursContext(t *testing.T) {
	r, _ := newTestRoot(t)
	st := mustStage(t, r, "t.bin", 10, OffsetOptions{ID: "cx"})
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	n, err := st.Write(ctx, 0, strings.NewReader("0123456789"))
	if !errors.Is(err, context.Canceled) || n != 0 {
		t.Fatalf("Write on a cancelled ctx = (%d, %v)", n, err)
	}
}

// A part longer than the recorded size (a failed truncate) is cut back on open
// instead of wedging the session.
func TestOffsetStageOpenTrimsOverlongPart(t *testing.T) {
	r, dir := newTestRoot(t)
	o := withEnv(t, r, OffsetOptions{ID: "ot"})
	st := mustStage(t, r, "t.bin", 4, o)
	putAll(t, st, "abcd")
	_ = st.Close()
	if err := os.WriteFile(path.Join(dir, PartPath("t.bin", "ot")), []byte("abcdE"), 0o600); err != nil {
		t.Fatal(err)
	}
	st = mustStage(t, r, "t.bin", 4, o)
	if off, _ := st.Offset(); off != 4 {
		t.Fatalf("offset = %d, want 4", off)
	}
}

// A planted symlink at the part path is refused, never written through.
func TestOffsetStageRefusesSymlinkPart(t *testing.T) {
	r, dir := newTestRoot(t)
	_ = os.WriteFile(path.Join(dir, "victim"), []byte("keep"), 0o644)
	if err := os.Symlink("victim", path.Join(dir, PartPath("t.bin", "sl"))); err != nil {
		t.Fatal(err)
	}
	if _, err := OpenOffsetStage(r, "t.bin", 4, withEnv(t, r, OffsetOptions{ID: "sl"})); err == nil {
		t.Fatal("symlink part accepted")
	}
	if b, _ := os.ReadFile(path.Join(dir, "victim")); string(b) != "keep" {
		t.Fatalf("victim modified: %q", b)
	}
}

func TestUploadSessionsSweepRemovesStalePartAndRecord(t *testing.T) {
	r, dir := newTestRoot(t)
	o := withEnv(t, r, OffsetOptions{})
	for _, id := range []string{"old", "fresh"} {
		oo := o
		oo.ID = id
		st := mustStage(t, r, id+".bin", 4, oo)
		_, _ = st.Write(context.Background(), 0, strings.NewReader("ab"))
		_ = st.Close()
	}
	rec, _ := o.Sessions.Get("old")
	rec.Created = time.Now().Add(-48 * time.Hour)
	if err := o.Sessions.Put(rec); err != nil {
		t.Fatal(err)
	}
	// idle too: the part has not been written for 48 h either
	stale := time.Now().Add(-48 * time.Hour)
	if err := os.Chtimes(path.Join(dir, PartPath("old.bin", "old")), stale, stale); err != nil {
		t.Fatal(err)
	}
	n, err := o.Sessions.Sweep(24*time.Hour, time.Now())
	if err != nil || n != 1 {
		t.Fatalf("Sweep = (%d, %v), want (1, nil)", n, err)
	}
	if _, err := os.Stat(path.Join(dir, PartPath("old.bin", "old"))); !os.IsNotExist(err) {
		t.Fatalf("stale part survived: %v", err)
	}
	if _, err := os.Stat(path.Join(dir, PartPath("fresh.bin", "fresh"))); err != nil {
		t.Fatalf("fresh part removed: %v", err)
	}
	if _, err := o.Sessions.Get("fresh"); err != nil {
		t.Fatalf("fresh record removed: %v", err)
	}
}

func TestRenameNoReplace(t *testing.T) {
	r, dir := newTestRoot(t)
	_ = os.WriteFile(path.Join(dir, "a"), []byte("A"), 0o644)
	_ = os.WriteFile(path.Join(dir, "b"), []byte("B"), 0o644)
	_ = os.Mkdir(path.Join(dir, "sub"), 0o755)
	_ = os.Mkdir(path.Join(dir, "dirdst"), 0o755)

	if err := RenameNoReplace(r, "a", "b"); !errors.Is(err, fs.ErrExist) {
		t.Fatalf("onto a file err = %v, want ErrExist", err)
	}
	if err := RenameNoReplace(r, "a", "dirdst"); !errors.Is(err, fs.ErrExist) {
		t.Fatalf("onto a dir err = %v, want ErrExist", err)
	}
	if b, _ := os.ReadFile(path.Join(dir, "b")); string(b) != "B" {
		t.Fatalf("destination clobbered: %q", b)
	}
	if err := RenameNoReplace(r, "a", "sub/c"); err != nil {
		t.Fatalf("cross-dir move err = %v", err)
	}
	if b, _ := os.ReadFile(path.Join(dir, "sub/c")); string(b) != "A" {
		t.Fatalf("moved body = %q", b)
	}
	// a directory moves too (no link needed)
	if err := RenameNoReplace(r, "sub", "sub2"); err != nil {
		t.Fatalf("dir move err = %v", err)
	}
	for _, bad := range [][2]string{{"../x", "y"}, {"b", "../y"}, {"/abs", "y"}, {"b", "."}} {
		if err := RenameNoReplace(r, bad[0], bad[1]); err == nil {
			t.Errorf("RenameNoReplace(%q, %q) accepted", bad[0], bad[1])
		}
	}
	// a symlinked parent resolves inside the root only
	outside := t.TempDir()
	_ = os.Symlink(outside, path.Join(dir, "esc"))
	if err := RenameNoReplace(r, "b", "esc/b"); err == nil {
		t.Fatal("moved through a symlink out of the root")
	}
	if es, _ := os.ReadDir(outside); len(es) != 0 {
		t.Fatalf("wrote outside the root: %v", es)
	}
}

// A resume (the session record exists) must never recreate a part that was swept:
// recreating it would restart the upload at offset 0 under a record that claims
// otherwise. The brand-new-session path is the only one that creates the part.
func TestOffsetStageResumeWithSweptPartIsGone(t *testing.T) {
	r, _ := newTestRoot(t)
	o := withEnv(t, r, OffsetOptions{ID: "sweptsess"})
	st := mustStage(t, r, "a.bin", 4, o)
	putAll(t, st, "ab")
	_ = st.Close()
	if err := r.Remove(PartPath("a.bin", "sweptsess")); err != nil {
		t.Fatal(err)
	}
	if _, err := OpenOffsetStage(r, "a.bin", 4, o); !errors.Is(err, ErrSessionGone) {
		t.Fatalf("resume with swept part err = %v, want ErrSessionGone", err)
	}
	if _, err := r.Lstat(PartPath("a.bin", "sweptsess")); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("resume recreated the part: %v", err)
	}
}
