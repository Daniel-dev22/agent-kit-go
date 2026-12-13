package journal

import (
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// Regression tests for kit review round 3 (N*, M*). The finding id is in each name.

// addObjs appends one entry carrying the usual six fields plus the given data
// objects (already written with put).
func (b *jfile) addObjs(msg string, objs ...uint64) {
	le := binary.LittleEndian
	body := make([]byte, entryFixedSize-objHeaderSize)
	le.PutUint64(body[0:], b.seqOf(b.n))
	le.PutUint64(body[8:], b.rt0+uint64(b.n)*1000)
	body[24] = 0xAB
	for _, f := range fieldsOf(msg) {
		body = le.AppendUint32(body, uint32(b.dataObject(f)))
	}
	for _, o := range objs {
		body = le.AppendUint32(body, uint32(o))
	}
	b.link(b.put(objEntry, 0, body))
	b.n++
	b.syncHeader()
}

// zstdObject writes frame as a zstd-compressed data object (compact layout).
func (b *jfile) zstdObject(frame []byte) uint64 {
	body := make([]byte, dataFixedCmp-objHeaderSize)
	binary.LittleEndian.PutUint64(body[40:], 1)
	return b.put(objData, objFlagZstd, append(body, frame...))
}

// rawBlockFrame is a single-segment frame of one raw head block followed by
// `blocks` raw 128 KiB blocks: its COMPRESSED size is ~blocks*128 KiB.
func rawBlockFrame(head string, blocks int) []byte {
	const blk = 128 << 10
	total := len(head) + blocks*blk
	f := []byte{0x28, 0xB5, 0x2F, 0xFD, 0xA0, byte(total), byte(total >> 8), byte(total >> 16), byte(total >> 24)}
	bh := uint32(len(head)) << 3 // raw, not last
	f = append(f, byte(bh), byte(bh>>8), byte(bh>>16))
	f = append(f, head...)
	for i := 0; i < blocks; i++ {
		bh := uint32(blk) << 3
		if i == blocks-1 {
			bh |= 1
		}
		f = append(f, byte(bh), byte(bh>>8), byte(bh>>16))
		f = append(f, make([]byte, blk)...)
	}
	return f
}

func writeState(t *testing.T, id byte, seq uint64) string {
	t.Helper()
	state := filepath.Join(t.TempDir(), "state.json")
	cur := fmt.Sprintf(`{"version":1,"set":true,"cursor":{"seqnum_id":"%02x000000000000000000000000000000","seqnum":%d}}`, id, seq)
	if err := os.WriteFile(state, []byte(cur), 0o600); err != nil {
		t.Fatal(err)
	}
	return state
}

func journalAt(t *testing.T, state string, mut func(*Config), dirs ...string) *Journal {
	t.Helper()
	cfg := Config{StatePath: state, Dirs: dirs, Now: fixedNow}
	if mut != nil {
		mut(&cfg)
	}
	j, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { j.Close() })
	return j
}

// N1: a WANTED compressed field is decoded exactly once, in the same pass that
// reads its name (real zstd CLI frame: one Huffman-literal block, as journald
// writes it). Before, the name probe decoded a prefix and the value decoded again.
func TestR3N1WantedCompressedFieldDecodedOnce(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "system.journal")
	s := newJ(true, true, 1, 1, 1_000_000)
	s.uniqueMsg = realMessageFrame
	s.add("ignored")
	s.write(t, path)
	st := &Stats{}
	f, err := openFile(path, map[string]int{"MESSAGE": 0}, 1024, st)
	if err != nil {
		t.Fatal(err)
	}
	defer f.close()
	e := Entry{Values: make([][]byte, 1)}
	if err := f.readEntry(0, &arena{}, &e); err != nil {
		t.Fatal(err)
	}
	if got := string(e.Values[0]); got != realBody {
		t.Fatalf("value %q", got)
	}
	if want := uint64(len(realMessagePayload)); st.DecodedBytes != want {
		t.Fatalf("DecodedBytes = %d, want %d (decoded once)", st.DecodedBytes, want)
	}
}

// N1 (guard): an UNWANTED real frame stays a prefix.
func TestR3N1UnwantedCompressedFieldCostsAPrefix(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "system.journal")
	s := newJ(true, true, 1, 1, 1_000_000)
	s.addObjs("m", s.zstdObject(realUnwantedFrame))
	s.write(t, path)
	st := &Stats{}
	f, err := openFile(path, map[string]int{"MESSAGE": 0}, 1024, st)
	if err != nil {
		t.Fatal(err)
	}
	defer f.close()
	e := Entry{Values: make([][]byte, 1)}
	if err := f.readEntry(0, &arena{}, &e); err != nil {
		t.Fatal(err)
	}
	if string(e.Values[0]) != "m" {
		t.Fatalf("value %q", e.Values[0])
	}
	if st.DecodedBytes >= uint64(len(realUnwantedPayload)) {
		t.Fatalf("DecodedBytes = %d: the unwanted field was fully decoded", st.DecodedBytes)
	}
}

// N2: a compressed object over the 1 MiB cap is dropped (counted) only when it
// is WANTED; an unwanted one is no loss and no error.
func TestR3N2OversizeCompressedObject(t *testing.T) {
	for _, tc := range []struct {
		name                     string
		head                     string
		fieldsDropped, fieldErrs uint64
	}{
		{"unwanted", "UNWANTED_BIG=", 0, 0},
		{"wanted", "WANTED=", 1, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			path := filepath.Join(dir, "system.journal")
			s := newJ(true, true, 1, 1, 1_000_000)
			s.addObjs("m", s.zstdObject(rawBlockFrame(tc.head, 9)))
			s.write(t, path)
			st := &Stats{}
			f, err := openFile(path, map[string]int{"MESSAGE": 0, "WANTED": 1}, 1024, st)
			if err != nil {
				t.Fatal(err)
			}
			defer f.close()
			e := Entry{Values: make([][]byte, 2)}
			if err := f.readEntry(0, &arena{}, &e); err != nil {
				t.Fatal(err)
			}
			if string(e.Values[0]) != "m" {
				t.Fatalf("MESSAGE %q lost", e.Values[0])
			}
			if st.FieldsDropped != tc.fieldsDropped || st.FieldErrors != tc.fieldErrs {
				t.Fatalf("FieldsDropped=%d FieldErrors=%d, want %d/%d", st.FieldsDropped, st.FieldErrors, tc.fieldsDropped, tc.fieldErrs)
			}
		})
	}
}

// M2: a removed file still pinned open and still appended to by journald is
// re-read through its descriptor before the cap counts its unread entries.
func TestR3M2GoneFileIsRefreshedBeforeCapCountsUnread(t *testing.T) {
	dir := t.TempDir()
	apath := filepath.Join(dir, "system.journal")
	a := newJ(true, false, 1, 1, 1_000_000)
	a.state = stateOnline
	a.addRange(1, 3)
	a.write(t, apath)
	j := journalAt(t, writeState(t, 1, 0), func(c *Config) { c.MaxGoneFiles = 1 }, dir)
	if errs := j.scan(); len(errs) != 0 {
		t.Fatal(errs)
	}
	held, err := os.OpenFile(apath, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer held.Close()
	if err := os.Remove(apath); err != nil {
		t.Fatal(err)
	}
	if errs := j.scan(); len(errs) != 0 { // A moves to the gone set with 3 unread
		t.Fatal(errs)
	}
	dpath := filepath.Join(dir, "system@d.journal")
	d := newJ(true, false, 2, 100, 5_000_000)
	d.addRange(100, 101)
	d.write(t, dpath)
	if errs := j.scan(); len(errs) != 0 {
		t.Fatal(errs)
	}
	a.addRange(4, 5) // journald keeps appending to the unlinked file
	a.syncHeader()
	for len(a.buf)%8 != 0 {
		a.buf = append(a.buf, 0)
	}
	if _, err := held.WriteAt(a.buf, 0); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(dpath); err != nil {
		t.Fatal(err)
	}
	errs := j.scan() // the gone set is now over its cap of one file: A is closed
	if len(errs) != 1 || !strings.Contains(errs[0].Error(), "unread entries lost") {
		t.Fatalf("scan errors %v, want the cap report", errs)
	}
	if st := j.Stats(); st.GoneDropped != 1 || st.Gaps != 5 {
		t.Fatalf("stats %+v, want GoneDropped=1 Gaps=5 (3 seen + 2 appended)", st)
	}
}

// M1: the consumer was away, a whole file was created, archived and vacuumed
// before any scan opened it. Its entries are gone from disk; the seqnums are
// missing at the boundary between the files that remain and count as Gaps.
func TestR3M1FileNeverOpenedIsCountedAtTheBoundary(t *testing.T) {
	dir := t.TempDir()
	active := filepath.Join(dir, "system.journal")
	a := newJ(true, false, 3, 1, 1_000_000)
	a.state = stateOnline
	a.addRange(1, 3)
	a.write(t, active)
	j := newJournal(t, dir, nil)
	poll(t, j) // first run: tail at seqnum 3
	a.addRange(4, 4)
	a.write(t, active)
	b := poll(t, j)
	if got := messages(t, j, b); !equal(got, []string{"line 4"}) {
		t.Fatalf("delivered %v", got)
	}
	if err := j.Ack(b); err != nil {
		t.Fatal(err)
	}
	a.state = stateArchived
	a.write(t, active)
	if err := os.Rename(active, filepath.Join(dir, "system@a.journal")); err != nil {
		t.Fatal(err)
	}
	// seqnums 5..7 lived in a file that came and went between two scans.
	next := newJ(true, false, 3, 8, 1_020_000)
	next.addRange(8, 9)
	next.write(t, active)
	if got := messages(t, j, poll(t, j)); !equal(got, []string{"line 8", "line 9"}) {
		t.Fatalf("delivered %v", got)
	}
	if st := j.Stats(); st.Gaps != 3 || st.SeqnumSkips != 3 {
		t.Fatalf("stats %+v, want Gaps=3 SeqnumSkips=3", st)
	}
}

// N3: after a restart the hole between the saved cursor and what is on disk is
// not all loss: journald numbers the system and user journals from ONE counter,
// so the entries another journal still holds are subtracted.
func TestR3N3RestartGapDoesNotCountOtherJournalsEntries(t *testing.T) {
	dir := t.TempDir()
	user := newJ(true, false, 3, 5, 1_000_000)
	user.addRange(5, 6)
	user.write(t, filepath.Join(dir, "user-1000.journal"))
	system := newJ(true, false, 3, 10, 2_000_000)
	system.addRange(10, 11)
	system.write(t, filepath.Join(dir, "system.journal"))
	j := journalAt(t, writeState(t, 3, 3), nil, dir)
	got := messages(t, j, poll(t, j))
	// The default Include reads the system journal only; the user journal is
	// on disk but not delivered.
	if !equal(got, []string{"line 10", "line 11"}) {
		t.Fatalf("delivered %v", got)
	}
	// Seqnums 4 and 7..9 are lost; 5 and 6 are the user journal's own entries.
	if st := j.Stats(); st.Gaps != 4 {
		t.Fatalf("stats %+v, want Gaps=4", st)
	}
}

// Guard: a hole inside ONE file is another journal's entries, never a Gap; the
// raw diagnostic still counts it.
func TestR3HoleInsideOneFileIsNeverAGap(t *testing.T) {
	dir := t.TempDir()
	s := newJ(true, false, 5, 1, 1_000_000)
	s.addSeqs(1, 2, 3, 8, 9)
	s.write(t, filepath.Join(dir, "system.journal"))
	j := journalAt(t, writeState(t, 5, 0), nil, dir)
	if got := messages(t, j, poll(t, j)); !equal(got, []string{"line 1", "line 2", "line 3", "line 8", "line 9"}) {
		t.Fatalf("delivered %v", got)
	}
	if st := j.Stats(); st.Gaps != 0 || st.SeqnumSkips != 4 {
		t.Fatalf("stats %+v, want Gaps=0 SeqnumSkips=4", st)
	}
}

// N5: ErrCursorInvalid is not fatal: the Poll that reports it also delivers the
// entries it found, and the next Poll is clean.
func TestR3N5CursorInvalidPollStillDelivers(t *testing.T) {
	dir := t.TempDir()
	s := newJ(true, false, 3, 1, 1_000_000)
	s.addRange(1, 3)
	s.write(t, filepath.Join(dir, "system.journal"))
	j := journalAt(t, writeState(t, 9, 5), nil, dir)
	b, err := j.Poll()
	if !errors.Is(err, ErrCursorInvalid) {
		t.Fatalf("err = %v, want ErrCursorInvalid", err)
	}
	if got := messages(t, j, b); !equal(got, []string{"line 1", "line 2", "line 3"}) {
		t.Fatalf("delivered %v", got)
	}
	if err := j.Ack(b); err != nil {
		t.Fatal(err)
	}
	if b2, err := j.Poll(); b2 != nil || err != nil {
		t.Fatalf("next poll = %v, %v", b2, err)
	}
}
