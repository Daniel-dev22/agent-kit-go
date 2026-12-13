package journal

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// Regression tests for kit review round 2 (R2-*). The finding id is in each name.

// writePadded writes the image zero-padded to size, so appends that fit leave
// the file size unchanged (journald fills a fallocate'd region in place).
func (b *jfile) writePadded(t testing.TB, path string, size int) {
	t.Helper()
	b.syncHeader()
	img := append([]byte(nil), b.buf...)
	if len(img) > size {
		t.Fatalf("image %d bytes does not fit %d", len(img), size)
	}
	img = append(img, make([]byte, size-len(img))...)
	if err := os.WriteFile(path, img, 0o600); err != nil {
		t.Fatal(err)
	}
}

// addWide appends an entry carrying extra fields besides the usual six.
func (b *jfile) addWide(msg string, extra []string) {
	le := binary.LittleEndian
	body := make([]byte, entryFixedSize-objHeaderSize)
	le.PutUint64(body[0:], b.seq0+uint64(b.n))
	le.PutUint64(body[8:], b.rt0+uint64(b.n)*1000)
	le.PutUint64(body[16:], uint64(b.n)*10)
	body[24] = 0xAB
	for _, f := range append(fieldsOf(msg), extra...) {
		d := b.dataObject(f)
		if b.compact {
			body = le.AppendUint32(body, uint32(d))
		} else {
			body = le.AppendUint64(body, d)
			body = le.AppendUint64(body, 0)
		}
	}
	b.link(b.put(objEntry, 0, body))
	b.n++
	b.syncHeader()
}

func pollErr(t *testing.T, j *Journal) (*Batch, error) {
	t.Helper()
	return j.Poll()
}

// R2-H1: an OFFLINE active file that is appended without a size change (the
// fallocate'd region is filled in place) must still be read, also when it is
// archived before the next Poll.
func TestR2H1OfflineFileAppendedWithoutSizeChange(t *testing.T) {
	const size = 1 << 16
	for _, archive := range []bool{false, true} {
		t.Run(fmt.Sprintf("archived=%v", archive), func(t *testing.T) {
			dir := t.TempDir()
			active := filepath.Join(dir, "system.journal")
			s := newJ(true, false, 3, 1, 1_000_000) // state 0: OFFLINE
			s.addRange(1, 2)
			s.writePadded(t, active, size)
			j := newJournal(t, dir, nil)
			poll(t, j) // first run: tail
			s.addRange(3, 4)
			s.writePadded(t, active, size)
			if !archive {
				if got := messages(t, j, poll(t, j)); !equal(got, []string{"line 3", "line 4"}) {
					t.Fatalf("delivered %v", got)
				}
				return
			}
			s.addRange(5, 6)
			s.state = stateArchived
			s.writePadded(t, active, size)
			if err := os.Rename(active, filepath.Join(dir, "system@x.journal")); err != nil {
				t.Fatal(err)
			}
			next := newJ(true, false, 3, 7, 1_006_000)
			next.addRange(7, 8)
			next.write(t, active)
			got := messages(t, j, poll(t, j))
			if !equal(got, []string{"line 3", "line 4", "line 5", "line 6", "line 7", "line 8"}) {
				t.Fatalf("delivered %v", got)
			}
			if st := j.Stats(); st.Gaps != 0 {
				t.Fatalf("stats %+v", st)
			}
		})
	}
}

// R2-M1: the consumer is down (a batch is outstanding, Poll never scans), the
// file gains entries and is vacuumed. Its tail is read back through the open
// descriptor; entries of a file removed before it was ever opened are counted.
func TestR2M1ConsumerDownThenArchiveAndVacuum(t *testing.T) {
	dir := t.TempDir()
	active := filepath.Join(dir, "system.journal")
	s := newJ(true, false, 3, 1, 1_000_000)
	s.state = stateOnline
	s.addRange(1, 2)
	s.write(t, active)
	j := newJournal(t, dir, nil)
	poll(t, j)
	s.addRange(3, 3)
	s.write(t, active)
	b := poll(t, j) // outstanding: the consumer is down
	if got := messages(t, j, b); !equal(got, []string{"line 3"}) {
		t.Fatalf("delivered %v", got)
	}
	s.addRange(4, 5)
	s.state = stateArchived
	s.write(t, active)
	if err := os.Remove(active); err != nil { // vacuumed with no scan in between
		t.Fatal(err)
	}
	if err := j.Ack(b); err != nil {
		t.Fatal(err)
	}
	if got := messages(t, j, poll(t, j)); !equal(got, []string{"line 4", "line 5"}) {
		t.Fatalf("tail of the vacuumed file lost: %v", got)
	}
	if st := j.Stats(); st.Gaps != 0 {
		t.Fatalf("stats %+v", st)
	}
}

func TestR2M1MissingSeqnumsAreCounted(t *testing.T) {
	dir := t.TempDir()
	active := filepath.Join(dir, "system.journal")
	s := newJ(true, false, 3, 1, 1_000_000)
	s.addRange(1, 2)
	s.write(t, active)
	j := newJournal(t, dir, nil)
	poll(t, j)
	s.addRange(3, 3)
	s.write(t, active)
	b := poll(t, j)
	if err := j.Ack(b); err != nil {
		t.Fatal(err)
	}
	next := newJ(true, false, 3, 6, 1_010_000) // seqnums 4 and 5 were never seen
	next.addRange(6, 7)
	next.write(t, filepath.Join(dir, "system@n.journal"))
	if got := messages(t, j, poll(t, j)); !equal(got, []string{"line 6", "line 7"}) {
		t.Fatalf("delivered %v", got)
	}
	if st := j.Stats(); st.SeqnumSkips != 2 {
		t.Fatalf("SeqnumSkips = %d, want 2", st.SeqnumSkips)
	}
}

// R2-M2: removed-but-unread files pinned open are capped by count and bytes;
// the oldest is closed and its unread entries counted as Gaps.
func TestR2M2GoneSetIsCapped(t *testing.T) {
	for _, tc := range []struct {
		name       string
		mut        func(*Config)
		dropped    uint64
		gaps       uint64
		wantFirst  string
		wantNumber int
	}{
		{"files", func(c *Config) { c.MaxGoneFiles = 2 }, 2, 6, "line 7", 6},
		{"bytes", func(c *Config) { c.MaxGoneBytes = 1 }, 3, 9, "line 10", 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			var paths []string
			for i := 0; i < 4; i++ {
				s := newJ(true, false, 3, uint64(1+3*i), uint64(1_000_000+3000*i))
				s.addRange(1+3*i, 3+3*i)
				p := filepath.Join(dir, fmt.Sprintf("system@%d.journal", i))
				s.write(t, p)
				paths = append(paths, p)
			}
			state := filepath.Join(t.TempDir(), "state.json")
			cur := `{"version":1,"set":true,"cursor":{"seqnum_id":"03000000000000000000000000000000","seqnum":0}}`
			if err := os.WriteFile(state, []byte(cur), 0o600); err != nil {
				t.Fatal(err)
			}
			cfg := Config{StatePath: state, Dirs: []string{dir}, Now: fixedNow}
			tc.mut(&cfg)
			j, err := New(cfg)
			if err != nil {
				t.Fatal(err)
			}
			defer j.Close()
			if errs := j.scan(); len(errs) != 0 {
				t.Fatal(errs)
			}
			for _, p := range paths {
				os.Remove(p)
			}
			if errs := j.scan(); len(errs) != 1 || !strings.Contains(errs[0].Error(), "unread entries lost") {
				t.Fatalf("scan errors %v, want the cap report", errs)
			}
			if st := j.Stats(); st.GoneDropped != tc.dropped || st.Gaps != tc.gaps {
				t.Fatalf("stats %+v", st)
			}
			got := messages(t, j, poll(t, j))
			if len(got) != tc.wantNumber || got[0] != tc.wantFirst {
				t.Fatalf("delivered %v", got)
			}
		})
	}
}

// R2-M3: a listing or open failure for want of permission is reported (once) and
// counted, and an open EACCES is not a corrupt file.
func TestR2M3PermissionErrorsAreSurfaced(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root bypasses file modes")
	}
	t.Run("readdir", func(t *testing.T) {
		dir := t.TempDir()
		s := newJ(true, false, 1, 1, 1_000_000)
		s.addRange(1, 2)
		s.write(t, filepath.Join(dir, "system.journal"))
		if err := os.Chmod(dir, 0); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { os.Chmod(dir, 0o700) })
		j := newJournal(t, dir, nil)
		if _, err := j.Poll(); !errors.Is(err, os.ErrPermission) {
			t.Fatalf("poll err = %v, want permission", err)
		}
		if _, err := j.Poll(); err != nil {
			t.Fatalf("repeat poll err = %v (reported once)", err)
		}
		if st := j.Stats(); st.ScanErrors != 1 {
			t.Fatalf("stats %+v", st)
		}
	})
	t.Run("open", func(t *testing.T) {
		dir := t.TempDir()
		path := filepath.Join(dir, "system.journal")
		s := newJ(true, false, 1, 1, 1_000_000)
		s.addRange(1, 2)
		s.write(t, path)
		if err := os.Chmod(path, 0); err != nil {
			t.Fatal(err)
		}
		j := newJournal(t, dir, nil)
		if _, err := j.Poll(); !errors.Is(err, os.ErrPermission) {
			t.Fatalf("poll err = %v, want permission", err)
		}
		if st := j.Stats(); st.OpenErrors != 1 || st.CorruptFiles != 0 {
			t.Fatalf("stats %+v", st)
		}
		if err := os.Chmod(path, 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := j.Poll(); err != nil {
			t.Fatal(err)
		}
		if st := j.Stats(); st.Files != 1 || st.UnsupportedFiles != 0 {
			t.Fatalf("file not opened once readable: %+v", st)
		}
	})
}

// R2-M4: an entry past journald's 1024-field limit is corrupt and costs no
// field reads; an unwanted field's payload is never read.
func TestR2M4EntryItemCap(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "system.journal")
	s := newJ(true, false, 1, 1, 1_000_000)
	var extra []string
	for i := 0; i < 1500; i++ {
		extra = append(extra, fmt.Sprintf("X%d=v", i))
	}
	s.addWide("wide", extra)
	s.write(t, path)
	f, err := openFile(path, map[string]int{"MESSAGE": 0}, 1024, &Stats{})
	if err != nil {
		t.Fatal(err)
	}
	defer f.close()
	before := f.st.Preads
	e := Entry{Values: make([][]byte, 1)}
	if err := f.readEntry(0, &arena{}, &e); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("err = %v, want ErrCorrupt", err)
	}
	if d := f.st.Preads - before; d > 3 {
		t.Fatalf("%d preads for a rejected entry", d)
	}
}

func TestR2M4UnwantedPayloadIsNotRead(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "system.journal")
	s := newJ(true, false, 1, 1, 1_000_000)
	s.addWide("m", []string{"BIG=" + strings.Repeat("x", 5000)})
	s.write(t, path)
	f, err := openFile(path, map[string]int{"MESSAGE": 0}, 1024, &Stats{})
	if err != nil {
		t.Fatal(err)
	}
	defer f.close()
	before := f.st.Preads
	e := Entry{Values: make([][]byte, 1)}
	if err := f.readEntry(0, &arena{}, &e); err != nil {
		t.Fatal(err)
	}
	if d := f.st.Preads - before; d > 9 { // array item + entry + 7 data objects, one pread each
		t.Fatalf("%d preads: an unwanted payload was read", d)
	}
}

// R2-L1: a refused file that has not changed costs nothing per Poll.
func TestR2L1RefusedFileIsNotProbedEveryPoll(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "system.journal")
	s := newJ(true, false, 1, 1, 1_000_000)
	s.incompat = incompatLZ4
	s.addRange(1, 3)
	s.write(t, path)
	j := newJournal(t, dir, nil)
	if _, err := j.Poll(); !errors.Is(err, ErrUnsupported) {
		t.Fatalf("first poll err = %v", err)
	}
	before := j.Stats().Preads
	for i := 0; i < 10; i++ {
		if _, err := j.Poll(); err != nil {
			t.Fatal(err)
		}
	}
	if d := j.Stats().Preads - before; d != 0 {
		t.Fatalf("%d preads over 10 idle polls of a refused file", d)
	}
}

// R2-L2: the replay caps are Gaps, not only a side counter.
func TestR2L2ReplayCapsAreGaps(t *testing.T) {
	dir := t.TempDir()
	s := newJ(true, false, 5, 1, 1_000_000)
	s.addRange(1, 50)
	s.write(t, filepath.Join(dir, "system.journal"))
	state := filepath.Join(t.TempDir(), "state.json")
	cur := `{"version":1,"set":true,"cursor":{"seqnum_id":"05000000000000000000000000000000","seqnum":0}}`
	if err := os.WriteFile(state, []byte(cur), 0o600); err != nil {
		t.Fatal(err)
	}
	j, err := New(Config{StatePath: state, Dirs: []string{dir}, ReplayMaxEntries: 10, Now: func() time.Time { return time.UnixMicro(1_050_000) }})
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()
	poll(t, j)
	if st := j.Stats(); st.SkippedReplay != 40 || st.Gaps != 40 {
		t.Fatalf("stats %+v", st)
	}
}

// R2-L3: one unreadable probe must not rewind the resume point and re-examine
// the whole file as duplicates.
func TestR2L3ProbeErrorDoesNotRewind(t *testing.T) {
	dir := t.TempDir()
	s := newJ(true, false, 5, 1, 1_000_000)
	for i := 1; i <= 200; i++ {
		if i == 101 { // index 100: the first probe
			s.addCorrupt("line 101")
		} else {
			s.add(fmt.Sprintf("line %d", i))
		}
	}
	s.write(t, filepath.Join(dir, "system.journal"))
	state := filepath.Join(t.TempDir(), "state.json")
	cur := `{"version":1,"set":true,"cursor":{"seqnum_id":"05000000000000000000000000000000","seqnum":150}}`
	if err := os.WriteFile(state, []byte(cur), 0o600); err != nil {
		t.Fatal(err)
	}
	j, err := New(Config{StatePath: state, Dirs: []string{dir}, Now: fixedNow})
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()
	got := messages(t, j, poll(t, j))
	if len(got) != 50 || got[0] != "line 151" {
		t.Fatalf("delivered %d first %q", len(got), got[0])
	}
	if st := j.Stats(); st.Duplicates != 0 || st.ResumeProbeErrors != 1 {
		t.Fatalf("stats %+v", st)
	}
}

// R2-L3: when the probe does land early across a sequence id, the entries at or
// before the cursor's realtime are dropped (counted), not re-delivered.
func TestR2L3RealtimeResumeAcrossIDDedups(t *testing.T) {
	dir := t.TempDir()
	s := newJ(true, false, 5, 1, 1_000_000)
	for i := 1; i <= 300; i++ {
		if i >= 151 && i <= 230 { // 80 unreadable entries around the first probe
			s.addCorrupt(fmt.Sprintf("line %d", i))
		} else {
			s.add(fmt.Sprintf("line %d", i))
		}
	}
	s.write(t, filepath.Join(dir, "system.journal"))
	state := filepath.Join(t.TempDir(), "state.json")
	cur := `{"version":1,"set":true,"cursor":{"seqnum_id":"ff000000000000000000000000000000","seqnum":9,"realtime_usec":1259000}}`
	if err := os.WriteFile(state, []byte(cur), 0o600); err != nil {
		t.Fatal(err)
	}
	j, err := New(Config{StatePath: state, Dirs: []string{dir}, Now: fixedNow})
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()
	b, _ := pollErr(t, j)
	got := messages(t, j, b)
	if len(got) != 40 || got[0] != "line 261" {
		t.Fatalf("delivered %d first %q", len(got), got)
	}
	if st := j.Stats(); st.Duplicates != 30 {
		t.Fatalf("stats %+v", st)
	}
}

// R2-L4: open files past the file limit are still seen, so they are not retired
// as vanished (and reopened while their copy drains).
func TestR2L4OpenFilesPastTheLimitStayOpen(t *testing.T) {
	dir := t.TempDir()
	s := newJ(true, false, 1, 1, 1_000_000)
	s.addRange(1, 2)
	s.write(t, filepath.Join(dir, "tmp.journal"))
	raw, err := os.ReadFile(filepath.Join(dir, "tmp.journal"))
	if err != nil {
		t.Fatal(err)
	}
	os.Remove(filepath.Join(dir, "tmp.journal"))
	for i := 0; i < maxFiles; i++ {
		if err := os.WriteFile(filepath.Join(dir, fmt.Sprintf("system@%04d.journal", i)), raw, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	j := newJournal(t, dir, nil)
	poll(t, j)
	last := fmt.Sprintf("system@%04d.journal", maxFiles-1)
	var keep *slot
	for _, sl := range j.files {
		if filepath.Base(sl.f.path) == last {
			keep = sl
		}
	}
	if keep == nil {
		t.Fatal("last file not open")
	}
	// "system.journal" sorts before every "system@..." name.
	if err := os.WriteFile(filepath.Join(dir, "system.journal"), raw, 0o600); err != nil {
		t.Fatal(err)
	}
	j.scan()
	still := false
	for _, sl := range j.files {
		still = still || sl == keep
	}
	if !still || len(j.gone) != 0 || len(j.files) != maxFiles || j.Stats().FilesIgnored != 1 {
		t.Fatalf("open file retired: still=%v gone=%d files=%d stats=%+v", still, len(j.gone), len(j.files), j.Stats())
	}
}

// R2-L5: a wide entry reuses the entry buffer, and the attempt budget cannot wrap.
func TestR2L5WideEntryDoesNotAllocateAndBudgetSaturates(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "system.journal")
	s := newJ(false, false, 1, 1, 1_000_000)
	var extra []string
	for i := 0; i < 100; i++ {
		extra = append(extra, fmt.Sprintf("X%d=v", i))
	}
	s.addWide("a", extra)
	s.addWide("b", extra)
	s.add("c")
	s.write(t, path)
	f, err := openFile(path, map[string]int{"MESSAGE": 0}, 1024, &Stats{})
	if err != nil {
		t.Fatal(err)
	}
	defer f.close()
	var a arena
	e := Entry{Values: make([][]byte, 1)}
	if err := f.readEntry(0, &a, &e); err != nil {
		t.Fatal(err)
	}
	// Measured against a narrow entry of the same file so race instrumentation
	// (which adds its own allocations) cancels out.
	if err := f.readEntry(2, &a, &e); err != nil {
		t.Fatal(err)
	}
	narrow := testing.AllocsPerRun(50, func() { f.readEntry(2, &a, &e) })
	if wide := testing.AllocsPerRun(50, func() { f.readEntry(0, &a, &e) }); wide > narrow+0.5 {
		t.Fatalf("%.1f allocations per wide entry read, narrow %.1f", wide, narrow)
	}
	j, err := New(Config{StatePath: filepath.Join(t.TempDir(), "s.json"), Dirs: []string{dir}, MaxEntries: math.MaxInt/4 + 1})
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()
	if j.cfg.MaxAttempts < j.cfg.MaxEntries {
		t.Fatalf("MaxAttempts %d wrapped below MaxEntries %d", j.cfg.MaxAttempts, j.cfg.MaxEntries)
	}
}

// bigZstdObject is a zstd data object whose payload decodes to ~900 KiB: a raw
// block holding head, then RLE blocks of 'x'.
func (b *jfile) bigZstdObject(head string, blocks int) uint64 {
	const blk = 128 << 10
	total := len(head) + blocks*blk
	f := []byte{0x28, 0xB5, 0x2F, 0xFD, 0xA0, byte(total), byte(total >> 8), byte(total >> 16), byte(total >> 24)}
	bh := uint32(len(head)) << 3
	f = append(f, byte(bh), byte(bh>>8), byte(bh>>16))
	f = append(f, head...)
	for i := 0; i < blocks; i++ {
		bh := uint32(blk)<<3 | 1<<1
		if i == blocks-1 {
			bh |= 1
		}
		f = append(f, byte(bh), byte(bh>>8), byte(bh>>16), 'x')
	}
	body := make([]byte, dataFixedCmp-objHeaderSize)
	binary.LittleEndian.PutUint64(body[40:], 1)
	return b.put(objData, objFlagZstd, append(body, f...))
}

// R2-M4: a compressed object that is not wanted is name-checked on a prefix, so
// it costs a few decoded bytes, not its full ~900 KiB; a wanted one still decodes.
func TestR2M4CompressedNameIsCheckedBeforeFullDecode(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "system.journal")
	s := newJ(true, true, 1, 1, 1_000_000)
	le := binary.LittleEndian
	body := make([]byte, entryFixedSize-objHeaderSize)
	le.PutUint64(body[0:], 1)
	le.PutUint64(body[8:], 1_000_000)
	body[24] = 0xAB
	for _, f := range fieldsOf("m") {
		body = le.AppendUint32(body, uint32(s.dataObject(f)))
	}
	body = le.AppendUint32(body, uint32(s.bigZstdObject("UNWANTED_BIG=", 7)))
	body = le.AppendUint32(body, uint32(s.bigZstdObject("WANTED=", 7)))
	s.link(s.put(objEntry, 0, body))
	s.n++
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
	if string(e.Values[0]) != "m" || len(e.Values[1]) != 1024 {
		t.Fatalf("values %q / %d bytes", e.Values[0], len(e.Values[1]))
	}
	// The wanted object costs one prefix (<= a block) plus its full ~900 KiB; the
	// unwanted one only a prefix. Without the name-first probe the total is ~1.8 MiB.
	if st.DecodedBytes > 1_000_000+2*(128<<10) {
		t.Fatalf("%d bytes decoded: the unwanted object was fully decoded", st.DecodedBytes)
	}
}
