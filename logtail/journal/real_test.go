package journal

import (
	"bufio"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"testing"
	"time"
)

// TestParityWithJournalctl reads a REAL journal file and compares every entry
// to `journalctl --file F -o json`. It is the check the synthetic builder
// cannot give: that the on-disk layout this reader assumes is the one systemd
// writes. Set JOURNAL_REAL_FILE to a readable journal file (never committed:
// its content is host log data); without it the test is skipped.
func TestParityWithJournalctl(t *testing.T) {
	file := os.Getenv("JOURNAL_REAL_FILE")
	if file == "" {
		t.Skip("JOURNAL_REAL_FILE not set")
	}
	cmd := exec.Command("journalctl", "--file", file, "-o", "json", "--no-pager")
	out, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	type ref struct{ seq, rt uint64 }
	var want []ref
	msgs := map[uint64]string{}
	units := map[uint64]string{}
	var seqID string
	sc := bufio.NewScanner(out)
	sc.Buffer(make([]byte, 1<<20), 16<<20)
	for sc.Scan() {
		var m map[string]any
		if json.Unmarshal(sc.Bytes(), &m) != nil {
			t.Fatal("bad journalctl json")
		}
		seq, _ := strconv.ParseUint(m["__SEQNUM"].(string), 10, 64)
		rt, _ := strconv.ParseUint(m["__REALTIME_TIMESTAMP"].(string), 10, 64)
		seqID, _ = m["__SEQNUM_ID"].(string)
		want = append(want, ref{seq, rt})
		if s, ok := m["MESSAGE"].(string); ok { // binary messages come as arrays: skipped
			msgs[seq] = s
		}
		if s, ok := m["_SYSTEMD_UNIT"].(string); ok {
			units[seq] = s
		}
	}
	if err := cmd.Wait(); err != nil {
		t.Fatal(err)
	}
	if len(want) == 0 {
		t.Skip("journal file holds no entries")
	}

	dir := t.TempDir()
	if err := os.Symlink(file, filepath.Join(dir, "system.journal")); err != nil {
		t.Fatal(err)
	}
	state := filepath.Join(t.TempDir(), "state.json")
	cur := `{"version":1,"set":true,"cursor":{"seqnum_id":"` + seqID + `","seqnum":` + strconv.FormatUint(want[0].seq-1, 10) + `}}`
	if err := os.WriteFile(state, []byte(cur), 0o600); err != nil {
		t.Fatal(err)
	}
	j, err := New(Config{StatePath: state, Dirs: []string{dir}, MaxEntries: 1 << 20,
		ReplayMaxEntries: 1 << 30, ReplayMaxAge: 100 * 365 * 24 * time.Hour, MaxValueBytes: 1 << 20,
		Now: time.Now})
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()
	mi, _ := j.FieldIndex("MESSAGE")
	ui, _ := j.FieldIndex("_SYSTEMD_UNIT")
	var got int
	for {
		b, err := j.Poll()
		if err != nil {
			t.Fatalf("poll: %v", err)
		}
		if b == nil {
			break
		}
		for _, e := range b.Entries {
			if got >= len(want) {
				t.Fatalf("reader returned more entries than journalctl (%d)", len(want))
			}
			w := want[got]
			if e.Seqnum != w.seq || e.Realtime != w.rt {
				t.Fatalf("entry %d: seq/rt = %d/%d, journalctl %d/%d", got, e.Seqnum, e.Realtime, w.seq, w.rt)
			}
			if m, ok := msgs[w.seq]; ok && string(e.Values[mi]) != m && len(m) <= 1<<20 {
				t.Fatalf("entry %d seq %d: MESSAGE differs\n got %q\nwant %q", got, w.seq, e.Values[mi], m)
			}
			if u, ok := units[w.seq]; ok && string(e.Values[ui]) != u {
				t.Fatalf("entry %d seq %d: _SYSTEMD_UNIT %q want %q", got, w.seq, e.Values[ui], u)
			}
			got++
		}
		if err := j.Ack(b); err != nil {
			t.Fatal(err)
		}
	}
	if got != len(want) {
		t.Fatalf("reader returned %d entries, journalctl %d (stats %+v)", got, len(want), j.Stats())
	}
	t.Logf("%d entries identical to journalctl; stats %+v", got, j.Stats())
}
