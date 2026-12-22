package journal

import (
	"fmt"
	"path/filepath"
	"strings"
	"testing"
)

const (
	k3sUnit = "k3s.service"
	sshUnit = "sshd.service"
)

// unitEntry is one journal entry and the _SYSTEMD_UNIT it carries.
type unitEntry struct{ msg, unit string }

// addUnitEntries appends es in order, each with its own _SYSTEMD_UNIT, through
// the jfile unitOf hook (an empty unit leaves the field out).
func addUnitEntries(s *jfile, es ...unitEntry) {
	base := s.n
	s.unitOf = func(n int) string { return es[n-base].unit }
	for _, e := range es {
		s.add(e.msg)
	}
	s.unitOf = nil
}

// excludeJournal opens a Journal on dir with the given durable state file and
// exclude list. Reopening with the same state path simulates a restart.
func excludeJournal(t *testing.T, dir, state string, units []string) *Journal {
	t.Helper()
	j, err := New(Config{StatePath: state, Dirs: []string{dir}, Now: fixedNow, ExcludeUnits: units})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { j.Close() })
	return j
}

// startTail writes a one-entry baseline, opens a journal and takes its first-run
// tail, so every entry the caller adds afterwards is new to it.
func startTail(t *testing.T, dir, state string, units []string) (*jfile, string, *Journal) {
	t.Helper()
	path := filepath.Join(dir, "system.journal")
	s := newJ(true, false, 1, 1, 1_000_000)
	s.add("baseline")
	s.write(t, path)
	j := excludeJournal(t, dir, state, units)
	if b := poll(t, j); b != nil {
		t.Fatalf("first run replayed %d entries", len(b.Entries))
	}
	return s, path, j
}

func TestExcludeUnitsValidation(t *testing.T) {
	dir := t.TempDir()
	seventeen := make([]string, 17)
	for i := range seventeen {
		seventeen[i] = fmt.Sprintf("svc%02d.service", i)
	}
	for _, tc := range []struct {
		name    string
		fields  []string
		units   []string
		wantErr bool
	}{
		{"unit field missing from Fields", []string{"MESSAGE", "PRIORITY"}, []string{k3sUnit}, true},
		{"empty entry", nil, []string{k3sUnit, ""}, true},
		{"seventeen entries", nil, seventeen, true},
		{"sixteen entries with DefaultFields", nil, seventeen[:16], false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			j, err := New(Config{StatePath: filepath.Join(t.TempDir(), "state.json"), Dirs: []string{dir}, Fields: tc.fields, ExcludeUnits: tc.units})
			if (err != nil) != tc.wantErr {
				t.Fatalf("New error = %v, want error %v", err, tc.wantErr)
			}
			if err == nil {
				t.Cleanup(func() { j.Close() })
			}
		})
	}
}

func TestExcludeSkipsUnitAndCountsIt(t *testing.T) {
	dir := t.TempDir()
	s, path, j := startTail(t, dir, filepath.Join(t.TempDir(), "state.json"), []string{k3sUnit})
	base := j.Stats()
	addUnitEntries(s,
		unitEntry{"k3s 1", k3sUnit},
		unitEntry{"ssh 2", sshUnit},
		unitEntry{"k3s 3", k3sUnit},
		unitEntry{"ssh 4", sshUnit},
		unitEntry{"k3s 5", k3sUnit},
		unitEntry{"ssh 6", sshUnit},
	)
	s.write(t, path)
	b := poll(t, j)
	if got := messages(t, j, b); !equal(got, []string{"ssh 2", "ssh 4", "ssh 6"}) {
		t.Fatalf("delivered %v", got)
	}
	st := j.Stats()
	if st.Excluded-base.Excluded != 3 || st.EntriesRead-base.EntriesRead != 6 || st.EntriesEmitted-base.EntriesEmitted != 3 {
		t.Fatalf("stats = %+v (base %+v)", st, base)
	}
}

func TestExcludedOnlyBatchAdvancesCursorWithoutReplay(t *testing.T) {
	dir := t.TempDir()
	state := filepath.Join(t.TempDir(), "state.json")
	s, path, j := startTail(t, dir, state, []string{k3sUnit})
	base := j.Stats()
	addUnitEntries(s,
		unitEntry{"k3s 1", k3sUnit},
		unitEntry{"k3s 2", k3sUnit},
		unitEntry{"k3s 3", k3sUnit},
		unitEntry{"k3s 4", k3sUnit},
	)
	s.write(t, path)
	if b := poll(t, j); b != nil {
		t.Fatalf("excluded-only poll delivered %v", messages(t, j, b))
	}
	st := j.Stats()
	if st.Excluded-base.Excluded != 4 || st.StateWrites-base.StateWrites < 1 {
		t.Fatalf("stats = %+v (base %+v)", st, base)
	}
	j2 := excludeJournal(t, dir, state, []string{k3sUnit})
	if b := poll(t, j2); b != nil {
		t.Fatalf("restart replayed %v", messages(t, j2, b))
	}
	if got := j2.Stats().Excluded; got != 0 {
		t.Fatalf("restart re-counted %d excluded entries", got)
	}
}

func TestMixedBatchAckedThenRestartDoesNotRedeliverOrRecount(t *testing.T) {
	dir := t.TempDir()
	state := filepath.Join(t.TempDir(), "state.json")
	s, path, j := startTail(t, dir, state, []string{k3sUnit})
	addUnitEntries(s,
		unitEntry{"k3s 1", k3sUnit},
		unitEntry{"ssh 2", sshUnit},
		unitEntry{"k3s 3", k3sUnit},
		unitEntry{"ssh 4", sshUnit},
	)
	s.write(t, path)
	b := poll(t, j)
	if got := messages(t, j, b); !equal(got, []string{"ssh 2", "ssh 4"}) {
		t.Fatalf("delivered %v", got)
	}
	if err := j.Ack(b); err != nil {
		t.Fatal(err)
	}
	j2 := excludeJournal(t, dir, state, []string{k3sUnit})
	if got := messages(t, j2, poll(t, j2)); len(got) != 0 {
		t.Fatalf("restart redelivered %v", got)
	}
	if st := j2.Stats(); st.Excluded != 0 || st.EntriesEmitted != 0 {
		t.Fatalf("restart stats = %+v, want no excluded or emitted entries", st)
	}
}

func TestEntryWithoutUnitIsNeverExcluded(t *testing.T) {
	dir := t.TempDir()
	s, path, j := startTail(t, dir, filepath.Join(t.TempDir(), "state.json"), []string{k3sUnit})
	s.add("no unit 1")
	s.write(t, path)
	if got := messages(t, j, poll(t, j)); !equal(got, []string{"no unit 1"}) {
		t.Fatalf("delivered %v", got)
	}
	if st := j.Stats(); st.Excluded != 0 {
		t.Fatalf("excluded = %d, want 0", st.Excluded)
	}
}

func TestExcludeMatchIsExact(t *testing.T) {
	dir := t.TempDir()
	s, path, j := startTail(t, dir, filepath.Join(t.TempDir(), "state.json"), []string{k3sUnit})
	addUnitEntries(s,
		unitEntry{"k3s.service 1", k3sUnit},
		unitEntry{"k3s-agent 2", "k3s-agent.service"},
		unitEntry{"k3s 3", "k3s"},
	)
	s.write(t, path)
	if got := messages(t, j, poll(t, j)); !equal(got, []string{"k3s-agent 2", "k3s 3"}) {
		t.Fatalf("delivered %v", got)
	}
	if st := j.Stats(); st.Excluded != 1 {
		t.Fatalf("excluded = %d, want 1", st.Excluded)
	}
}

func TestNoExcludeListDeliversEverything(t *testing.T) {
	for _, units := range [][]string{nil, {}} {
		t.Run(fmt.Sprintf("len=%d", len(units)), func(t *testing.T) {
			dir := t.TempDir()
			s, path, j := startTail(t, dir, filepath.Join(t.TempDir(), "state.json"), units)
			addUnitEntries(s,
				unitEntry{"k3s 1", k3sUnit},
				unitEntry{"ssh 2", sshUnit},
			)
			s.write(t, path)
			if got := messages(t, j, poll(t, j)); !equal(got, []string{"k3s 1", "ssh 2"}) {
				t.Fatalf("delivered %v", got)
			}
			if st := j.Stats(); st.Excluded != 0 {
				t.Fatalf("excluded = %d, want 0", st.Excluded)
			}
		})
	}
}

// TestManyExcludedEntriesStayBounded checks function only: 3000 excluded
// entries carrying 1 KiB messages leave exactly the one delivered entry. It
// deliberately asserts no allocation or heap figure, which is not stable enough
// to gate on across runs.
func TestManyExcludedEntriesStayBounded(t *testing.T) {
	dir := t.TempDir()
	s, path, j := startTail(t, dir, filepath.Join(t.TempDir(), "state.json"), []string{k3sUnit})
	base := j.Stats()
	pad := strings.Repeat("x", 1024)
	es := make([]unitEntry, 0, 3001)
	for i := 1; i <= 3000; i++ {
		es = append(es, unitEntry{fmt.Sprintf("k3s %04d %s", i, pad), k3sUnit})
	}
	es = append(es, unitEntry{"ssh last", sshUnit})
	addUnitEntries(s, es...)
	s.write(t, path)
	b := poll(t, j)
	if got := messages(t, j, b); !equal(got, []string{"ssh last"}) {
		t.Fatalf("delivered %d entries, want exactly [ssh last]", len(got))
	}
	st := j.Stats()
	if st.Excluded-base.Excluded != 3000 || st.EntriesRead-base.EntriesRead != 3001 {
		t.Fatalf("stats = %+v (base %+v)", st, base)
	}
}
