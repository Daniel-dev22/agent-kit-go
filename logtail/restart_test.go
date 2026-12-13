package logtail

import (
	"os"
	"path/filepath"
	"testing"
)

func appendTo(t *testing.T, path, s string) {
	t.Helper()
	f, err := os.OpenFile(path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteString(s); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
}

func newTailer(t *testing.T, state, path string, mut func(*Config)) *Tailer {
	t.Helper()
	cfg := Config{StatePath: state, Sources: []SourceConfig{{Name: "syslog", Path: path}}}
	if mut != nil {
		mut(&cfg)
	}
	tl, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = tl.Close() })
	return tl
}

func texts(b *Batch) []string {
	if b == nil {
		return nil
	}
	out := make([]string, len(b.Lines))
	for i, l := range b.Lines {
		out[i] = string(l.Text)
	}
	return out
}

func equal(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func pollAck(t *testing.T, tl *Tailer) []string {
	t.Helper()
	b, err := tl.Poll()
	if err != nil {
		t.Fatal(err)
	}
	if b == nil {
		return nil
	}
	got := texts(b)
	if err := tl.Ack(b); err != nil {
		t.Fatal(err)
	}
	return got
}

// The riskiest assumption first: a restart neither re-reads nor loses lines,
// and the bytes read equal the bytes appended.
func TestRestartNoRereadNoLoss(t *testing.T) {
	dir := t.TempDir()
	path, state := filepath.Join(dir, "syslog"), filepath.Join(dir, "state.json")
	appendTo(t, path, "old1\nold2\nold3\n")

	tl := newTailer(t, state, path, nil)
	if got := pollAck(t, tl); got != nil {
		t.Fatalf("first-ever run must seek to END, got %v", got)
	}
	if n := tl.Stats().BytesRead; n != 0 {
		t.Fatalf("first run read %d bytes, want 0", n)
	}

	appendTo(t, path, "a\nb\nc\n")
	if got := pollAck(t, tl); !equal(got, []string{"a", "b", "c"}) {
		t.Fatalf("got %v", got)
	}
	if n := tl.Stats().BytesRead; n != 6 {
		t.Fatalf("read %d bytes for 6 appended", n)
	}
	// Idle polls read nothing.
	if got := pollAck(t, tl); got != nil {
		t.Fatalf("idle poll returned %v", got)
	}
	if n := tl.Stats().BytesRead; n != 6 {
		t.Fatalf("idle poll read bytes: %d", n)
	}
	_ = tl.Close()

	tl2 := newTailer(t, state, path, nil)
	if got := pollAck(t, tl2); got != nil {
		t.Fatalf("restart re-read %v", got)
	}
	if n := tl2.Stats().BytesRead; n != 0 {
		t.Fatalf("restart read %d bytes, want 0", n)
	}
	appendTo(t, path, "d\ne\n")
	if got := pollAck(t, tl2); !equal(got, []string{"d", "e"}) {
		t.Fatalf("got %v", got)
	}
	if n := tl2.Stats().BytesRead; n != 4 {
		t.Fatalf("read %d bytes for 4 appended", n)
	}
}

// At-least-once: an unacked batch is redelivered after a restart, and the
// re-read is exactly the unacked span, not the file.
func TestRestartUnackedRedelivered(t *testing.T) {
	dir := t.TempDir()
	path, state := filepath.Join(dir, "syslog"), filepath.Join(dir, "state.json")
	appendTo(t, path, "old\n")
	tl := newTailer(t, state, path, nil)
	pollAck(t, tl)

	appendTo(t, path, "x\ny\n")
	b, err := tl.Poll()
	if err != nil || b == nil {
		t.Fatalf("poll: %v %v", b, err)
	}
	// Same batch while outstanding, with no new read.
	before := tl.Stats().BytesRead
	again, _ := tl.Poll()
	if again != b || tl.Stats().BytesRead != before {
		t.Fatal("outstanding batch must be redelivered without reading")
	}
	_ = tl.Close() // crash before Ack

	tl2 := newTailer(t, state, path, nil)
	if got := pollAck(t, tl2); !equal(got, []string{"x", "y"}) {
		t.Fatalf("unacked lines lost: %v", got)
	}
	if n := tl2.Stats().BytesRead; n != 4 {
		t.Fatalf("re-read %d bytes, want exactly the unacked 4", n)
	}
}
