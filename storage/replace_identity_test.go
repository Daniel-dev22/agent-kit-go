package storage

import (
	"context"
	"errors"
	"os"
	"path"
	"strings"
	"syscall"
	"testing"
)

func replaceOpts(id string) OffsetOptions {
	return OffsetOptions{ID: id, OnConflict: ConflictReplace}
}

func finishReplace(t *testing.T, r *os.Root, target, body, id string) (string, error) {
	t.Helper()
	st, err := OpenOffsetStage(r, target, int64(len(body)), withEnv(t, r, replaceOpts(id)))
	if err != nil {
		return "", err
	}
	t.Cleanup(func() { _ = st.Close() })
	if _, err := st.Write(context.Background(), 0, strings.NewReader(body)); err != nil {
		t.Fatal(err)
	}
	return st.Finish()
}

func modeOf(t *testing.T, p string) os.FileMode {
	t.Helper()
	fi, err := os.Stat(p)
	if err != nil {
		t.Fatal(err)
	}
	return fi.Mode().Perm()
}

// M3: editing a 0600 file must not republish it group/world readable.
func TestReplaceCarriesTheOldModeBits(t *testing.T) {
	r, dir := newTestRoot(t)
	p := path.Join(dir, "secret.txt")
	if err := os.WriteFile(p, []byte("old"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(p, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := finishReplace(t, r, "secret.txt", "new", "m3a"); err != nil {
		t.Fatal(err)
	}
	if got := modeOf(t, p); got != 0o600 {
		t.Fatalf("replaced file is %04o, want 0600", got)
	}
}

// Negative control: a publish that replaces nothing still takes the default mode, so the
// carried mode above comes from the old file and not from a changed default.
func TestPlainPublishKeepsTheDefaultMode(t *testing.T) {
	r, dir := newTestRoot(t)
	if _, err := finishReplace(t, r, "fresh.txt", "new", "m3b"); err != nil {
		t.Fatal(err)
	}
	if got := modeOf(t, path.Join(dir, "fresh.txt")); got != 0o644 {
		t.Fatalf("new file is %04o, want 0644", got)
	}
}

// A resume (a restart between open and complete) reopens the part with the recorded mode.
func TestReplaceModeSurvivesAResume(t *testing.T) {
	r, dir := newTestRoot(t)
	p := path.Join(dir, "k.txt")
	if err := os.WriteFile(p, []byte("old"), 0o640); err != nil {
		t.Fatal(err)
	}
	_ = os.Chmod(p, 0o640)
	o := withEnv(t, r, replaceOpts("m3c"))
	st, err := OpenOffsetStage(r, "k.txt", 3, o)
	if err != nil {
		t.Fatal(err)
	}
	_ = st.Close()
	// reopen: same id, a fresh handle with default options
	st2, err := OpenOffsetStage(r, "k.txt", 3, o)
	if err != nil {
		t.Fatal(err)
	}
	defer st2.Close()
	if _, err := st2.Write(context.Background(), 0, strings.NewReader("new")); err != nil {
		t.Fatal(err)
	}
	if _, err := st2.Finish(); err != nil {
		t.Fatal(err)
	}
	if got := modeOf(t, p); got != 0o640 {
		t.Fatalf("resumed replace is %04o, want 0640", got)
	}
}

// The mode changed between open and complete: refused, target untouched.
func TestReplaceRefusesAModeChangedAfterOpen(t *testing.T) {
	r, dir := newTestRoot(t)
	p := path.Join(dir, "m.txt")
	if err := os.WriteFile(p, []byte("old"), 0o644); err != nil {
		t.Fatal(err)
	}
	_ = os.Chmod(p, 0o644)
	st, err := OpenOffsetStage(r, "m.txt", 3, withEnv(t, r, replaceOpts("m3d")))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	if _, err := st.Write(context.Background(), 0, strings.NewReader("new")); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(p, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := st.Finish(); !errors.Is(err, ErrTargetChanged) {
		t.Fatalf("Finish err = %v, want ErrTargetChanged", err)
	}
	if b, _ := os.ReadFile(p); string(b) != "old" {
		t.Fatalf("target changed to %q despite the refusal", b)
	}
}

// A hard-linked target is refused and both names keep the old content.
func TestReplaceRefusesAHardLinkedTarget(t *testing.T) {
	r, dir := newTestRoot(t)
	p, q := path.Join(dir, "a.txt"), path.Join(dir, "b.txt")
	if err := os.WriteFile(p, []byte("old"), 0o644); err != nil {
		t.Fatal(err)
	}
	_ = os.Chmod(p, 0o644)
	if err := os.Link(p, q); err != nil {
		t.Fatal(err)
	}
	if _, err := finishReplace(t, r, "a.txt", "new", "m3e"); !errors.Is(err, ErrReplaceLinked) {
		t.Fatalf("err = %v, want ErrReplaceLinked", err)
	}
	for _, f := range []string{p, q} {
		if b, _ := os.ReadFile(f); string(b) != "old" {
			t.Fatalf("%s is %q after a refused replace", f, b)
		}
	}
	// negative control: drop the extra link and the same replace goes through
	if err := os.Remove(q); err != nil {
		t.Fatal(err)
	}
	if _, err := finishReplace(t, r, "a.txt", "new", "m3f"); err != nil {
		t.Fatalf("unlinked replace refused: %v", err)
	}
}

// setuid/setgid/sticky cannot be carried (no chmod), so the replace is refused up front.
func TestReplaceRefusesSpecialBits(t *testing.T) {
	r, dir := newTestRoot(t)
	p := path.Join(dir, "s.txt")
	if err := os.WriteFile(p, []byte("old"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(p, 0o644|os.ModeSetgid); err != nil {
		t.Skipf("cannot set setgid here: %v", err)
	}
	if _, err := finishReplace(t, r, "s.txt", "new", "m3g"); !errors.Is(err, ErrModeNotCarried) {
		t.Fatalf("err = %v, want ErrModeNotCarried", err)
	}
	if b, _ := os.ReadFile(p); string(b) != "old" {
		t.Fatalf("target changed: %q", b)
	}
}

// A file in another group cannot be re-grouped (no chown), so the replace is refused.
func TestReplaceRefusesADifferentGroup(t *testing.T) {
	groups, err := os.Getgroups()
	if err != nil {
		t.Skip(err)
	}
	other := -1
	for _, g := range groups {
		if g != os.Getegid() {
			other = g
			break
		}
	}
	if other < 0 {
		t.Skip("no supplementary group to chown to")
	}
	r, dir := newTestRoot(t)
	p := path.Join(dir, "g.txt")
	if err := os.WriteFile(p, []byte("old"), 0o644); err != nil {
		t.Fatal(err)
	}
	_ = os.Chmod(p, 0o644)
	if err := os.Chown(p, -1, other); err != nil {
		t.Skipf("cannot chgrp here: %v", err)
	}
	if _, err := finishReplace(t, r, "g.txt", "new", "m3h"); !errors.Is(err, ErrReplaceGroup) {
		t.Fatalf("err = %v, want ErrReplaceGroup", err)
	}
	var st syscall.Stat_t
	if err := syscall.Stat(p, &st); err != nil || int(st.Gid) != other {
		t.Fatalf("target group changed: %v %d", err, st.Gid)
	}
}
