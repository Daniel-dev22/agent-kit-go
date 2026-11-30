package storage

import (
	"errors"
	"os"
	"path/filepath"
	"syscall"
	"testing"

	"golang.org/x/sys/unix"
)

// EINVAL from renameat2 means "flag unsupported" OR "bad arguments". Moving a directory into its
// own subtree is the second: it must not be reported as a filesystem without NOREPLACE.
func TestRenameNoReplaceIntoOwnSubtreeIsInvalidNotUnsupported(t *testing.T) {
	dir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(dir, "d", "e"), 0o755); err != nil {
		t.Fatal(err)
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()

	err = RenameNoReplace(root, "d", "d/e/d")
	if err == nil {
		t.Fatal("a directory moved into itself")
	}
	if errors.Is(err, ErrNoReplaceUnsupported) {
		t.Fatalf("invalid arguments reported as an unsupported filesystem: %v", err)
	}
	if !errors.Is(err, syscall.EINVAL) {
		t.Fatalf("want EINVAL, got %v", err)
	}

	// The probe that tells the two apart answers "supported" on a filesystem that has the flag
	// (negative control: it is what keeps the error above from being "unsupported").
	d, err := root.Open(".")
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	if !flagSupported(d, unix.RENAME_NOREPLACE) {
		t.Fatal("probe says RENAME_NOREPLACE is unsupported on a filesystem that implements it")
	}
}
