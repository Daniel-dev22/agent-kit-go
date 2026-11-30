package storage

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path"
	"syscall"

	"golang.org/x/sys/unix"
)

// ErrNoReplaceUnsupported: the filesystem does not implement
// renameat2(RENAME_NOREPLACE). There is deliberately no fallback to a plain
// rename, which would clobber: the caller refuses the operation with a code.
var ErrNoReplaceUnsupported = errors.New("storage: filesystem has no renameat2 RENAME_NOREPLACE")

// RenameNoReplace renames oldrel to newrel inside root, atomically, and fails
// with an error satisfying errors.Is(err, fs.ErrExist) when newrel exists
// (file, directory or symlink: the destination is never followed or replaced).
//
// os.Root has no renameat2, so both parent directories are opened THROUGH the
// root (which confines symlinks and ".."), and the syscall then runs on the
// directory fds with single path components only, so nothing can be swapped
// between the open and the rename.
func RenameNoReplace(root *os.Root, oldrel, newrel string) error {
	return renameAt2(root, oldrel, newrel, unix.RENAME_NOREPLACE, ErrNoReplaceUnsupported)
}

// ErrExchangeUnsupported: the filesystem does not implement renameat2(RENAME_EXCHANGE). There is
// deliberately no fallback to two renames, which leaves a window with the target absent.
var ErrExchangeUnsupported = errors.New("storage: filesystem has no renameat2 RENAME_EXCHANGE")

// RenameExchange atomically swaps two existing paths inside root: at every instant each name
// holds one of the two files, never nothing. It fails with fs.ErrNotExist when either is absent.
// Same directory-fd discipline as RenameNoReplace.
func RenameExchange(root *os.Root, a, b string) error {
	return renameAt2(root, a, b, unix.RENAME_EXCHANGE, ErrExchangeUnsupported)
}

func renameAt2(root *os.Root, oldrel, newrel string, flags uint, unsupported error) error {
	if root == nil {
		return errors.New("storage: rename requires a root")
	}
	oldrel, newrel = path.Clean(oldrel), path.Clean(newrel)
	for _, p := range [...]string{oldrel, newrel} {
		if !fs.ValidPath(p) || p == "." {
			return fmt.Errorf("storage: rename: invalid path %q", p)
		}
	}
	od, err := root.Open(path.Dir(oldrel))
	if err != nil {
		return fmt.Errorf("rename %s: %w", oldrel, err)
	}
	defer od.Close()
	nd := od
	if path.Dir(newrel) != path.Dir(oldrel) {
		if nd, err = root.Open(path.Dir(newrel)); err != nil {
			return fmt.Errorf("rename %s: %w", newrel, err)
		}
		defer nd.Close()
	}
	var rerr error
	if cerr := dirFd(od, func(ofd int) error {
		return dirFd(nd, func(nfd int) error {
			rerr = unix.Renameat2(ofd, path.Base(oldrel), nfd, path.Base(newrel), flags)
			return nil
		})
	}); cerr != nil {
		return cerr
	}
	switch {
	case rerr == nil:
		return nil
	case errors.Is(rerr, syscall.ENOSYS), errors.Is(rerr, syscall.ENOTSUP):
		return fmt.Errorf("rename %s -> %s: %w (%v)", oldrel, newrel, unsupported, rerr)
	case errors.Is(rerr, syscall.EINVAL) && !flagSupported(od, flags):
		return fmt.Errorf("rename %s -> %s: %w (%v)", oldrel, newrel, unsupported, rerr)
	default:
		// Includes EINVAL on a filesystem that does support the flag: the arguments are
		// invalid, e.g. a directory moved into its own subtree.
		return &os.LinkError{Op: "renameat2", Old: oldrel, New: newrel, Err: rerr}
	}
}

// probeName cannot exist in any directory a caller manages (longer than a typical name, never
// minted by the kit), so a supported renameat2 answers ENOENT for it.
const probeName = ".storage-renameat2-probe-never-exists-0123456789abcdef"

// flagSupported reports whether the filesystem behind d implements renameat2 with flags. EINVAL
// from the real call means either "flag unsupported" or "bad arguments"; renaming a name that
// does not exist tells them apart without touching anything: a supporting filesystem answers
// ENOENT, an unsupporting one EINVAL.
func flagSupported(d *os.File, flags uint) bool {
	supported := false
	_ = dirFd(d, func(fd int) error {
		err := unix.Renameat2(fd, probeName, fd, probeName+"-to", flags)
		supported = errors.Is(err, syscall.ENOENT)
		return nil
	})
	return supported
}

// dirFd runs fn with the directory's fd without leaking it past the call.
func dirFd(d *os.File, fn func(fd int) error) error {
	sc, err := d.SyscallConn()
	if err != nil {
		return err
	}
	var ferr error
	if err := sc.Control(func(fd uintptr) { ferr = fn(int(fd)) }); err != nil {
		return err
	}
	return ferr
}
