package storage

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path"
	"strings"
	"syscall"
)

// ErrForeignGraveyard is returned when a kit-owned directory (the graveyard or the upload-session
// records) is not a real directory owned by this process: a symlink, a plain file, or a directory
// another uid owns. Anyone who can write the confined root can plant one of those, and an
// operation that followed it would delete or write what it points at.
var ErrForeignGraveyard = errors.New("storage: kit directory is a symlink, not a directory, or owned by another user")

// geteuid is the euid seam: a test stands in for a directory owned by someone else.
var geteuid = os.Geteuid

// checkOwnedDir Lstats every component of dir (slash-separated, relative to root). A missing
// component ends the walk and is fine: nothing exists to be foreign. A symlink, a non-directory or a
// directory owned by another uid is ErrForeignGraveyard.
func checkOwnedDir(root *os.Root, dir string) error {
	euid := uint32(geteuid())
	var cur string
	for _, part := range strings.Split(dir, "/") {
		cur = path.Join(cur, part)
		fi, err := root.Lstat(cur)
		if errors.Is(err, fs.ErrNotExist) {
			return nil
		}
		if err != nil {
			return fmt.Errorf("%w: %s: %v", ErrForeignGraveyard, cur, err)
		}
		if !fi.IsDir() || fi.Mode()&fs.ModeSymlink != 0 {
			return fmt.Errorf("%w: %s", ErrForeignGraveyard, cur)
		}
		if st, ok := fi.Sys().(*syscall.Stat_t); ok && st.Uid != euid {
			return fmt.Errorf("%w: %s is owned by uid %d", ErrForeignGraveyard, cur, st.Uid)
		}
	}
	return nil
}
