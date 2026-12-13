package journal

import (
	"io/fs"
	"syscall"
)

// devIno returns the device and inode of fi: the identity of a journal file
// that survives its rename on rotation (system.journal becomes system@....journal).
func devIno(fi fs.FileInfo) (dev, ino uint64, ok bool) {
	sys, isStat := fi.Sys().(*syscall.Stat_t)
	if !isStat {
		return 0, 0, false
	}
	return uint64(sys.Dev), sys.Ino, true
}
