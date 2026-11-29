package storage

import "os"

// rootWriteFileAtomic writes data to rel inside root via rel+".tmp" + fsync +
// rename, the os.Root counterpart of AtomicWriteJSON. A leftover .tmp from a
// crash is overwritten by the next call.
func rootWriteFileAtomic(root *os.Root, rel string, data []byte, perm os.FileMode) error {
	tmp := rel + ".tmp"
	f, err := root.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, perm)
	if err != nil {
		return err
	}
	_, err = f.Write(data)
	if err == nil {
		err = f.Sync()
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err == nil {
		err = root.Rename(tmp, rel)
	}
	if err != nil {
		_ = root.Remove(tmp)
	}
	return err
}

// rootSyncDir fsyncs a directory inside root so a preceding rename survives a
// crash. Best-effort, like syncParentDir: a failure does not fail the write.
func rootSyncDir(root *os.Root, rel string) {
	if d, err := root.Open(rel); err == nil {
		_ = d.Sync()
		_ = d.Close()
	}
}
