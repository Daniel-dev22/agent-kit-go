package storage

import (
	"crypto/rand"
	"encoding/hex"
	"os"
)

// rootWriteFileAtomic writes data to rel inside root via a unique rel+"."+<8 hex>+".tmp" +
// fsync + rename, the os.Root counterpart of AtomicWriteJSON. The name is unique and created
// O_EXCL, so two concurrent writers of one rel never share (and truncate) a temp file; the
// last rename wins. A leftover .tmp from a crash is removed by Sweep by age.
func rootWriteFileAtomic(root *os.Root, rel string, data []byte, perm os.FileMode) error {
	var nonce [4]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		return err
	}
	tmp := rel + "." + hex.EncodeToString(nonce[:]) + ".tmp"
	f, err := root.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_EXCL, perm)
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
