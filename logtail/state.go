package logtail

import (
	"encoding/json"
	"errors"
	"hash/fnv"
	"io/fs"
	"os"

	"github.com/Daniel-dev22/agent-kit-go/storage"
)

// tailBytes is how many bytes before the committed offset are fingerprinted. It
// is what separates "same inode, same file" from "inode number reused by a
// different file" (delete + create) after a restart.
const tailBytes = 64

const stateVersion = 1

// srcState is the durable cursor for one source: the committed offset (always
// on a line boundary) and the identity of the file it refers to.
type srcState struct {
	Path     string `json:"path"`
	Dev      uint64 `json:"dev"`
	Inode    uint64 `json:"inode"`
	Offset   int64  `json:"offset"`
	TailLen  int    `json:"tail_len"`
	TailHash uint64 `json:"tail_hash"`
	// Drained marks a cursor whose file was rotated or deleted and read to its
	// end with no successor: a later file at Path is new content, not a gap.
	Drained bool `json:"drained,omitempty"`
	// Gen is the file's generation (see Line.Gen). Absent in state written
	// before generations existed: such a file keeps generation 0, so the IDs
	// already emitted for it stay valid.
	Gen uint64 `json:"gen,omitempty"`
	// Pending names the files queued behind the committed one (rotated while
	// this one was still being drained, oldest first, the live file last), so a
	// restart reads every one of them instead of only the saved cursor's file.
	Pending []pendRef `json:"pending,omitempty"`
	// Discard marks a cursor inside a multi-line record's discard span (the record outgrew MaxRecordBytes and was already
	// emitted): the reader that resumes at Offset drops non-start lines instead of emitting them as orphans. Absent in
	// state written before framing existed, and an older binary ignores it.
	Discard bool `json:"discard,omitempty"`
}

// pendRef identifies a file queued behind the committed one. It carries no
// offset: a queued file has not been read, so it is read from its start.
type pendRef struct {
	Dev   uint64 `json:"dev"`
	Inode uint64 `json:"inode"`
	Gen   uint64 `json:"gen,omitempty"`
}

type stateFile struct {
	Version int                 `json:"version"`
	Sources map[string]srcState `json:"sources"`
	// Debounce holds the priority windows, rule name -> key -> entry. Absent
	// when no rule is configured or held, so the version stays 1.
	Debounce map[string]debounceSrc `json:"debounce,omitempty"`
}

// loadState reads the state file. A missing file is a normal first run. A file
// that does not parse is reported as reset=true and treated as empty, so a
// damaged cache can never crash-loop the agent; atomic writes make that
// possible only by outside interference.
func loadState(path string) (st stateFile, reset bool, err error) {
	st = stateFile{Version: stateVersion, Sources: map[string]srcState{}}
	raw, err := os.ReadFile(path)
	if errors.Is(err, fs.ErrNotExist) {
		return st, false, nil
	}
	if err != nil {
		return st, false, err
	}
	// The windows are decoded on their own: a damaged debounce section resets only the windows, never the
	// source cursors (a lost cursor is a re-read or a gap, a lost window is one extra shipped line).
	var in struct {
		Version  int                 `json:"version"`
		Sources  map[string]srcState `json:"sources"`
		Debounce json.RawMessage     `json:"debounce"`
	}
	if json.Unmarshal(raw, &in) != nil || in.Version != stateVersion || in.Sources == nil {
		return st, true, nil
	}
	st.Sources = in.Sources
	if len(in.Debounce) > 0 {
		var deb map[string]debounceSrc
		if json.Unmarshal(in.Debounce, &deb) != nil {
			return st, true, nil
		}
		st.Debounce = deb
	}
	return st, false, nil
}

// cloneWith returns a copy of the state with the given source cursors applied.
// The committed state is replaced only after the copy is durably written, so a
// failed write leaves the in-memory cursor where the disk still is.
func (s stateFile) cloneWith(commits []commit) stateFile {
	out := stateFile{Version: stateVersion, Sources: make(map[string]srcState, len(s.Sources)+len(commits))}
	for k, v := range s.Sources {
		out.Sources[k] = v
	}
	for _, c := range commits {
		out.Sources[c.name] = c.st
	}
	return out
}

func writeState(path string, st stateFile) error { return writeStateEnc(path, st, nil) }

// writeStateEnc writes the state. With enc, the debounce section is concatenated from the cached per-key
// encodings (the bytes encoding/json writes for st.Debounce) instead of being re-encoded and re-validated whole.
func writeStateEnc(path string, st stateFile, enc *debEnc) error {
	var raw []byte
	var err error
	if enc == nil {
		raw, err = json.Marshal(st)
	} else {
		st.Debounce = nil
		raw, err = json.Marshal(st)
		if err == nil {
			raw = enc.splice(raw)
		}
	}
	if err != nil {
		return err
	}
	// Durable: the parent directory is fsynced too, so the rename itself
	// survives power loss and the cursor can never roll back to an older one.
	return storage.AtomicWriteJSONDurable(path, raw)
}

func hashTail(b []byte) uint64 {
	h := fnv.New64a()
	h.Write(b)
	return h.Sum64()
}

// readTail returns the fingerprint of the (up to tailBytes) bytes ending at off.
func readTail(f *os.File, off int64) (n int, sum uint64, read int, err error) {
	n = tailBytes
	if int64(n) > off {
		n = int(off)
	}
	if n == 0 {
		return 0, hashTail(nil), 0, nil
	}
	buf := make([]byte, n)
	if _, err = f.ReadAt(buf, off-int64(n)); err != nil {
		return 0, 0, 0, err
	}
	return n, hashTail(buf), n, nil
}
