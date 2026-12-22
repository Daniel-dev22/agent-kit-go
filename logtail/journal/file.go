package journal

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"sort"

	"github.com/Daniel-dev22/agent-kit-go/logtail/zstd"
)

const (
	// peekBytes is the first read of a data object: it holds the object header
	// and, for nearly every field, the whole "NAME=value" payload, so a field
	// costs one pread (or none, when its object is cached).
	peekBytes = dataFixedCmp + 256
	// entryReadBytes is the first read of an entry object; a typical entry
	// (compact 25 fields = 164 B, regular = 464 B) fits in it.
	entryReadBytes = 1024

	maxCompressed = 1 << 20 // a WANTED compressed data object larger than this is dropped (counted)
	// firstBlockRead covers the frame header and the first block (128 KiB at
	// most) of a compressed object: the name is checked from that much, and only a
	// wanted field is read in full.
	firstBlockRead = 192 << 10
	maxDecoded     = 1 << 20

	// probeSkip bounds how far a failed resume probe looks for a readable entry.
	probeSkip = 64
	// maxEntryItems is journald's per-entry field limit (ENTRY_FIELD_COUNT_MAX); an
	// entry past it is corrupt, and bounds the work and the buffer one entry costs.
	maxEntryItems = 1024

	cacheMaxEntries = 8192
	cacheMaxValue   = 1024
)

// cached is the decision for one data object: the wanted-field index (-1 for an
// unwanted field, so it is not re-read) and the immutable value.
type cached struct {
	idx int
	val []byte
}

type arrayRef struct {
	off   uint64
	end   uint64 // off + the object size rounded up to 8: the next array starts at or after it
	cap   uint64
	start uint64
}

// file is one open journal file.
type file struct {
	f                    *os.File
	path                 string
	dev                  uint64
	ino                  uint64
	size                 int64
	hdr                  header
	arrays               []arrayRef
	covered              uint64 // entries covered by the array chain so far
	wanted               map[string]int
	maxVal               int
	cache                map[uint64]cached
	scratch              []byte
	dec                  []byte
	big                  []byte // payloads longer than the peek, and compressed payloads
	seqHex               string // hex of hdr.seqnumID, fixed for the life of the file
	bootRaw              [16]byte
	bootHex              string
	zd                   *zstd.Decoder // allocated on the first compressed object
	ebuf                 []byte
	st                   *Stats
	maxName              int                      // longest wanted field name: a compressed object is name-checked on that prefix
	keep                 func(prefix []byte) bool // nameWanted, bound once: a method value allocates
	learn                func(prefix []byte) bool // nameLearn, bound once
	probed, probedWanted bool
	itemSz               uint64 // entry-array item size
	entrySz              uint64 // entry-object item size
}

func openFile(path string, wanted map[string]int, maxVal int, st *Stats) (*file, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	fi, err := f.Stat()
	if err != nil {
		f.Close()
		return nil, err
	}
	jf := &file{f: f, path: path, wanted: wanted, maxVal: maxVal, st: st,
		cache: make(map[uint64]cached, 256), scratch: make([]byte, peekBytes), ebuf: make([]byte, entryReadBytes)}
	for name := range wanted {
		jf.maxName = max(jf.maxName, len(name))
	}
	jf.keep, jf.learn = jf.nameWanted, jf.nameLearn
	jf.dev, jf.ino, _ = devIno(fi)
	if err := jf.refresh(); err != nil {
		f.Close()
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	return jf, nil
}

func (j *file) close() error { return j.f.Close() }

func (j *file) readAt(p []byte, off uint64) (int, error) {
	j.st.Preads++
	n, err := j.f.ReadAt(p, int64(off))
	if err == io.EOF {
		err = nil
	}
	return n, err
}

// refresh re-reads the header and the file size and extends the entry-array
// chain to cover every entry the header now publishes. The incompatible flags
// are checked straight after the header parses, before any offset is followed:
// a layout this reader does not know must be refused as ErrUnsupported (naming
// the flag), never reported as a corrupt chain.
func (j *file) refresh() error {
	var raw [headerRead]byte
	n, err := j.readAt(raw[:], 0)
	if err != nil {
		return err
	}
	h, err := parseHeader(raw[:n])
	if err != nil {
		return err
	}
	if err := checkIncompat(h.incompat); err != nil {
		return err
	}
	// The size is read after the header: the file only grows, so every object
	// the header publishes lies inside it.
	fi, err := j.f.Stat()
	if err != nil {
		return err
	}
	j.size = fi.Size()
	if j.seqHex == "" || h.seqnumID != j.hdr.seqnumID {
		j.seqHex = hex(h.seqnumID) // once per file: every entry carries it
	}
	j.hdr = h
	j.initLayout()
	return j.extend()
}

// visible is the number of entries that are both published (n_entries) and
// reachable through the array chain.
func (j *file) visible() uint64 { return min(j.hdr.nEntries, j.covered) }

// extend follows the entry-array chain until it covers the published entries.
// journald only ever appends arrays, so each one must start at or after the end
// of the previous one and lie wholly inside the file; a chain that loops back,
// overlaps or runs past the end is ErrCorrupt. That bounds the chain, and so
// visible(), by the file size: a crafted or bit-flipped n_entries cannot make
// the reader walk more than size/itemSz entries.
func (j *file) extend() error {
	for j.covered < j.hdr.nEntries {
		var off, minOff uint64
		if len(j.arrays) == 0 {
			off, minOff = j.hdr.entryArrayOff, j.hdr.headerSize
		} else {
			last := j.arrays[len(j.arrays)-1]
			var nx [8]byte
			n, err := j.readAt(nx[:], last.off+objHeaderSize)
			if err != nil || n < 8 {
				return nil
			}
			off, minOff = binary.LittleEndian.Uint64(nx[:]), last.end
		}
		if off == 0 {
			return nil // published count is ahead of the chain: not visible yet
		}
		if off < minOff {
			return fmt.Errorf("%w: entry array chain goes back to %d (must start at or after %d)", ErrCorrupt, off, minOff)
		}
		if err := j.checkOff(off, arrayFixedSize); err != nil {
			return err
		}
		var oh [arrayFixedSize]byte
		n, err := j.readAt(oh[:], off)
		if err != nil || n < arrayFixedSize {
			return fmt.Errorf("%w: entry array at %d unreadable", ErrCorrupt, off)
		}
		size := binary.LittleEndian.Uint64(oh[8:])
		if oh[0] != objEntryArray || size < arrayFixedSize || (size-arrayFixedSize)%j.itemSz != 0 {
			return fmt.Errorf("%w: bad entry array at %d", ErrCorrupt, off)
		}
		if size > uint64(j.size)-off { // off <= size(file) by checkOff; no wrap
			return fmt.Errorf("%w: entry array at %d of %d bytes runs past the end of the file", ErrCorrupt, off, size)
		}
		c := (size - arrayFixedSize) / j.itemSz
		if c == 0 {
			return fmt.Errorf("%w: empty entry array at %d", ErrCorrupt, off)
		}
		j.arrays = append(j.arrays, arrayRef{off: off, end: off + (size+7)&^7, cap: c, start: j.covered})
		j.covered += c
	}
	return nil
}

func (j *file) checkOff(off, need uint64) error {
	if off%8 != 0 || off < j.hdr.headerSize || off > uint64(j.size) || need > uint64(j.size)-off {
		return fmt.Errorf("%w: offset %d out of range", ErrCorrupt, off)
	}
	return nil
}

func (j *file) entryOffset(i uint64) (uint64, error) {
	k := sort.Search(len(j.arrays), func(k int) bool { return j.arrays[k].start+j.arrays[k].cap > i })
	if k == len(j.arrays) {
		return 0, fmt.Errorf("%w: entry %d beyond the array chain", ErrCorrupt, i)
	}
	a := j.arrays[k]
	var b [8]byte
	pos := a.off + arrayFixedSize + (i-a.start)*j.itemSz
	n, err := j.readAt(b[:j.itemSz], pos)
	if err != nil || uint64(n) < j.itemSz {
		return 0, fmt.Errorf("%w: entry array item %d unreadable", ErrCorrupt, i)
	}
	var off uint64
	if j.itemSz == 4 {
		off = uint64(binary.LittleEndian.Uint32(b[:4]))
	} else {
		off = binary.LittleEndian.Uint64(b[:8])
	}
	if off == 0 {
		return 0, fmt.Errorf("%w: entry %d has no object", ErrCorrupt, i)
	}
	if err := j.checkOff(off, entryFixedSize); err != nil {
		return 0, err
	}
	return off, nil
}

// key reads the ordering keys of entry i (seqnum, realtime) without decoding it.
func (j *file) key(i uint64) (seqnum, realtime uint64, err error) {
	off, err := j.entryOffset(i)
	if err != nil {
		return 0, 0, err
	}
	var b [32]byte
	n, err := j.readAt(b[:], off)
	if err != nil || n < 32 || b[0] != objEntry {
		return 0, 0, fmt.Errorf("%w: entry %d unreadable", ErrCorrupt, i)
	}
	return binary.LittleEndian.Uint64(b[16:]), binary.LittleEndian.Uint64(b[24:]), nil
}

// firstAfter returns the index of the first entry whose seqnum (bySeq) or
// realtime (!bySeq) is greater than v; visible() when there is none.
//
// Seqnum is monotonic within one sequence id, so that search is exact. Realtime
// is not (the wall clock can step backwards), so a realtime search is a
// heuristic that may land away from the true index; the callers only use it
// across sequence ids and for the replay-age cutoff, where the skipped entries
// are counted (Stats.SkippedReplay), never lost silently.
//
// An unreadable probe entry is treated as "greater than v": the search then
// resolves to an index at or before the true one, so the entries are read again
// (a seqnum duplicate is dropped and counted) rather than dropped. Each such
// probe is counted in Stats.ResumeProbeErrors.
func (j *file) firstAfter(v uint64, bySeq bool) uint64 {
	lo, hi := uint64(0), j.visible()
	for lo < hi {
		mid := lo + (hi-lo)/2
		s, r, err := j.key(mid)
		if err != nil {
			j.st.ResumeProbeErrors++
			// Decide on the next readable entry instead of treating the bad one as
			// "greater": that would rewind to the lower half and re-examine it all.
			p, found := mid+1, false
			for ; p < hi && p <= mid+probeSkip; p++ {
				if s, r, err = j.key(p); err == nil {
					found = true
					break
				}
				j.st.ResumeProbeErrors++
			}
			if !found {
				hi = mid
				continue
			}
			k := r
			if bySeq {
				k = s
			}
			if k > v {
				hi = mid
			} else {
				lo = p + 1
			}
			continue
		}
		k := r
		if bySeq {
			k = s
		}
		if k > v {
			hi = mid
		} else {
			lo = mid + 1
		}
	}
	return lo
}

// arena hands out value slices from chunks owned by one batch.
type arena struct {
	cur []byte
	gen uint32 // bumped on every new chunk, so a mark can tell whether cur is still its chunk
}

// arenaMark is a position in the arena: the chunk generation and the bytes used.
type arenaMark struct {
	gen uint32
	n   int
}

func (a *arena) mark() arenaMark { return arenaMark{a.gen, len(a.cur)} }

// release gives back everything copied since m. In the same chunk that is a length
// rewind; if a chunk was allocated since, the new chunk is kept (rewound to empty)
// rather than dropped, so a run of released entries reuses one chunk instead of
// allocating one per entry.
func (a *arena) release(m arenaMark) {
	if a.gen == m.gen {
		a.cur = a.cur[:m.n]
		return
	}
	a.cur = a.cur[:0]
}

func (a *arena) copy(v []byte) []byte {
	if len(v) > cap(a.cur)-len(a.cur) {
		a.cur = make([]byte, 0, max(64<<10, len(v)))
		a.gen++
	}
	s := len(a.cur)
	a.cur = append(a.cur, v...)
	return a.cur[s:len(a.cur):len(a.cur)]
}

// readEntry decodes entry i. Values are indexed like the wanted-field list; a
// value is either an immutable cache slice or a copy in the arena.
func (j *file) readEntry(i uint64, a *arena, out *Entry) error {
	off, err := j.entryOffset(i)
	if err != nil {
		return err
	}
	buf := j.ebuf
	n, err := j.readAt(buf, off)
	if err != nil || n < entryFixedSize {
		return fmt.Errorf("%w: entry %d unreadable", ErrCorrupt, i)
	}
	size := binary.LittleEndian.Uint64(buf[8:])
	if buf[0] != objEntry || size < entryFixedSize || size > maxEntryObject || (size-entryFixedSize)%j.entrySz != 0 {
		return fmt.Errorf("%w: bad entry object at %d", ErrCorrupt, off)
	}
	if (size-entryFixedSize)/j.entrySz > maxEntryItems {
		return fmt.Errorf("%w: entry object at %d has %d items (limit %d)", ErrCorrupt, off, (size-entryFixedSize)/j.entrySz, maxEntryItems)
	}
	if uint64(len(buf)) < size {
		// Grown once and kept: bounded by maxEntryItems, so a wide entry does not
		// allocate on every read.
		j.ebuf = make([]byte, size)
		buf = j.ebuf
		n, err = j.readAt(buf, off)
		if err != nil {
			return err
		}
	}
	if uint64(n) < size {
		return fmt.Errorf("%w: entry at %d truncated", ErrCorrupt, off)
	}
	le := binary.LittleEndian
	out.Seqnum = le.Uint64(buf[16:])
	out.Realtime = le.Uint64(buf[24:])
	out.Monotonic = le.Uint64(buf[32:])
	if [16]byte(buf[40:56]) != j.bootRaw || j.bootHex == "" {
		j.bootRaw = [16]byte(buf[40:56])
		j.bootHex = hex(j.bootRaw)
	}
	out.BootID = j.bootHex
	out.SeqnumID = j.seqHex
	for k := range out.Values {
		out.Values[k] = nil
	}
	for p := uint64(entryFixedSize); p+j.entrySz <= size; p += j.entrySz {
		var doff uint64
		if j.hdr.compact() {
			doff = uint64(le.Uint32(buf[p:]))
		} else {
			doff = le.Uint64(buf[p:])
		}
		idx, val, shared, err := j.field(doff)
		if err != nil {
			if errors.Is(err, ErrUnsupported) {
				return err
			}
			j.st.FieldErrors++
			continue
		}
		if idx < 0 || out.Values[idx] != nil {
			continue
		}
		if shared {
			out.Values[idx] = val
		} else {
			out.Values[idx] = a.copy(val)
		}
	}
	return nil
}

// initLayout fixes the item sizes once the header is known: compact files use
// 32-bit offsets (entry arrays and entry items), the regular layout 64-bit
// offsets with a 64-bit hash beside each entry item.
func (j *file) initLayout() {
	j.itemSz, j.entrySz = 8, 16
	if j.hdr.compact() {
		j.itemSz, j.entrySz = 4, 4
	}
}

// field returns the wanted-field index and value of data object off. shared
// reports an immutable cache slice; otherwise val aliases a scratch buffer.
func (j *file) field(off uint64) (idx int, val []byte, shared bool, err error) {
	if c, ok := j.cache[off]; ok {
		j.st.CacheHits++
		return c.idx, c.val, true, nil
	}
	if err := j.checkOff(off, dataFixedReg); err != nil {
		return -1, nil, false, err
	}
	buf := j.scratch
	n, err := j.readAt(buf, off)
	if err != nil {
		return -1, nil, false, err
	}
	buf = buf[:n]
	if n < dataFixedReg || buf[0] != objData {
		return -1, nil, false, fmt.Errorf("%w: bad data object at %d", ErrCorrupt, off)
	}
	le := binary.LittleEndian
	oflags := buf[1]
	size := le.Uint64(buf[8:])
	fixed := uint64(dataFixedReg)
	if j.hdr.compact() {
		fixed = dataFixedCmp
	}
	if size < fixed || off > uint64(j.size) || size > uint64(j.size)-off {
		return -1, nil, false, fmt.Errorf("%w: data object at %d has size %d", ErrCorrupt, off, size)
	}
	nEntries := le.Uint64(buf[56:])
	plen := size - fixed
	var payload []byte
	switch {
	case oflags&(objFlagXZ|objFlagLZ4) != 0:
		return -1, nil, false, fmt.Errorf("%w: data object at %d is XZ/LZ4 compressed", ErrUnsupported, off)
	case oflags&objFlagZstd != 0:
		var unwanted bool
		payload, unwanted, err = j.zstdPayload(off, fixed, plen, buf)
		if err != nil {
			return -1, nil, false, err
		}
		if unwanted {
			return j.remember(off, nEntries, -1, nil)
		}
	default:
		have := buf[min(fixed, uint64(len(buf))):]
		eq := bytes.IndexByte(have, '=')
		if eq < 0 && uint64(len(have)) < plen {
			// A name longer than the peek: not a field we want.
			return j.remember(off, nEntries, -1, nil)
		}
		if eq >= 0 {
			if _, ok := j.wanted[string(have[:eq])]; !ok {
				return j.remember(off, nEntries, -1, nil)
			}
		}
		want := min(plen, uint64(eq+1)+uint64(j.maxVal))
		if eq < 0 {
			want = min(plen, uint64(len(have)))
		}
		if uint64(len(have)) >= want {
			payload = have[:want]
		} else {
			// A payload longer than the peek: read it into its own buffer so the
			// fixed-size peek buffer (and the one-pread cost of every small
			// field) is never resized.
			need := fixed + want
			if uint64(cap(j.big)) < need {
				j.big = make([]byte, need)
			}
			p := j.big[:need]
			m, err := j.readAt(p, off)
			if err != nil || uint64(m) < fixed+want {
				return -1, nil, false, fmt.Errorf("%w: data object at %d truncated", ErrCorrupt, off)
			}
			payload = p[fixed:]
		}
		if plen > want {
			j.st.FieldsTruncated++
		}
	}
	eq := bytes.IndexByte(payload, '=')
	if eq < 0 {
		return -1, nil, false, fmt.Errorf("%w: data object at %d has no '='", ErrCorrupt, off)
	}
	k, ok := j.wanted[string(payload[:eq])]
	if !ok {
		return j.remember(off, nEntries, -1, nil)
	}
	v := payload[eq+1:]
	if len(v) > j.maxVal {
		v = v[:j.maxVal]
		j.st.FieldsTruncated++
	}
	return j.remember(off, nEntries, k, v)
}

// nameWanted reports whether a decoded prefix names a wanted field.
func (j *file) nameWanted(p []byte) bool {
	eq := bytes.IndexByte(p, '=')
	if eq < 0 || eq > j.maxName {
		return false
	}
	_, ok := j.wanted[string(p[:eq])]
	return ok
}

// nameLearn records the verdict on a prefix and always stops the decode: it
// reads the name of an object too large to decode before it is known to be wanted.
func (j *file) nameLearn(p []byte) bool {
	j.probed, j.probedWanted = true, j.nameWanted(p)
	return false
}

// zstdPayload returns the decoded "NAME=value" of a compressed data object, or
// unwanted=true when its name is not a wanted field. The name is decided in the
// same pass that decodes the value: the decoder asks once, after maxName+1
// bytes, and runs on to the end only for a wanted field, so a wanted field is
// decoded once and an unwanted one costs a prefix (journald writes each
// compressed field as one block, so the literals are the floor). Only the first
// block is read for an object past firstBlockRead; a larger object that is not
// wanted is neither read nor counted as dropped.
func (j *file) zstdPayload(off, fixed, plen uint64, peek []byte) (payload []byte, unwanted bool, err error) {
	if j.zd == nil {
		j.zd = zstd.NewDecoder()
	}
	lim := zstd.Limits{MaxOutput: maxDecoded}
	have := peek[min(fixed, uint64(len(peek))):]
	n := min(plen, firstBlockRead)
	raw, err := j.payload(off+fixed, n, have)
	if err != nil {
		return nil, false, err
	}
	if plen > firstBlockRead {
		j.probed = false
		out, _, derr := j.zd.DecodeProbe(j.dec[:0], raw, j.maxName+1, j.learn, lim)
		j.dec = out
		j.st.DecodedBytes += uint64(len(out))
		if j.probed && !j.probedWanted {
			return nil, true, nil
		}
		if plen > maxCompressed {
			j.st.FieldsDropped++
			return nil, false, fmt.Errorf("%w: compressed field of %d bytes", ErrCorrupt, plen)
		}
		if !j.probed && derr != nil {
			j.st.DecodeErrors++
			return nil, false, fmt.Errorf("%w: zstd field at %d: %v", ErrCorrupt, off, derr)
		}
		// A wanted field larger than the first read: read the rest, decode whole.
		if raw, err = j.payload(off+fixed, plen, nil); err != nil {
			return nil, false, err
		}
		j.dec, err = j.zd.Decode(j.dec[:0], raw, lim)
		j.st.DecodedBytes += uint64(len(j.dec))
		if err != nil {
			j.st.DecodeErrors++
			return nil, false, fmt.Errorf("%w: zstd field at %d: %v", ErrCorrupt, off, err)
		}
		return j.dec, false, nil
	}
	out, trunc, err := j.zd.DecodeProbe(j.dec[:0], raw, j.maxName+1, j.keep, lim)
	if err != nil {
		j.st.DecodeErrors++
		return nil, false, fmt.Errorf("%w: zstd field at %d: %v", ErrCorrupt, off, err)
	}
	j.dec = out
	j.st.DecodedBytes += uint64(len(out))
	return out, trunc, nil
}

// payload reads plen bytes at off, reusing bytes already in have.
func (j *file) payload(off, plen uint64, have []byte) ([]byte, error) {
	if uint64(len(have)) >= plen {
		return have[:plen], nil
	}
	// The raw payload is decoded and dropped before the next field, so one
	// reusable buffer serves every compressed object.
	if uint64(cap(j.big)) < plen {
		j.big = make([]byte, plen)
	}
	p := j.big[:plen]
	n, err := j.readAt(p, off)
	if err != nil || uint64(n) < plen {
		return nil, fmt.Errorf("%w: object payload at %d truncated", ErrCorrupt, off)
	}
	return p, nil
}

// remember caches a field decision when the object is shared by more than one
// entry (a repeated value such as _HOSTNAME), copies the value so the cache
// owns it, and reports whether the slice returned is the shared copy.
func (j *file) remember(off, nEntries uint64, idx int, v []byte) (int, []byte, bool, error) {
	if nEntries < 2 || len(v) > cacheMaxValue {
		return idx, v, false, nil
	}
	if len(j.cache) >= cacheMaxEntries {
		clear(j.cache)
	}
	var own []byte
	if idx >= 0 {
		own = append([]byte(nil), v...)
	}
	j.cache[off] = cached{idx: idx, val: own}
	return idx, own, true, nil
}
