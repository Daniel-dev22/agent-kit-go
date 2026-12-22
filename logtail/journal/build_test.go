package journal

import (
	"encoding/binary"
	"fmt"
	"os"
	"strings"
	"testing"
)

// jfile is a synthetic journal written byte-for-byte in the documented format
// (header, data/entry/entry-array objects) in either layout. Like journald it
// is append-only: add() never moves an existing object, so a reader that
// cached the entry-array chain stays correct as the file grows.
type jfile struct {
	compact, zstd bool
	incompat      uint32
	seqID         byte
	seq0, rt0     uint64
	state         uint8
	rtBack        func(n int) uint64 // optional backward clock step: subtracted from entry n's realtime
	seqs          map[int]uint64     // optional explicit seqnum of entry n (journald numbers one counter across files)
	uniqueMsg     []byte             // optional zstd frame: every MESSAGE gets its OWN data object with this payload
	unitOf        func(n int) string // optional _SYSTEMD_UNIT of entry n; "" or nil leaves the field out

	buf    []byte
	data   map[string]uint64
	arrays []arrRef
	n      int
}

type arrRef struct {
	off uint64
	cap int
}

func newJ(compact, zstd bool, seqID byte, seq0, rt0 uint64) *jfile {
	return &jfile{compact: compact, zstd: zstd, seqID: seqID, seq0: seq0, rt0: rt0,
		buf: make([]byte, headerRead), data: map[string]uint64{}}
}

// seqOf is the seqnum of entry n: explicit when seqs names it, else seq0+n.
func (b *jfile) seqOf(n int) uint64 {
	if s, ok := b.seqs[n]; ok {
		return s
	}
	return b.seq0 + uint64(n)
}

// addSeqs appends one entry per seqnum, "line <seq>", with exactly those seqnums.
func (b *jfile) addSeqs(seqs ...uint64) {
	if b.seqs == nil {
		b.seqs = map[int]uint64{}
	}
	for _, s := range seqs {
		b.seqs[b.n] = s
		b.add(fmt.Sprintf("line %d", s))
	}
}

func (b *jfile) itemSz() int {
	if b.compact {
		return 4
	}
	return 8
}

func (b *jfile) put(typ, flags uint8, body []byte) uint64 {
	for len(b.buf)%8 != 0 {
		b.buf = append(b.buf, 0)
	}
	off := uint64(len(b.buf))
	var h [16]byte
	h[0], h[1] = typ, flags
	binary.LittleEndian.PutUint64(h[8:], uint64(16+len(body)))
	b.buf = append(b.buf, h[:]...)
	b.buf = append(b.buf, body...)
	return off
}

// rawZstd wraps p (< 256 bytes) in a single-segment zstd frame with one raw block.
func rawZstd(p []byte) []byte {
	out := []byte{0x28, 0xB5, 0x2F, 0xFD, 0x20, byte(len(p))}
	bh := uint32(1) | uint32(len(p))<<3
	out = append(out, byte(bh), byte(bh>>8), byte(bh>>16))
	return append(out, p...)
}

func fieldsOf(msg string) []string {
	return []string{"MESSAGE=" + msg, "PRIORITY=6", "_HOSTNAME=nuc01", "_COMM=sshd", "_CMDLINE=/usr/sbin/sshd -D", "SYSLOG_IDENTIFIER=sshd"}
}

func (b *jfile) dataObject(f string) uint64 {
	le := binary.LittleEndian
	if b.uniqueMsg != nil && strings.HasPrefix(f, "MESSAGE=") {
		body := make([]byte, dataFixedCmp-objHeaderSize)
		le.PutUint64(body[40:], 1)
		return b.put(objData, objFlagZstd, append(body, b.uniqueMsg...))
	}
	if off, ok := b.data[f]; ok {
		le.PutUint64(b.buf[off+56:], le.Uint64(b.buf[off+56:])+1)
		return off
	}
	fixed := dataFixedReg
	if b.compact {
		fixed = dataFixedCmp
	}
	body := make([]byte, fixed-objHeaderSize)
	le.PutUint64(body[40:], 1) // n_entries
	payload, flags := []byte(f), uint8(0)
	if b.zstd && strings.HasPrefix(f, "MESSAGE=") && len(f) < 250 {
		payload, flags = rawZstd(payload), objFlagZstd
	}
	off := b.put(objData, flags, append(body, payload...))
	b.data[f] = off
	return off
}

// add appends one entry and links it into the entry-array chain.
func (b *jfile) add(msg string) { b.addEntry(msg, false) }

// addCorrupt appends an entry whose object type is invalid.
func (b *jfile) addCorrupt(msg string) { b.addEntry(msg, true) }

func (b *jfile) addEntry(msg string, corrupt bool) {
	le := binary.LittleEndian
	body := make([]byte, entryFixedSize-objHeaderSize)
	le.PutUint64(body[0:], b.seqOf(b.n))
	rt := b.rt0 + uint64(b.n)*1000
	if b.rtBack != nil {
		rt -= b.rtBack(b.n)
	}
	le.PutUint64(body[8:], rt)
	le.PutUint64(body[16:], uint64(b.n)*10)
	body[24] = 0xAB // boot id
	fields := fieldsOf(msg)
	if b.unitOf != nil {
		if u := b.unitOf(b.n); u != "" {
			fields = append(fields, "_SYSTEMD_UNIT="+u)
		}
	}
	for _, f := range fields {
		d := b.dataObject(f)
		if b.compact {
			body = le.AppendUint32(body, uint32(d))
		} else {
			body = le.AppendUint64(body, d)
			body = le.AppendUint64(body, 0)
		}
	}
	typ := uint8(objEntry)
	if corrupt {
		typ = 0x7f
	}
	eoff := b.put(typ, 0, body)
	b.link(eoff)
	b.n++
	b.syncHeader()
}

// link stores an entry offset in the last array's next free slot, or starts a
// new array of twice the capacity and patches the previous array's next pointer.
func (b *jfile) link(eoff uint64) {
	le := binary.LittleEndian
	start := 0
	for _, a := range b.arrays {
		start += a.cap
	}
	if len(b.arrays) == 0 || b.n >= start {
		c := 2
		if len(b.arrays) > 0 {
			c = b.arrays[len(b.arrays)-1].cap * 2
		}
		off := b.put(objEntryArray, 0, make([]byte, 8+c*b.itemSz()))
		if len(b.arrays) > 0 {
			le.PutUint64(b.buf[b.arrays[len(b.arrays)-1].off+16:], off)
		}
		b.arrays = append(b.arrays, arrRef{off, c})
		start += c
	}
	last := b.arrays[len(b.arrays)-1]
	k := b.n - (start - last.cap)
	pos := last.off + arrayFixedSize + uint64(k*b.itemSz())
	if b.compact {
		le.PutUint32(b.buf[pos:], uint32(eoff))
	} else {
		le.PutUint64(b.buf[pos:], eoff)
	}
}

func (b *jfile) syncHeader() {
	le := binary.LittleEndian
	h := b.buf[:headerRead]
	copy(h, signature[:])
	incompat := b.incompat | incompatKeyed
	if b.compact {
		incompat |= incompatCompact
	}
	if b.zstd {
		incompat |= incompatZstd
	}
	le.PutUint32(h[12:], incompat)
	h[16] = b.state
	h[72] = b.seqID
	le.PutUint64(h[88:], headerRead)
	le.PutUint64(h[96:], uint64(len(b.buf)-headerRead))
	le.PutUint64(h[152:], uint64(b.n))
	last := uint64(max(b.n-1, 0))
	le.PutUint64(h[160:], b.seqOf(int(last)))
	le.PutUint64(h[168:], b.seqOf(0))
	if len(b.arrays) > 0 {
		le.PutUint64(h[176:], b.arrays[0].off)
	}
	le.PutUint64(h[184:], b.rt0)
	le.PutUint64(h[192:], b.rt0+last*1000)
}

// write puts the image at path. Rewriting an existing path keeps its inode and
// only appends bytes, as journald does.
func (b *jfile) write(t testing.TB, path string) {
	t.Helper()
	b.syncHeader()
	for len(b.buf)%8 != 0 {
		b.buf = append(b.buf, 0)
	}
	if err := os.WriteFile(path, b.buf, 0o600); err != nil {
		t.Fatal(err)
	}
}

func (b *jfile) addRange(from, to int) {
	for i := from; i <= to; i++ {
		b.add(fmt.Sprintf("line %d", i))
	}
}
