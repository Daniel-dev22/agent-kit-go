// Package journal reads systemd journal files (the on-disk format documented in
// systemd's "Journal File Format") in pure Go with the standard library only.
//
// It is a reader for a live, append-only file: every offset is bounds-checked,
// only entries already published in the header (n_entries) are read, and a
// file with an incompatible flag this reader does not implement is refused
// loudly (ErrUnsupported) rather than parsed wrongly. Supported: the keyed-hash,
// zstd and compact layouts (systemd 252-259) and the original regular layout
// (<= 251). XZ and LZ4 compressed journals are refused.
package journal

import (
	"encoding/binary"
	"errors"
	"fmt"
	"strings"
)

var (
	// ErrUnsupported marks a journal file this reader refuses: an incompatible
	// flag it does not implement, or an object it cannot decode.
	ErrUnsupported = errors.New("journal: unsupported file")
	// ErrCorrupt marks structurally invalid data.
	ErrCorrupt = errors.New("journal: corrupt")
)

const (
	incompatXZ        = 1 << 0
	incompatLZ4       = 1 << 1
	incompatKeyed     = 1 << 2
	incompatZstd      = 1 << 3
	incompatCompact   = 1 << 4
	supportedIncompat = incompatKeyed | incompatZstd | incompatCompact

	objData       = 1
	objEntry      = 3
	objEntryArray = 6

	objFlagXZ   = 1 << 0
	objFlagLZ4  = 1 << 1
	objFlagZstd = 1 << 2

	headerMin      = 208 // through n_entries .. tail_entry_monotonic
	headerRead     = 272 // the largest header this reader parses
	objHeaderSize  = 16
	dataFixedReg   = 64
	dataFixedCmp   = 72
	entryFixedSize = 64
	arrayFixedSize = 24

	// maxEntryObject bounds one entry object (a real entry is a few hundred
	// bytes; the journal caps fields per entry at 1024).
	maxEntryObject = 256 << 10
)

var signature = [8]byte{'L', 'P', 'K', 'S', 'H', 'H', 'R', 'H'}

// header is the subset of the file header the reader needs.
type header struct {
	compat, incompat uint32
	state            uint8
	fileID           [16]byte
	machineID        [16]byte
	seqnumID         [16]byte
	headerSize       uint64
	arenaSize        uint64
	entryArrayOff    uint64
	nEntries         uint64
	headSeqnum       uint64
	tailSeqnum       uint64
	headRealtime     uint64
	tailRealtime     uint64
}

func (h *header) compact() bool { return h.incompat&incompatCompact != 0 }

func parseHeader(b []byte) (header, error) {
	var h header
	if len(b) < headerMin {
		return h, fmt.Errorf("%w: header is %d bytes", ErrCorrupt, len(b))
	}
	if [8]byte(b[0:8]) != signature {
		return h, fmt.Errorf("%w: bad signature", ErrCorrupt)
	}
	le := binary.LittleEndian
	h.compat = le.Uint32(b[8:])
	h.incompat = le.Uint32(b[12:])
	h.state = b[16]
	copy(h.fileID[:], b[24:40])
	copy(h.machineID[:], b[40:56])
	copy(h.seqnumID[:], b[72:88])
	h.headerSize = le.Uint64(b[88:])
	h.arenaSize = le.Uint64(b[96:])
	h.entryArrayOff = le.Uint64(b[176:])
	h.nEntries = le.Uint64(b[152:])
	h.tailSeqnum = le.Uint64(b[160:])
	h.headSeqnum = le.Uint64(b[168:])
	h.headRealtime = le.Uint64(b[184:])
	h.tailRealtime = le.Uint64(b[192:])
	if h.headerSize < headerMin || h.headerSize > 1<<16 {
		return h, fmt.Errorf("%w: header_size %d", ErrCorrupt, h.headerSize)
	}
	return h, nil
}

// checkIncompat refuses every flag outside the supported set, naming them so
// the caller's health metric and WARN say exactly what the host's journald uses.
func checkIncompat(flags uint32) error {
	bad := flags &^ supportedIncompat
	if bad == 0 {
		return nil
	}
	var names []string
	if bad&incompatXZ != 0 {
		names = append(names, "COMPRESSED_XZ")
	}
	if bad&incompatLZ4 != 0 {
		names = append(names, "COMPRESSED_LZ4")
	}
	if rest := bad &^ (incompatXZ | incompatLZ4); rest != 0 {
		names = append(names, fmt.Sprintf("unknown(0x%x)", rest))
	}
	return fmt.Errorf("%w: incompatible flags %s (header 0x%x)", ErrUnsupported, strings.Join(names, "|"), flags)
}

// hex renders a 128-bit id the way systemd prints it (32 lowercase hex chars).
func hex(id [16]byte) string {
	const digits = "0123456789abcdef"
	var out [32]byte
	for i, c := range id {
		out[2*i] = digits[c>>4]
		out[2*i+1] = digits[c&0xf]
	}
	return string(out[:])
}
