package zstd

import (
	"encoding/binary"
	"math"
	"slices"
)

type frameHeader struct {
	windowSize int64
	fcs        int64 // -1 when the frame does not declare its content size
	single     bool
	checksum   bool
}

// decoder holds the per-Decode scratch and the per-frame state (repeat
// offsets, carried-over FSE tables and Huffman table). It is pooled; frame()
// resets everything that must not leak between frames.
type decoder struct {
	maxOut int64
	base   int // len(dst) when Decode started; MaxOutput counts from here

	// stop, when positive, is the output length (counted from base) at which
	// the decode asks whether to go on (DecodePrefix, DecodeProbe). With no
	// probe it ends there; with one, probe sees the output so far exactly once and
	// a true answer clears stop so the same pass runs to the end. stopped records
	// that the decode ended early. The check runs at a sequence boundary inside a
	// block and at a block boundary, never after the last of either: when the
	// whole input has been decoded there is nothing left to skip.
	stop    int
	stopped bool
	probe   func(prefix []byte) bool

	frameStart int
	windowSize int64
	blockMax   int

	rep [3]int
	cur [3]*seqTable
	own [3]seqTable

	huff   huffTable
	lit    []byte
	litBuf []byte

	norm [256]int16
	fse  [512]fseEntry
}

// parseFrameHeader parses the frame header after the magic number and
// returns its length.
func parseFrameHeader(b []byte) (h frameHeader, n int, err error) {
	if len(b) < 1 {
		return h, 0, ErrCorrupt
	}
	fhd := b[0]
	n = 1
	if fhd&0x08 != 0 {
		return h, 0, ErrCorrupt // reserved bit
	}
	h.single = fhd&0x20 != 0
	h.checksum = fhd&0x04 != 0
	h.fcs = -1

	if !h.single {
		if len(b) < n+1 {
			return h, 0, ErrCorrupt
		}
		wd := b[n]
		n++
		base := int64(1) << (10 + uint(wd>>3))
		h.windowSize = base + base/8*int64(wd&7)
	}

	dictSize := [4]int{0, 1, 2, 4}[fhd&3]
	if len(b) < n+dictSize {
		return h, 0, ErrCorrupt
	}
	for _, c := range b[n : n+dictSize] {
		if c != 0 {
			return h, 0, ErrUnsupported
		}
	}
	n += dictSize

	fcsSize := [4]int{0, 2, 4, 8}[fhd>>6]
	if fhd>>6 == 0 && h.single {
		fcsSize = 1
	}
	if len(b) < n+fcsSize {
		return h, 0, ErrCorrupt
	}
	if fcsSize > 0 {
		var v uint64
		switch fcsSize {
		case 1:
			v = uint64(b[n])
		case 2:
			v = uint64(binary.LittleEndian.Uint16(b[n:])) + 256
		case 4:
			v = uint64(binary.LittleEndian.Uint32(b[n:]))
		default:
			v = binary.LittleEndian.Uint64(b[n:])
		}
		n += fcsSize
		if v > math.MaxInt64 {
			v = math.MaxInt64
		}
		h.fcs = int64(v)
	}
	if h.single {
		h.windowSize = h.fcs
	}
	return h, n, nil
}

// prefixDone reports whether a prefix decode ends here: stop bytes have been
// produced and either there is no probe or it rejects the prefix. It must be
// called only at a point where more input follows.
func (d *decoder) prefixDone(out []byte) bool {
	if d.stop <= 0 || len(out)-d.base < d.stop {
		return false
	}
	if d.probe != nil && d.probe(out[d.base:]) {
		d.stop = 0
		return false
	}
	d.stopped = true
	return true
}

func (d *decoder) room(out []byte, n int) error {
	if int64(len(out)-d.base)+int64(n) > d.maxOut {
		return ErrOutputTooLarge
	}
	return nil
}

// frame decodes the blocks (and trailing checksum) of one frame.
func (d *decoder) frame(out, src []byte, h *frameHeader) ([]byte, []byte, error) {
	d.frameStart = len(out)
	d.windowSize = h.windowSize
	d.blockMax = maxBlockSize
	if h.windowSize < maxBlockSize {
		d.blockMax = int(h.windowSize)
	}
	d.rep = [3]int{1, 4, 8}
	d.cur = [3]*seqTable{}
	d.huff.valid = false

	for {
		if len(src) < 3 {
			return nil, nil, ErrCorrupt
		}
		bh := uint32(src[0]) | uint32(src[1])<<8 | uint32(src[2])<<16
		src = src[3:]
		last := bh&1 == 1
		size := int(bh >> 3)
		switch (bh >> 1) & 3 {
		case 0:
			if size > d.blockMax || size > len(src) {
				return nil, nil, ErrCorrupt
			}
			if err := d.room(out, size); err != nil {
				return nil, nil, err
			}
			out = append(out, src[:size]...)
			src = src[size:]
		case 1:
			if size > d.blockMax || len(src) < 1 {
				return nil, nil, ErrCorrupt
			}
			if err := d.room(out, size); err != nil {
				return nil, nil, err
			}
			n := len(out)
			out = slices.Grow(out, size)[:n+size]
			fill(out[n:], src[0])
			src = src[1:]
		case 2:
			if size > d.blockMax || size > len(src) {
				return nil, nil, ErrCorrupt
			}
			var err error
			out, err = d.block(out, src[:size])
			if err != nil {
				return nil, nil, err
			}
			src = src[size:]
		default:
			return nil, nil, ErrCorrupt
		}
		if d.stopped || (!last && d.prefixDone(out)) {
			return out, src, nil
		}
		if last {
			break
		}
	}

	if h.fcs >= 0 && int64(len(out)-d.frameStart) != h.fcs {
		return nil, nil, ErrCorrupt
	}
	if h.checksum {
		if len(src) < 4 {
			return nil, nil, ErrCorrupt
		}
		if uint32(xxh64(out[d.frameStart:])) != binary.LittleEndian.Uint32(src) {
			return nil, nil, ErrChecksum
		}
		src = src[4:]
	}
	return out, src, nil
}

// block decodes one compressed block: literals section then sequences.
func (d *decoder) block(out, src []byte) ([]byte, error) {
	rest, err := d.literals(src)
	if err != nil {
		return nil, err
	}
	return d.sequences(out, rest)
}
