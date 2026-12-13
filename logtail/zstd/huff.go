package zstd

import (
	"encoding/binary"
	"math/bits"
)

const huffMaxBits = 11

type huffEntry struct {
	sym uint8
	nb  uint8
}

// huffTable is a single-level Huffman decoding table indexed by the next
// maxBits bits of the stream.
type huffTable struct {
	entries [1 << huffMaxBits]huffEntry
	maxBits uint8
	valid   bool
}

// build constructs the table from the explicit weights; the weight of the
// final symbol is implied (RFC 8878 4.2.1).
func (h *huffTable) build(w []uint8) error {
	h.valid = false
	if len(w) == 0 || len(w) > 255 {
		return ErrCorrupt
	}
	sum := 0
	for _, x := range w {
		if x > huffMaxBits {
			return ErrCorrupt
		}
		if x > 0 {
			sum += 1 << (x - 1)
		}
	}
	if sum == 0 {
		return ErrCorrupt
	}
	maxBits := bits.Len(uint(sum))
	if maxBits > huffMaxBits {
		return ErrCorrupt
	}
	left := 1<<maxBits - sum
	if left&(left-1) != 0 {
		return ErrCorrupt
	}
	last := uint8(bits.Len(uint(left)))

	pos := 0
	for wt := 1; wt <= maxBits; wt++ {
		run := 1 << (wt - 1)
		nb := uint8(maxBits + 1 - wt)
		for s := 0; s <= len(w); s++ {
			var sw uint8
			if s < len(w) {
				sw = w[s]
			} else {
				sw = last
			}
			if int(sw) != wt {
				continue
			}
			e := huffEntry{sym: uint8(s), nb: nb}
			for i := 0; i < run; i++ {
				h.entries[pos+i] = e
			}
			pos += run
		}
	}
	if pos != 1<<maxBits {
		return ErrCorrupt
	}
	h.maxBits = uint8(maxBits)
	h.valid = true
	return nil
}

// parseTree reads a Huffman tree description and builds the table; it
// returns the bytes consumed.
func (d *decoder) parseTree(src []byte) (int, error) {
	if len(src) < 1 {
		return 0, ErrCorrupt
	}
	var weights [256]uint8
	hb := int(src[0])
	var n, used int
	if hb >= 128 {
		n = hb - 127
		nbytes := (n + 1) / 2
		if len(src) < 1+nbytes {
			return 0, ErrCorrupt
		}
		for i := 0; i < n; i++ {
			b := src[1+i/2]
			if i&1 == 0 {
				weights[i] = b >> 4
			} else {
				weights[i] = b & 15
			}
		}
		used = 1 + nbytes
	} else {
		if hb == 0 || len(src) < 1+hb {
			return 0, ErrCorrupt
		}
		body := src[1 : 1+hb]
		nsym, al, hdr, err := readNCount(body, 255, 6, &d.norm)
		if err != nil {
			return 0, err
		}
		if err := buildFSE(d.norm[:nsym], al, d.fse[:1<<al]); err != nil {
			return 0, err
		}
		var rb revBits
		if !rb.init(body[hdr:]) {
			return 0, ErrCorrupt
		}
		t := d.fse[:1<<al]
		s1 := int(rb.take(al))
		s2 := int(rb.take(al))
		if rb.pos < 0 {
			return 0, ErrCorrupt
		}
		for {
			if n >= 255 {
				return 0, ErrCorrupt
			}
			e := t[s1]
			weights[n] = e.sym
			n++
			s1 = int(e.newState) + int(rb.take(uint(e.nb)))
			if rb.pos < 0 {
				if n >= 255 {
					return 0, ErrCorrupt
				}
				weights[n] = t[s2].sym
				n++
				break
			}
			if n >= 255 {
				return 0, ErrCorrupt
			}
			e = t[s2]
			weights[n] = e.sym
			n++
			s2 = int(e.newState) + int(rb.take(uint(e.nb)))
			if rb.pos < 0 {
				if n >= 255 {
					return 0, ErrCorrupt
				}
				weights[n] = t[s1].sym
				n++
				break
			}
		}
		used = 1 + hb
	}
	if err := d.huff.build(weights[:n]); err != nil {
		return 0, err
	}
	return used, nil
}

// decodeStream fills dst exactly from one backward Huffman bitstream and
// requires the stream to be consumed exactly.
func (h *huffTable) decodeStream(dst, src []byte) error {
	var rb revBits
	if !rb.init(src) {
		return ErrCorrupt
	}
	mb := uint(h.maxBits)
	for i := range dst {
		e := h.entries[rb.peek(mb)]
		rb.pos -= int(e.nb)
		if rb.pos < 0 {
			return ErrCorrupt
		}
		dst[i] = e.sym
	}
	if rb.pos != 0 {
		return ErrCorrupt
	}
	return nil
}

// decode4 fills dst from four concatenated streams behind a 6-byte jump table.
func (h *huffTable) decode4(dst, src []byte) error {
	if len(src) < 6 {
		return ErrCorrupt
	}
	s1 := int(binary.LittleEndian.Uint16(src))
	s2 := int(binary.LittleEndian.Uint16(src[2:]))
	s3 := int(binary.LittleEndian.Uint16(src[4:]))
	data := src[6:]
	if s1+s2+s3 >= len(data) {
		return ErrCorrupt
	}
	seg := (len(dst) + 3) / 4
	if 3*seg > len(dst) {
		return ErrCorrupt
	}
	if err := h.decodeStream(dst[:seg], data[:s1]); err != nil {
		return err
	}
	if err := h.decodeStream(dst[seg:2*seg], data[s1:s1+s2]); err != nil {
		return err
	}
	if err := h.decodeStream(dst[2*seg:3*seg], data[s1+s2:s1+s2+s3]); err != nil {
		return err
	}
	return h.decodeStream(dst[3*seg:], data[s1+s2+s3:])
}

// literals parses the literals section into d.lit and returns the rest of
// the block (the sequences section).
func (d *decoder) literals(src []byte) ([]byte, error) {
	if len(src) < 1 {
		return nil, ErrCorrupt
	}
	b0 := src[0]
	typ := b0 & 3
	sf := (b0 >> 2) & 3

	if typ < 2 {
		var regen, hdr int
		switch sf {
		case 0, 2:
			regen, hdr = int(b0>>3), 1
		case 1:
			if len(src) < 2 {
				return nil, ErrCorrupt
			}
			regen, hdr = int(b0>>4)|int(src[1])<<4, 2
		default:
			if len(src) < 3 {
				return nil, ErrCorrupt
			}
			regen, hdr = int(b0>>4)|int(src[1])<<4|int(src[2])<<12, 3
		}
		if regen > d.blockMax {
			return nil, ErrCorrupt
		}
		if typ == 0 {
			if len(src) < hdr+regen {
				return nil, ErrCorrupt
			}
			d.lit = src[hdr : hdr+regen]
			return src[hdr+regen:], nil
		}
		if len(src) < hdr+1 {
			return nil, ErrCorrupt
		}
		buf := d.scratch()[:regen]
		b := src[hdr]
		for i := range buf {
			buf[i] = b
		}
		d.lit = buf
		return src[hdr+1:], nil
	}

	var hdr, nbits int
	streams := 4
	switch sf {
	case 0:
		hdr, nbits, streams = 3, 10, 1
	case 1:
		hdr, nbits = 3, 10
	case 2:
		hdr, nbits = 4, 14
	default:
		hdr, nbits = 5, 18
	}
	if len(src) < hdr {
		return nil, ErrCorrupt
	}
	var v uint64
	for i := 0; i < hdr; i++ {
		v |= uint64(src[i]) << (8 * uint(i))
	}
	mask := uint64(1)<<uint(nbits) - 1
	regen := int((v >> 4) & mask)
	comp := int((v >> (4 + uint(nbits))) & mask)
	if regen > d.blockMax || len(src) < hdr+comp {
		return nil, ErrCorrupt
	}
	data := src[hdr : hdr+comp]
	if typ == 2 {
		used, err := d.parseTree(data)
		if err != nil {
			return nil, err
		}
		data = data[used:]
	} else if !d.huff.valid {
		return nil, ErrCorrupt
	}
	buf := d.scratch()[:regen]
	var err error
	if streams == 1 {
		err = d.huff.decodeStream(buf, data)
	} else {
		err = d.huff.decode4(buf, data)
	}
	if err != nil {
		return nil, err
	}
	d.lit = buf
	return src[hdr+comp:], nil
}

func (d *decoder) scratch() []byte {
	if d.litBuf == nil {
		d.litBuf = make([]byte, maxBlockSize)
	}
	return d.litBuf
}
