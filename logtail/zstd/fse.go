package zstd

import (
	"encoding/binary"
	"math/bits"
)

// revBits reads a backward bitstream: the last byte carries a sentinel 1 bit
// (the highest set bit) and data is consumed from just below it toward bit 0.
// pos is the count of unread bits; it goes negative when a read overruns the
// stream, which callers treat as corruption.
type revBits struct {
	data []byte
	pos  int
}

func (r *revBits) init(b []byte) bool {
	if len(b) == 0 || b[len(b)-1] == 0 {
		return false
	}
	r.data = b
	r.pos = (len(b)-1)*8 + bits.Len8(b[len(b)-1]) - 1
	return true
}

// take consumes n (<= 32) bits; the first bit read is the most significant.
func (r *revBits) take(n uint) uint32 {
	r.pos -= int(n)
	return uint32(r.window(r.pos, n))
}

// peek returns the next n bits without consuming them (zero padded on the
// low side when fewer than n remain).
func (r *revBits) peek(n uint) uint32 {
	return uint32(r.window(r.pos-int(n), n))
}

func (r *revBits) window(lo int, n uint) uint64 {
	if n == 0 {
		return 0
	}
	if lo < 0 {
		hi := int(n) + lo
		if hi <= 0 {
			return 0
		}
		return r.load(0, uint(hi)) << uint(-lo)
	}
	return r.load(lo, n)
}

func (r *revBits) load(lo int, n uint) uint64 {
	i := lo >> 3
	var x uint64
	if i+8 <= len(r.data) {
		x = binary.LittleEndian.Uint64(r.data[i:])
	} else {
		for j := 0; j < 8 && i+j < len(r.data); j++ {
			x |= uint64(r.data[i+j]) << (8 * uint(j))
		}
	}
	return (x >> uint(lo&7)) & (uint64(1)<<n - 1)
}

// fwdBits reads the forward little-endian bitstream of an FSE table header.
type fwdBits struct {
	data []byte
	pos  int
}

func (f *fwdBits) peek(n uint) int {
	var x uint64
	i := f.pos >> 3
	for j := 0; j < 8 && i+j < len(f.data); j++ {
		x |= uint64(f.data[i+j]) << (8 * uint(j))
	}
	return int((x >> uint(f.pos&7)) & (uint64(1)<<n - 1))
}

func (f *fwdBits) take(n uint) int {
	v := f.peek(n)
	f.pos += int(n)
	return v
}

// fseEntry is one decoding-table state: the symbol it emits, how many bits
// to read for the next state and that state's baseline.
type fseEntry struct {
	newState uint16
	sym      uint8
	nb       uint8
}

// readNCount parses an FSE table description (RFC 8878 4.1.1) into norm and
// returns the symbol count, accuracy log and bytes consumed.
func readNCount(src []byte, maxSym int, maxAL uint, norm *[256]int16) (nsym int, al uint, used int, err error) {
	f := fwdBits{data: src}
	total := len(src) * 8
	al = uint(f.take(4)) + 5
	if al > maxAL {
		return 0, 0, 0, ErrCorrupt
	}
	remaining := int32(1<<al) + 1
	nb := al + 1
	threshold := int32(1) << al
	sym := 0
	for remaining > 1 {
		if sym > maxSym || f.pos > total {
			return 0, 0, 0, ErrCorrupt
		}
		limit := 2*threshold - 1 - remaining
		v := int32(f.peek(nb))
		var count int32
		if v&(threshold-1) < limit {
			count = v & (threshold - 1)
			f.pos += int(nb) - 1
		} else {
			count = v & (2*threshold - 1)
			if count >= threshold {
				count -= limit
			}
			f.pos += int(nb)
		}
		count--
		if count < 0 {
			remaining--
		} else {
			remaining -= count
		}
		if remaining < 1 {
			return 0, 0, 0, ErrCorrupt
		}
		norm[sym] = int16(count)
		sym++
		if count == 0 {
			for {
				r := f.take(2)
				for i := 0; i < r; i++ {
					if sym > maxSym {
						return 0, 0, 0, ErrCorrupt
					}
					norm[sym] = 0
					sym++
				}
				if f.pos > total {
					return 0, 0, 0, ErrCorrupt
				}
				if r != 3 {
					break
				}
			}
		}
		nb = uint(bits.Len32(uint32(remaining)))
		threshold = int32(1) << (nb - 1)
	}
	if remaining != 1 || f.pos > total {
		return 0, 0, 0, ErrCorrupt
	}
	return sym, al, (f.pos + 7) >> 3, nil
}

// buildFSE fills out[:1<<al] from normalized counts (-1 = "less than one").
func buildFSE(norm []int16, al uint, out []fseEntry) error {
	size := 1 << al
	var next [256]uint16
	high := size - 1
	for s, c := range norm {
		if c == -1 {
			out[high].sym = uint8(s)
			high--
			next[s] = 1
		} else {
			next[s] = uint16(c)
		}
	}
	step := size>>1 + size>>3 + 3
	mask := size - 1
	pos := 0
	for s, c := range norm {
		for i := int16(0); i < c; i++ {
			out[pos].sym = uint8(s)
			pos = (pos + step) & mask
			for pos > high {
				pos = (pos + step) & mask
			}
		}
	}
	if pos != 0 {
		return ErrCorrupt
	}
	for u := 0; u < size; u++ {
		s := out[u].sym
		ns := next[s]
		next[s]++
		nb := al - uint(bits.Len16(ns)-1)
		out[u].nb = uint8(nb)
		out[u].newState = uint16(int(ns)<<nb - size)
	}
	return nil
}
