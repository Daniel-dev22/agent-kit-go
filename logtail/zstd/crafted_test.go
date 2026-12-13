package zstd

import (
	"bytes"
	"errors"
	"testing"
)

// Hand-assembled frames (RFC 8878). Each helper emits one structure so a
// vector reads as the section list it exercises.

// revWriter builds a backward bitstream: fields are given in READ order (the
// first field is the first thing the decoder takes), the sentinel 1 bit is
// appended and the result is laid out little-endian.
type revWriter struct{ bits []bool }

func (w *revWriter) put(v uint32, n int) *revWriter {
	for i := n - 1; i >= 0; i-- {
		w.bits = append(w.bits, v>>uint(i)&1 == 1)
	}
	return w
}

func (w *revWriter) bytes() []byte {
	n := len(w.bits)
	out := make([]byte, n/8+1)
	for i, b := range w.bits {
		if b {
			p := n - 1 - i // bit position, the first-read bit is the highest
			out[p/8] |= 1 << uint(p%8)
		}
	}
	out[n/8] |= 1 << uint(n%8) // sentinel
	return out
}

// zframe wraps blocks in a frame: magic, FHD 0 (window descriptor, no
// checksum, no content size), 8 KiB window. blocks[i] is (type, payload); the
// last one carries the last-block flag.
type zblock struct {
	typ     byte // 0 raw, 1 rle, 2 compressed
	payload []byte
	size    int // block_size field (regenerated size for RLE)
}

func zframe(blocks ...zblock) []byte {
	f := []byte{0x28, 0xB5, 0x2F, 0xFD, 0x00, 0x30}
	for i, b := range blocks {
		h := uint32(b.size)<<3 | uint32(b.typ)<<1
		if i == len(blocks)-1 {
			h |= 1
		}
		f = append(f, byte(h), byte(h>>8), byte(h>>16))
		f = append(f, b.payload...)
	}
	return f
}

func compressed(payload []byte) zblock {
	return zblock{typ: 2, payload: payload, size: len(payload)}
}

func rawLits(s string) []byte { return append([]byte{byte(len(s)) << 3}, s...) }

// seqSection is nseq (< 128), the modes byte, the per-kind table payloads
// (LL, OF, ML order) and the sequence bitstream.
func seqSection(nseq byte, modes byte, tables []byte, bitstream []byte) []byte {
	s := []byte{nseq, modes}
	s = append(s, tables...)
	return append(s, bitstream...)
}

func cat(parts ...[]byte) []byte { return bytes.Join(parts, nil) }

const modesRLE = 0x54    // LL, OF, ML all RLE
const modesRepeat = 0xFC // LL, OF, ML all repeat

func decodeNoPanic(t *testing.T, src []byte) (out []byte, err error) {
	t.Helper()
	defer func() {
		if r := recover(); r != nil {
			t.Fatalf("Decode panicked: %v", r)
		}
	}()
	return Decode(nil, src, Limits{})
}

func TestCraftedCorrupt(t *testing.T) {
	cases := []struct {
		name string
		src  []byte
	}{
		{
			// M1: OF symbol 31 with all 31 extra bits set gives offset value 2^32-1;
			// on a 32-bit int the unguarded `int(ov)-3` goes negative and slips past
			// the window guards into a slice-bounds panic.
			name: "M1 offset value 2^32-1",
			src: zframe(compressed(cat(
				[]byte{0x00}, // empty raw literals
				seqSection(1, modesRLE, []byte{0, 31, 0},
					new(revWriter).put(1<<31-1, 31).bytes()),
			))),
		},
		{
			// Valid offset size, but larger than the 2 bytes produced so far.
			name: "offset reaches before frame start",
			src: zframe(compressed(cat(
				rawLits("ab"),
				// LL sym 2 (2 literals), OF sym 3 + extra 0 => offset 5, ML sym 0.
				seqSection(1, modesRLE, []byte{2, 3, 0},
					new(revWriter).put(0, 3).bytes()),
			))),
		},
		{
			// Treeless literals (type 3) with no previous Huffman tree.
			name: "treeless literals in first block",
			src: zframe(compressed(cat(
				[]byte{0x13, 0x40, 0x00, 0x01}, // type 3, 1 stream, regen 1, comp 1
				[]byte{0x00},
			))),
		},
		{
			name: "repeat-mode sequence tables in first block",
			src: zframe(compressed(cat(
				[]byte{0x00},
				seqSection(1, modesRepeat, nil, []byte{0x01}),
			))),
		},
		{
			// repeat-offset idx 3 means rep0-1; the initial rep0 is 1 so it is 0.
			name: "repeat offset idx 3 with rep0-1 == 0",
			src: zframe(compressed(cat(
				rawLits("a"),
				// LL sym 0 (no literals) so ov 3 selects idx 3; OF sym 1 + extra 1 => ov 3.
				seqSection(1, modesRLE, []byte{0, 1, 0},
					new(revWriter).put(1, 1).bytes()),
			))),
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			out, err := decodeNoPanic(t, c.src)
			if !errors.Is(err, ErrCorrupt) {
				t.Fatalf("err = %v (out %q), want ErrCorrupt", err, out)
			}
			if out != nil {
				t.Fatalf("out = %q on error, want nil", out)
			}
		})
	}
}

func TestCraftedValid(t *testing.T) {
	rleLits := cat([]byte{1 | 5<<3, 'x'}, []byte{0x00}) // RLE literals, 5 x 'x', no sequences
	// LL sym 2 (2 literals), OF sym 2 + extra 01 => offset value 5 => offset 2,
	// ML sym 0 (3): "ab" then 3 bytes copied from 2 back.
	abBlock := cat(rawLits("ab"), seqSection(1, modesRLE, []byte{2, 2, 0},
		new(revWriter).put(1, 2).bytes()))
	repeatBlock := cat(rawLits("ab"), seqSection(1, modesRepeat, nil,
		new(revWriter).put(1, 2).bytes()))

	cases := []struct {
		name string
		src  []byte
		want string
	}{
		{"RLE literals", zframe(compressed(rleLits)), "xxxxx"},
		{"RLE sequence tables small offset", zframe(compressed(abBlock)), "ababa"},
		{
			"repeat tables after a first block that set them",
			zframe(compressed(abBlock), compressed(repeatBlock)),
			"ababaababa",
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			out, err := decodeNoPanic(t, c.src)
			if err != nil {
				t.Fatalf("err = %v", err)
			}
			if string(out) != c.want {
				t.Fatalf("out = %q, want %q", out, c.want)
			}
		})
	}
}
