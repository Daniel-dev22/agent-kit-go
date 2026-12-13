package zstd

import (
	"bytes"
	"errors"
	"testing"
)

// bigFrame is a single-segment frame of head followed by blocks*128 KiB of 'x':
// one raw block, then RLE blocks.
func bigFrame(head string, blocks int) ([]byte, []byte) {
	total := len(head) + blocks*maxBlockSize
	f := []byte{0x28, 0xB5, 0x2F, 0xFD, 0xA0, byte(total), byte(total >> 8), byte(total >> 16), byte(total >> 24)}
	bh := uint32(len(head)) << 3 // raw block, not last
	f = append(f, byte(bh), byte(bh>>8), byte(bh>>16))
	f = append(f, head...)
	for i := 0; i < blocks; i++ {
		bh := uint32(maxBlockSize)<<3 | 1<<1
		if i == blocks-1 {
			bh |= 1
		}
		f = append(f, byte(bh), byte(bh>>8), byte(bh>>16), 'x')
	}
	want := append([]byte(head), bytes.Repeat([]byte{'x'}, blocks*maxBlockSize)...)
	return f, want
}

func TestDecodePrefixStopsEarly(t *testing.T) {
	frame, want := bigFrame("NAME=", 7)
	var z Decoder
	out, trunc, err := z.DecodePrefix(nil, frame, 6, Limits{MaxOutput: 1 << 20})
	if err != nil || !trunc {
		t.Fatalf("err=%v truncated=%v", err, trunc)
	}
	if len(out) > maxBlockSize+8 || !bytes.HasPrefix(want, out) || len(out) < 6 {
		t.Fatalf("prefix of %d bytes (full %d)", len(out), len(want))
	}
	// A frame bigger than MaxOutput is not refused for a prefix, and Decode still refuses it.
	if _, _, err := z.DecodePrefix(nil, frame, 6, Limits{MaxOutput: 1 << 16}); err != nil && !errors.Is(err, ErrOutputTooLarge) {
		t.Fatal(err)
	}
	if _, err := z.Decode(nil, frame, Limits{MaxOutput: 1 << 16}); !errors.Is(err, ErrOutputTooLarge) {
		t.Fatalf("Decode err = %v, want ErrOutputTooLarge", err)
	}
	// n larger than the frame: the whole frame, not truncated, same as Decode.
	out, trunc, err = z.DecodePrefix(nil, frame, 1<<30, Limits{MaxOutput: 1 << 20})
	if err != nil || trunc || !bytes.Equal(out, want) {
		t.Fatalf("full prefix: err=%v truncated=%v len=%d", err, trunc, len(out))
	}
	// The decoder is reusable after an early stop.
	again, err := z.Decode(nil, frame, Limits{MaxOutput: 1 << 20})
	if err != nil || !bytes.Equal(again, want) {
		t.Fatalf("decode after prefix: %v", err)
	}
}
