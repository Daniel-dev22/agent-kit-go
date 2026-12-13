package zstd

import (
	"bytes"
	"testing"
)

// realShape asserts the fixture is the shape journald writes, so it can never
// silently become a raw or multi-block frame: single segment, content size,
// no checksum, exactly one block, last, compressed, Huffman literals.
func realShape(t *testing.T, frame []byte) {
	t.Helper()
	if frame[4]&0x20 == 0 || frame[4]&0x04 != 0 || frame[4]>>6 == 0 {
		t.Fatalf("frame header %#x: want single segment, content size, no checksum", frame[4])
	}
	h := 4 + 1 + 2 // magic, descriptor, 2-byte content size
	bh := uint32(frame[h]) | uint32(frame[h+1])<<8 | uint32(frame[h+2])<<16
	if bh&1 != 1 || (bh>>1)&3 != 2 {
		t.Fatalf("block header %#x: want last compressed block", bh)
	}
	if h+3+int(bh>>3) != len(frame) {
		t.Fatalf("frame has more than one block")
	}
	if lit := frame[h+3] & 3; lit != 2 && lit != 3 { // compressed or treeless Huffman literals
		t.Fatalf("literals type %d: want Huffman", lit)
	}
}

// R3-N1: DecodePrefix must not report truncated once everything is decoded. On
// a real single-block frame a prefix of the full length used to come back
// truncated=true, which made the caller decode the whole object a second time.
func TestR3PrefixOfWholeSingleBlockFrameIsNotTruncated(t *testing.T) {
	realShape(t, realMessageFrame)
	z := NewDecoder()
	full, err := z.Decode(nil, realMessageFrame, Limits{})
	if err != nil || string(full) != realMessagePayload {
		t.Fatalf("full decode: %v", err)
	}
	for n := 1; n <= len(full)+1; n++ {
		out, trunc, err := z.DecodePrefix(nil, realMessageFrame, n, Limits{})
		if err != nil {
			t.Fatalf("n=%d: %v", n, err)
		}
		if !bytes.HasPrefix(full, out) || len(out) < min(n, len(full)) && trunc {
			t.Fatalf("n=%d: %d bytes, not a prefix of the result", n, len(out))
		}
		if !trunc && !bytes.Equal(out, full) {
			t.Fatalf("n=%d: untruncated but only %d of %d bytes", n, len(out), len(full))
		}
		if n >= len(full) && trunc {
			t.Fatalf("n=%d (whole input decoded): truncated=true", n)
		}
	}
}

// DecodeProbe decides once, then finishes in the same pass (new API: this test
// has no counterpart on the previous code).
func TestR3ProbeDecidesOnceAndContinuesInOnePass(t *testing.T) {
	z := NewDecoder()
	for _, accept := range []bool{true, false} {
		calls, seen := 0, 0
		out, trunc, err := z.DecodeProbe(nil, realMessageFrame, 10, func(p []byte) bool {
			calls++
			seen = len(p)
			if !bytes.HasPrefix([]byte(realMessagePayload), p) {
				t.Fatalf("probe saw %q", p)
			}
			return accept
		}, Limits{})
		if err != nil || calls != 1 || seen < 10 {
			t.Fatalf("accept=%v: calls=%d seen=%d err=%v", accept, calls, seen, err)
		}
		if accept && (trunc || string(out) != realMessagePayload) {
			t.Fatalf("accepted: trunc=%v, %d bytes", trunc, len(out))
		}
		if !accept && (!trunc || len(out) >= len(realMessagePayload)) {
			t.Fatalf("rejected: trunc=%v, %d bytes (want a prefix)", trunc, len(out))
		}
	}
	// Input that ends before n bytes: nothing to ask, the whole result comes back.
	called := false
	out, trunc, err := z.DecodeProbe(nil, realMessageFrame, 1<<20, func([]byte) bool { called = true; return false }, Limits{})
	if err != nil || called || trunc || string(out) != realMessagePayload {
		t.Fatalf("short input: called=%v trunc=%v err=%v", called, trunc, err)
	}
}
