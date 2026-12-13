package zstd

import (
	"bytes"
	"encoding/binary"
	"errors"
	"testing"
)

// skippable is a well-formed skippable frame with n payload bytes.
func skippable(n int) []byte {
	f := make([]byte, 8+n)
	binary.LittleEndian.PutUint32(f, skippableBase)
	binary.LittleEndian.PutUint32(f[4:], uint32(n))
	return f
}

type failCase struct {
	src []byte
	lim Limits
	err error
}

// failingInputs fail before any data frame is decoded, so a lazily allocated
// Decoder is still nil afterwards (N1).
func failingInputs() map[string]failCase {
	return map[string]failCase{
		"empty":            {nil, Limits{}, ErrCorrupt},
		"bad magic":        {[]byte{1, 2, 3, 4, 5, 6, 7, 8}, Limits{}, ErrCorrupt},
		"header truncated": {[]byte{0x28, 0xB5, 0x2F, 0xFD}, Limits{}, ErrCorrupt},
		"window too large": {zframe(compressed(rawLits("a"))), Limits{MaxWindow: 1}, ErrWindowTooLarge},
		"skippable only":   {cat(skippable(0), skippable(5)), Limits{}, ErrCorrupt},
	}
}

func TestZeroValueDecoder(t *testing.T) {
	good := readFixture(t, "syslog8k.l3.zst")
	want, err := Decode(nil, good, Limits{})
	if err != nil {
		t.Fatal(err)
	}
	for name, c := range failingInputs() {
		t.Run(name, func(t *testing.T) {
			var z Decoder
			out, err := z.Decode(nil, c.src, c.lim)
			if !errors.Is(err, c.err) || out != nil {
				t.Fatalf("out %q err %v, want nil and %v", out, err, c.err)
			}
			got, err := z.Decode(nil, good, Limits{}) // the same zero value still decodes
			if err != nil || !bytes.Equal(got, want) {
				t.Fatalf("decode after failure: err %v, equal %v", err, bytes.Equal(got, want))
			}
		})
	}
}

// TestSkippableFrames covers L5: skippable-only input is ErrCorrupt, skippable
// frames around a data frame are skipped.
func TestSkippableFrames(t *testing.T) {
	for _, src := range [][]byte{skippable(0), skippable(16), cat(skippable(3), skippable(0))} {
		if out, err := Decode(nil, src, Limits{}); !errors.Is(err, ErrCorrupt) || out != nil {
			t.Fatalf("out %q err %v, want nil and ErrCorrupt", out, err)
		}
	}
	data := zframe(compressed(cat(rawLits("hi"), []byte{0x00})))
	out, err := Decode(nil, cat(skippable(4), data, skippable(0)), Limits{})
	if err != nil || string(out) != "hi" {
		t.Fatalf("skippable around data frame: out %q err %v", out, err)
	}
}

// TestErrorKeepsCallerBuffer pins the L4 contract: on error a non-nil dst comes
// back with the same length and backing array, prefix intact.
func TestErrorKeepsCallerBuffer(t *testing.T) {
	good := readFixture(t, "syslog8k.l3.zst")
	inputs := map[string]failCase{
		"truncated":        {good[:len(good)/2], Limits{}, ErrCorrupt},
		"trailing garbage": {append(append([]byte(nil), good...), 0xFF, 0xFF), Limits{}, ErrCorrupt},
		"output too large": {good, Limits{MaxOutput: 100}, ErrOutputTooLarge},
	}
	for name, c := range failingInputs() {
		inputs[name] = c
	}
	entries := map[string]func(dst []byte, c failCase) ([]byte, error){
		"pkg":     func(dst []byte, c failCase) ([]byte, error) { return Decode(dst, c.src, c.lim) },
		"decoder": func(dst []byte, c failCase) ([]byte, error) { return NewDecoder().Decode(dst, c.src, c.lim) },
	}
	for name, c := range inputs {
		for entry, decode := range entries {
			t.Run(name+"/"+entry, func(t *testing.T) {
				backing := make([]byte, 5, 64)
				copy(backing, "hello")
				out, err := decode(backing, c)
				if !errors.Is(err, c.err) {
					t.Fatalf("err %v, want %v", err, c.err)
				}
				if len(out) != 5 || cap(out) != 64 || &out[0] != &backing[0] || string(out) != "hello" {
					t.Fatalf("len %d cap %d same-array %v prefix %q", len(out), cap(out), len(out) > 0 && &out[0] == &backing[0], out)
				}
			})
		}
	}
}

// TestDecoderReusableAfterMidFrameError decodes a truncation (an error inside
// the frame, after the decoder state was dirtied) and then the full frame; the
// result must equal a fresh decode, for both Decoder and the package pool.
func TestDecoderReusableAfterMidFrameError(t *testing.T) {
	for _, file := range []string{"syslog200k.l3.zst", "syslog8k.l3.zst", "journald4k.l3.zst"} {
		good := readFixture(t, file)
		want, err := Decode(nil, good, Limits{})
		if err != nil {
			t.Fatal(err)
		}
		z := NewDecoder()
		for _, cut := range []int{len(good) / 4, len(good) / 2, len(good) - 5} {
			if _, err := z.Decode(nil, good[:cut], Limits{}); err == nil {
				t.Fatalf("%s: Decoder truncation at %d decoded without error", file, cut)
			}
			got, err := z.Decode(nil, good, Limits{})
			if err != nil || !bytes.Equal(got, want) {
				t.Fatalf("%s: Decoder after error at cut %d: err %v equal %v", file, cut, err, bytes.Equal(got, want))
			}
			if _, err := Decode(nil, good[:cut], Limits{}); err == nil {
				t.Fatalf("%s: pool truncation at %d decoded without error", file, cut)
			}
			got, err = Decode(nil, good, Limits{})
			if err != nil || !bytes.Equal(got, want) {
				t.Fatalf("%s: pool after error at cut %d: err %v equal %v", file, cut, err, bytes.Equal(got, want))
			}
		}
	}
}
