// Package zstd is a stdlib-only Zstandard (RFC 8878) decoder.
//
// It has no cgo, no dependencies and starts no goroutines. Every read is
// bounds-checked, every failure is one of the typed sentinels below so a
// caller can count it, and the decoder is decompression-bomb safe: a frame
// is refused by its DECLARED window / content size before any output is
// allocated, and the output limit is enforced while decoding.
//
// Dictionaries are not supported (a non-zero dictionary id is ErrUnsupported).
package zstd

import (
	"encoding/binary"
	"errors"
	"sync"
)

var (
	// ErrCorrupt means the input is truncated, malformed or inconsistent.
	ErrCorrupt = errors.New("zstd: corrupt input")
	// ErrWindowTooLarge means a frame declares a window above Limits.MaxWindow.
	ErrWindowTooLarge = errors.New("zstd: window too large")
	// ErrOutputTooLarge means the decoded size exceeds Limits.MaxOutput.
	ErrOutputTooLarge = errors.New("zstd: output too large")
	// ErrUnsupported means a valid feature this decoder does not implement
	// (dictionaries).
	ErrUnsupported = errors.New("zstd: unsupported feature")
	// ErrChecksum means the content checksum did not match the decoded data.
	ErrChecksum = errors.New("zstd: checksum mismatch")
)

const (
	// DefaultMaxWindow is used when Limits.MaxWindow is not positive.
	DefaultMaxWindow int64 = 8 << 20
	// DefaultMaxOutput is used when Limits.MaxOutput is not positive.
	DefaultMaxOutput int64 = 16 << 20

	maxBlockSize  = 128 << 10
	frameMagic    = 0xFD2FB528
	skippableMask = 0xFFFFFFF0
	skippableBase = 0x184D2A50
)

// Limits bounds the resources one Decode call may use.
//
// MaxWindow applies to frames that declare a window descriptor. A
// single-segment frame has no window descriptor (its window is its content
// size, which this decoder holds in memory anyway), so it is bounded by
// MaxOutput only.
type Limits struct {
	MaxWindow int64
	MaxOutput int64
}

func (l Limits) withDefaults() Limits {
	if l.MaxWindow <= 0 {
		l.MaxWindow = DefaultMaxWindow
	}
	if l.MaxOutput <= 0 {
		l.MaxOutput = DefaultMaxOutput
	}
	return l
}

// Decode decompresses every frame in src (skippable frames are skipped) and
// appends the result to dst. MaxOutput counts only the bytes this call
// appends.
//
// Success is the nil error alone: a nil slice with a nil error is a valid
// empty result. On error it returns dst with its length unchanged (so a
// caller's reusable buffer survives) and one of the Err sentinels.
// Input with no data frame is ErrCorrupt: empty input, and input made only of
// skippable frames, both leave nothing to decode.
func Decode(dst, src []byte, lim Limits) ([]byte, error) {
	var d *decoder
	out, err := decode(&d, dst, src, lim)
	if d != nil {
		d.lit = nil // it aliases src; a pooled decoder must not keep the caller's input alive
		decoderPool.Put(d)
	}
	return out, err
}

var decoderPool = sync.Pool{New: func() any { return new(decoder) }}

// Decoder owns its decoder state (about 150 KiB) instead of borrowing one from
// a sync.Pool that the garbage collector may empty, so a single goroutine that
// decodes many small frames (the journal reader) allocates it once. It is not
// safe for concurrent use. The zero value is ready to use and allocates its
// state on the first data frame and keeps it from then on.
type Decoder struct{ d *decoder }

// NewDecoder returns a Decoder with its state allocated.
func NewDecoder() *Decoder { return &Decoder{d: new(decoder)} }

// Decode has the semantics of the package-level Decode.
func (z *Decoder) Decode(dst, src []byte, lim Limits) ([]byte, error) {
	out, err := decode(&z.d, dst, src, lim)
	if z.d != nil { // a zero-value Decoder allocates lazily and fails before a data frame leaves it nil
		z.d.lit = nil
	}
	return out, err
}

// DecodePrefix decodes the start of src: it stops once at least n bytes have
// been appended to dst, at the next sequence or block boundary that still has
// input after it (so the result may run past n), and reports truncated=true
// only when it stopped with input left undecoded. Input decoded to its end is
// never reported truncated, however small n is: a single-block frame, which is
// what journald writes for a compressed field, comes back whole with
// truncated=false whenever n falls in its last sequence. A frame whose declared
// content size exceeds Limits.MaxOutput is not refused up front, since the rest
// may never be produced; MaxOutput still bounds what is. With n <= 0 it is
// Decode. The result starts with the same bytes Decode returns.
func (z *Decoder) DecodePrefix(dst, src []byte, n int, lim Limits) (out []byte, truncated bool, err error) {
	return z.DecodeProbe(dst, src, n, nil, lim)
}

// DecodeProbe is DecodePrefix with a single-pass continuation. Once n bytes
// have been produced it calls probe, exactly once, with the output of this call
// so far (valid only during the call). If probe returns true the same pass
// carries on to the end of the input (truncated=false, the full result, the
// bytes already decoded are not decoded again); if it returns false, or probe is
// nil, the decode stops there with truncated=true. When the input ends before n
// bytes, or inside the last sequence of the last block, probe is not called and
// the full result comes back with truncated=false: the caller then decides on
// the returned bytes.
func (z *Decoder) DecodeProbe(dst, src []byte, n int, probe func(prefix []byte) bool, lim Limits) (out []byte, truncated bool, err error) {
	out, truncated, err = decodeFrames(&z.d, dst, src, lim.withDefaults(), n, probe)
	if z.d != nil {
		z.d.lit = nil
		z.d.probe = nil
	}
	if err != nil {
		return dst, false, err
	}
	return out, truncated, nil
}

func decode(dp **decoder, dst, src []byte, lim Limits) ([]byte, error) {
	out, _, err := decodeFrames(dp, dst, src, lim.withDefaults(), 0, nil)
	if err != nil {
		return dst, err
	}
	return out, nil
}

// fill sets every byte of buf to b by doubling copies, which the runtime turns
// into memmove, instead of a byte loop.
func fill(buf []byte, b byte) {
	if len(buf) == 0 {
		return
	}
	buf[0] = b
	for n := 1; n < len(buf); n *= 2 {
		copy(buf[n:], buf[:n])
	}
}

func decodeFrames(dp **decoder, dst, src []byte, lim Limits, stop int, probe func([]byte) bool) ([]byte, bool, error) {
	out := dst
	base := len(dst)
	frames := 0
	if len(src) == 0 {
		return nil, false, ErrCorrupt
	}
	for len(src) > 0 {
		if len(src) < 4 {
			return nil, false, ErrCorrupt
		}
		magic := binary.LittleEndian.Uint32(src)
		if magic&skippableMask == skippableBase {
			if len(src) < 8 {
				return nil, false, ErrCorrupt
			}
			n := uint64(binary.LittleEndian.Uint32(src[4:]))
			if n > uint64(len(src)-8) {
				return nil, false, ErrCorrupt
			}
			src = src[8+n:]
			continue
		}
		if magic != frameMagic {
			return nil, false, ErrCorrupt
		}
		h, hl, err := parseFrameHeader(src[4:])
		if err != nil {
			return nil, false, err
		}
		src = src[4+hl:]
		if !h.single && h.windowSize > lim.MaxWindow {
			return nil, false, ErrWindowTooLarge
		}
		if stop <= 0 && h.fcs >= 0 && h.fcs > lim.MaxOutput-int64(len(out)-base) {
			return nil, false, ErrOutputTooLarge
		}
		if *dp == nil {
			*dp = decoderPool.Get().(*decoder)
		}
		d := *dp
		d.maxOut = lim.MaxOutput
		d.base = base
		d.stop, d.stopped, d.probe = stop, false, probe
		out, src, err = d.frame(out, src, &h)
		if err != nil {
			return nil, false, err
		}
		frames++
		if d.stopped {
			d.stop = 0
			return out, true, nil
		}
		if d.stop == 0 {
			stop = 0 // the probe accepted: the rest of the input is decoded whole
		}
	}
	if frames == 0 {
		return nil, false, ErrCorrupt // only skippable frames: nothing was decoded
	}
	return out, false, nil
}
