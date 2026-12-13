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
// appends. On error it returns a nil slice and one of the Err sentinels.
// Empty input is ErrCorrupt: there is no frame to decode.
func Decode(dst, src []byte, lim Limits) ([]byte, error) {
	lim = lim.withDefaults()
	if len(src) == 0 {
		return nil, ErrCorrupt
	}
	var d *decoder
	out, err := decodeFrames(&d, dst, src, lim)
	if d != nil {
		decoderPool.Put(d)
	}
	return out, err
}

var decoderPool = sync.Pool{New: func() any { return new(decoder) }}

func decodeFrames(dp **decoder, dst, src []byte, lim Limits) ([]byte, error) {
	out := dst
	base := len(dst)
	for len(src) > 0 {
		if len(src) < 4 {
			return nil, ErrCorrupt
		}
		magic := binary.LittleEndian.Uint32(src)
		if magic&skippableMask == skippableBase {
			if len(src) < 8 {
				return nil, ErrCorrupt
			}
			n := uint64(binary.LittleEndian.Uint32(src[4:]))
			if n > uint64(len(src)-8) {
				return nil, ErrCorrupt
			}
			src = src[8+n:]
			continue
		}
		if magic != frameMagic {
			return nil, ErrCorrupt
		}
		h, hl, err := parseFrameHeader(src[4:])
		if err != nil {
			return nil, err
		}
		src = src[4+hl:]
		if !h.single && h.windowSize > lim.MaxWindow {
			return nil, ErrWindowTooLarge
		}
		if h.fcs >= 0 && h.fcs > lim.MaxOutput-int64(len(out)-base) {
			return nil, ErrOutputTooLarge
		}
		if *dp == nil {
			*dp = decoderPool.Get().(*decoder)
		}
		d := *dp
		d.maxOut = lim.MaxOutput
		d.base = base
		out, src, err = d.frame(out, src, &h)
		if err != nil {
			return nil, err
		}
	}
	return out, nil
}
