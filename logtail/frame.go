package logtail

import "bytes"

// feedComplete hands every COMPLETE line (terminated by '\n') in data to fn and
// returns the number of bytes consumed, up to and including the last '\n'.
// Trailing bytes with no newline are a partial line still being written; the
// caller carries them to the next read, so half a line is never emitted and
// line length is unbounded here (the caller caps the carry). baseOff is the file
// offset of data[0], so fn receives each line's stable start offset. A trailing
// '\r' is trimmed.
//
// Hoisted from control-center log-api (internal/stream/scan.go feedComplete).
func feedComplete(data []byte, baseOff int64, fn func(off int64, line []byte)) int {
	consumed := 0
	for {
		i := bytes.IndexByte(data[consumed:], '\n')
		if i < 0 {
			return consumed
		}
		line := data[consumed : consumed+i]
		if n := len(line); n > 0 && line[n-1] == '\r' {
			line = line[:n-1]
		}
		fn(baseOff+int64(consumed), line)
		consumed += i + 1
	}
}

// alignToLine returns the offset of the first byte after the first newline in
// data, where data begins at file offset from. A window that starts mid-line
// skips its partial first line. When data holds no newline the whole window is
// skipped (from+len(data)): the caller bounds the window to the longest line it
// accepts, so no complete line is lost.
//
// Hoisted from control-center log-api (internal/stream/scan.go alignToLine),
// with the no-newline case made explicit instead of returning from unchanged.
func alignToLine(data []byte, from int64) int64 {
	i := bytes.IndexByte(data, '\n')
	if i < 0 {
		return from + int64(len(data))
	}
	return from + int64(i) + 1
}
