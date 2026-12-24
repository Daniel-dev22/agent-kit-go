package logtail

import (
	"bytes"
	"time"
)

// Multi-line record framing. A source with SourceConfig.RecordStart set emits one Line per RECORD: the start line plus
// every following line until the next start line (a Python traceback rides on its ERROR header). A source without it never
// reaches this file, so the per-line path stays byte-identical.
//
// Durable cursor: while a record is open pendStart stays at its header offset and carry holds [header, readOff). A restart
// re-reads and re-frames the same bytes, so the record keeps its Offset and ID and nothing new is persisted. Bytes are
// never skipped (the op-count BytesRead == appended holds): a non-start line with no open record is an ORPHAN, emitted
// as its own record and counted.
//
// Discard mode: a record that outgrows MaxRecordBytes is emitted truncated AT THE OVERFLOW (nothing is held for it), the
// cursor advances line by line, and the rest of the record is dropped until the next start line. The mode is the one extra
// persisted bit (srcState.Discard): without it a restart in the middle of the span would re-read the dropped lines as
// orphans and emit a different sequence than an uninterrupted run.
//
// Each complete line is classified by RecordStart exactly once: scanned is how far into carry that has already happened.

const (
	defaultRecordIdle     = 2 * time.Second
	defaultMaxRecordBytes = 256 << 10
)

// trimCR drops one trailing '\r'.
func trimCR(b []byte) []byte {
	if n := len(b); n > 0 && b[n-1] == '\r' {
		return b[:n-1]
	}
	return b
}

// emitRecord emits one record through the same filter path as a line.
func (t *Tailer) emitRecord(s *source, r *reader, off int64, rec []byte, truncated bool, b *Batch) {
	t.stats.Records++
	rec = trimCR(rec) // before the bound: a CRLF file's final "\r" is not record content
	if len(rec) > t.cfg.MaxRecordBytes {
		rec, truncated = rec[:t.cfg.MaxRecordBytes], true
	}
	if truncated {
		t.stats.RecordsTruncated++
	}
	t.emit(s, r, off, rec, truncated, b)
}

// headOf bounds a line to MaxLineBytes for classification and for lines that stand alone (orphans, headers).
func (t *Tailer) headOf(line []byte) ([]byte, bool) {
	if len(line) > t.cfg.MaxLineBytes {
		return line[:t.cfg.MaxLineBytes], true
	}
	return line, false
}

// frameRecords classifies the complete lines in buf (buf[0] is at file offset base), emitting every CLOSED record, and
// returns consumed (the cursor: the open record's header, or the end of the last complete line when none is open) and
// tailStart (the end of the last complete line: where the partial last line begins). A record closes when the next start
// line arrives, so the open one stays in carry until then (or until the idle flush, a retirement, or the record
// crossing MaxRecordBytes: that closes it mid-buffer, truncated, and the lines after it are discarded and counted). An
// open record is therefore never over the bound between reads. When a record is open buf[0] is its header and
// buf[:r.scanned] has already been classified.
func (t *Tailer) frameRecords(s *source, r *reader, buf []byte, base int64, b *Batch) (consumed, tailStart int) {
	start := s.cfg.RecordStart
	open, hdr, pos := r.open, 0, 0
	if open {
		pos = r.scanned
	}
	for {
		i := bytes.IndexByte(buf[pos:], '\n')
		if i < 0 {
			break
		}
		line, long := t.headOf(trimCR(buf[pos : pos+i]))
		if long {
			t.stats.LongLines++
		}
		// An over-long line is handled the same whether it arrives whole inside one read or straddles several (a result
		// that depended on read chunking would break restart equivalence): a header becomes a one-line truncated record
		// and its body is dropped; an over-long continuation closes the open record truncated and is dropped itself.
		switch {
		case start(line):
			if open {
				t.emitRecord(s, r, base+int64(hdr), buf[hdr:pos-1], false, b)
				open = false
			}
			if long {
				t.emitRecord(s, r, base+int64(pos), line, true, b)
				r.discard = true
			} else {
				open, hdr, r.discard = true, pos, false
			}
		case open && long:
			t.emitRecord(s, r, base+int64(hdr), buf[hdr:pos-1], true, b)
			open, r.discard = false, true
			t.stats.RecordDiscardedLines++
		case open:
			t.stats.RecordContinuations++
		case r.discard:
			// The rest of an over-long record, or of an over-long header's body: dropped, the cursor still advances.
			t.stats.RecordDiscardedLines++
		default:
			t.stats.RecordOrphans++
			t.emitRecord(s, r, base+int64(pos), line, long, b)
		}
		// The bound is measured on COMPLETE lines, after EVERY line, never once per buffer: the lines after the one that
		// crosses it go to the discard span and are counted there however the bytes were split across reads (a count that
		// depended on read chunking would differ between an uninterrupted run and a restart). The crossing line itself
		// belongs to the emitted head (emitRecord cuts it at MaxRecordBytes and flags it Truncated).
		if open && len(trimCR(buf[hdr:pos+i])) > t.cfg.MaxRecordBytes {
			t.emitRecord(s, r, base+int64(hdr), buf[hdr:pos+i], false, b)
			open, r.discard = false, true
		}
		pos += i + 1
	}
	r.open = open
	if open {
		r.scanned = pos - hdr
		return hdr, pos
	}
	r.scanned = 0
	return pos, pos
}

// readFramed is readReader's tail for a framed source: buf is carry+chunk, chunkBase the file offset of chunk[0].
func (t *Tailer) readFramed(s *source, r *reader, buf, chunk []byte, chunkBase, size int64, nr int, b *Batch) (bool, int, error) {
	r.lastData = t.cfg.Now()
	if r.skipping {
		// Inside an over-long line: carry holds its first MaxLineBytes and nothing more is kept until its newline arrives.
		i := bytes.IndexByte(chunk, '\n')
		if i < 0 {
			return r.readOff >= size, nr, nil
		}
		t.finishLongLine(s, r, b)
		r.pendStart = chunkBase + int64(i) + 1
		buf = chunk[i+1:]
	}
	base := r.pendStart
	consumed, tailStart := t.frameRecords(s, r, buf, base, b)
	tail := buf[tailStart:]
	if len(trimCR(tail)) > t.cfg.MaxLineBytes { // a pending "\r" is the line ending, not content: the line is as long whole as split
		// An over-long line is still arriving. Its first MaxLineBytes decide whether it starts a record (one match per
		// line, however many reads it straddles); it closes the open record first, so the head is all that is ever held.
		head := tail[:t.cfg.MaxLineBytes]
		isStart := s.cfg.RecordStart(trimCR(head))
		if r.open {
			t.emitRecord(s, r, base+int64(consumed), buf[consumed:tailStart-1], !isStart, b)
			r.open, r.scanned = false, 0
			r.discard = !isStart
		}
		r.carry, r.skipping, r.longStart = bytes.Clone(head), true, isStart
		r.pendStart = base + int64(tailStart)
		return r.readOff >= size, nr, nil
	}
	r.pendStart = base + int64(consumed)
	r.carry = bytes.Clone(buf[consumed:])
	return r.readOff >= size, nr, nil
}

// finishLongLine resolves an over-long line whose newline has arrived: carry is its first MaxLineBytes and r.longStart
// says whether they matched RecordStart. A start becomes a one-line truncated record and the lines after it are dropped
// (an over-long header keeps no body); anything else is dropped inside a discard span or emitted as a truncated orphan.
func (t *Tailer) finishLongLine(s *source, r *reader, b *Batch) {
	t.stats.LongLines++
	switch {
	case r.longStart:
		t.emitRecord(s, r, r.pendStart, r.carry, true, b)
		r.discard = true
	case r.discard:
		t.stats.RecordDiscardedLines++
	default:
		t.stats.RecordOrphans++
		t.emitRecord(s, r, r.pendStart, r.carry, true, b)
	}
	r.carry, r.skipping, r.longStart, r.scanned = nil, false, false, 0
}

// flushOpenRecord is the one place an open record is closed early. It emits the record's COMPLETE lines at its header
// offset and leaves the partial last line (if any) as ordinary carry with the cursor just past the record.
func (t *Tailer) flushOpenRecord(s *source, r *reader, b *Batch) {
	if !r.open {
		return
	}
	t.emitRecord(s, r, r.pendStart, r.carry[:r.scanned-1], false, b)
	r.pendStart += int64(r.scanned)
	r.carry = bytes.Clone(r.carry[r.scanned:])
	r.open, r.scanned, r.discard = false, 0, false
}

// idleFlush closes an open record that has had no growth for RecordIdle, so a quiet application's last traceback ships.
// Only complete lines are flushed; a partial last line stays in carry. Lines that arrive for the record later are orphans.
func (t *Tailer) idleFlush(s *source, r *reader, size int64, b *Batch) {
	if !r.open || r.readOff < size || t.cfg.Now().Sub(r.lastData) < t.cfg.RecordIdle {
		return
	}
	t.flushOpenRecord(s, r, b)
	t.stats.RecordIdleFlushes++
}

// flushFramedTruncation runs before a copytruncate or regrow reset: the open record's complete lines are gone from the
// file, so they are emitted once (old offset, old generation) instead of being dropped with the carry.
func (t *Tailer) flushFramedTruncation(s *source, r *reader, b *Batch) {
	if s.cfg.RecordStart != nil {
		t.flushOpenRecord(s, r, b)
	}
}

// flushFramedCarry is flushCarry for a framed source, and reports whether it handled the reader. A retired file will not
// grow: the open record's complete lines are emitted, then a torn final line (no newline) is its own counted record, so it
// is trimmed, bounded and counted exactly like every other record instead of riding silently on the record above it.
func (t *Tailer) flushFramedCarry(s *source, r *reader, b *Batch) bool {
	if s.cfg.RecordStart == nil {
		return false
	}
	if r.skipping {
		t.finishLongLine(s, r, b)
	} else {
		t.flushOpenRecord(s, r, b)
		if len(r.carry) > 0 {
			line, long := t.headOf(r.carry)
			switch {
			case s.cfg.RecordStart(trimCR(line)):
				t.emitRecord(s, r, r.pendStart, line, long, b)
			case r.discard:
			default:
				t.stats.RecordOrphans++
				t.emitRecord(s, r, r.pendStart, line, long, b)
			}
		}
	}
	r.open, r.discard, r.skipping, r.longStart, r.scanned, r.carry = false, false, false, false, 0, nil
	r.pendStart = r.readOff
	return true
}
