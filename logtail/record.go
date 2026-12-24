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
	if len(rec) > t.cfg.MaxRecordBytes {
		rec, truncated = rec[:t.cfg.MaxRecordBytes], true
	}
	if truncated {
		t.stats.RecordsTruncated++
	}
	t.emit(s, r, off, trimCR(rec), truncated, b)
}

// frameRecords emits every CLOSED record in buf (buf[0] is at file offset base) and returns the bytes consumed: the offset
// of the open record's header, or the end of the last complete line when none is open. A record closes when the next start
// line arrives, so the last record stays in carry until then (or until the idle flush or a rotation retires it).
func (t *Tailer) frameRecords(s *source, r *reader, buf []byte, base int64, b *Batch) int {
	start := s.cfg.RecordStart
	cur, pos := -1, 0
	for {
		i := bytes.IndexByte(buf[pos:], '\n')
		if i < 0 {
			break
		}
		line := trimCR(buf[pos : pos+i])
		switch {
		case start(line):
			if cur >= 0 {
				t.emitRecord(s, r, base+int64(cur), buf[cur:pos-1], false, b)
			}
			cur = pos
		case cur >= 0:
			t.stats.RecordContinuations++
		default:
			t.stats.RecordOrphans++
			t.emitRecord(s, r, base+int64(pos), line, false, b)
		}
		pos += i + 1
	}
	if cur >= 0 {
		return cur
	}
	return pos
}

// readFramed is readReader's tail for a framed source: buf is carry+chunk, chunkBase the file offset of chunk[0].
func (t *Tailer) readFramed(s *source, r *reader, buf, chunk []byte, chunkBase, size int64, nr int, b *Batch) (bool, int, error) {
	r.lastData = t.cfg.Now()
	if r.skipRec {
		// An over-long record: its head sits in carry; discard bytes until the next START line. A partial last line is kept
		// in skipTail (a start line can straddle two reads); skipAtLine says whether the data begins on a line boundary.
		data, dataBase := chunk, chunkBase
		if len(r.skipTail) > 0 {
			data = append(append(make([]byte, 0, len(r.skipTail)+len(chunk)), r.skipTail...), chunk...)
			dataBase = chunkBase - int64(len(r.skipTail))
		}
		off := 0
		if !r.skipAtLine {
			i := bytes.IndexByte(data, '\n')
			if i < 0 {
				r.skipTail = nil
				return r.readOff >= size, nr, nil
			}
			off = i + 1
		}
		j, lastNL := -1, off-1
		for p := off; ; {
			i := bytes.IndexByte(data[p:], '\n')
			if i < 0 {
				break
			}
			if s.cfg.RecordStart(trimCR(data[p : p+i])) {
				j = p
				break
			}
			lastNL = p + i
			p += i + 1
		}
		if j < 0 {
			r.skipTail, r.skipAtLine = nil, true
			if tail := data[lastNL+1:]; len(tail) <= t.cfg.MaxLineBytes {
				r.skipTail = bytes.Clone(tail)
			} else {
				r.skipAtLine = false
			}
			return r.readOff >= size, nr, nil
		}
		t.emitRecord(s, r, r.pendStart, r.carry, true, b)
		r.skipRec, r.carry, r.skipTail = false, nil, nil
		r.pendStart = dataBase + int64(j)
		buf = data[j:]
	}
	base := r.pendStart
	consumed := t.frameRecords(s, r, buf, base, b)
	r.pendStart = base + int64(consumed)
	rest := buf[consumed:]
	if len(rest) > t.cfg.MaxRecordBytes {
		// The open record outgrew its bound: keep only its head, keep the cursor at its header, and skip to the next start line.
		r.carry, r.skipRec = bytes.Clone(rest[:t.cfg.MaxRecordBytes]), true
		r.skipTail, r.skipAtLine = nil, false
		if k := bytes.LastIndexByte(rest, '\n'); k >= 0 {
			r.skipAtLine = true
			if tail := rest[k+1:]; len(tail) <= t.cfg.MaxLineBytes {
				r.skipTail = bytes.Clone(tail)
			} else {
				r.skipAtLine = false
			}
		}
	} else {
		r.carry = bytes.Clone(rest)
	}
	return r.readOff >= size, nr, nil
}

// idleFlush closes an open record that has had no growth for RecordIdle, so a quiet application's last traceback ships.
// Only complete lines are flushed; a partial last line stays in carry. Lines that arrive for the record later are orphans.
func (t *Tailer) idleFlush(s *source, r *reader, size int64, b *Batch) {
	if r.readOff < size || r.skipRec || len(r.carry) == 0 || t.cfg.Now().Sub(r.lastData) < t.cfg.RecordIdle {
		return
	}
	k := bytes.LastIndexByte(r.carry, '\n')
	if k < 0 {
		return
	}
	t.emitRecord(s, r, r.pendStart, r.carry[:k], false, b)
	t.stats.RecordIdleFlushes++
	r.pendStart += int64(k + 1)
	r.carry = bytes.Clone(r.carry[k+1:])
}

// flushFramedCarry is flushCarry for a framed source, and reports whether it handled the reader. A retired file's open
// record (carry = [header, readOff), which ends in '\n' when the last line was complete) or the held head of an over-long
// one is emitted through emitRecord, so it is trimmed, counted and bounded exactly like every other record.
func (t *Tailer) flushFramedCarry(s *source, r *reader, b *Batch) bool {
	if s.cfg.RecordStart == nil {
		return false
	}
	if len(r.carry) > 0 {
		rec := r.carry
		if rec[len(rec)-1] == '\n' {
			rec = rec[:len(rec)-1]
		}
		t.emitRecord(s, r, r.pendStart, rec, r.skipRec, b)
	}
	r.skipRec, r.skipTail, r.carry = false, nil, nil
	r.pendStart = r.readOff
	return true
}
