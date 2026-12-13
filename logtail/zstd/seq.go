package zstd

import "math"

// Sequence-table kinds, in the order their modes appear in the section header.
const (
	kindLL = 0
	kindOF = 1
	kindML = 2
)

var (
	seqMaxSym = [3]int{35, 31, 52}
	seqMaxAL  = [3]uint{9, 8, 9}
	seqDefAL  = [3]uint{6, 5, 6}

	llDefaultNorm = []int16{
		4, 3, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 1, 1, 1,
		2, 2, 2, 2, 2, 2, 2, 2, 2, 3, 2, 1, 1, 1, 1, 1,
		-1, -1, -1, -1,
	}
	mlDefaultNorm = []int16{
		1, 4, 3, 2, 2, 2, 2, 2, 2, 1, 1, 1, 1, 1, 1, 1,
		1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1,
		1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, -1, -1,
		-1, -1, -1, -1, -1,
	}
	ofDefaultNorm = []int16{
		1, 1, 1, 1, 1, 1, 2, 2, 2, 1, 1, 1, 1, 1, 1, 1,
		1, 1, 1, 1, 1, 1, 1, 1, -1, -1, -1, -1, -1,
	}

	llBase = [36]uint32{
		0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15,
		16, 18, 20, 22, 24, 28, 32, 40, 48, 64, 128, 256, 512, 1024, 2048, 4096,
		8192, 16384, 32768, 65536,
	}
	llBits = [36]uint8{
		0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
		1, 1, 1, 1, 2, 2, 3, 3, 4, 6, 7, 8, 9, 10, 11, 12,
		13, 14, 15, 16,
	}
	mlBase = [53]uint32{
		3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18,
		19, 20, 21, 22, 23, 24, 25, 26, 27, 28, 29, 30, 31, 32, 33, 34,
		35, 37, 39, 41, 43, 47, 51, 59, 67, 83, 99, 131, 259, 515, 1027, 2051,
		4099, 8195, 16387, 32771, 65539,
	}
	mlBits = [53]uint8{
		0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
		0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
		1, 1, 1, 1, 2, 2, 3, 3, 4, 4, 5, 7, 8, 9, 10, 11,
		12, 13, 14, 15, 16,
	}

	predefined = buildPredefined()
)

// seqEntry is one decoding state of a sequence table with the symbol's
// value baseline and extra-bit count already resolved.
type seqEntry struct {
	newState uint16
	nb       uint8
	extra    uint8
	base     uint32
}

type seqTable struct {
	ent [512]seqEntry
	al  uint
}

func seqSym(kind int, sym uint8) (base uint32, extra uint8) {
	switch kind {
	case kindLL:
		return llBase[sym], llBits[sym]
	case kindOF:
		return 1 << sym, sym
	default:
		return mlBase[sym], mlBits[sym]
	}
}

// fill resolves a built FSE table into t.
func (t *seqTable) fill(kind int, al uint, fse []fseEntry) {
	t.al = al
	for i := range fse[:1<<al] {
		e := &fse[i]
		base, extra := seqSym(kind, e.sym)
		t.ent[i] = seqEntry{newState: e.newState, nb: e.nb, extra: extra, base: base}
	}
}

func buildPredefined() [3]*seqTable {
	norms := [3][]int16{llDefaultNorm, ofDefaultNorm, mlDefaultNorm}
	var out [3]*seqTable
	var scratch [512]fseEntry
	for k := range out {
		if err := buildFSE(norms[k], seqDefAL[k], scratch[:]); err != nil {
			panic("zstd: predefined table does not build: " + err.Error())
		}
		out[k] = new(seqTable)
		out[k].fill(k, seqDefAL[k], scratch[:])
	}
	return out
}

// readTable resolves one sequence table from its compression mode and
// returns the rest of src.
func (d *decoder) readTable(kind int, mode byte, src []byte) ([]byte, error) {
	switch mode {
	case 0:
		d.cur[kind] = predefined[kind]
	case 1:
		if len(src) < 1 || int(src[0]) > seqMaxSym[kind] {
			return nil, ErrCorrupt
		}
		t := &d.own[kind]
		base, extra := seqSym(kind, src[0])
		t.al = 0
		t.ent[0] = seqEntry{extra: extra, base: base}
		d.cur[kind] = t
		src = src[1:]
	case 2:
		nsym, al, used, err := readNCount(src, seqMaxSym[kind], seqMaxAL[kind], &d.norm)
		if err != nil {
			return nil, err
		}
		if err := buildFSE(d.norm[:nsym], al, d.fse[:1<<al]); err != nil {
			return nil, err
		}
		t := &d.own[kind]
		t.fill(kind, al, d.fse[:])
		d.cur[kind] = t
		src = src[used:]
	default:
		if d.cur[kind] == nil {
			return nil, ErrCorrupt
		}
	}
	return src, nil
}

// sequences decodes the sequences section and executes it against d.lit,
// appending the block's output to out.
func (d *decoder) sequences(out, src []byte) ([]byte, error) {
	if len(src) < 1 {
		return nil, ErrCorrupt
	}
	var nseq int
	switch b0 := int(src[0]); {
	case b0 == 0:
		if len(src) != 1 {
			return nil, ErrCorrupt
		}
		if err := d.room(out, len(d.lit)); err != nil {
			return nil, err
		}
		return append(out, d.lit...), nil
	case b0 < 128:
		nseq = b0
		src = src[1:]
	case b0 < 255:
		if len(src) < 2 {
			return nil, ErrCorrupt
		}
		nseq = (b0-128)<<8 + int(src[1])
		src = src[2:]
	default:
		if len(src) < 3 {
			return nil, ErrCorrupt
		}
		nseq = int(src[1]) + int(src[2])<<8 + 0x7F00
		src = src[3:]
	}
	if len(src) < 1 {
		return nil, ErrCorrupt
	}
	modes := src[0]
	src = src[1:]
	if modes&3 != 0 {
		return nil, ErrCorrupt
	}
	var err error
	for k := 0; k < 3; k++ {
		src, err = d.readTable(k, (modes>>(6-2*uint(k)))&3, src)
		if err != nil {
			return nil, err
		}
	}

	var rb revBits
	if !rb.init(src) {
		return nil, ErrCorrupt
	}
	ll, of, ml := d.cur[kindLL], d.cur[kindOF], d.cur[kindML]
	sL := int(rb.take(ll.al))
	sO := int(rb.take(of.al))
	sM := int(rb.take(ml.al))

	lit := d.lit
	litPos := 0
	blockStart := len(out)
	rep := d.rep
	for i := 0; i < nseq; i++ {
		el, eo, em := &ll.ent[sL], &of.ent[sO], &ml.ent[sM]
		ov := eo.base + rb.take(uint(eo.extra))
		mlen := int(em.base + rb.take(uint(em.extra)))
		llen := int(el.base + rb.take(uint(el.extra)))
		if rb.pos < 0 {
			return nil, ErrCorrupt
		}
		if i != nseq-1 {
			sL = int(el.newState) + int(rb.take(uint(el.nb)))
			sM = int(em.newState) + int(rb.take(uint(em.nb)))
			sO = int(eo.newState) + int(rb.take(uint(eo.nb)))
			if rb.pos < 0 {
				return nil, ErrCorrupt
			}
		}

		var off int
		if ov > 3 {
			// ov is a uint32 up to 2^32-1: do the arithmetic in int64 and refuse an
			// offset beyond the window BEFORE it becomes an int, which would go
			// negative on a 32-bit GOARCH and slip past the guards below.
			o := int64(ov) - 3
			if o > d.windowSize || o > math.MaxInt {
				return nil, ErrCorrupt
			}
			off = int(o)
			rep[2], rep[1], rep[0] = rep[1], rep[0], off
		} else {
			idx := int(ov) - 1
			if llen == 0 {
				idx++
			}
			if idx == 0 {
				off = rep[0]
			} else {
				if idx == 3 {
					off = rep[0] - 1
				} else {
					off = rep[idx]
				}
				if off <= 0 {
					return nil, ErrCorrupt
				}
				if idx != 1 {
					rep[2] = rep[1]
				}
				rep[1], rep[0] = rep[0], off
			}
		}

		if llen > len(lit)-litPos {
			return nil, ErrCorrupt
		}
		if len(out)-blockStart+llen+mlen > d.blockMax {
			return nil, ErrCorrupt
		}
		if err := d.room(out, llen+mlen); err != nil {
			return nil, err
		}
		out = append(out, lit[litPos:litPos+llen]...)
		litPos += llen

		if off > len(out)-d.frameStart || int64(off) > d.windowSize {
			return nil, ErrCorrupt
		}
		start := len(out) - off
		for rem := mlen; rem > 0; {
			n := len(out) - start
			if n > rem {
				n = rem
			}
			out = append(out, out[start:start+n]...)
			rem -= n
		}
		if d.stop > 0 && i != nseq-1 && len(out)-d.base >= d.stop {
			d.stopped = true
			return out, nil
		}
	}
	if rb.pos != 0 {
		return nil, ErrCorrupt
	}
	d.rep = rep

	tail := lit[litPos:]
	if len(out)-blockStart+len(tail) > d.blockMax {
		return nil, ErrCorrupt
	}
	if err := d.room(out, len(tail)); err != nil {
		return nil, err
	}
	return append(out, tail...), nil
}
