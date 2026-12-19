package logfields

import "bytes"

// keySet maps source keys to the field names a rule emits. A first-byte bitmap
// rejects most unwanted keys with one load and one test before any comparison,
// which is the common case: a JSON line carries many keys, a rule wants few.
type keySet struct {
	first [4]uint64 // bit b set when some wanted key starts with byte b
	keys  []keyEntry
}

type keyEntry struct {
	raw  []byte // source key as it appears in the line
	name string // emitted field name
}

func newKeySet(pairs [][2]string) keySet {
	var s keySet
	s.keys = make([]keyEntry, len(pairs))
	for i, p := range pairs {
		s.keys[i] = keyEntry{raw: []byte(p[0]), name: p[1]}
		if len(p[0]) > 0 {
			b := p[0][0]
			s.first[b>>6] |= 1 << (b & 63)
		}
	}
	return s
}

// lookup returns the emitted name for key.
func (s *keySet) lookup(key []byte) (string, bool) {
	if len(key) == 0 || s.first[key[0]>>6]&(1<<(key[0]&63)) == 0 {
		return "", false
	}
	for i := range s.keys {
		k := &s.keys[i]
		if len(k.raw) == len(key) && bytes.Equal(k.raw, key) {
			return k.name, true
		}
	}
	return "", false
}
