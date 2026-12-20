package logfields

import (
	"bytes"
	"sort"
)

// keySet maps source keys to the field names a rule emits. Keys are bucketed by
// first byte: lookup reads one table entry and compares only the (usually one
// or two) wanted keys that share that byte, instead of scanning every wanted
// key. A JSON line carries many keys and a rule wants few, so most lookups end
// at the empty-bucket test.
type keySet struct {
	span [256]keySpan // [lo,hi) range in keys for each first byte
	keys []keyEntry   // sorted by first byte
}

type keySpan struct{ lo, hi uint8 }

type keyEntry struct {
	raw  []byte // source key as it appears in the line
	name string // emitted field name
}

func newKeySet(pairs [][2]string) keySet {
	var s keySet
	s.keys = make([]keyEntry, 0, len(pairs))
	for _, p := range pairs {
		if len(p[0]) > 0 {
			s.keys = append(s.keys, keyEntry{raw: []byte(p[0]), name: p[1]})
		}
	}
	sort.SliceStable(s.keys, func(i, j int) bool { return s.keys[i].raw[0] < s.keys[j].raw[0] })
	for i := 0; i < len(s.keys); {
		b := s.keys[i].raw[0]
		j := i
		for j < len(s.keys) && s.keys[j].raw[0] == b {
			j++
		}
		s.span[b] = keySpan{uint8(i), uint8(j)}
		i = j
	}
	return s
}

// lookup returns the emitted name for key and the key's index (a bit position
// for Fields.addKey; a rule has at most MaxFields keys, enforced at Compile).
func (s *keySet) lookup(key []byte) (string, uint8, bool) {
	if len(key) == 0 {
		return "", 0, false
	}
	sp := s.span[key[0]]
	for i := sp.lo; i < sp.hi; i++ {
		k := &s.keys[i]
		if len(k.raw) == len(key) && bytes.Equal(k.raw, key) {
			return k.name, i, true
		}
	}
	return "", 0, false
}
