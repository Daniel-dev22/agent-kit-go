package logtail

import (
	"bytes"
	"encoding/json"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"
)

// debounceEntry is one held key. Times are unix nanoseconds.
type debounceEntry struct {
	Ep    int64  `json:"ep"`              // episode start
	Last  int64  `json:"last"`            // last shipped line or standing marker
	Seen  int64  `json:"seen"`            // last hit
	Win   int64  `json:"win,omitempty"`   // start of the open window, 0 when none
	Held  uint64 `json:"held,omitempty"`  // hits held in the open window
	Since uint64 `json:"since,omitempty"` // hits held since the last standing marker
	// First is the ID of the first line the kit queued for the episode (Line.ID()): a pointer into the log, never log text. A consumer may still drop that line, in which case the ID resolves to nothing.
	// A file written before this field existed (it carried "tpl", which is ignored on load) has none.
	First string `json:"first,omitempty"`
}

// dbKey is one key of a rule: the source and the template hash. It is a struct,
// so no key string is built per key; "<source>|<hash hex>" exists only in the
// encoder, where it is the wire key.
type dbKey struct {
	src string
	tpl uint64
}

// debounceSrc is one rule's keys. On disk it is the object
// {"<source>|<template hash hex>": entry}; MarshalJSON writes exactly the bytes
// encoding/json wrote for the map[string]debounceEntry it replaces, so state
// files interoperate in both directions.
type debounceSrc map[dbKey]debounceEntry

// debDelta is one key's change, carried by a Batch like its cursor commits and
// applied at Ack, so cursor and windows reach disk in one atomic write.
type debDelta struct {
	k    dkey
	rule string
	key  dbKey
	e    debounceEntry
	del  bool
}

// delta lists every key changed since the last durable write, in no particular
// order: applying it is order-free and the encoder sorts. The set stays until
// commitLocked succeeds, so a failed write is retried by the next Poll.
func (p *prio) delta() []debDelta {
	if len(p.dirty) == 0 {
		return nil
	}
	out := make([]debDelta, 0, len(p.dirty))
	for k := range p.dirty {
		d := debDelta{k: k, rule: p.rules[k.rule].Name, key: dbKey{src: p.srcNames[k.src], tpl: k.tpl}}
		if e, ok := p.win[k]; ok {
			d.e = *e
		} else {
			d.del = true
		}
		out = append(out, d)
	}
	return out
}

// clean forgets the keys a successful write made durable.
func (p *prio) clean(deb []debDelta) {
	for _, d := range deb {
		delete(p.dirty, d.k)
	}
}

// applyDebounce applies the deltas to base and returns it (base is updated in
// place, O(delta) instead of a copy of every key per Ack). That is safe because
// the committed map is only ever read as the base of the next write and is
// never the source of truth: a failed write leaves the keys dirty, the next
// Poll re-sends every one of them, and applying a delta twice is idempotent.
func applyDebounce(base map[string]debounceSrc, deb []debDelta) map[string]debounceSrc {
	if len(deb) == 0 {
		return base
	}
	if base == nil {
		base = make(map[string]debounceSrc)
	}
	for _, d := range deb {
		m := base[d.rule]
		if d.del {
			delete(m, d.key)
			continue
		}
		if m == nil {
			m = make(debounceSrc)
			base[d.rule] = m
		}
		m[d.key] = d.e
	}
	for r, m := range base {
		if len(m) == 0 {
			delete(base, r)
		}
	}
	if len(base) == 0 {
		return nil
	}
	return base
}

// MarshalJSON writes the keys sorted by their wire string, as encoding/json
// sorts map keys, using strconv.Append* into two buffers and no reflection.
func (m debounceSrc) MarshalJSON() ([]byte, error) {
	type ref struct {
		k        dbKey
		off, end int
	}
	keys := make([]byte, 0, len(m)*24)
	refs := make([]ref, 0, len(m))
	for k := range m {
		off := len(keys)
		keys = append(keys, k.src...)
		keys = append(keys, '|')
		keys = strconv.AppendUint(keys, k.tpl, 16)
		refs = append(refs, ref{k, off, len(keys)})
	}
	slices.SortFunc(refs, func(a, b ref) int { return bytes.Compare(keys[a.off:a.end], keys[b.off:b.end]) })
	out := make([]byte, 0, len(m)*160+2)
	out = append(out, '{')
	for i, r := range refs {
		if i > 0 {
			out = append(out, ',')
		}
		out = appendJSONString(out, unsafeString(keys[r.off:r.end]))
		out = append(out, ':')
		out = appendEntry(out, m[r.k])
	}
	return append(out, '}'), nil
}

func appendEntry(out []byte, e debounceEntry) []byte {
	out = append(out, `{"ep":`...)
	out = strconv.AppendInt(out, e.Ep, 10)
	out = append(out, `,"last":`...)
	out = strconv.AppendInt(out, e.Last, 10)
	out = append(out, `,"seen":`...)
	out = strconv.AppendInt(out, e.Seen, 10)
	if e.Win != 0 {
		out = append(out, `,"win":`...)
		out = strconv.AppendInt(out, e.Win, 10)
	}
	if e.Held != 0 {
		out = append(out, `,"held":`...)
		out = strconv.AppendUint(out, e.Held, 10)
	}
	if e.Since != 0 {
		out = append(out, `,"since":`...)
		out = strconv.AppendUint(out, e.Since, 10)
	}
	if e.First != "" {
		out = append(out, `,"first":`...)
		out = appendJSONString(out, e.First)
	}
	return append(out, '}')
}

const hexDigits = "0123456789abcdef"

// appendJSONString quotes s exactly as encoding/json does with HTML escaping
// on (its default): <, > and & as \u00XX, U+2028 and U+2029 escaped, invalid
// UTF-8 as �.
func appendJSONString(dst []byte, s string) []byte {
	dst = append(dst, '"')
	start := 0
	for i := 0; i < len(s); {
		if c := s[i]; c < utf8.RuneSelf {
			if c >= 0x20 && c != '"' && c != '\\' && c != '<' && c != '>' && c != '&' {
				i++
				continue
			}
			dst = append(dst, s[start:i]...)
			switch c {
			case '\\', '"':
				dst = append(dst, '\\', c)
			case '\b':
				dst = append(dst, '\\', 'b')
			case '\f':
				dst = append(dst, '\\', 'f')
			case '\n':
				dst = append(dst, '\\', 'n')
			case '\r':
				dst = append(dst, '\\', 'r')
			case '\t':
				dst = append(dst, '\\', 't')
			default:
				dst = append(dst, '\\', 'u', '0', '0', hexDigits[c>>4], hexDigits[c&0xF])
			}
			i++
			start = i
			continue
		}
		r, size := utf8.DecodeRuneInString(s[i:])
		if r == utf8.RuneError && size == 1 {
			dst = append(dst, s[start:i]...)
			dst = append(dst, `\ufffd`...)
			i += size
			start = i
			continue
		}
		if r == '\u2028' || r == '\u2029' {
			dst = append(dst, s[start:i]...)
			dst = append(dst, '\\', 'u', '2', '0', '2', hexDigits[r&0xF])
			i += size
			start = i
			continue
		}
		i += size
	}
	dst = append(dst, s[start:]...)
	return append(dst, '"')
}

// UnmarshalJSON reads the wire object. A key that is not "<source>|<hex>" is
// skipped, as load always did. It runs once, at startup.
func (m *debounceSrc) UnmarshalJSON(b []byte) error {
	var raw map[string]debounceEntry
	if err := json.Unmarshal(b, &raw); err != nil {
		return err
	}
	out := make(debounceSrc, len(raw))
	for key, e := range raw {
		cut := strings.LastIndexByte(key, '|')
		if cut < 0 {
			continue
		}
		tpl, err := strconv.ParseUint(key[cut+1:], 16, 64)
		if err != nil {
			continue
		}
		out[dbKey{src: key[:cut], tpl: tpl}] = e
	}
	*m = out
	return nil
}

// encItem is one key's encoded `"<wire key>":{entry}` fragment.
type encItem struct {
	wire string
	frag []byte
}

type encRule struct {
	name  string
	items []encItem // sorted by wire key, as encoding/json sorts map keys
}

// debEnc caches the encoded debounce section per key so an Ack re-encodes only its delta. Rules and keys are kept
// sorted, so splice is a concatenation whose bytes equal json.Marshal of the same map.
type debEnc struct {
	rules []*encRule // sorted by name
	n     int        // total fragment bytes
	key   []byte     // scratch for the wire key
	buf   []byte     // reused output buffer: the write completes before the next Ack reuses it
}

func wireKey(k dbKey) string { return k.src + "|" + strconv.FormatUint(k.tpl, 16) }

// wire builds the key's wire string in the reusable scratch buffer (valid until the next call).
func (c *debEnc) wire(k dbKey) string {
	c.key = strconv.AppendUint(append(append(c.key[:0], k.src...), '|'), k.tpl, 16)
	return unsafeString(c.key)
}

func (c *debEnc) rule(name string, create bool) (int, *encRule) {
	i, ok := slices.BinarySearchFunc(c.rules, name, func(r *encRule, n string) int { return strings.Compare(r.name, n) })
	if ok {
		return i, c.rules[i]
	}
	if !create {
		return i, nil
	}
	r := &encRule{name: name}
	c.rules = slices.Insert(c.rules, i, r)
	return i, r
}

// set encodes the entry into the key's cached fragment, reusing its slice. Only a key new to the cache allocates
// (its wire string and fragment); an update of a cached key allocates nothing.
func (c *debEnc) set(rule string, k dbKey, e *debounceEntry) {
	_, r := c.rule(rule, true)
	w := c.wire(k)
	i, ok := slices.BinarySearchFunc(r.items, w, func(it encItem, w string) int { return strings.Compare(it.wire, w) })
	if ok {
		it := &r.items[i]
		old := len(it.frag)
		it.frag = appendEntry(append(appendJSONString(it.frag[:0], w), ':'), *e)
		c.n += len(it.frag) - old
		return
	}
	wire := string(c.key)
	frag := appendEntry(append(appendJSONString(make([]byte, 0, 192), wire), ':'), *e)
	c.n += len(frag)
	r.items = slices.Insert(r.items, i, encItem{wire: wire, frag: frag})
}

func (c *debEnc) del(rule string, k dbKey) {
	ri, r := c.rule(rule, false)
	if r == nil {
		return
	}
	w := c.wire(k)
	if i, ok := slices.BinarySearchFunc(r.items, w, func(it encItem, w string) int { return strings.Compare(it.wire, w) }); ok {
		c.n -= len(r.items[i].frag)
		r.items = slices.Delete(r.items, i, i+1)
	}
	if len(r.items) == 0 {
		c.rules = slices.Delete(c.rules, ri, ri+1)
	}
}

// apply folds a Poll's deltas in. Idempotent, like applyDebounce.
func (c *debEnc) apply(deb []debDelta) {
	for i := range deb {
		d := &deb[i]
		if d.del {
			c.del(d.rule, d.key)
		} else {
			c.set(d.rule, d.key, &d.e)
		}
	}
}

// seed rebuilds the cache from a loaded state.
func (c *debEnc) seed(m map[string]debounceSrc) {
	*c = debEnc{}
	for rule, keys := range m {
		for k, e := range keys {
			c.set(rule, k, &e)
		}
	}
}

// splice turns the marshalled state (no debounce section) into the full file: the cached section is appended
// before the closing brace, the position the struct field has, so the bytes match json.Marshal.
func (c *debEnc) splice(base []byte) []byte {
	if len(c.rules) == 0 || len(base) == 0 || base[len(base)-1] != '}' {
		return base
	}
	out := slices.Grow(c.buf[:0], len(base)+c.n+len(c.rules)*48+32)
	out = append(out, base[:len(base)-1]...)
	out = append(out, `,"debounce":{`...)
	for i, r := range c.rules {
		if i > 0 {
			out = append(out, ',')
		}
		out = appendJSONString(out, r.name)
		out = append(out, ':', '{')
		for j := range r.items {
			if j > 0 {
				out = append(out, ',')
			}
			out = append(out, r.items[j].frag...)
		}
		out = append(out, '}')
	}
	c.buf = append(out, '}', '}')
	return c.buf
}

// load rebuilds the live windows from the saved state and returns the state it
// kept. Entries of a rule or source that no longer exists, entries idle past
// twice the rule's Reemit, and keys beyond the per-source cap are dropped;
// timestamps in the future (a clock that stepped back) are clamped to now.
func (p *prio) load(saved map[string]debounceSrc, now time.Time) map[string]debounceSrc {
	n := now.UnixNano()
	srcIdx := make(map[string]int, len(p.srcNames))
	for i, s := range p.srcNames {
		srcIdx[s] = i
	}
	ruleIdx := make(map[string]int, len(p.rules))
	for i := range p.rules {
		ruleIdx[p.rules[i].Name] = i
	}
	var keep map[string]debounceSrc
	for rname, m := range saved {
		ri, ok := ruleIdx[rname]
		if !ok || p.rules[ri].Action == PriorityKeep {
			continue
		}
		for key, e := range m {
			si, ok := srcIdx[key.src]
			if !ok || p.perSrc[si] >= maxDebounceKeys {
				continue
			}
			e.Ep, e.Last, e.Seen = min(e.Ep, n), min(e.Last, n), min(e.Seen, n)
			if e.Win > n {
				e.Win = n
			}
			// Only a key with nothing owed expires: held hits and unannounced standing hits stay until
			// tick ships their marker.
			if e.Held == 0 && e.Since == 0 && n-e.Seen > 2*int64(p.rules[ri].Reemit) {
				continue
			}
			ent := e
			p.win[dkey{src: si, rule: ri, tpl: key.tpl}] = &ent
			p.perSrc[si]++
			if keep == nil {
				keep = map[string]debounceSrc{}
			}
			if keep[rname] == nil {
				keep[rname] = debounceSrc{}
			}
			keep[rname][key] = e
		}
	}
	p.enc.seed(keep)
	return keep
}
