package logfields

import (
	"bytes"
	"fmt"
	"strconv"
	"strings"
)

// TrimMode selects which sides of each captured value are trimmed. The zero
// value is TrimNone, matching the Beats dissect processor's trim_values default
// (libbeat/processors/dissect/config.go:25-28).
type TrimMode uint8

const (
	TrimNone TrimMode = iota
	TrimLeft
	TrimRight
	TrimAll
)

// ParseTrimMode maps the Beats option spelling to a TrimMode.
func ParseTrimMode(s string) (TrimMode, error) {
	switch s {
	case "", "none":
		return TrimNone, nil
	case "left":
		return TrimLeft, nil
	case "right":
		return TrimRight, nil
	case "all", "both":
		return TrimAll, nil
	}
	return TrimNone, fmt.Errorf("logfields: unknown trim_values %q", s)
}

// dissect is one compiled tokenizer. Syntax is a subset of the Beats dissect
// processor: literal text, %{key}, %{?key} (capture and discard) and %{key->}
// (after the delimiter, also skip any repeats of it) and %{key#N} (exactly N
// bytes, which lets adjacent keys sit without a delimiter, as in klog's
// "E1219"). Modifiers combine in the order key#N->. Append, indirect, pointer,
// ordinal and typed keys are rejected at compile time rather than silently
// mis-parsed.
type dissect struct {
	prefix []byte
	keys   []dkey
	delims [][]byte // delims[i] follows keys[i]; the last is a (possibly empty) suffix
	trim   TrimMode
	chars  string
}

type dkey struct {
	name  string // emitted field name
	skip  bool   // %{?name}: matched but not emitted
	pad   bool   // %{name->}: swallow repeated delimiters
	width int    // %{name#N}: exactly N bytes (lets adjacent keys sit without a delimiter)
}

func compileDissect(pattern string, trim TrimMode, chars string) (*dissect, error) {
	first := strings.Index(pattern, "%{")
	if first < 0 {
		return nil, fmt.Errorf("logfields: dissect pattern %q has no %%{key}", pattern)
	}
	d := &dissect{prefix: []byte(pattern[:first]), trim: trim, chars: chars}
	rest := pattern[first:]
	for len(rest) > 0 {
		end := strings.IndexByte(rest, '}')
		if end < 0 {
			return nil, fmt.Errorf("logfields: dissect pattern %q: unterminated %%{", pattern)
		}
		raw := rest[2:end]
		k := dkey{}
		if strings.HasSuffix(raw, "->") {
			k.pad = true
			raw = strings.TrimSuffix(raw, "->")
		}
		if strings.HasPrefix(raw, "?") {
			k.skip = true
			raw = raw[1:]
		}
		if h := strings.IndexByte(raw, '#'); h >= 0 { // %{key#N}: exactly N bytes
			w, err := strconv.Atoi(raw[h+1:])
			if err != nil || w < 1 || w > 64 {
				return nil, fmt.Errorf("logfields: dissect pattern %q: bad fixed width in %q", pattern, rest[2:end])
			}
			k.width = w
			raw = raw[:h]
		}
		if raw == "" || strings.ContainsAny(raw, "+&*/|>") || strings.Contains(raw, "->") {
			return nil, fmt.Errorf("logfields: dissect pattern %q: unsupported key %q", pattern, rest[2:end])
		}
		for _, prev := range d.keys {
			if prev.name == raw {
				return nil, fmt.Errorf("logfields: dissect pattern %q: key %q appears twice", pattern, raw)
			}
		}
		k.name = raw
		d.keys = append(d.keys, k)
		rest = rest[end+1:]
		next := strings.Index(rest, "%{")
		if next < 0 {
			next = len(rest)
		}
		dl := rest[:next]
		if next < len(rest) && dl == "" && k.width == 0 {
			return nil, fmt.Errorf("logfields: dissect pattern %q: adjacent keys need a delimiter or a fixed width", pattern)
		}
		if next >= len(rest) && k.width > 0 {
			return nil, fmt.Errorf("logfields: dissect pattern %q: the last key cannot have a fixed width", pattern)
		}
		d.delims = append(d.delims, []byte(dl))
		rest = rest[next:]
	}
	return d, nil
}

// names returns the emitted field names in pattern order.
func (d *dissect) names() []string {
	var n []string
	for _, k := range d.keys {
		if !k.skip {
			n = append(n, k.name)
		}
	}
	return n
}

// match tokenizes line. On success it returns the unconsumed rest (the last
// key's value when chain is set, which is then NOT emitted) and true. On a
// miss out is rolled back and nothing is retained.
func (d *dissect) match(line []byte, chain bool, out *Fields) ([]byte, bool) {
	if !bytes.HasPrefix(line, d.prefix) {
		return nil, false
	}
	m := out.mark()
	pos := len(d.prefix)
	last := len(d.keys) - 1
	var rest []byte
	for i := range d.keys {
		k := &d.keys[i]
		dl := d.delims[i]
		var v []byte
		if i < last && k.width > 0 {
			if len(line)-pos < k.width {
				out.restore(m)
				return nil, false
			}
			v = line[pos : pos+k.width]
			pos += k.width
			if !bytes.HasPrefix(line[pos:], dl) {
				out.restore(m)
				return nil, false
			}
			pos += len(dl)
			if k.pad && len(dl) > 0 {
				for bytes.HasPrefix(line[pos:], dl) {
					pos += len(dl)
				}
			}
		} else if i < last {
			j := bytes.Index(line[pos:], dl)
			if j < 0 {
				out.restore(m)
				return nil, false
			}
			v = line[pos : pos+j]
			pos += j + len(dl)
			if k.pad && len(dl) > 0 {
				for bytes.HasPrefix(line[pos:], dl) {
					pos += len(dl)
				}
			}
		} else {
			v = line[pos:]
			if len(dl) > 0 {
				if !bytes.HasSuffix(v, dl) {
					out.restore(m)
					return nil, false
				}
				v = v[:len(v)-len(dl)]
			}
			if chain {
				rest = v
				continue
			}
		}
		if d.trim != TrimNone {
			v = d.trimValue(v)
		}
		if !k.skip {
			out.add(k.name, v)
		}
	}
	return rest, true
}

func (d *dissect) trimValue(v []byte) []byte {
	if len(d.chars) == 1 { // the common cutset (" " or "."): no set construction
		c := d.chars[0]
		if d.trim == TrimLeft || d.trim == TrimAll {
			for len(v) > 0 && v[0] == c {
				v = v[1:]
			}
		}
		if d.trim == TrimRight || d.trim == TrimAll {
			for len(v) > 0 && v[len(v)-1] == c {
				v = v[:len(v)-1]
			}
		}
		return v
	}
	if d.trim == TrimLeft || d.trim == TrimAll {
		v = bytes.TrimLeft(v, d.chars)
	}
	if d.trim == TrimRight || d.trim == TrimAll {
		v = bytes.TrimRight(v, d.chars)
	}
	return v
}
