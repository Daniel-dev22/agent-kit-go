package logfields

import (
	"bytes"
	"unicode/utf16"
	"unicode/utf8"
)

// DefaultMaxDepth bounds nesting inside skipped values. A rule may lower it.
const DefaultMaxDepth = 32

// parseJSON scans one JSON object and captures the top-level scalar values of
// the wanted keys. The whole line is scanned so a malformed tail is rejected.
//
// Not validated (deliberate): raw control bytes inside strings, escapes inside
// SKIPPED strings, and bracket-kind mismatch inside skipped nested values.
// Nested objects/arrays under a wanted key are skipped, never captured, and
// nested keys are never mistaken for top-level ones.
//
// Miss: the first non-space byte is not '{' (one byte read, the hot reject).
// Fail: malformed JSON. Hit: a well-formed object; Fields may be empty.
func parseJSON(line []byte, ks *keySet, maxDepth int, out *Fields, disc *Discovery) Result {
	i := skipWS(line, 0)
	if i >= len(line) || line[i] != '{' {
		return Miss
	}
	m := out.mark()
	fail := func() Result { out.restore(m); return Fail }
	i = skipWS(line, i+1)
	if i < len(line) && line[i] == '}' {
		if skipWS(line, i+1) == len(line) {
			return Hit
		}
		return fail()
	}
	for {
		i = skipWS(line, i)
		if i >= len(line) || line[i] != '"' {
			return fail()
		}
		kstart := i + 1
		kend, kesc, ok := scanString(line, kstart)
		if !ok {
			return fail()
		}
		i = skipWS(line, kend+1)
		if i >= len(line) || line[i] != ':' {
			return fail()
		}
		i = skipWS(line, i+1)
		if i >= len(line) {
			return fail()
		}
		name, idx, want := "", uint8(0), false
		if !kesc { // an escaped key never matches an allowlisted name
			name, idx, want = ks.lookup(line[kstart:kend])
		}
		switch line[i] {
		case '"':
			vs := i + 1
			ve, vesc, ok := scanString(line, vs)
			if !ok {
				return fail()
			}
			if want {
				v := line[vs:ve]
				if vesc {
					if v, ok = out.unescape(v); !ok {
						return fail()
					}
				}
				out.addKey(idx, name, v)
			}
			if !want && disc != nil && !kesc {
				if dn, ok := disc.slot(line[kstart:kend], out); ok {
					v, uok := line[vs:ve], true
					if vesc { // skipped strings are not validated: a bad escape drops this value only
						v, uok = out.unescape(v)
					}
					if uok {
						out.addAuto(dn, v, InfString)
					} else {
						disc.release() // the slot goes back: a later valid value of this key may take it
					}
				}
			}
			i = ve + 1
		case '{', '[':
			j, ok := skipNested(line, i, maxDepth)
			if !ok {
				return fail()
			}
			i = j
		default:
			j, ok := scanLiteral(line, i)
			if !ok {
				return fail()
			}
			if want {
				out.addKey(idx, name, line[i:j])
			} else if disc != nil && !kesc {
				if k := inferLiteral(line[i:j]); k != InfNone { // null is not a value
					if dn, ok := disc.slot(line[kstart:kend], out); ok {
						out.addAuto(dn, line[i:j], k)
					}
				}
			}
			i = j
		}
		i = skipWS(line, i)
		if i >= len(line) {
			return fail()
		}
		switch line[i] {
		case ',':
			i++
		case '}':
			if skipWS(line, i+1) == len(line) {
				return Hit
			}
			return fail()
		default:
			return fail()
		}
	}
}

func isSpace(c byte) bool { return c == ' ' || c == '\t' || c == '\n' || c == '\r' }

func skipWS(b []byte, i int) int {
	for i < len(b) && isSpace(b[i]) {
		i++
	}
	return i
}

// scanString returns the index of the closing quote of the string whose content
// starts at s, and whether the content holds a backslash. Searches use
// bytes.IndexByte (SIMD), so a long escaped stack trace is skipped in a handful
// of calls rather than byte by byte.
func scanString(line []byte, s int) (end int, esc, ok bool) {
	p := s
	for {
		j := bytes.IndexByte(line[p:], '"')
		if j < 0 {
			return 0, false, false
		}
		q := p + j
		n := 0
		for k := q - 1; k >= s && line[k] == '\\'; k-- {
			n++
		}
		if n%2 == 0 {
			return q, bytes.IndexByte(line[s:q], '\\') >= 0, true
		}
		p = q + 1
	}
}

// skipNested skips a balanced object/array starting at line[i], string-aware,
// failing when nesting exceeds maxDepth. Iterative: no recursion, no stack growth.
func skipNested(line []byte, i, maxDepth int) (int, bool) {
	depth := 0
	for k := i; k < len(line); k++ {
		switch line[k] {
		case '"':
			e, _, ok := scanString(line, k+1)
			if !ok {
				return 0, false
			}
			k = e
		case '{', '[':
			depth++
			if depth > maxDepth {
				return 0, false
			}
		case '}', ']':
			depth--
			if depth == 0 {
				return k + 1, true
			}
		}
	}
	return 0, false
}

func isDigit(c byte) bool { return c >= '0' && c <= '9' }

func validNumber(t []byte) bool {
	i := 0
	if i < len(t) && t[i] == '-' {
		i++
	}
	if i >= len(t) {
		return false
	}
	if t[i] == '0' {
		i++
	} else if t[i] >= '1' && t[i] <= '9' {
		for i < len(t) && isDigit(t[i]) {
			i++
		}
	} else {
		return false
	}
	if i < len(t) && t[i] == '.' {
		i++
		d := i
		for i < len(t) && isDigit(t[i]) {
			i++
		}
		if i == d {
			return false
		}
	}
	if i < len(t) && (t[i] == 'e' || t[i] == 'E') {
		i++
		if i < len(t) && (t[i] == '+' || t[i] == '-') {
			i++
		}
		d := i
		for i < len(t) && isDigit(t[i]) {
			i++
		}
		if i == d {
			return false
		}
	}
	return i == len(t)
}

// scanLiteral validates and bounds a number/true/false/null token at line[i].
func scanLiteral(line []byte, i int) (int, bool) {
	j := i
	for j < len(line) {
		switch line[j] {
		case ',', '}', ']', ' ', '\t', '\r', '\n':
			goto done
		}
		j++
	}
done:
	tok := line[i:j]
	switch string(tok) {
	case "true", "false", "null":
		return j, true
	}
	return j, validNumber(tok)
}

func hex4(b []byte) (rune, bool) {
	var r rune
	for _, c := range b {
		r <<= 4
		switch {
		case c >= '0' && c <= '9':
			r |= rune(c - '0')
		case c >= 'a' && c <= 'f':
			r |= rune(c-'a') + 10
		case c >= 'A' && c <= 'F':
			r |= rune(c-'A') + 10
		default:
			return 0, false
		}
	}
	return r, true
}

// unescape decodes a JSON string body into the reused scratch buffer. A lone
// surrogate becomes U+FFFD, as encoding/json does.
func (f *Fields) unescape(s []byte) ([]byte, bool) {
	start := len(f.buf)
	i := 0
	for i < len(s) {
		j := bytes.IndexByte(s[i:], '\\')
		if j < 0 {
			f.buf = append(f.buf, s[i:]...)
			break
		}
		f.buf = append(f.buf, s[i:i+j]...)
		i += j
		if i+1 >= len(s) {
			return nil, false
		}
		switch s[i+1] {
		case '"', '\\', '/':
			f.buf = append(f.buf, s[i+1])
		case 'b':
			f.buf = append(f.buf, '\b')
		case 'f':
			f.buf = append(f.buf, '\f')
		case 'n':
			f.buf = append(f.buf, '\n')
		case 'r':
			f.buf = append(f.buf, '\r')
		case 't':
			f.buf = append(f.buf, '\t')
		case 'u':
			if i+6 > len(s) {
				return nil, false
			}
			r, ok := hex4(s[i+2 : i+6])
			if !ok {
				return nil, false
			}
			i += 6
			if utf16.IsSurrogate(r) {
				if i+6 <= len(s) && s[i] == '\\' && s[i+1] == 'u' {
					if r2, ok := hex4(s[i+2 : i+6]); ok {
						if d := utf16.DecodeRune(r, r2); d != utf8.RuneError {
							f.buf = utf8.AppendRune(f.buf, d)
							i += 6
							continue
						}
					}
				}
				r = utf8.RuneError
			}
			f.buf = utf8.AppendRune(f.buf, r)
			continue
		default:
			return nil, false
		}
		i += 2
	}
	return f.buf[start:], true
}
