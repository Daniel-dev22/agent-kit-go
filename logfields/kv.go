package logfields

import "bytes"

// parseKV captures the wanted keys from a "k=v k2="quoted v" k3=['a', 'b']"
// message (klog, kernel audit, ansible "Invoked with", logfmt).
//
// Grammar, applied left to right over space-separated tokens:
//   - a token with no '=' is free text and skipped; a leading quoted string
//     with no '=' after it (klog's message) is skipped as one token;
//   - the key runs to the FIRST '='; any later '=' belongs to the value;
//   - a value starting with '"' runs to the next unescaped quote, with
//     backslash escapes (decoded into scratch only when a backslash is present);
//   - a value starting with '[' or '{' runs to its balanced close, string-aware
//     (ansible renders lists as ['a', 'b']);
//   - any other value runs to the next space.
//
// A quote or bracket left open by the end of the line is a TRUNCATED tail
// (long lines are cut): earlier captures are kept and Fields.Trunc is set.
// Hit when at least one wanted key was captured, else Miss; kv never returns
// Fail, because free text is a normal body and not a parse error.
//
// With a non-nil disc, keys the rule did not declare are captured as well when
// their value is a scalar (a quoted string or a bare token); bracketed values
// are never discovered. Discovery does not change what a Hit is: a rule with
// curated keys hits only when a curated key was captured, and a Miss line drops
// its discovered captures like any other Miss capture. A discover-only rule (no
// curated keys) hits on any capture.
func parseKV(msg []byte, ks *keySet, maxDepth int, out *Fields, disc *Discovery) Result {
	m := out.mark()
	gotCurated := false
	i := 0
	for i < len(msg) {
		for i < len(msg) && msg[i] == ' ' {
			i++
		}
		if i >= len(msg) {
			break
		}
		if msg[i] == '"' { // klog-style leading message, or a quoted free token
			e, _, ok := scanString(msg, i+1)
			if !ok { // a stray quote opening free text: skip the token, not the line
				for i < len(msg) && msg[i] != ' ' {
					i++
				}
				continue
			}
			if e+1 < len(msg) && msg[e+1] == '=' { // a quoted KEY is not supported; skip it
				i = e + 2
				i = skipKVValue(msg, i, maxDepth)
				continue
			}
			i = e + 1
			continue
		}
		ks0 := i
		for i < len(msg) && msg[i] != ' ' && msg[i] != '=' {
			i++
		}
		if i >= len(msg) || msg[i] != '=' { // bare word: free text
			continue
		}
		key := msg[ks0:i]
		i++ // past '='
		name, idx, want := ks.lookup(key)
		if i >= len(msg) { // "k=" at end of line: empty value
			if want {
				gotCurated = true
				out.addKey(idx, name, msg[i:i])
			} else if disc != nil {
				if dn, ok := disc.slot(key, out); ok {
					out.addAuto(dn, msg[i:i], InfString)
				}
			}
			break
		}
		switch msg[i] {
		case '"':
			e, esc, ok := scanString(msg, i+1)
			if !ok {
				out.Trunc = true
				i = len(msg)
				continue
			}
			if want {
				gotCurated = true
				v := msg[i+1 : e]
				if esc {
					var uok bool
					if v, uok = out.unescape(v); !uok {
						v = msg[i+1 : e] // unknown escape: keep it verbatim
					}
				}
				out.addKey(idx, name, v)
			} else if disc != nil {
				if dn, ok := disc.slot(key, out); ok {
					v := msg[i+1 : e]
					if esc {
						var uok bool
						if v, uok = out.unescape(v); !uok {
							v = msg[i+1 : e]
						}
					}
					out.addAuto(dn, v, InfString) // a quoted value is text, whatever it looks like
				}
			}
			i = e + 1
		case '[', '{':
			j, ok := skipBracket(msg, i, maxDepth)
			if !ok {
				out.Trunc = true
				i = len(msg)
				continue
			}
			if want {
				gotCurated = true
				out.addKey(idx, name, msg[i:j])
			}
			i = j
		default:
			j := i
			for j < len(msg) && msg[j] != ' ' {
				j++
			}
			if want {
				gotCurated = true
				out.addKey(idx, name, msg[i:j])
			} else if disc != nil {
				if dn, ok := disc.slot(key, out); ok {
					out.addAuto(dn, msg[i:j], inferKV(msg[i:j]))
				}
			}
			i = j
		}
	}
	hit := out.N > m.n
	if disc != nil && len(ks.keys) > 0 { // a curated rule hits on a curated key, never on discovered ones alone
		hit = gotCurated
	}
	if hit {
		return Hit
	}
	out.restore(m)
	return Miss
}

// skipKVValue skips one value (used after an unsupported quoted key).
func skipKVValue(msg []byte, i, maxDepth int) int {
	if i >= len(msg) {
		return i
	}
	switch msg[i] {
	case '"':
		if e, _, ok := scanString(msg, i+1); ok {
			return e + 1
		}
		return len(msg)
	case '[', '{':
		if j, ok := skipBracket(msg, i, maxDepth); ok {
			return j
		}
		return len(msg)
	}
	if j := bytes.IndexByte(msg[i:], ' '); j >= 0 {
		return i + j
	}
	return len(msg)
}

// skipBracket skips a balanced [..] or {..} value. Single- and double-quoted
// strings inside are honoured (a Python repr uses single quotes).
func skipBracket(b []byte, i, maxDepth int) (int, bool) {
	depth := 0
	for k := i; k < len(b); k++ {
		switch b[k] {
		case '"', '\'':
			// A quote opens a string only after a delimiter: an apostrophe
			// inside a word (o'brien) must not swallow the rest of the line.
			if b[k] == '\'' && !(k > 0 && (b[k-1] == '[' || b[k-1] == '{' || b[k-1] == ',' || b[k-1] == ':' || b[k-1] == ' ')) {
				continue
			}
			q := b[k]
			k++
			for k < len(b) && b[k] != q {
				if b[k] == '\\' {
					k++
				}
				k++
			}
			if k >= len(b) {
				return 0, false
			}
		case '[', '{':
			depth++
			if depth > maxDepth {
				return 0, false
			}
		case ']', '}':
			depth--
			if depth == 0 {
				return k + 1, true
			}
		}
	}
	return 0, false
}
