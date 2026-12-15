package logtail

import "strings"

// OverflowTemplate is the template reported for lines folded into the overflow bucket.
const OverflowTemplate = "<overflow>"

// OverflowTemplateID is the fixed id of OverflowTemplate. Id 0 is reserved for
// NULL/security, so TemplateID never produces 0 or 1 for a real template.
const OverflowTemplateID int64 = 1

const (
	fnvOffset64 uint64 = 14695981039346656037
	fnvPrime64  uint64 = 1099511628211
	jsonMarker         = `{"level"`
	hexRunX            = 8 // hex runs at least this long collapse to a single 'X'
)

// AppendTemplate appends the template of msg to dst and returns the extended
// slice. It allocates nothing when dst has spare capacity.
//
// A JSON line (one containing `{"level"`) is normalised from its level, caller
// and msg values. Any other line has its syslog-style two-token prefix removed,
// its double-quoted values replaced by "S" (except err=, error= and msg= values),
// and is then digit/hex normalised.
func AppendTemplate(dst []byte, msg string) []byte {
	start := len(dst)
	if i := strings.Index(msg, jsonMarker); i >= 0 {
		dst = appendJSONPreNormalise(dst, msg[i:])
	} else {
		dst = appendPlainPreNormalise(dst, msg)
	}
	collapsed := collapseHexRuns(dst[start:])
	return dst[:start+len(collapsed)]
}

// TemplateID returns a deterministic 64-bit id for a template: FNV-1a over its
// bytes, reinterpreted as int64, with 0 and OverflowTemplateID remapped.
func TemplateID(template []byte) int64 {
	h := fnvOffset64
	for _, c := range template {
		h ^= uint64(c)
		h *= fnvPrime64
	}
	return hashToID(h)
}

func hashToID(h uint64) int64 {
	id := int64(h)
	if id == 0 || id == OverflowTemplateID {
		id += 2
	}
	return id
}

// collapseHexRuns rewrites b in place (the output is never longer than its
// input, so the write index never overtakes the read index) and returns the
// collapsed prefix of b.
func collapseHexRuns(b []byte) []byte {
	w := 0
	for r := 0; r < len(b); {
		if !isHex(b[r]) {
			b[w] = b[r]
			w++
			r++
			continue
		}
		e := r
		for e < len(b) && isHex(b[e]) {
			e++
		}
		if e-r >= hexRunX {
			b[w] = 'X'
			w++
		} else {
			for k := r; k < e; {
				if isDigit(b[k]) {
					for k < e && isDigit(b[k]) {
						k++
					}
					b[w] = 'N'
					w++
				} else {
					b[w] = b[k]
					w++
					k++
				}
			}
		}
		r = e
	}
	return b[:w]
}

func isDigit(c byte) bool { return c >= '0' && c <= '9' }

func isHex(c byte) bool {
	return isDigit(c) || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F')
}

func appendJSONPreNormalise(dst []byte, obj string) []byte {
	level, caller, msg := jsonFields(obj)
	dst = append(dst, level...)
	dst = append(dst, ' ')
	dst = append(dst, caller...)
	dst = append(dst, ' ')
	return append(dst, msg...)
}

// jsonFields reads the raw string values of the top-level level, caller and msg
// keys of the object starting at obj[0]. Nested objects and arrays are skipped.
// A missing key, or a non-string value, yields "". A duplicate key takes its last
// value, as encoding/json does. Scanning stops at the first structural error (a
// truncated line), keeping whatever was read before it.
func jsonFields(obj string) (level, caller, msg string) {
	i := 1 // past '{'
	for {
		i = skipSpace(obj, i)
		if i >= len(obj) || obj[i] != '"' {
			return
		}
		keyEnd := closingQuote(obj, i)
		if keyEnd < 0 {
			return
		}
		key := obj[i+1 : keyEnd]
		i = skipSpace(obj, keyEnd+1)
		if i >= len(obj) || obj[i] != ':' {
			return
		}
		i = skipSpace(obj, i+1)
		if i >= len(obj) {
			return
		}
		val := ""
		if obj[i] == '"' {
			end := closingQuote(obj, i)
			if end < 0 {
				return
			}
			val = obj[i+1 : end]
			i = end + 1
		} else {
			i = skipValue(obj, i)
			if i < 0 {
				return
			}
		}
		switch key {
		case "level":
			level = val
		case "caller":
			caller = val
		case "msg":
			msg = val
		}
		i = skipSpace(obj, i)
		if i >= len(obj) || obj[i] != ',' {
			return
		}
		i++
	}
}

// skipValue returns the index just past a nested object/array or scalar that
// starts at s[i], or -1 when a nested value is unterminated. A scalar ends at
// the next ',' or '}' (or at the end of s).
func skipValue(s string, i int) int {
	if s[i] != '{' && s[i] != '[' {
		for j := i; j < len(s); j++ {
			if s[j] == ',' || s[j] == '}' {
				return j
			}
		}
		return len(s)
	}
	depth := 0
	for j := i; j < len(s); {
		switch s[j] {
		case '"':
			e := closingQuote(s, j)
			if e < 0 {
				return -1
			}
			j = e + 1
			continue
		case '{', '[':
			depth++
		case '}', ']':
			depth--
			if depth == 0 {
				return j + 1
			}
		}
		j++
	}
	return -1
}

func skipSpace(s string, i int) int {
	for i < len(s) && (s[i] == ' ' || s[i] == '\t' || s[i] == '\r' || s[i] == '\n') {
		i++
	}
	return i
}

// closingQuote returns the index of the quote that closes the string opened at
// s[open], honouring backslash escapes, or -1 when it is unbalanced.
func closingQuote(s string, open int) int {
	for j := open + 1; j < len(s); {
		switch s[j] {
		case '\\':
			j += 2
		case '"':
			return j
		default:
			j++
		}
	}
	return -1
}

func appendPlainPreNormalise(dst []byte, msg string) []byte {
	s := stripSyslogPrefix(msg)
	for i := 0; i < len(s); {
		q := strings.IndexByte(s[i:], '"')
		if q < 0 {
			return append(dst, s[i:]...)
		}
		q += i
		dst = append(dst, s[i:q]...)
		end := closingQuote(s, q)
		if end < 0 {
			return append(dst, s[q:]...)
		}
		if keptValue(s, q) {
			dst = append(dst, s[q:end+1]...)
		} else {
			dst = append(dst, '"', 'S', '"')
		}
		i = end + 1
	}
	return dst
}

// keptValue reports whether the quoted value opening at s[open] follows err=,
// error= or msg=, in which case its text is kept for normalisation.
func keptValue(s string, open int) bool {
	head := s[:open]
	return strings.HasSuffix(head, "err=") ||
		strings.HasSuffix(head, "msg=") ||
		strings.HasSuffix(head, "error=")
}

// stripSyslogPrefix removes a leading `<token> <token> ` (regex ^\S+ \S+ ), where
// each token is a non-empty run of non-space bytes. It strips nothing when the
// line does not start with that shape.
func stripSyslogPrefix(s string) string {
	t1 := strings.IndexByte(s, ' ')
	if t1 <= 0 {
		return s
	}
	t2 := t1 + 1
	end := t2
	for end < len(s) && s[end] != ' ' {
		end++
	}
	if end == t2 || end >= len(s) {
		return s
	}
	return s[end+1:]
}
