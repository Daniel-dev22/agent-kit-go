package logtemplate

import (
	"strings"
	"unicode/utf8"
)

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

// maxTemplateLen bounds one template so a huge line cannot become a huge
// dictionary row. The cut never splits a UTF-8 sequence.
const maxTemplateLen = 1024

// AppendTemplate appends the template of msg to dst and returns the extended
// slice. It allocates nothing when dst has spare capacity.
//
// A line holding a JSON object (one containing `{"level"`, or whose body after
// the timestamp prefix is one object, optionally behind one wrapper token ending
// in ':') is normalised from its level, caller and msg values, in any key order.
// Text after such an object, or an object embedded mid-line, is plain text. Any other line has its timestamp prefix removed,
// its double-quoted values replaced by "S" (except err=, error= and msg= values),
// and is then digit/hex normalised. The template is capped at maxTemplateLen and
// is never exactly OverflowTemplate.
func AppendTemplate(dst []byte, msg string) []byte {
	start := len(dst)
	if len(msg) > maxInputLen {
		msg = msg[:cutRuneBoundary(msg, maxInputLen)]
	}
	body := stripSyslogPrefix(msg)
	// obj is the JSON object to read; pre is the text before it that is kept
	// (a wrapper such as "app[1234]: "). A `{"level"` object drops everything
	// before it, as the measured rule R6 does. Any other object is read only when
	// it is the whole body, optionally behind a prefix whose last token ends in ':';
	// text before or after an embedded object stays plain text.
	obj, pre := "", ""
	if i := strings.Index(msg, jsonMarker); i >= 0 {
		obj = msg[i:]
	} else if j := strings.Index(body, `{"`); j >= 0 && wrapperOnly(body[:j]) && objectIsWholeTail(body[j:]) {
		obj, pre = body[j:], body[:j]
	}
	jsonDone := false
	if obj != "" {
		dst, jsonDone = appendJSONPreNormalise(dst, pre, obj)
	}
	if !jsonDone {
		dst = appendPlainPreNormalise(dst, body)
	}
	collapsed := collapseHexRuns(dst[start:])
	n := len(collapsed)
	if n > maxTemplateLen {
		n = cutRuneBoundary(collapsed, maxTemplateLen)
	}
	if string(collapsed[:n]) == OverflowTemplate {
		return append(dst[:start+n], '.')
	}
	return dst[:start+n]
}

// maxInputLen bounds the bytes of a line that are normalised, so one huge line
// cannot grow a reused dst without limit. The normalised form of a prefix of a
// line is deterministic, so the cut is part of the rule, not a loss of identity
// for any line short enough to matter (a template is capped at 1024 anyway).
const maxInputLen = 32 << 10

// cutRuneBoundary returns the largest index <= n at which s can be cut without
// splitting a UTF-8 sequence. It backs up at most utf8.UTFMax-1 bytes; binary
// junk with no rune start inside that window is cut at n.
func cutRuneBoundary[T ~string | ~[]byte](s T, n int) int {
	if n >= len(s) {
		return len(s)
	}
	for k := 0; k < utf8.UTFMax-1 && k < n; k++ {
		if utf8.RuneStart(s[n-k]) {
			return n - k
		}
	}
	return n
}

// wrapperOnly reports whether pre is empty or ends in a token ending in ':'
// (such as "app[812]: " or "ubuntu app[812]: "): the text kept in front of an
// embedded JSON object is a log-line prefix, never a sentence or a key= value.
func wrapperOnly(pre string) bool {
	pre = strings.TrimRight(pre, " ")
	return pre == "" || strings.HasSuffix(pre, ":")
}

// objectIsWholeTail reports whether the JSON object at the start of s closes and
// nothing but spaces follows it, so no trailing key=value text is discarded.
func objectIsWholeTail(s string) bool {
	end := skipValue(s, 0)
	return end >= 0 && skipSpace(s, end) == len(s)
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

// appendJSONPreNormalise appends "<level> <caller> <msg>" and reports true, or
// appends nothing and reports false when the object has none of the three keys
// as a string (then the caller normalises the line as plain text).
func appendJSONPreNormalise(dst []byte, pre, obj string) ([]byte, bool) {
	level, caller, msg := jsonFields(obj)
	if level == "" && caller == "" && msg == "" {
		return dst, false
	}
	dst = appendPlainPreNormalise(dst, pre)
	dst = append(dst, level...)
	dst = append(dst, ' ')
	dst = append(dst, caller...)
	dst = append(dst, ' ')
	return append(dst, msg...), true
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

func appendPlainPreNormalise(dst []byte, s string) []byte {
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
	return keyEndsHead(head, "err=") || keyEndsHead(head, "msg=") || keyEndsHead(head, "error=")
}

// keyEndsHead reports whether head ends with key as a whole key: it is the whole
// head or is preceded by a non-identifier byte (so stderr= and submsg= do not match).
func keyEndsHead(head, key string) bool {
	if !strings.HasSuffix(head, key) {
		return false
	}
	if len(head) == len(key) {
		return true
	}
	c := head[len(head)-len(key)-1]
	return !(isDigit(c) || (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c == '_' || c == '.' || c == '-')
}

// stripSyslogPrefix removes a leading timestamp-and-host prefix, and nothing else:
//
//	RFC3339      "2006-01-02T15:04:05Z host "        (host dropped if hostname-shaped)
//	CRI/docker   "2006-01-02T15:04:05Z stdout F "    (stream and flag dropped)
//	ISO split    "2006-01-02 15:04:05 host "         (clock, then host if hostname-shaped)
//	BSD syslog   "Jan  2 15:04:05[.fff] host "       (4 tokens)
//
// A line whose first token is not a timestamp is returned unchanged, so a leading
// word or key=value is never dropped; a token after the timestamp that is not
// hostname-shaped (see dropHost) is never dropped either. Tokens are separated by
// one or more spaces.
func stripSyslogPrefix(s string) string {
	t1, rest := nextToken(s)
	switch {
	case isISODate(t1) && len(t1) == 10:
		// "2006-01-02 15:04:05[,ms]": drop the time token only; the next token
		// may be a level or a message word, never assumed to be a host.
		clock, r := nextToken(rest)
		if len(clock) < 8 || clock[2] != ':' || clock[5] != ':' {
			return s
		}
		return dropHost(r)
	case isISODate(t1):
		// "2006-01-02T15:04:05Z host ...": drop the host only when token 2 is
		// shaped like one. The CRI/docker form "<ts> stdout F msg" drops the
		// stream and partial flag instead.
		tok, r := nextToken(rest)
		if tok == "stdout" || tok == "stderr" {
			if flag, r2 := nextToken(r); flag == "F" || flag == "P" {
				return r2
			}
			return rest
		}
		return dropHost(rest)
	case isBSDMonth(t1):
		day, r := nextToken(rest)
		clock, r2 := nextToken(r)
		if !isDayOfMonth(day) || !isClock(clock) {
			return s
		}
		return dropTokens(r2, 1)
	}
	return s
}

// dropHost drops the first token of s only when it is shaped like a hostname:
// letters, digits, '.' and '-' with at least one digit, '-' or '.', and not a
// level word. A bare word ("Started", "ready", "ubuntu") is kept: a hostless
// line must never lose its first real word, and a constant host word costs one
// template per distinct host, which is bounded by the fleet.
func dropHost(s string) string {
	tok, r := nextToken(s)
	if isHostShaped(tok) {
		return r
	}
	return s
}

func isHostShaped(t string) bool {
	if t == "" || !(isDigit(t[0]) || (t[0] >= 'a' && t[0] <= 'z') || (t[0] >= 'A' && t[0] <= 'Z')) || isLevelWord(t) {
		return false
	}
	marked := false
	for i := 0; i < len(t); i++ {
		c := t[i]
		switch {
		case isDigit(c) || c == '-' || c == '.':
			marked = true
		case (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z'):
		default:
			return false
		}
	}
	return marked
}

// isLevelWord reports whether t is a bare severity word, optionally bracketed.
func isLevelWord(t string) bool {
	t = strings.TrimSuffix(strings.TrimSuffix(strings.TrimPrefix(t, "["), ":"), "]")
	for _, w := range [...]string{"TRACE", "DEBUG", "INFO", "NOTICE", "WARN", "WARNING", "ERROR", "ERR", "FATAL", "CRITICAL", "PANIC", "DBG", "INF", "WRN"} {
		if strings.EqualFold(t, w) {
			return true
		}
	}
	return false
}

// dropTokens skips n space-separated tokens (and the spaces after each) and
// returns the remainder, or "" if the line ends first, so a bare prefix has an
// empty template instead of leaking its host.
func dropTokens(s string, n int) string {
	for ; n > 0; n-- {
		_, s = nextToken(s)
	}
	return s
}

// nextToken returns the first space-delimited token of s and the text after the
// spaces that follow it.
func nextToken(s string) (tok, rest string) {
	i := 0
	for i < len(s) && s[i] == ' ' {
		i++
	}
	s = s[i:]
	j := strings.IndexByte(s, ' ')
	if j < 0 {
		return s, ""
	}
	k := j
	for k < len(s) && s[k] == ' ' {
		k++
	}
	return s[:j], s[k:]
}

// isISODate matches ^\d{4}-\d\d-\d\d (then 'T' or end of a 10-byte date token).
func isISODate(t string) bool {
	if len(t) < 10 || t[4] != '-' || t[7] != '-' {
		return false
	}
	for _, p := range [...]int{0, 1, 2, 3, 5, 6, 8, 9} {
		if !isDigit(t[p]) {
			return false
		}
	}
	return len(t) == 10 || t[10] == 'T'
}

func isBSDMonth(t string) bool {
	switch t {
	case "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec":
		return true
	}
	return false
}

func isDayOfMonth(t string) bool {
	return (len(t) == 1 && isDigit(t[0])) || (len(t) == 2 && isDigit(t[0]) && isDigit(t[1]))
}

// isClock matches hh:mm:ss with an optional .fff or ,fff fraction
// (journalctl short-precise).
func isClock(t string) bool {
	if len(t) < 8 || t[2] != ':' || t[5] != ':' ||
		!isDigit(t[0]) || !isDigit(t[1]) || !isDigit(t[3]) || !isDigit(t[4]) || !isDigit(t[6]) || !isDigit(t[7]) {
		return false
	}
	if len(t) == 8 {
		return true
	}
	if len(t) < 10 || (t[8] != '.' && t[8] != ',') {
		return false
	}
	for i := 9; i < len(t); i++ {
		if !isDigit(t[i]) {
			return false
		}
	}
	return true
}
