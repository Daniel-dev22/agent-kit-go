// Package logfields extracts structured fields from a single log line with
// zero heap allocations per line on a warm Fields value.
//
// The pipeline per line is: Split (syslog header) -> Set.Lookup (rule by
// program) -> Rule.Apply (json | kv | dissect | hand | raw). Every captured
// value is a slice into the input line, or into Fields' reusable scratch when
// unescaping was unavoidable, so a Fields value (and everything read from it)
// is valid only until the next Reset and only while the input line is
// unmodified. The raw line is never changed: parsed fields live BESIDE it.
//
// The package is stdlib only. Field names follow the Elastic Beats and ECS
// naming where they exist; see the NOTICE file next to this package.
package logfields

// MaxFields caps the fields captured per line. A line that would capture more
// sets Fields.Over and drops the surplus; it is never an error.
const MaxFields = 16

// Result is the outcome of applying a rule to one message.
type Result uint8

const (
	// Miss: the message is not in the format the rule recognises (for example
	// a non-JSON body under a JSON rule). Nothing was captured. Not an error.
	Miss Result = iota
	// Hit: the message matched; Fields holds the captures.
	Hit
	// Fail: the message looked like the format but is malformed (truncated
	// JSON, unbalanced quote). The caller keeps the raw message and sets its
	// parse-error marker; Fields holds nothing.
	Fail
)

// Field is one captured value. Name is a static string owned by the rule.
type Field struct {
	Name string
	Val  []byte
}

// Fields is the per-line capture buffer. Reuse one per goroutine: after the
// first few lines its scratch is large enough and no call allocates.
type Fields struct {
	N     int
	F     [MaxFields]Field
	Over  bool // more than MaxFields matched; the surplus was dropped
	Trunc bool // a kv tail was cut mid-value; earlier captures are kept
	buf   []byte
}

// Reset prepares f for the next line. Slices from the previous line become
// invalid.
func (f *Fields) Reset() {
	f.N = 0
	f.Over = false
	f.Trunc = false
	f.buf = f.buf[:0]
}

// Get returns the value captured under name, if any.
func (f *Fields) Get(name string) ([]byte, bool) {
	for i := 0; i < f.N; i++ {
		if f.F[i].Name == name {
			return f.F[i].Val, true
		}
	}
	return nil, false
}

func (f *Fields) add(name string, v []byte) {
	if f.N == MaxFields {
		f.Over = true
		return
	}
	f.F[f.N] = Field{Name: name, Val: v}
	f.N++
}

// Map renders the captures as strings; for tests and diagnostics only.
func (f *Fields) Map() map[string]string {
	m := make(map[string]string, f.N)
	for i := 0; i < f.N; i++ {
		m[f.F[i].Name] = string(f.F[i].Val)
	}
	return m
}
