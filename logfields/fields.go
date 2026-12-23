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
// A Fields must be long-lived and reused (one per goroutine): Rule.Apply
// reaches a parser through an indirect call, so a Fields declared per line
// escapes to the heap (about 700 bytes each time).
//
// Declared field types (int, float, bool, ip, enum) are a promise about the
// catalogue, not something this package checks or converts: values are raw
// bytes, and a consumer that needs an integer, a float, a boolean or an
// address must parse them and handle failure. Treat every value as untrusted text taken from a log line.
//
// The package is stdlib only. Field names and parser options follow the
// Elastic Beats and ECS naming where they exist; see the NOTICE file next to
// this package.
package logfields

// MaxFields caps the fields captured per line. A line that would capture more
// sets Fields.Over and drops the surplus; it is never an error. A key that
// appears more than once in a line keeps its FIRST value.
const MaxFields = 16

// maxScratch bounds the unescape scratch kept across lines; a rare huge line
// does not pin its memory for the life of the Fields.
const maxScratch = 64 << 10

// Result is the outcome of applying a rule to one message.
type Result uint8

const (
	// Miss: the message is not in the format the rule recognises (for example
	// a non-JSON body under a JSON rule, or a kv body with no wanted key).
	// Not an error; Fields is as it was on entry.
	Miss Result = iota
	// Hit: the message matched. json: a well-formed object (Fields may be
	// empty). kv: at least one wanted key captured. dissect: a tokenizer
	// matched (a chained kv stage may capture nothing). hand: the shape matched.
	Hit
	// Fail: the message looked like the format but is malformed (truncated
	// JSON, unbalanced bracket). The caller keeps the raw message and sets its
	// parse-error marker; Fields is as it was on entry.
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
	Over  bool // more than MaxFields distinct keys matched; the surplus was dropped
	Trunc bool // a kv tail was cut mid-value; earlier captures are kept
	// Auto has bit i set when F[i] was discovered (ApplyDiscover) rather than
	// curated; Inf[i] is then the kind it was read as. Both are meaningless for
	// a clear bit, and Reset clears only Auto.
	Auto uint16
	Inf  [MaxFields]Inferred
	seen uint32
	buf  []byte
}

// Reset prepares f for the next line. Slices from the previous line become
// invalid.
func (f *Fields) Reset() {
	f.N = 0
	f.Over = false
	f.Trunc = false
	f.Auto = 0
	f.seen = 0
	if cap(f.buf) > maxScratch {
		f.buf = nil
	}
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

// add captures v under name. The first value for a name wins: a log line can
// repeat a key (slog with a duplicated attribute, or an attacker repeating one
// to push later keys past MaxFields), and neither may change which value a
// reader sees or crowd out other keys.
func (f *Fields) add(name string, v []byte) {
	if f.N == MaxFields {
		f.Over = true
		return
	}
	f.F[f.N] = Field{Name: name, Val: v}
	f.N++
}

// addKey is add for a key-set lookup (json, kv): i is the key's index in the
// rule's key set (at most MaxFields, so one bit each). The first value wins by
// one bit test instead of a scan of every captured name; names that come from
// dissect or hand parsers are unique by construction (Compile enforces it), so
// they use add.
func (f *Fields) addKey(i uint8, name string, v []byte) {
	bit := uint32(1) << i
	if f.seen&bit != 0 {
		return
	}
	f.seen |= bit
	f.add(name, v)
}

// addAuto captures a discovered value: first value wins is the caller's job
// (Discovery scans the captured names), and the kind is kept beside the slot.
func (f *Fields) addAuto(name string, v []byte, k Inferred) {
	i := f.N
	f.add(name, v)
	if f.N > i {
		f.Auto |= 1 << uint(i)
		f.Inf[i] = k
	}
}

// Inferred reports how F[i] was read: InfNone for a curated field.
func (f *Fields) Inferred(i int) Inferred {
	if i < 0 || i >= f.N || f.Auto&(1<<uint(i)) == 0 {
		return InfNone
	}
	return f.Inf[i]
}

// mark and restore roll f back to its state on entry to a parser, so a Miss or
// Fail leaves nothing behind (N, Over, Trunc, Auto and the seen bits).
type mark struct {
	n           int
	over, trunc bool
	auto        uint16
	seen        uint32
}

func (f *Fields) mark() mark { return mark{f.N, f.Over, f.Trunc, f.Auto, f.seen} }

func (f *Fields) restore(m mark) {
	f.N, f.Over, f.Trunc, f.Auto, f.seen = m.n, m.over, m.trunc, m.auto, m.seen
}

// Map renders the captures as strings; for tests and diagnostics only.
func (f *Fields) Map() map[string]string {
	m := make(map[string]string, f.N)
	for i := 0; i < f.N; i++ {
		m[f.F[i].Name] = string(f.F[i].Val)
	}
	return m
}
