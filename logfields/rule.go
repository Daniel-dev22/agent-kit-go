package logfields

import (
	"fmt"
	"strings"
)

// Kind is the line parser a rule runs on the message body (after Split).
type Kind uint8

const (
	KindRaw     Kind = iota // no fields: the raw message is the whole record
	KindJSON                // one JSON object per message
	KindKV                  // k=v pairs
	KindDissect             // positional tokenizer(s), optionally chained into kv
	KindHand                // a registered hand-written parser
)

// OutType is the declared type of an emitted field. The set of declared
// (name, type) pairs IS the field catalogue: nothing is discovered by scanning
// data. A type is a promise to the consumer about what the field is MEANT to
// hold; this package neither validates nor converts it, and a value can be
// anything the log line contained. A consumer that needs an integer, a float,
// a boolean, an address or a member of an enum must parse the raw bytes and
// handle failure. Type names are case-sensitive: "Float" is refused.
type OutType uint8

const (
	TypeText OutType = iota
	TypeEnum
	TypeIP
	TypeInt
	TypeFloat // a finite float64 the consumer parses; never validated here
	TypeBool  // exactly true or false; never validated here
	// TypeDuration is a Go-syntax duration ("126.391752ms", "1h2m3s") the consumer
	// converts to integer nanoseconds; never validated here.
	TypeDuration
)

func parseOutType(s string) (OutType, error) {
	switch s {
	case "", "text":
		return TypeText, nil
	case "enum":
		return TypeEnum, nil
	case "ip":
		return TypeIP, nil
	case "int":
		return TypeInt, nil
	case "float":
		return TypeFloat, nil
	case "bool":
		return TypeBool, nil
	case "duration":
		return TypeDuration, nil
	}
	return TypeText, fmt.Errorf("logfields: unknown field type %q", s)
}

// Out is one declared output field.
type Out struct {
	Name string
	Type string // text | enum | ip | int | float | bool | duration
}

// Key maps a source key to an emitted field. Name defaults to From.
type Key struct {
	From string
	Name string
	Type string
}

// Spec is the declarative, version-controlled form of one rule, compiled once
// at start. Options that do not apply to Kind are a compile error, not ignored.
type Spec struct {
	Program string // syslog identifier / unit the rule is keyed on
	Kind    string // json | kv | dissect | hand | raw

	Keys      []Key    // json, kv, and the kv stage after a dissect (requires Then)
	Patterns  []string // dissect tokenizers, tried in order
	Then      string   // dissect only: "kv" runs the last key's value through kv
	Trim      string   // dissect trim_values: none | left | right | all
	TrimChars string   // dissect trim_chars (requires Trim); default " "
	Hand      string   // hand: registered parser name
	MaxDepth  int      // json/kv nesting bound; 0 means DefaultMaxDepth
	Out       []Out    // dissect and hand: declared fields (derived for json/kv)

	// Discover opts a json or kv rule into field discovery (see Discovery);
	// nil leaves the rule exactly as it was. With Discover set Keys may be empty.
	Discover *DiscoverSpec
}

// Options extends compilation. Hand adds parsers; a name that collides with a
// built-in is an error, never a silent replacement.
type Options struct {
	Hand map[string]HandFunc

	// Reserved are name prefixes a discovered key may never take (the caller's
	// envelope namespaces). Curated names are the spec author's business.
	Reserved []string
}

// Rule is one compiled rule. It is immutable and safe for concurrent use; the
// only mutable state lives in the caller's Fields.
type Rule struct {
	program  string
	kind     Kind
	catalog  []OutDecl
	ks       keySet
	maxDepth int
	dis      []*dissect
	chain    bool
	hand     func([]byte, *Fields) Result
	discover bool
	budget   int
	reserved []string
}

// OutDecl is a compiled catalogue entry.
type OutDecl struct {
	Name string
	Type OutType
}

// Program is the program the rule is keyed on.
func (r *Rule) Program() string { return r.program }

// Kind is the parser the rule runs.
func (r *Rule) Kind() Kind { return r.kind }

// Catalog returns a copy of the declared output fields.
func (r *Rule) Catalog() []OutDecl { return append([]OutDecl(nil), r.catalog...) }

// Set is the compiled rule table. Lookup is the per-line rule fetch: one map
// access keyed by the program bytes the header split produced, with no
// allocation (the compiler elides the string conversion in a map index).
type Set struct {
	m map[string]*Rule
}

// Compile validates and compiles specs. Any error names the offending program.
func Compile(specs []Spec, opt *Options) (*Set, error) {
	if opt != nil {
		for name, h := range opt.Hand {
			if _, shadow := builtinHand[name]; shadow {
				return nil, fmt.Errorf("logfields: hand parser %q is built in and cannot be replaced", name)
			}
			if h.Fn == nil || len(h.Names) == 0 {
				return nil, fmt.Errorf("logfields: hand parser %q needs Fn and Names", name)
			}
		}
	}
	s := &Set{m: make(map[string]*Rule, len(specs))}
	for i := range specs {
		sp := &specs[i]
		if sp.Program == "" {
			return nil, fmt.Errorf("logfields: spec %d has no program", i)
		}
		if _, dup := s.m[sp.Program]; dup {
			return nil, fmt.Errorf("logfields: duplicate rule for program %q", sp.Program)
		}
		r, err := compileRule(sp, opt)
		if err != nil {
			return nil, fmt.Errorf("logfields: program %q: %w", sp.Program, err)
		}
		s.m[sp.Program] = r
	}
	return s, nil
}

// Lookup returns the rule for a program, or nil (the line stays raw).
func (s *Set) Lookup(prog []byte) *Rule { return s.m[string(prog)] }

// Len is the number of rules.
func (s *Set) Len() int { return len(s.m) }

// Apply runs the rule on msg, appending captures to out. On Miss and Fail out
// is exactly as it was on entry.
func (r *Rule) Apply(msg []byte, out *Fields) Result {
	switch r.kind {
	case KindJSON:
		return parseJSON(msg, &r.ks, r.maxDepth, out, nil)
	case KindKV:
		return parseKV(msg, &r.ks, r.maxDepth, out, nil)
	case KindDissect:
		for _, d := range r.dis {
			rest, ok := d.match(msg, r.chain, out)
			if !ok {
				continue
			}
			if r.chain {
				parseKV(rest, &r.ks, r.maxDepth, out, nil)
			}
			return Hit
		}
		return Miss
	case KindHand:
		return r.hand(msg, out)
	}
	return Miss
}

func compileRule(sp *Spec, opt *Options) (*Rule, error) {
	r := &Rule{program: sp.Program, maxDepth: sp.MaxDepth}
	if err := r.setDiscover(sp, opt); err != nil {
		return nil, err
	}
	if r.maxDepth == 0 {
		r.maxDepth = DefaultMaxDepth
	}
	if r.maxDepth < 1 {
		return nil, fmt.Errorf("max_depth %d must be positive", sp.MaxDepth)
	}
	usesDepth := sp.Kind == "json" || sp.Kind == "kv" || (sp.Kind == "dissect" && sp.Then == "kv")
	if sp.MaxDepth != 0 && !usesDepth {
		return nil, fmt.Errorf("%s rule takes no max_depth", sp.Kind)
	}
	switch sp.Kind {
	case "raw":
		r.kind = KindRaw
		return r, noStray(sp, "raw", false, false, false, false)
	case "json", "kv":
		r.kind = KindJSON
		if sp.Kind == "kv" {
			r.kind = KindKV
		}
		if len(sp.Keys) == 0 {
			if sp.Discover == nil { // a discovering rule may declare no curated keys
				return nil, fmt.Errorf("%s rule needs keys", sp.Kind)
			}
		}
		if err := noStray(sp, sp.Kind, true, false, false, false); err != nil {
			return nil, err
		}
		return r, r.compileKeys(sp.Keys, nil)
	case "dissect":
		return compileDissectRule(r, sp)
	case "hand":
		r.kind = KindHand
		if err := noStray(sp, "hand", false, false, true, true); err != nil {
			return nil, err
		}
		h, ok := lookupHand(sp.Hand, opt)
		if !ok {
			return nil, fmt.Errorf("unknown hand parser %q", sp.Hand)
		}
		r.hand = h.Fn
		declared := make(map[string]bool, len(sp.Out))
		for _, o := range sp.Out {
			if !contains(h.Names, o.Name) {
				return nil, fmt.Errorf("hand parser %q cannot emit %q", sp.Hand, o.Name)
			}
			if declared[o.Name] {
				return nil, fmt.Errorf("duplicate declared field %q", o.Name)
			}
			declared[o.Name] = true
			t, err := parseOutType(o.Type)
			if err != nil {
				return nil, err
			}
			r.catalog = append(r.catalog, OutDecl{o.Name, t})
		}
		for _, n := range h.Names { // the catalogue must be everything the parser can emit
			if !declared[n] {
				return nil, fmt.Errorf("hand parser %q emits %q: declare it in out", sp.Hand, n)
			}
		}
		return r, r.checkCap()
	}
	return nil, fmt.Errorf("unknown kind %q", sp.Kind)
}

func compileDissectRule(r *Rule, sp *Spec) (*Rule, error) {
	r.kind = KindDissect
	if len(sp.Patterns) == 0 {
		return nil, fmt.Errorf("dissect rule needs patterns")
	}
	if err := noStray(sp, "dissect", true, true, false, true); err != nil {
		return nil, err
	}
	if sp.TrimChars != "" && (sp.Trim == "" || sp.Trim == "none") {
		return nil, fmt.Errorf("trim_chars needs trim_values left, right or all")
	}
	trim, err := ParseTrimMode(sp.Trim)
	if err != nil {
		return nil, err
	}
	chars := sp.TrimChars
	if chars == "" {
		chars = " "
	}
	switch sp.Then {
	case "":
		if len(sp.Keys) > 0 {
			return nil, fmt.Errorf("dissect keys need then: kv (they would be ignored)")
		}
	case "kv":
		r.chain = true
		if len(sp.Keys) == 0 {
			return nil, fmt.Errorf("dissect then kv needs keys")
		}
	default:
		return nil, fmt.Errorf("dissect then %q unsupported (kv only)", sp.Then)
	}
	declared := make(map[string]OutType, len(sp.Out))
	for _, o := range sp.Out {
		t, err := parseOutType(o.Type)
		if err != nil {
			return nil, err
		}
		if _, dup := declared[o.Name]; dup {
			return nil, fmt.Errorf("duplicate declared field %q", o.Name)
		}
		declared[o.Name] = t
		r.catalog = append(r.catalog, OutDecl{o.Name, t})
	}
	for _, p := range sp.Patterns {
		d, err := compileDissect(p, trim, chars)
		if err != nil {
			return nil, err
		}
		if r.chain { // the chained value feeds kv and is not emitted by the tokenizer
			d.keys[len(d.keys)-1].skip = true
		}
		for _, n := range d.names() {
			if _, ok := declared[n]; !ok {
				return nil, fmt.Errorf("pattern %q emits undeclared field %q", p, n)
			}
		}
		r.dis = append(r.dis, d)
	}
	if r.chain {
		if err := r.compileKeys(sp.Keys, declared); err != nil {
			return nil, err
		}
	}
	return r, r.checkCap()
}

func contains(ss []string, s string) bool {
	for _, x := range ss {
		if x == s {
			return true
		}
	}
	return false
}

// lookupHand finds a built-in or an Options parser; Compile has already
// refused any collision between the two.
func lookupHand(name string, opt *Options) (HandFunc, bool) {
	if h, ok := builtinHand[name]; ok {
		return h, true
	}
	if opt != nil {
		h, ok := opt.Hand[name]
		return h, ok
	}
	return HandFunc{}, false
}

// compileKeys fills the keySet and the catalogue. When declared is non-nil the
// kv stage of a chained rule shares the dissect declarations.
func (r *Rule) compileKeys(keys []Key, declared map[string]OutType) error {
	if len(keys)+len(r.catalog) > MaxFields {
		return fmt.Errorf("declares %d fields, MaxFields is %d", len(keys)+len(r.catalog), MaxFields)
	}
	pairs := make([][2]string, len(keys))
	seenName := make(map[string]bool, len(keys))
	seenFrom := make(map[string]bool, len(keys))
	// A kv stage tokenises on space and '=', so a source key holding one could never
	// match. A JSON member name is compared byte for byte against the raw (still escaped) bytes of
	// the document, so a space, tab or '=' in it is legal and matches; a '"' or a backslash could
	// only appear escaped there (json.go never matches an escaped key), so both are refused.
	never := " =\t\""
	if r.kind == KindJSON {
		never = "\"\\"
	}
	for i, k := range keys {
		if k.From == "" || strings.ContainsAny(k.From, never) {
			return fmt.Errorf("key %d: source name %q is empty or can never match", i, k.From)
		}
		if seenFrom[k.From] {
			return fmt.Errorf("source key %q listed twice", k.From)
		}
		seenFrom[k.From] = true
		name := k.Name
		if name == "" {
			name = k.From
		}
		if seenName[name] {
			return fmt.Errorf("duplicate emitted field %q", name)
		}
		seenName[name] = true
		if _, clash := declared[name]; clash {
			return fmt.Errorf("kv key %q collides with a dissect field", name)
		}
		t, err := parseOutType(k.Type)
		if err != nil {
			return err
		}
		pairs[i] = [2]string{k.From, name}
		r.catalog = append(r.catalog, OutDecl{name, t})
	}
	r.ks = newKeySet(pairs)
	return r.checkCap()
}

func (r *Rule) checkCap() error {
	if len(r.catalog) > MaxFields {
		return fmt.Errorf("declares %d fields, MaxFields is %d", len(r.catalog), MaxFields)
	}
	return nil
}

// noStray rejects options that do not belong to kind, so a typo is an error at
// start instead of a silently ignored setting.
func noStray(sp *Spec, kind string, keys, patterns, hand, out bool) error {
	switch {
	case !keys && len(sp.Keys) > 0:
		return fmt.Errorf("%s rule takes no keys", kind)
	case !patterns && (len(sp.Patterns) > 0 || sp.Then != "" || sp.Trim != "" || sp.TrimChars != ""):
		return fmt.Errorf("%s rule takes no dissect options", kind)
	case !hand && sp.Hand != "":
		return fmt.Errorf("%s rule takes no hand parser", kind)
	case !out && len(sp.Out) > 0:
		return fmt.Errorf("%s rule derives its fields; remove out", kind)
	}
	return nil
}
