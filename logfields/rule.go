package logfields

import (
	"fmt"
	"slices"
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
// data, and a type is a promise to the consumer, not a coercion done here.
type OutType uint8

const (
	TypeText OutType = iota
	TypeEnum
	TypeIP
	TypeInt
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
	}
	return TypeText, fmt.Errorf("logfields: unknown field type %q", s)
}

// Out is one declared output field.
type Out struct {
	Name string
	Type string // text | enum | ip | int
}

// Key maps a source key to an emitted field. Name defaults to From.
type Key struct {
	From string
	Name string
	Type string
}

// Spec is the declarative, version-controlled form of one rule, compiled once
// at start. Fields that do not apply to Kind must be zero.
type Spec struct {
	Program string // syslog identifier / unit the rule is keyed on
	Kind    string // json | kv | dissect | hand | raw

	Keys      []Key    // json, kv, and the kv stage after a dissect
	Patterns  []string // dissect tokenizers, tried in order
	Then      string   // dissect only: "kv" runs the last key's value through kv
	Trim      string   // dissect trim_values: none | left | right | all
	TrimChars string   // dissect trim_chars; default " "
	Hand      string   // hand: registered parser name
	MaxDepth  int      // json/kv nesting bound; 0 means DefaultMaxDepth
	Out       []Out    // dissect and hand: declared fields (derived for json/kv)
}

// Options extends compilation. Hand adds to (and may not shadow) the built-ins.
type Options struct {
	Hand map[string]HandFunc
}

// Rule is one compiled rule. It is immutable and safe for concurrent use; the
// only mutable state lives in the caller's Fields.
type Rule struct {
	Program  string
	Kind     Kind
	Catalog  []OutDecl
	ks       keySet
	maxDepth int
	dis      []*dissect
	chain    bool
	hand     func([]byte, *Fields) Result
}

// OutDecl is a compiled catalogue entry.
type OutDecl struct {
	Name string
	Type OutType
}

// Set is the compiled rule table. Lookup is the per-line rule fetch: one map
// access keyed by the program bytes the header split produced, with no
// allocation (the compiler elides the string conversion in a map index).
type Set struct {
	m map[string]*Rule
}

// Compile validates and compiles specs. Any error names the offending program.
func Compile(specs []Spec, opt *Options) (*Set, error) {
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

// Apply runs the rule on msg, appending captures to out.
func (r *Rule) Apply(msg []byte, out *Fields) Result {
	switch r.Kind {
	case KindJSON:
		return parseJSON(msg, &r.ks, r.maxDepth, out)
	case KindKV:
		return parseKV(msg, &r.ks, r.maxDepth, out)
	case KindDissect:
		for _, d := range r.dis {
			rest, ok := d.match(msg, r.chain, out)
			if !ok {
				continue
			}
			if r.chain {
				parseKV(rest, &r.ks, r.maxDepth, out)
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
	r := &Rule{Program: sp.Program, maxDepth: sp.MaxDepth}
	if r.maxDepth == 0 {
		r.maxDepth = DefaultMaxDepth
	}
	if r.maxDepth < 1 {
		return nil, fmt.Errorf("max_depth %d must be positive", sp.MaxDepth)
	}
	switch sp.Kind {
	case "raw":
		r.Kind = KindRaw
		return r, noStray(sp, "raw", false, false, false, false)
	case "json", "kv":
		r.Kind = KindJSON
		if sp.Kind == "kv" {
			r.Kind = KindKV
		}
		if len(sp.Keys) == 0 {
			return nil, fmt.Errorf("%s rule needs keys", sp.Kind)
		}
		if err := noStray(sp, sp.Kind, true, false, false, false); err != nil {
			return nil, err
		}
		return r, r.compileKeys(sp.Keys, nil)
	case "dissect":
		r.Kind = KindDissect
		if len(sp.Patterns) == 0 {
			return nil, fmt.Errorf("dissect rule needs patterns")
		}
		if err := noStray(sp, "dissect", true, true, false, false); err != nil {
			return nil, err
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
		case "kv":
			r.chain = true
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
			r.Catalog = append(r.Catalog, OutDecl{o.Name, t})
		}
		for _, p := range sp.Patterns {
			d, err := compileDissect(p, trim, chars)
			if err != nil {
				return nil, err
			}
			if r.chain {
				d.keys[len(d.keys)-1].skip = true // the chained value is not emitted by the tokenizer
			}
			for _, n := range d.names() {
				if _, ok := declared[n]; !ok && !(r.chain && n == d.keys[len(d.keys)-1].name) {
					return nil, fmt.Errorf("pattern %q emits undeclared field %q", p, n)
				}
			}
			r.dis = append(r.dis, d)
		}
		if r.chain {
			if len(sp.Keys) == 0 {
				return nil, fmt.Errorf("dissect then kv needs keys")
			}
			if err := r.compileKeys(sp.Keys, declared); err != nil {
				return nil, err
			}
		}
		return r, r.checkCap()
	case "hand":
		r.Kind = KindHand
		if err := noStray(sp, "hand", false, false, true, true); err != nil {
			return nil, err
		}
		h, ok := lookupHand(sp.Hand, opt)
		if !ok {
			return nil, fmt.Errorf("unknown hand parser %q", sp.Hand)
		}
		r.hand = h.Fn
		names := h.Names
		for _, o := range sp.Out {
			if !slices.Contains(names, o.Name) {
				return nil, fmt.Errorf("hand parser %q cannot emit %q", sp.Hand, o.Name)
			}
			t, err := parseOutType(o.Type)
			if err != nil {
				return nil, err
			}
			r.Catalog = append(r.Catalog, OutDecl{o.Name, t})
		}
		if len(sp.Out) == 0 {
			return nil, fmt.Errorf("hand rule must declare its output fields")
		}
		return r, r.checkCap()
	}
	return nil, fmt.Errorf("unknown kind %q", sp.Kind)
}

func lookupHand(name string, opt *Options) (HandFunc, bool) {
	if opt != nil {
		if h, ok := opt.Hand[name]; ok {
			return h, true
		}
	}
	h, ok := builtinHand[name]
	return h, ok
}

// compileKeys fills the keySet and the catalogue. When declared is non-nil the
// kv stage of a chained rule shares the dissect declarations.
func (r *Rule) compileKeys(keys []Key, declared map[string]OutType) error {
	pairs := make([][2]string, len(keys))
	seen := make(map[string]bool, len(keys))
	for i, k := range keys {
		if k.From == "" {
			return fmt.Errorf("key %d has no source name", i)
		}
		name := k.Name
		if name == "" {
			name = k.From
		}
		if seen[name] {
			return fmt.Errorf("duplicate emitted field %q", name)
		}
		seen[name] = true
		if _, clash := declared[name]; clash {
			return fmt.Errorf("kv key %q collides with a dissect field", name)
		}
		t, err := parseOutType(k.Type)
		if err != nil {
			return err
		}
		pairs[i] = [2]string{k.From, name}
		r.Catalog = append(r.Catalog, OutDecl{name, t})
	}
	r.ks = newKeySet(pairs)
	return r.checkCap()
}

func (r *Rule) checkCap() error {
	if len(r.Catalog) > MaxFields {
		return fmt.Errorf("declares %d fields, MaxFields is %d", len(r.Catalog), MaxFields)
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
	case !out && !patterns && len(sp.Out) > 0:
		return fmt.Errorf("%s rule derives its fields; remove out", kind)
	}
	return nil
}
