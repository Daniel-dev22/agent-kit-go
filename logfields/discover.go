package logfields

import "fmt"

// Discovery turns on opt-in field discovery for a json or kv rule: keys the
// rule did not declare are captured under their own name, inside a per-rule
// budget, beside the curated captures. Discovery is a caller-owned value (one
// per goroutine per rule, like Fields) because the rule itself stays immutable
// and shared. The agent bounds memory here; the authoritative budget, the
// overflow bag and the catalogue belong to the ingest side.
//
// A discovered key is admitted only when its name is a valid field name
// (^[A-Za-z][A-Za-z0-9_.-]{0,63}$), carries none of the reserved envelope
// prefixes the caller supplied, does not look like a secret, and is not the
// name of a curated field of the same rule. The verdict for a name is made once
// and cached, so a warm line allocates nothing; a line whose keys are all
// known, rejected or over budget allocates nothing either.

// DefaultDiscoverBudget is the number of distinct names one rule may intern.
const DefaultDiscoverBudget = 64

// MaxDiscoverBudget is the largest budget a rule may ask for; it bounds the
// verdict map NewDiscovery pre-sizes.
const MaxDiscoverBudget = 1024

// maxDiscoverName bounds a discovered name; it mirrors the ingest registry.
const maxDiscoverName = 64

// DiscoverSpec opts a json or kv rule into discovery.
type DiscoverSpec struct {
	// Budget caps the distinct names the rule interns. 0 means
	// DefaultDiscoverBudget; a negative value or one above MaxDiscoverBudget is
	// a compile error.
	Budget int
}

// Inferred is the value kind a discovery capture was read as. It is a hint
// taken from the JSON token (or the shape of a kv value), never a promise.
type Inferred uint8

const (
	InfNone   Inferred = iota // a curated field: its declared type applies
	InfString                 // a quoted string
	InfInt                    // an integer literal
	InfFloat                  // a number with a fraction or an exponent
	InfBool                   // true or false
)

// DiscoveryStats are the counters of one Discovery.
type DiscoveryStats struct {
	Names      int    // distinct names interned (the budget in use)
	Budget     int    // the budget
	OverBudget uint64 // captures dropped because the budget was full
	Rejected   uint64 // captures dropped by the name policy
	LineCapped uint64 // captures dropped because the line had no free slot
}

type verdict struct {
	name string
	ok   bool
}

// Discovery is the per-goroutine state of discovery for one rule.
type Discovery struct {
	budget   int
	perLine  int
	reserved []string
	catalog  map[string]struct{}
	names    map[string]verdict
	accepted int
	rejected int // negative verdicts held in names, bounded by budget
	lineN    int
	added    []string          // names newly interned on the current line, for rollbackLine
	spare    map[string]string // names rolled back, kept (at most budget) so re-interning allocates nothing
	stats    DiscoveryStats
}

// setDiscover validates and records the rule's discovery options.
func (r *Rule) setDiscover(sp *Spec, opt *Options) error {
	if sp.Discover == nil {
		return nil
	}
	if sp.Kind != "json" && sp.Kind != "kv" {
		return fmt.Errorf("%s rule cannot discover keys: only json and kv", sp.Kind)
	}
	b := sp.Discover.Budget
	if b < 0 {
		return fmt.Errorf("discover budget %d must not be negative", b)
	}
	if b > MaxDiscoverBudget {
		return fmt.Errorf("discover budget %d exceeds the maximum %d", b, MaxDiscoverBudget)
	}
	if b == 0 {
		b = DefaultDiscoverBudget
	}
	r.discover, r.budget = true, b
	if opt != nil {
		r.reserved = append([]string(nil), opt.Reserved...)
	}
	return nil
}

// NewDiscovery returns the state for r, or nil when r has no discovery.
func (r *Rule) NewDiscovery() *Discovery {
	if !r.discover {
		return nil
	}
	d := &Discovery{
		budget:   r.budget,
		perLine:  MaxFields - len(r.catalog),
		reserved: r.reserved,
		catalog:  make(map[string]struct{}, len(r.catalog)),
		names:    make(map[string]verdict, 2*r.budget),
		spare:    make(map[string]string, r.budget),
	}
	for _, c := range r.catalog {
		d.catalog[c.Name] = struct{}{}
	}
	d.stats.Budget = r.budget
	return d
}

// Stats returns a snapshot of the counters.
func (d *Discovery) Stats() DiscoveryStats {
	s := d.stats
	s.Names = d.accepted
	return s
}

// RestoreCounters sets OverBudget, Rejected and LineCapped back to s (a
// snapshot taken earlier from Stats). Names is a gauge derived from the interned
// set and is ignored, so interned names stay interned.
func (d *Discovery) RestoreCounters(s DiscoveryStats) {
	d.stats.OverBudget = s.OverBudget
	d.stats.Rejected = s.Rejected
	d.stats.LineCapped = s.LineCapped
}

// release gives back the slot taken by a key whose value then proved unreadable
// (a bad escape): the line may still capture a later, valid value of that key.
// The name itself is a valid name, so it stays interned, bounded by the budget,
// and counts in Names; Rejected is reserved for the name policy, so it is not
// incremented here.
func (d *Discovery) release() {
	d.lineN--
}

// rollbackLine undoes a line that did not Hit: the names it interned are
// forgotten and the counters return to s0. The negative cache is left alone;
// it is bounded.
func (d *Discovery) rollbackLine(s0 DiscoveryStats) {
	for _, n := range d.added {
		delete(d.names, n)
		if len(d.spare) < d.budget { // keep the string so a recurring Miss line re-interns without allocating
			d.spare[n] = n
		}
	}
	d.accepted -= len(d.added)
	d.stats = s0
}

// Names returns the interned names (in no order); for diagnostics.
func (d *Discovery) Names() []string {
	out := make([]string, 0, d.accepted)
	for _, v := range d.names {
		if v.ok {
			out = append(out, v.name)
		}
	}
	return out
}

// ApplyDiscover is Apply plus discovery: keys the rule did not declare are
// captured under their own name after the curated ones. With a nil d, or a rule
// that does not discover, it is exactly Apply. A line that does not Hit leaves
// no trace in d: its interned names and counters are rolled back.
func (r *Rule) ApplyDiscover(msg []byte, out *Fields, d *Discovery) Result {
	if d == nil || !r.discover {
		return r.Apply(msg, out)
	}
	d.lineN = 0
	d.added = d.added[:0]
	s0 := d.stats
	var res Result
	switch r.kind {
	case KindJSON:
		res = parseJSON(msg, &r.ks, r.maxDepth, out, d)
	case KindKV:
		res = parseKV(msg, &r.ks, r.maxDepth, out, d)
	default:
		return r.Apply(msg, out)
	}
	if res != Hit {
		d.rollbackLine(s0)
	}
	return res
}

// slot decides whether the value of key is captured: it returns the canonical
// name and true when the key is admitted, new on this line and a slot is free.
// The caller then reads the value (unescaping only now, so a rejected key costs
// nothing) and calls out.addAuto. A dropped key is counted and the line goes on.
func (d *Discovery) slot(key []byte, out *Fields) (string, bool) {
	name, ok := d.admit(key)
	if !ok {
		return "", false
	}
	for i := 0; i < out.N; i++ {
		if out.F[i].Name == name { // the first value wins
			return "", false
		}
	}
	if d.lineN >= d.perLine || out.N >= MaxFields {
		d.stats.LineCapped++ // not out.Over: that flag means the curated MaxFields cap
		return "", false
	}
	d.lineN++
	return name, true
}

// admit returns the canonical name for key, or false. The map index converts
// the key without allocating; only a first sight of a valid name allocates.
func (d *Discovery) admit(key []byte) (string, bool) {
	if v, hit := d.names[string(key)]; hit {
		if !v.ok {
			d.stats.Rejected++
		}
		return v.name, v.ok
	}
	if d.accepted >= d.budget {
		d.stats.OverBudget++
		return "", false
	}
	if !d.allowed(key) {
		d.stats.Rejected++
		if d.rejected < d.budget { // a bounded negative cache; past it the check just reruns
			d.rejected++
			d.names[string(key)] = verdict{}
		}
		return "", false
	}
	var name string
	if s, ok := d.spare[string(key)]; ok { // a name a rolled-back line interned: reuse its string
		name = s
		delete(d.spare, s)
	} else {
		name = string(key)
	}
	d.names[name] = verdict{name: name, ok: true}
	d.accepted++
	if d.accepted >= d.budget { // spare is only read while a slot is free: release its dead strings
		clear(d.spare)
	}
	d.added = append(d.added, name)
	return name, true
}

func (d *Discovery) allowed(key []byte) bool {
	if !validName(key) {
		return false
	}
	for _, p := range d.reserved {
		if len(key) >= len(p) && string(key[:len(p)]) == p {
			return false
		}
	}
	if _, curated := d.catalog[string(key)]; curated {
		return false
	}
	return !secretLooking(key)
}

// validName is ^[A-Za-z][A-Za-z0-9_.-]{0,63}$ without a regexp.
func validName(key []byte) bool {
	if len(key) == 0 || len(key) > maxDiscoverName {
		return false
	}
	for i, c := range key {
		switch {
		case c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z':
		case i > 0 && (c >= '0' && c <= '9' || c == '_' || c == '.' || c == '-'):
		default:
			return false
		}
	}
	return true
}

// secretNeedles mirrors the ingest default-deny for secret-looking names:
// (?i)(pass(word|wd)?|secret|token|api[_-]?key|authori[sz]ation|cookie|
// credential|private[_-]?key|session[_-]?id|bearer), expanded to literals.
var secretNeedles = [...]string{
	"pass", "secret", "token", "apikey", "api_key", "api-key",
	"authorization", "authorisation", "cookie", "credential",
	"privatekey", "private_key", "private-key",
	"sessionid", "session_id", "session-id", "bearer",
}

func secretLooking(key []byte) bool {
	for _, n := range secretNeedles {
		if containsFold(key, n) {
			return true
		}
	}
	return false
}

// containsFold reports whether key holds the lower-case needle, ignoring ASCII case.
func containsFold(key []byte, needle string) bool {
	for i := 0; i+len(needle) <= len(key); i++ {
		j := 0
		for ; j < len(needle); j++ {
			c := key[i+j]
			if c >= 'A' && c <= 'Z' {
				c += 'a' - 'A'
			}
			if c != needle[j] {
				break
			}
		}
		if j == len(needle) {
			return true
		}
	}
	return false
}

// inferLiteral classifies a validated JSON literal token: InfNone for null.
func inferLiteral(t []byte) Inferred {
	switch string(t) {
	case "null":
		return InfNone
	case "true", "false":
		return InfBool
	}
	return inferNumber(t)
}

// inferNumber classifies an unquoted token that is already a valid JSON number.
func inferNumber(t []byte) Inferred {
	for _, c := range t {
		if c == '.' || c == 'e' || c == 'E' {
			return InfFloat
		}
	}
	return InfInt
}

// inferKV classifies an unquoted kv value by its shape.
func inferKV(v []byte) Inferred {
	switch string(v) {
	case "true", "false":
		return InfBool
	}
	if validNumber(v) {
		return inferNumber(v)
	}
	return InfString
}
