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

// maxPredict bounds the key-order predictor: positions past it fall back to the
// verdict map.
const maxPredict = 64

// maxLinearCatalog is the curated-name count up to which the collision check is a
// scan of a short slice (length filter, then memeq) instead of a map lookup.
const maxLinearCatalog = 8

// Discovery is the per-goroutine state of discovery for one rule.
//
// names maps a key to its verdict: a value >= 0 is the id of an interned name
// (an index into ents), a value < 0 is ^i for the refused name negs[i]. Ids exist
// only for admitted names, so the per-line duplicate check is one stamp compare
// (seen[id] == gen) and a line that did not Hit rolls back by truncating ents.
//
// pred is a key-order predictor: a log source emits the same keys in the same
// order, so the verdict for the n-th discovery lookup of a line is usually the
// one the n-th lookup of the previous line got, and comparing the key bytes with
// that name replaces hashing the key. A wrong or stale guess only costs the
// compare: the map is still the authority.
type Discovery struct {
	budget      int
	perLine     int
	reserved    []string
	catalog     map[string]struct{}
	catalogList []string // the curated names when there are at most maxLinearCatalog of them
	names       map[string]int32
	bloom       [4]uint64 // a set bit per key ever put in names; never cleared (a rollback leaves a false positive, which only costs the probe)
	ents        []string  // interned names by id; len is the budget in use
	negs        []string  // refused names held in names, bounded by budget
	seen        []uint32  // per id: the line generation that last captured it
	gen         uint32
	lastID      int32
	pred        []int32
	pos         int
	lineN       int
	added       []string          // names newly interned on the current line, for rollbackLine
	spare       map[string]string // names rolled back, kept (at most budget) so re-interning allocates nothing
	stats       DiscoveryStats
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
		names:    make(map[string]int32, 2*r.budget),
		ents:     make([]string, 0, r.budget),
		negs:     make([]string, 0, r.budget),
		seen:     make([]uint32, r.budget),
		pred:     make([]int32, 0, maxPredict),
		spare:    make(map[string]string, r.budget),
	}
	for _, c := range r.catalog {
		d.catalog[c.Name] = struct{}{}
	}
	if len(d.catalog) <= maxLinearCatalog {
		d.catalogList = make([]string, 0, len(d.catalog))
		for n := range d.catalog {
			d.catalogList = append(d.catalogList, n)
		}
	}
	d.stats.Budget = r.budget
	return d
}

// Stats returns a snapshot of the counters.
func (d *Discovery) Stats() DiscoveryStats {
	s := d.stats
	s.Names = len(d.ents)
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
	d.seen[d.lastID] = 0
}

// rollbackLine undoes a line that did not Hit: the names it interned are
// forgotten and the counters return to s0. The negative cache is left alone;
// it is bounded. The interned names are the tail of ents (refused names take no
// id), so forgetting them is a truncation; a predictor entry that still points
// at one fails its name compare and falls back to the map.
func (d *Discovery) rollbackLine(s0 DiscoveryStats) {
	for _, n := range d.added {
		delete(d.names, n)
		if len(d.spare) < d.budget { // keep the string so a recurring Miss line re-interns without allocating
			d.spare[n] = n
		}
	}
	d.ents = d.ents[:len(d.ents)-len(d.added)]
	d.stats = s0
}

// Names returns the interned names (in no order); for diagnostics.
func (d *Discovery) Names() []string {
	return append(make([]string, 0, len(d.ents)), d.ents...)
}

// ApplyDiscover is Apply plus discovery: keys the rule did not declare are
// captured under their own name after the curated ones. With a nil d, or a rule
// that does not discover, it is exactly Apply. A line that does not Hit leaves
// no trace in d: its interned names and counters are rolled back.
func (r *Rule) ApplyDiscover(msg []byte, out *Fields, d *Discovery) Result {
	if d == nil || !r.discover {
		return r.Apply(msg, out)
	}
	d.lineN, d.pos = 0, 0
	d.added = d.added[:0]
	if d.gen++; d.gen == 0 { // wrapped: no stale stamp may equal the new generation
		clear(d.seen)
		d.gen = 1
	}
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
	id, ok := d.admit(key)
	if !ok {
		return "", false
	}
	if d.seen[id] == d.gen { // the first value wins
		return "", false
	}
	if d.lineN >= d.perLine || out.N >= MaxFields {
		d.stats.LineCapped++ // not out.Over: that flag means the curated MaxFields cap
		return "", false
	}
	d.seen[id] = d.gen
	d.lastID = id
	d.lineN++
	return d.ents[id], true
}

// keyBit maps a key to one of 256 filter bits from its length, first, middle and
// last bytes: cheap, and enough to tell the keys of one source apart.
func keyBit(key []byte) uint {
	n := len(key)
	if n == 0 {
		return 0
	}
	return (uint(n)*131 + uint(key[0])*31 + uint(key[n>>1])*17 + uint(key[n-1])*7) & 255
}

// predict records v as the verdict the lookup at position pos got, for the next
// line to try first.
func (d *Discovery) predict(pos int, v int32) {
	switch {
	case pos < len(d.pred):
		d.pred[pos] = v
	case pos < maxPredict && pos == len(d.pred):
		d.pred = append(d.pred, v)
	}
}

// admit returns the id of the interned name for key, or false. The key-order
// predictor is tried first (a length check and one memeq); the map index then
// converts the key without allocating, and only a first sight of a valid name
// allocates.
func (d *Discovery) admit(key []byte) (int32, bool) {
	pos := d.pos
	d.pos++
	if pos < len(d.pred) {
		if p := d.pred[pos]; p >= 0 {
			if int(p) < len(d.ents) && d.ents[p] == string(key) {
				return p, true
			}
		} else if i := int(^p); i < len(d.negs) && d.negs[i] == string(key) {
			d.stats.Rejected++
			return 0, false
		}
	}
	b := keyBit(key)
	if d.bloom[b>>6]&(1<<(b&63)) != 0 { // a clear bit proves the key was never stored: skip the hash and the probe
		if v, hit := d.names[string(key)]; hit {
			d.predict(pos, v)
			if v < 0 {
				d.stats.Rejected++
				return 0, false
			}
			return v, true
		}
	}
	if len(d.ents) >= d.budget {
		d.stats.OverBudget++
		return 0, false
	}
	if !d.allowed(key) {
		d.stats.Rejected++
		if len(d.negs) < d.budget { // a bounded negative cache; past it the check just reruns
			s := string(key)
			v := ^int32(len(d.negs))
			d.negs = append(d.negs, s)
			d.names[s] = v
			d.bloom[b>>6] |= 1 << (b & 63)
			d.predict(pos, v)
		}
		return 0, false
	}
	var name string
	if s, ok := d.spare[string(key)]; ok { // a name a rolled-back line interned: reuse its string
		name = s
		delete(d.spare, s)
	} else {
		name = string(key)
	}
	id := int32(len(d.ents))
	d.ents = append(d.ents, name)
	d.names[name] = id
	d.bloom[b>>6] |= 1 << (b & 63)
	if len(d.ents) >= d.budget { // spare is only read while a slot is free: release its dead strings
		clear(d.spare)
	}
	d.added = append(d.added, name)
	d.predict(pos, id)
	return id, true
}

// allowed applies the name policy, cheapest test first: shape, reserved
// prefixes, a collision with a curated name, then the secret-looking needles.
func (d *Discovery) allowed(key []byte) bool {
	if !validName(key) {
		return false
	}
	for _, p := range d.reserved {
		if len(key) >= len(p) && string(key[:len(p)]) == p {
			return false
		}
	}
	if d.catalogList != nil {
		for _, n := range d.catalogList {
			if len(n) == len(key) && n == string(key) {
				return false
			}
		}
	} else if _, curated := d.catalog[string(key)]; curated {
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

// secretByFirst groups secretNeedles by their first letter, so one pass over a
// key tries only the needles that can start at each position (a letter that
// begins no needle costs one table load) instead of rescanning the key once
// per needle.
var secretByFirst = func() (t [26][]string) {
	for _, n := range secretNeedles {
		t[n[0]-'a'] = append(t[n[0]-'a'], n)
	}
	return t
}()

// secretLooking reports whether key holds any secretNeedles entry, ignoring
// ASCII case.
func secretLooking(key []byte) bool {
	for i, c := range key {
		c |= 0x20 // folds A-Z onto a-z; a byte that is not a letter falls outside a-z or is skipped below
		if c < 'a' || c > 'z' {
			continue
		}
		for _, n := range secretByFirst[c-'a'] {
			if hasPrefixFold(key[i:], n) {
				return true
			}
		}
	}
	return false
}

// hasPrefixFold reports whether b starts with the lower-case needle, ignoring ASCII case.
func hasPrefixFold(b []byte, needle string) bool {
	if len(b) < len(needle) {
		return false
	}
	for j := 0; j < len(needle); j++ {
		c := b[j]
		if c >= 'A' && c <= 'Z' {
			c += 'a' - 'A'
		}
		if c != needle[j] {
			return false
		}
	}
	return true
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
