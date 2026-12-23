package logfields

import (
	"fmt"
	"reflect"
	"sort"
	"strings"
	"testing"
)

// discReserved are the envelope namespaces a discovered key may never take.
var discReserved = []string{"log.", "hostlogs.", "error.", "host.", "service."}

// discKeys are the curated captures every discovery rule in this file carries:
// severity and log.message are emitted names, status is a plain curated name.
func discKeys() []Key {
	return []Key{{From: "level", Name: "severity"}, {From: "msg", Name: "log.message"}, {From: "status"}}
}

// discRule compiles one json or kv rule with discovery and returns it.
func discRule(tb testing.TB, kind string, budget int) *Rule {
	tb.Helper()
	s, err := Compile([]Spec{{Program: "app", Kind: kind, Keys: discKeys(), Discover: &DiscoverSpec{Budget: budget}}}, &Options{Reserved: discReserved})
	if err != nil {
		tb.Fatal(err)
	}
	return s.Lookup([]byte("app"))
}

// discCurated copies the curated captures of f (the ones with no inferred kind).
func discCurated(f *Fields) map[string]string {
	m := make(map[string]string, f.N)
	for i := 0; i < f.N; i++ {
		if f.Inferred(i) == InfNone {
			m[f.F[i].Name] = string(f.F[i].Val)
		}
	}
	return m
}

// discIndex returns the slot of name in f, or -1.
func discIndex(f *Fields, name string) int {
	for i := 0; i < f.N; i++ {
		if f.F[i].Name == name {
			return i
		}
	}
	return -1
}

var discJSONCorpus = []string{
	`{"level":"info","msg":"hello","status":200,"user":"alice"}`,
	`{"level":"warn","msg":"slow down","status":429,"nested":{"level":"x","status":1},"arr":[1,2,{"msg":"n"}]}`,
	`{"level":"error","msg":"esc \"q\" é \\ \n","status":500,"path":"/a/b"}`,
	`{"level":"info","level":"debug","msg":"dup","status":200,"status":201}`,
	`{"level":null,"msg":"nullish","status":null,"other":null}`,
	`{"level":"info","msg":"n","count":42,"ratio":1.5,"exp":1e3,"ok":true,"off":false,"s":"42"}`,
	`{"level":"info","msg":"trunc","x":"unterminated`,
	`{"level":"info","msg":"bad",}`,
	`not json at all`,
	`{}`,
	`{"msg":"emoji 😀","status":200,"deep":{"a":{"b":{"c":1}}}}`,
	`{"level":"info","msg":"n","password":"p","log.x":1,"status":200,"x y":1}`,
	`{"level":"info","msg":"nA","status":200,"unicodeKeyA":1}`,
}

var discKVCorpus = []string{
	`level=info msg="hello world" status=200 user=alice`,
	`level=warn msg=slow status=429 request_id=abc-1 duration=1.5s`,
	`level=error msg="quote \"inside\" here" status=500 path=/x`,
	`msg=done level=info level=debug status=200`,
	`level=info msg=x status= empty=`,
	`level=info msg=x tags=[a b c] status=204 nested={a=1}`,
	`"stray quote free text level=info msg=ok`,
	`level=info msg=ok status=200 count=42 ratio=4.2 ok=true`,
	`level=info msg=trunc user="unterminated`,
	`hello world no pairs`,
	`level=info msg="esc A \\ ok" status=200 password=hunter2`,
}

// TestDiscoverDifferentialCuratedMatchesApply pins that discovery never changes
// what the curated fields or the Result class say, and that Apply never discovers.
func TestDiscoverDifferentialCuratedMatchesApply(t *testing.T) {
	for kind, corpus := range map[string][]string{"json": discJSONCorpus, "kv": discKVCorpus} {
		if len(corpus) < 8 {
			t.Fatalf("%s corpus has %d lines, want at least 8", kind, len(corpus))
		}
		r := discRule(t, kind, 0)
		d := r.NewDiscovery()
		var fa, fd Fields
		for i, line := range corpus {
			msg := []byte(line)
			fa.Reset()
			fd.Reset()
			resA := r.Apply(msg, &fa)
			resD := r.ApplyDiscover(msg, &fd, d)
			if fa.Auto != 0 {
				t.Errorf("%s line %d: Apply discovered fields (Auto=%b)", kind, i, fa.Auto)
			}
			if resA == Fail && resD != Fail {
				t.Errorf("%s line %d: Fail degraded to %v with discovery: %q", kind, i, resD, line)
			}
			if resA == Hit && resD != Hit {
				t.Errorf("%s line %d: Hit degraded to %v with discovery: %q", kind, i, resD, line)
			}
			if kind == "kv" && (resA == Miss) != (resD == Miss) {
				t.Errorf("kv line %d: Apply %v but ApplyDiscover %v: %q", i, resA, resD, line)
			}
			if got, want := discCurated(&fd), discCurated(&fa); !reflect.DeepEqual(got, want) {
				t.Errorf("%s line %d: curated differ\n discover: %v\n apply:    %v\n line: %q", kind, i, got, want, line)
			}
		}
	}
}

// TestDiscoverJSONValueKinds pins the inferred kind of each discovered JSON value.
func TestDiscoverJSONValueKinds(t *testing.T) {
	r := discRule(t, "json", 0)
	d := r.NewDiscovery()
	var f Fields
	f.Reset()
	line := []byte(`{"level":"info","msg":"m","svc_name":"x","count":42,"ratio":1.5,"exp":1e3,"ok":true,"gone":null,"quoted_num":"42","num":42}`)
	if res := r.ApplyDiscover(line, &f, d); res != Hit {
		t.Fatalf("result %v want Hit", res)
	}
	want := map[string]struct {
		val  string
		kind Inferred
	}{
		"svc_name":   {"x", InfString},
		"count":      {"42", InfInt},
		"ratio":      {"1.5", InfFloat},
		"exp":        {"1e3", InfFloat},
		"ok":         {"true", InfBool},
		"quoted_num": {"42", InfString},
		"num":        {"42", InfInt},
	}
	for name, w := range want {
		i := discIndex(&f, name)
		if i < 0 {
			t.Errorf("%s not discovered: %v", name, f.Map())
			continue
		}
		if got := string(f.F[i].Val); got != w.val {
			t.Errorf("%s value %q want %q", name, got, w.val)
		}
		if got := f.Inferred(i); got != w.kind {
			t.Errorf("%s inferred %v want %v", name, got, w.kind)
		}
	}
	if _, ok := f.Get("gone"); ok {
		t.Errorf("null value was discovered")
	}
	for _, name := range []string{"level", "msg"} {
		i := discIndex(&f, map[string]string{"level": "severity", "msg": "log.message"}[name])
		if i < 0 {
			t.Fatalf("curated %s missing", name)
		}
		if got := f.Inferred(i); got != InfNone {
			t.Errorf("curated %s inferred %v want InfNone", name, got)
		}
	}
}

// TestDiscoverKVValueKinds pins kv inference: bare values by shape, quoted
// values as text, and bracketed values never discovered.
func TestDiscoverKVValueKinds(t *testing.T) {
	r := discRule(t, "kv", 0)
	d := r.NewDiscovery()
	var f Fields
	f.Reset()
	line := []byte(`level=info count=42 ratio=4.2 ok=true name="42" arr=[a b] msg=x status=200`)
	if res := r.ApplyDiscover(line, &f, d); res != Hit {
		t.Fatalf("result %v want Hit", res)
	}
	want := map[string]struct {
		val  string
		kind Inferred
	}{
		"count": {"42", InfInt},
		"ratio": {"4.2", InfFloat},
		"ok":    {"true", InfBool},
		"name":  {"42", InfString},
	}
	for name, w := range want {
		i := discIndex(&f, name)
		if i < 0 {
			t.Errorf("%s not discovered: %v", name, f.Map())
			continue
		}
		if got := string(f.F[i].Val); got != w.val {
			t.Errorf("%s value %q want %q", name, got, w.val)
		}
		if got := f.Inferred(i); got != w.kind {
			t.Errorf("%s inferred %v want %v", name, got, w.kind)
		}
	}
	if _, ok := f.Get("arr"); ok {
		t.Errorf("bracketed value was discovered")
	}
}

// TestDiscoverCuratedSurviveLineCap pins that discovered keys ahead of the
// curated keys on a line cannot push the curated captures out.
func TestDiscoverCuratedSurviveLineCap(t *testing.T) {
	r := discRule(t, "json", 0)
	d := r.NewDiscovery()
	var b strings.Builder
	b.WriteString("{")
	for i := 0; i < 20; i++ {
		fmt.Fprintf(&b, `"d%02d":%d,`, i, i)
	}
	b.WriteString(`"level":"info","msg":"m","status":200}`)
	var f Fields
	f.Reset()
	if res := r.ApplyDiscover([]byte(b.String()), &f, d); res != Hit {
		t.Fatalf("result %v want Hit", res)
	}
	cur := discCurated(&f)
	if cur["severity"] != "info" || cur["log.message"] != "m" || cur["status"] != "200" {
		t.Errorf("curated captures lost: %v", cur)
	}
	if f.Over {
		t.Errorf("Over set by the discovery cap: it means the curated MaxFields cap")
	}
	if d.Stats().LineCapped == 0 {
		t.Errorf("LineCapped not counted")
	}
	discovered := 0
	for i := 0; i < f.N; i++ {
		if f.Auto&(1<<uint(i)) != 0 {
			discovered++
		}
	}
	if limit := MaxFields - len(r.Catalog()); discovered > limit {
		t.Errorf("discovered %d captures, limit %d", discovered, limit)
	}
	if f.N > MaxFields {
		t.Errorf("N=%d exceeds MaxFields", f.N)
	}
}

// TestDiscoverFirstValueWinsAndCuratedCollision pins first-value-wins for a
// repeated discovered key and rejection of a discovered key that equals a
// curated emitted name.
func TestDiscoverFirstValueWinsAndCuratedCollision(t *testing.T) {
	cases := []struct {
		name, line string
		key, want  string
	}{
		{"repeated discovered key keeps first", `{"svc":"a","svc":"b","level":"info"}`, "svc", "a"},
		{"discovered severity before curated level", `{"severity":"evil","level":"info","msg":"m"}`, "severity", "info"},
		{"discovered severity after curated level", `{"level":"info","severity":"evil","msg":"m"}`, "severity", "info"},
	}
	r := discRule(t, "json", 0)
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			d := r.NewDiscovery()
			var f Fields
			f.Reset()
			if res := r.ApplyDiscover([]byte(c.line), &f, d); res != Hit {
				t.Fatalf("result %v want Hit", res)
			}
			if got, _ := f.Get(c.key); string(got) != c.want {
				t.Errorf("%s = %q want %q", c.key, got, c.want)
			}
		})
	}
	t.Run("collision counted as rejected", func(t *testing.T) {
		d := r.NewDiscovery()
		var f Fields
		f.Reset()
		before := d.Stats().Rejected
		r.ApplyDiscover([]byte(`{"severity":"evil","level":"info","msg":"m"}`), &f, d)
		if got := d.Stats().Rejected - before; got != 1 {
			t.Errorf("Rejected delta %d want 1", got)
		}
	})
}

// TestDiscoverNamePolicyRejections pins each class the name policy refuses.
func TestDiscoverNamePolicyRejections(t *testing.T) {
	r := discRule(t, "json", 0)
	d := r.NewDiscovery()
	var f Fields
	f.Reset()
	line := `{"log.x":1,"hostlogs.y":2,"Password":"p","api_key":"k","X-Auth-Token":"t","session_id":"s","Cookie":"c","1abc":1,"` +
		strings.Repeat("a", 65) + `":1,"a b":1,"héllo":1,"level":"info","msg":"m"}`
	if res := r.ApplyDiscover([]byte(line), &f, d); res != Hit {
		t.Fatalf("result %v want Hit", res)
	}
	if got := d.Stats().Rejected; got != 11 {
		t.Errorf("Rejected %d want 11", got)
	}
	if n := d.Names(); len(n) != 0 {
		t.Errorf("rejected names were interned: %v", n)
	}
	if f.Auto != 0 {
		t.Errorf("rejected names captured (Auto=%b)", f.Auto)
	}

	// An escaped key is never discovered, whatever it unescapes to.
	f.Reset()
	r.ApplyDiscover([]byte(`{"a\/c":1,"level":"info"}`), &f, d)
	if _, ok := f.Get("abc"); ok {
		t.Errorf("escaped key was discovered")
	}
	if n := d.Names(); len(n) != 0 {
		t.Errorf("escaped key was interned: %v", n)
	}
}

// TestDiscoverBudget pins the interned-name budget and its overflow counter.
func TestDiscoverBudget(t *testing.T) {
	r := discRule(t, "json", 3)
	d := r.NewDiscovery()
	var f Fields
	for _, line := range []string{`{"k1":1,"k2":2}`, `{"k3":3,"k4":4,"k5":5}`, `{"k1":1,"k4":4}`} {
		f.Reset()
		r.ApplyDiscover([]byte(line), &f, d)
	}
	if got := d.Stats().OverBudget; got != 3 {
		t.Errorf("OverBudget %d want 3", got)
	}
	names := d.Names()
	sort.Strings(names)
	if !reflect.DeepEqual(names, []string{"k1", "k2", "k3"}) {
		t.Errorf("Names %v want [k1 k2 k3]", names)
	}
	if s := d.Stats(); s.Names != 3 || s.Budget != 3 {
		t.Errorf("Stats Names=%d Budget=%d want 3 and 3", s.Names, s.Budget)
	}
}

// TestDiscoverNegativeCacheBounded pins that a hostile stream of distinct
// invalid names cannot grow the verdict map past twice the budget.
func TestDiscoverNegativeCacheBounded(t *testing.T) {
	const budget = 3
	r := discRule(t, "json", budget)
	d := r.NewDiscovery()
	var f Fields
	for i := 0; i < 3*budget; i++ {
		f.Reset()
		r.ApplyDiscover([]byte(fmt.Sprintf(`{"1bad%d":1}`, i)), &f, d)
	}
	if len(d.names) > 2*budget {
		t.Errorf("verdict map holds %d entries, bound %d", len(d.names), 2*budget)
	}
	if got := d.Stats().Rejected; got != 3*budget {
		t.Errorf("Rejected %d want %d", got, 3*budget)
	}
}

// TestDiscoverZeroAllocs pins the allocation contract on a warm Fields: an
// interned line, a saturated budget and a hostile line each allocate nothing.
func TestDiscoverZeroAllocs(t *testing.T) {
	seq := func(prefix string, n int, kv bool) string {
		var b strings.Builder
		if !kv {
			b.WriteString("{")
		} else {
			b.WriteString("status=200 ") // a curated key, so the line Hits and keeps its interned names
		}
		for i := 0; i < n; i++ {
			if kv {
				fmt.Fprintf(&b, "%s%02d=1 ", prefix, i)
			} else {
				if i > 0 {
					b.WriteString(",")
				}
				fmt.Fprintf(&b, `"%s%02d":1`, prefix, i)
			}
		}
		if !kv {
			b.WriteString("}")
		}
		return b.String()
	}
	cases := []struct {
		name   string
		kind   string
		budget int
		prime  string // interned first, outside the measured runs
		line   string
	}{
		{"json interned 13 keys", "json", 0, seq("d", 13, false), seq("d", 13, false)},
		{"json saturated hostile", "json", 3, seq("s", 3, false), seq("u", 13, false)},
		{"kv interned 13 keys", "kv", 0, seq("d", 13, true), seq("d", 13, true)},
		{"kv saturated hostile", "kv", 3, seq("s", 3, true), seq("u", 13, true)},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			r := discRule(t, c.kind, c.budget)
			d := r.NewDiscovery()
			var f Fields
			f.Reset()
			r.ApplyDiscover([]byte(c.prime), &f, d)
			msg := []byte(c.line)
			allocs := testing.AllocsPerRun(200, func() {
				f.Reset()
				r.ApplyDiscover(msg, &f, d)
			})
			if allocs != 0 {
				t.Errorf("allocs per line %v want 0", allocs)
			}
		})
	}
}

// TestDiscoverRecurringMissLineAllocatesNothing pins that a kv line with no
// curated key (a Miss, rolled back every time) re-interns from the spare cache
// without allocating, and leaves nothing interned.
func TestDiscoverRecurringMissLineAllocatesNothing(t *testing.T) {
	r := discRule(t, "kv", 0)
	d := r.NewDiscovery()
	var b strings.Builder
	for i := 0; i < 13; i++ {
		fmt.Fprintf(&b, "m%02d=1 ", i)
	}
	msg := []byte(b.String())
	var f Fields
	f.Reset()
	if res := r.ApplyDiscover(msg, &f, d); res != Miss {
		t.Fatalf("result %v want Miss", res)
	}
	allocs := testing.AllocsPerRun(200, func() {
		f.Reset()
		r.ApplyDiscover(msg, &f, d)
	})
	if allocs != 0 {
		t.Errorf("allocs per line %v want 0", allocs)
	}
	if got := d.Stats().Names; got != 0 {
		t.Errorf("Names %d want 0", got)
	}
}

// TestDiscoverCompileRules pins which specs may discover and which may not.
func TestDiscoverCompileRules(t *testing.T) {
	cases := []struct {
		name    string
		spec    Spec
		wantErr bool
		substr  string
	}{
		{"raw cannot discover", Spec{Program: "p", Kind: "raw", Discover: &DiscoverSpec{}}, true, "cannot discover"},
		{"dissect cannot discover", Spec{Program: "p", Kind: "dissect", Patterns: []string{`%{module} Invoked with %{rest}`}, Discover: &DiscoverSpec{}}, true, "cannot discover"},
		{"hand cannot discover", Spec{Program: "p", Kind: "hand", Hand: "x", Discover: &DiscoverSpec{}}, true, "cannot discover"},
		{"negative budget", Spec{Program: "p", Kind: "json", Keys: discKeys(), Discover: &DiscoverSpec{Budget: -1}}, true, "must not be negative"},
		{"budget above the cap", Spec{Program: "p", Kind: "json", Keys: discKeys(), Discover: &DiscoverSpec{Budget: MaxDiscoverBudget + 1}}, true, "exceeds the maximum"},
		{"huge budget", Spec{Program: "p", Kind: "json", Keys: discKeys(), Discover: &DiscoverSpec{Budget: int(^uint(0) >> 1)}}, true, "exceeds the maximum"},
		{"budget at the cap compiles", Spec{Program: "p", Kind: "json", Keys: discKeys(), Discover: &DiscoverSpec{Budget: MaxDiscoverBudget}}, false, ""},
		{"json no keys with discover compiles", Spec{Program: "p", Kind: "json", Discover: &DiscoverSpec{}}, false, ""},
		{"json no keys no discover errors", Spec{Program: "p", Kind: "json"}, true, ""},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			_, err := Compile([]Spec{c.spec}, nil)
			if c.wantErr != (err != nil) {
				t.Fatalf("err = %v, wantErr %v", err, c.wantErr)
			}
			if err != nil && c.substr != "" && !strings.Contains(err.Error(), c.substr) {
				t.Errorf("err %q does not contain %q", err, c.substr)
			}
		})
	}
}

// TestDiscoverDefaultBudget pins that a zero budget means DefaultDiscoverBudget (64).
func TestDiscoverDefaultBudget(t *testing.T) {
	r := discRule(t, "json", 0)
	if got := r.NewDiscovery().Stats().Budget; got != 64 {
		t.Errorf("default budget %d want 64", got)
	}
}

// TestDiscoverResetAndRollback pins that Reset clears discovery state and that
// a Miss or Fail leaves neither N nor Auto changed.
func TestDiscoverResetAndRollback(t *testing.T) {
	r := discRule(t, "json", 0)
	d := r.NewDiscovery()
	var f Fields
	f.Reset()
	r.ApplyDiscover([]byte(`{"svc":"x","count":1,"level":"info"}`), &f, d)
	if f.Auto == 0 {
		t.Fatalf("setup: nothing discovered")
	}

	f.Reset()
	if f.Auto != 0 {
		t.Errorf("Auto %b after Reset want 0", f.Auto)
	}
	r.ApplyDiscover([]byte(`{"level":"info"}`), &f, d)
	if f.Inferred(0) != InfNone || f.Auto != 0 {
		t.Errorf("stale discovery state after Reset: Inferred(0)=%v Auto=%b", f.Inferred(0), f.Auto)
	}

	// A Fail after discovered captures rolls back N, Auto and Over.
	f.Reset()
	r.ApplyDiscover([]byte(`{"level":"info"}`), &f, d)
	before := f.N
	if res := r.ApplyDiscover([]byte(`{"svc":"x","count":1,"bad`), &f, d); res != Fail {
		t.Fatalf("truncated line result %v want Fail", res)
	}
	if f.N != before || f.Auto != 0 || f.Over {
		t.Errorf("Fail left N=%d (want %d) Auto=%b Over=%v", f.N, before, f.Auto, f.Over)
	}

	// A Miss on a fresh line captures nothing.
	f.Reset()
	if res := r.ApplyDiscover([]byte(`not json`), &f, d); res != Miss {
		t.Fatalf("non-json result %v want Miss", res)
	}
	if f.N != 0 || f.Auto != 0 {
		t.Errorf("Miss left N=%d Auto=%b", f.N, f.Auto)
	}
}

// TestDiscoverKVHitMeaning pins that discovery does not change what a kv Hit is.
func TestDiscoverKVHitMeaning(t *testing.T) {
	t.Run("curated rule misses on discovered keys alone", func(t *testing.T) {
		r := discRule(t, "kv", 0)
		d := r.NewDiscovery()
		var f Fields
		f.Reset()
		if res := r.ApplyDiscover([]byte(`conn closed port=22`), &f, d); res != Miss {
			t.Fatalf("result %v want Miss", res)
		}
		if f.N != 0 || f.Auto != 0 {
			t.Errorf("Miss left N=%d Auto=%b", f.N, f.Auto)
		}
	})
	t.Run("discover-only rule hits on any scalar", func(t *testing.T) {
		s, err := Compile([]Spec{{Program: "app", Kind: "kv", Discover: &DiscoverSpec{}}}, nil)
		if err != nil {
			t.Fatal(err)
		}
		r := s.Lookup([]byte("app"))
		d := r.NewDiscovery()
		var f Fields
		f.Reset()
		if res := r.ApplyDiscover([]byte(`conn closed port=22`), &f, d); res != Hit {
			t.Fatalf("result %v want Hit", res)
		}
		if got, _ := f.Get("port"); string(got) != "22" {
			t.Errorf("port = %q want 22", got)
		}
		f.Reset()
		if res := r.ApplyDiscover([]byte(`no pairs here`), &f, d); res != Miss {
			t.Errorf("pairless line result %v want Miss", res)
		}
	})
}

// TestDiscoverBadEscapeKeepsLaterValue pins that a discovered value with a bad
// escape gives its slot back, so the first VALID value of the key wins.
func TestDiscoverBadEscapeKeepsLaterValue(t *testing.T) {
	r := discRule(t, "json", 0)
	d := r.NewDiscovery()
	var f Fields
	f.Reset()
	if res := r.ApplyDiscover([]byte(`{"u":"\q","u":"ok","level":"info"}`), &f, d); res != Hit {
		t.Fatalf("result %v want Hit", res)
	}
	if got, _ := f.Get("u"); string(got) != "ok" {
		t.Errorf("u = %q want ok", got)
	}
	if got := d.Stats().Rejected; got != 0 {
		t.Errorf("Rejected %d want 0: a bad escape is not a name-policy drop", got)
	}
	if d.lineN != 1 {
		t.Errorf("lineN %d want 1: the bad value kept its slot", d.lineN)
	}
}

// TestDiscoverBadEscapeInternsName pins that a bad-escape value leaves Rejected
// unchanged while its valid name stays interned and counted in Names.
func TestDiscoverBadEscapeInternsName(t *testing.T) {
	r := discRule(t, "json", 0)
	d := r.NewDiscovery()
	var f Fields
	f.Reset()
	if res := r.ApplyDiscover([]byte(`{"u":"\q","level":"info"}`), &f, d); res != Hit {
		t.Fatalf("result %v want Hit", res)
	}
	if got := d.Stats(); got.Rejected != 0 || got.Names != 1 {
		t.Errorf("Stats %+v want Rejected 0, Names 1", got)
	}
	if n := d.Names(); len(n) != 1 || n[0] != "u" {
		t.Errorf("Names() = %v want [u]", n)
	}
}

// TestDiscoverSpareClearedWhenBudgetFull pins that once accepted reaches the
// budget, spare entries left by a rolled-back line are released.
func TestDiscoverSpareClearedWhenBudgetFull(t *testing.T) {
	r := discRule(t, "json", 2)
	d := r.NewDiscovery()
	var f Fields
	f.Reset()
	// a and b intern, then the line Fails and both roll back into spare.
	if res := r.ApplyDiscover([]byte(`{"a":1,"b":2,"c`), &f, d); res != Fail {
		t.Fatalf("setup result %v want Fail", res)
	}
	if len(d.spare) != 2 {
		t.Fatalf("setup spare len %d want 2", len(d.spare))
	}
	// b is re-interned from spare, leaving a unconsumed; accepted is 1 < budget.
	f.Reset()
	if res := r.ApplyDiscover([]byte(`{"b":2}`), &f, d); res != Hit {
		t.Fatalf("result %v want Hit", res)
	}
	if len(d.spare) != 1 {
		t.Fatalf("spare len %d want 1 while a slot is free", len(d.spare))
	}
	// c fills the budget: the unconsumed spare entry for a is released.
	f.Reset()
	if res := r.ApplyDiscover([]byte(`{"c":3}`), &f, d); res != Hit {
		t.Fatalf("result %v want Hit", res)
	}
	if got := d.Stats().Names; got != 2 {
		t.Fatalf("Names %d want 2", got)
	}
	if len(d.spare) != 0 {
		t.Errorf("spare len %d want 0 once accepted reached the budget", len(d.spare))
	}
}

// TestDiscoverNonHitLeavesNoTrace pins that a Fail or Miss line interns nothing
// and leaves the counters as they were.
func TestDiscoverNonHitLeavesNoTrace(t *testing.T) {
	t.Run("json fail", func(t *testing.T) {
		r := discRule(t, "json", 0)
		d := r.NewDiscovery()
		var f Fields
		f.Reset()
		if res := r.ApplyDiscover([]byte(`{"1bad":1,"warm":1,"level":"info"}`), &f, d); res != Hit {
			t.Fatalf("setup result %v want Hit", res)
		}
		before := d.Stats()
		f.Reset()
		if res := r.ApplyDiscover([]byte(`{"a":1,"b":2,"c`), &f, d); res != Fail {
			t.Fatalf("result %v want Fail", res)
		}
		if got := d.Stats(); got != before {
			t.Errorf("Stats %+v want %+v", got, before)
		}
		f.Reset()
		if res := r.ApplyDiscover([]byte(`{"a":1,"b":2}`), &f, d); res != Hit {
			t.Fatalf("good line result %v want Hit", res)
		}
		if got := d.Stats().Names; got != before.Names+2 {
			t.Errorf("Names %d want %d", got, before.Names+2)
		}
	})
	t.Run("kv miss", func(t *testing.T) {
		r := discRule(t, "kv", 0)
		d := r.NewDiscovery()
		var f Fields
		f.Reset()
		if res := r.ApplyDiscover([]byte(`conn closed port=22 pass=x`), &f, d); res != Miss {
			t.Fatalf("result %v want Miss", res)
		}
		if got := d.Stats(); got.Names != 0 || got.Rejected != 0 {
			t.Errorf("Miss left Names=%d Rejected=%d", got.Names, got.Rejected)
		}
		if n := d.Names(); len(n) != 0 {
			t.Errorf("Miss interned %v", n)
		}
	})
}

// TestDiscoverRestoreCounters pins that RestoreCounters resets the counters and
// leaves interned names (and the Names gauge) alone.
func TestDiscoverRestoreCounters(t *testing.T) {
	r := discRule(t, "json", 2)
	d := r.NewDiscovery()
	var f Fields
	f.Reset()
	s0 := d.Stats()
	r.ApplyDiscover([]byte(`{"k1":1,"1bad":1,"k2":2,"k3":3}`), &f, d)
	s := d.Stats()
	if s.Rejected != 1 || s.OverBudget != 1 || s.Names != 2 {
		t.Fatalf("setup Stats %+v want Rejected 1, OverBudget 1, Names 2", s)
	}
	s0.Names = 99 // a gauge: ignored
	d.RestoreCounters(s0)
	got := d.Stats()
	if got.Rejected != 0 || got.OverBudget != 0 || got.LineCapped != 0 {
		t.Errorf("counters not restored: %+v", got)
	}
	if got.Names != 2 || len(d.Names()) != 2 {
		t.Errorf("interned names changed: Names=%d %v", got.Names, d.Names())
	}
}
