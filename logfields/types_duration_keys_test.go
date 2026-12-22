package logfields

import "testing"

// duration is declarable on json and kv keys, and the catalogue reports it.
func TestDurationDeclarableOnKeys(t *testing.T) {
	specs := []Spec{
		{Program: "dj", Kind: "json", Keys: []Key{{From: "took", Type: "duration"}}},
		{Program: "dk", Kind: "kv", Keys: []Key{{From: "took", Type: "duration"}}},
	}
	set, err := Compile(specs, nil)
	if err != nil {
		t.Fatalf("compile: %v", err)
	}
	for _, p := range []string{"dj", "dk"} {
		if ty := catalogTypes(set.Lookup([]byte(p))); ty["took"] != TypeDuration {
			t.Errorf("%s: catalog types %v, want took=duration", p, ty)
		}
	}
}

// Type names are exact: an unknown name is a compile error on every kind that
// takes a type, never a silent downgrade to text.
func TestUnknownTypeStillRefused(t *testing.T) {
	for _, kind := range []string{"json", "kv"} {
		sp := Spec{Program: "p", Kind: kind, Keys: []Key{{From: "a", Type: "nanos"}}}
		if _, err := Compile([]Spec{sp}, nil); err == nil {
			t.Errorf("%s key type %q must be refused", kind, "nanos")
		}
	}
	sp := Spec{Program: "p", Kind: "dissect", Patterns: []string{"%{a} %{b}"}, Out: []Out{{"a", "nanos"}, {"b", ""}}}
	if _, err := Compile([]Spec{sp}, nil); err == nil {
		t.Errorf("dissect out type %q must be refused", "nanos")
	}
}

// A JSON member name is compared byte for byte, so a space or tab in it is a
// legal source key and must extract.
func TestJSONKeyWithSpaceOrTabCompilesAndExtracts(t *testing.T) {
	for _, from := range []string{"duration ms", "duration\tms"} {
		set, err := Compile([]Spec{{Program: "j", Kind: "json", Keys: []Key{{From: from, Type: "duration"}}}}, nil)
		if err != nil {
			t.Fatalf("json key %q must compile: %v", from, err)
		}
		var f Fields
		line := []byte(header(0, "j", 1) + `{"` + from + `":"126.391752ms","other":1}`)
		_, prog, msg := Split(line)
		r := set.Lookup(prog)
		if r == nil {
			t.Fatalf("key %q: no rule for program", from)
		}
		if res := r.Apply(msg, &f); res != Hit {
			t.Fatalf("key %q: result %v want Hit", from, res)
		}
		if got := f.Map(); got[from] != "126.391752ms" {
			t.Errorf("key %q: got %v", from, got)
		}
	}
}

// kv and dissect-then-kv tokenise on space, tab, '=' and '"', so a source key
// holding any of them can never match and must be refused at compile time. A
// JSON member name is matched against the raw escaped bytes, so only '"' and
// '\' (which can only appear escaped there) are refused.
func TestUnmatchableSourceKeysRefused(t *testing.T) {
	refused := []Spec{
		{Program: "p", Kind: "kv", Keys: []Key{{From: "a b"}}},
		{Program: "p", Kind: "kv", Keys: []Key{{From: "a\tb"}}},
		{Program: "p", Kind: "dissect", Patterns: []string{"%{lvl} %{rest}"}, Then: "kv",
			Out:  []Out{{"lvl", "enum"}, {"rest", "text"}},
			Keys: []Key{{From: "a b"}}},
		{Program: "p", Kind: "json", Keys: []Key{{From: `a"b`}}},
		{Program: "p", Kind: "json", Keys: []Key{{From: `a\b`}}},
		{Program: "p", Kind: "kv", Keys: []Key{{From: "a=b"}}},
	}
	for i, sp := range refused {
		if _, err := Compile([]Spec{sp}, nil); err == nil {
			t.Errorf("spec %d (%s, from %q) must be refused", i, sp.Kind, sp.Keys[0].From)
		}
	}
}

// '=' is legal in a JSON member name (only kv tokenises on it), so a JSON key
// holding one compiles and extracts its value byte for byte.
func TestJSONKeyWithEqualsCompilesAndExtracts(t *testing.T) {
	set, err := Compile([]Spec{{Program: "j", Kind: "json", Keys: []Key{{From: "x=y"}}}}, nil)
	if err != nil {
		t.Fatalf("json key %q must compile: %v", "x=y", err)
	}
	var f Fields
	line := []byte(header(0, "j", 1) + `{"x=y":"v","other":1}`)
	_, prog, msg := Split(line)
	r := set.Lookup(prog)
	if r == nil {
		t.Fatal("no rule for program")
	}
	if res := r.Apply(msg, &f); res != Hit {
		t.Fatalf("result %v want Hit", res)
	}
	if got := f.Map(); got["x=y"] != "v" || len(got) != 1 {
		t.Errorf("got %v", got)
	}
}

// A JSON rule with ordinary keys is unchanged by the relaxed key check.
func TestJSONOrdinaryKeysUnchanged(t *testing.T) {
	set, err := Compile([]Spec{{Program: "j", Kind: "json", Keys: []Key{{From: "took_ms", Type: "int"}, {From: "host"}}}}, nil)
	if err != nil {
		t.Fatalf("compile: %v", err)
	}
	var f Fields
	line := []byte(header(0, "j", 1) + `{"took_ms":42,"host":"nas01","extra":"x"}`)
	_, prog, msg := Split(line)
	r := set.Lookup(prog)
	if r == nil {
		t.Fatal("no rule for program")
	}
	if res := r.Apply(msg, &f); res != Hit {
		t.Fatalf("result %v want Hit", res)
	}
	if got := f.Map(); got["took_ms"] != "42" || got["host"] != "nas01" || len(got) != 2 {
		t.Errorf("got %v", got)
	}
}
