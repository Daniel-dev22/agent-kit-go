package logfields

import "testing"

func catalogTypes(r *Rule) map[string]OutType {
	m := map[string]OutType{}
	for _, d := range r.Catalog() {
		m[d.Name] = d.Type
	}
	return m
}

// float and bool are declarable on every rule kind that takes a type, and the
// package still captures the raw bytes unchanged (parsing is the consumer's).
func TestFloatBoolDeclarableOnEveryKind(t *testing.T) {
	specs := []Spec{
		{Program: "j", Kind: "json", Keys: []Key{{From: "ratio", Type: "float"}, {From: "ok", Type: "bool"}}},
		{Program: "k", Kind: "kv", Keys: []Key{{From: "ratio", Type: "float"}, {From: "ok", Type: "bool"}}},
		{Program: "d", Kind: "dissect", Patterns: []string{"%{lvl} %{rest}"}, Then: "kv",
			Out:  []Out{{"lvl", "enum"}, {"rest", "text"}},
			Keys: []Key{{From: "ratio", Type: "float"}, {From: "ok", Type: "bool"}}},
		{Program: "h", Kind: "hand", Hand: "sudo", Out: []Out{{"user", "text"}, {"reason", "text"}, {"tty", "text"},
			{"pwd", "text"}, {"target", "text"}, {"command", "text"}}},
	}
	set, err := Compile(specs, nil)
	if err != nil {
		t.Fatalf("compile: %v", err)
	}
	for _, p := range []string{"j", "k", "d"} {
		ty := catalogTypes(set.Lookup([]byte(p)))
		if ty["ratio"] != TypeFloat || ty["ok"] != TypeBool {
			t.Errorf("%s: catalog types %v, want ratio=float ok=bool", p, ty)
		}
	}

	// A hand parser's catalogue takes the new types too.
	hs, err := Compile([]Spec{{Program: "h", Kind: "hand", Hand: "sudo", Out: []Out{{"user", "text"}, {"reason", "bool"},
		{"tty", "float"}, {"pwd", "text"}, {"target", "text"}, {"command", "text"}}}}, nil)
	if err != nil {
		t.Fatalf("hand compile: %v", err)
	}
	if ty := catalogTypes(hs.Lookup([]byte("h"))); ty["reason"] != TypeBool || ty["tty"] != TypeFloat {
		t.Errorf("hand catalog types %v", ty)
	}

	var f Fields
	kv := set.Lookup([]byte("k"))
	if kv.Apply([]byte(`ratio=1.5e3 ok=tRue`), &f) != Hit {
		t.Fatal("kv must hit")
	}
	if got := f.Map(); got["ratio"] != "1.5e3" || got["ok"] != "tRue" {
		t.Errorf("raw bytes must pass through untouched, got %v", got)
	}
}

// Type names are an exact match; near-misses are a compile error, never a
// silent downgrade to text.
func TestFloatBoolNearMissTypesRefused(t *testing.T) {
	for _, bad := range []string{"Float", "FLOAT", "Bool", "BOOL", "double", "boolean", "float64", " float", "float "} {
		for _, kind := range []string{"json", "kv"} {
			sp := Spec{Program: "p", Kind: kind, Keys: []Key{{From: "a", Type: bad}}}
			if _, err := Compile([]Spec{sp}, nil); err == nil {
				t.Errorf("%s key type %q must be refused", kind, bad)
			}
		}
		sp := Spec{Program: "p", Kind: "dissect", Patterns: []string{"%{a} %{b}"}, Out: []Out{{"a", bad}, {"b", ""}}}
		if _, err := Compile([]Spec{sp}, nil); err == nil {
			t.Errorf("dissect out type %q must be refused", bad)
		}
	}
}
