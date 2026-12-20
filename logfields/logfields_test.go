package logfields

import (
	"strings"
	"testing"
)

// run is the real per-line path: split, per-program lookup, apply.
func run(s *Set, line []byte, f *Fields) (*Rule, Result) {
	f.Reset()
	_, prog, msg := Split(line)
	r := s.Lookup(prog)
	if r == nil {
		return nil, Miss
	}
	return r, r.Apply(msg, f)
}

func TestFamiliesResultAndFields(t *testing.T) {
	s := mustSet(t)
	var f Fields
	for _, fam := range families {
		for i, line := range corpus(fam, 12) {
			_, res := run(s, line, &f)
			if res != fam.want {
				t.Fatalf("%s line %d: result %v want %v: %q", fam.prog, i, res, fam.want, line)
			}
			if i == 0 && fam.nKeys > 0 && f.N != fam.nKeys {
				t.Errorf("%s line 0: %d fields want %d: %v", fam.prog, f.N, fam.nKeys, f.Map())
			}
		}
	}
}

func get(t *testing.T, s *Set, line string) map[string]string {
	t.Helper()
	var f Fields
	if _, res := run(s, []byte(line), &f); res != Hit {
		t.Fatalf("result %v for %q", res, line)
	}
	return f.Map()
}

func TestSlogJSONNestedKeysNeverCaptured(t *testing.T) {
	m := get(t, mustSet(t), header(0, "session-supervisor", 811)+jsonMedium(0))
	if m["status"] != "429" || m["level"] != "WARN" {
		t.Fatalf("nested keys leaked into top level: %v", m)
	}
	if !strings.Contains(m["msg"], `"slow down"`) || !strings.Contains(m["msg"], "😀") {
		t.Fatalf("msg not unescaped: %q", m["msg"])
	}
}

func TestSSHDAndSudo(t *testing.T) {
	s := mustSet(t)
	m := get(t, s, header(0, "sshd", 1)+sshdLine(0))
	want := map[string]string{"event": "Accepted", "method": "publickey", "user": "daniel", "ip": "10.1.2.3", "port": "52144", "sig": "ED25519 SHA256:abc0"}
	for k, v := range want {
		if m[k] != v {
			t.Errorf("sshd %s=%q want %q", k, m[k], v)
		}
	}
	m = get(t, s, header(1, "sshd", 1)+sshdLine(1))
	if m["user"] != "admin" || m["ip"] != "203.0.113.10" || m["event"] != "Failed" {
		t.Errorf("sshd invalid user: %v", m)
	}
	m = get(t, s, header(2, "sudo", 1)+sudoLine(0))
	if m["user"] != "daniel0" || m["target"] != "root" || m["command"] != "/usr/bin/apt update" {
		t.Errorf("sudo: %v", m)
	}
}

func TestSystemdTrimRight(t *testing.T) {
	m := get(t, mustSet(t), header(0, "systemd", 1)+"Stopping user@1001.service - User Manager for UID 1001...")
	if m["verb"] != "Stopping" || m["unit"] != "user@1001.service" || m["desc"] != "User Manager for UID 1001" {
		t.Fatalf("%v", m)
	}
}

func TestKlogDissectThenKV(t *testing.T) {
	m := get(t, mustSet(t), header(0, "k3s", 5)+klogLine(1))
	if m["level"] != "E" || m["mmdd"] != "1219" || m["pid"] != "561250" || m["path"] != "/api/v1/nodes/n1" {
		t.Fatalf("%v", m)
	}
	if m["logger"] != "UnhandledError" || m["stack"] != `a "b" c` {
		t.Fatalf("quoted/escaped kv: %v", m)
	}
}

func TestAnsibleListValueAndEqualsInValue(t *testing.T) {
	m := get(t, mustSet(t), header(0, "python3", 5)+ansibleLine(2))
	if m["module"] != "ansible-kubernetes.core.k8s_info" || m["namespace"] != "ns2" || m["kind"] != "Deployment" {
		t.Fatalf("%v", m)
	}
	if m["label_selectors"] != `['app=x', "tier=y"]` {
		t.Fatalf("repr list: %q", m["label_selectors"])
	}
	m = get(t, mustSet(t), header(0, "kernel", 0)+auditLine(1))
	if m["name"] != "/usr/bin/a=b" || m["apparmor"] != "AUDIT" || m["pid"] != "3001" {
		t.Fatalf("audit: %v", m)
	}
}

func TestKVTruncatedTailKeepsEarlierCaptures(t *testing.T) {
	s := mustSet(t)
	var f Fields
	line := []byte(header(0, "kernel", 0) + `audit: type=1400 apparmor="AUDIT" name="/usr/bin/a`)
	_, res := run(s, line, &f)
	if res != Hit || !f.Trunc {
		t.Fatalf("res=%v trunc=%v", res, f.Trunc)
	}
	if v, _ := f.Get("type"); string(v) != "1400" {
		t.Fatalf("type=%q", v)
	}
	if _, ok := f.Get("name"); ok {
		t.Fatal("truncated value must not be captured")
	}
}

func TestMalformedJSONFailsAndCapturesNothing(t *testing.T) {
	s := mustSet(t)
	var f Fields
	for _, body := range malformedJSON {
		_, res := run(s, []byte(header(0, "mcp-agent", 1)+body), &f)
		if res == Hit {
			t.Errorf("%q: Hit", body)
		}
		if res == Fail && f.N != 0 {
			t.Errorf("%q: Fail left %d fields", body, f.N)
		}
	}
}

func TestNonJSONUnderJSONRuleIsMiss(t *testing.T) {
	s := mustSet(t)
	var f Fields
	for _, body := range []string{`level=info msg="plain logfmt"`, "", "  not json", "["} {
		if _, res := run(s, []byte(header(0, "mcp-agent", 1)+body), &f); res != Miss {
			t.Errorf("%q: %v want Miss", body, res)
		}
	}
}

func TestJSONDepthBoundFails(t *testing.T) {
	s := mustSet(t)
	var f Fields
	deep := `{"a":` + strings.Repeat("[", 200) + strings.Repeat("]", 200) + `,"msg":"x"}`
	if _, res := run(s, []byte(header(0, "mcp-agent", 1)+deep), &f); res != Fail {
		t.Fatalf("deep nesting: %v want Fail", res)
	}
}

func TestCompileRejectsMoreThanMaxFields(t *testing.T) {
	var keys []Key
	var b strings.Builder
	b.WriteString("{")
	for i := 0; i < MaxFields+4; i++ {
		k := string(rune('a'+i%26)) + string(rune('a'+i/26))
		keys = append(keys, Key{From: k})
		if i > 0 {
			b.WriteString(",")
		}
		b.WriteString(`"` + k + `":1`)
	}
	b.WriteString("}")
	// MaxFields+4 declared keys exceed the cap at compile time.
	if _, err := Compile([]Spec{{Program: "p", Kind: "json", Keys: keys}}, nil); err == nil {
		t.Fatal("declaring more than MaxFields fields must fail at compile")
	}
}

func TestCompileErrors(t *testing.T) {
	bad := map[string]Spec{
		"no program":       {Kind: "raw"},
		"unknown kind":     {Program: "p", Kind: "grok"},
		"json no keys":     {Program: "p", Kind: "json"},
		"raw with keys":    {Program: "p", Kind: "raw", Keys: []Key{{From: "a"}}},
		"dup key name":     {Program: "p", Kind: "kv", Keys: []Key{{From: "a"}, {From: "b", Name: "a"}}},
		"bad type":         {Program: "p", Kind: "kv", Keys: []Key{{From: "a", Type: "double"}}},
		"dissect no pat":   {Program: "p", Kind: "dissect"},
		"dissect undecl":   {Program: "p", Kind: "dissect", Patterns: []string{"%{a} %{b}"}, Out: []Out{{"a", ""}}},
		"dissect append":   {Program: "p", Kind: "dissect", Patterns: []string{"%{+a} %{b}"}, Out: []Out{{"a", ""}, {"b", ""}}},
		"dissect adjacent": {Program: "p", Kind: "dissect", Patterns: []string{"%{a}%{b}"}, Out: []Out{{"a", ""}, {"b", ""}}},
		"dissect bad trim": {Program: "p", Kind: "dissect", Patterns: []string{"%{a} %{b}"}, Trim: "middle", Out: []Out{{"a", ""}, {"b", ""}}},
		"hand unknown":     {Program: "p", Kind: "hand", Hand: "nope", Out: []Out{{"a", ""}}},
		"hand bad field":   {Program: "p", Kind: "hand", Hand: "sudo", Out: []Out{{"zzz", ""}}},
		"hand no out":      {Program: "p", Kind: "hand", Hand: "sudo"},
		"stray hand":       {Program: "p", Kind: "kv", Keys: []Key{{From: "a"}}, Hand: "sudo"},
		"bad max depth":    {Program: "p", Kind: "kv", Keys: []Key{{From: "a"}}, MaxDepth: -1},
	}
	for name, sp := range bad {
		if _, err := Compile([]Spec{sp}, nil); err == nil {
			t.Errorf("%s: expected a compile error", name)
		}
	}
	if _, err := Compile([]Spec{{Program: "p", Kind: "raw"}, {Program: "p", Kind: "raw"}}, nil); err == nil {
		t.Error("duplicate program must fail")
	}
}

func TestUnknownProgramLooksUpNil(t *testing.T) {
	if mustSet(t).Lookup([]byte("never-heard-of-it")) != nil {
		t.Fatal("unknown program must have no rule")
	}
	if mustSet(t).Lookup(nil) != nil {
		t.Fatal("nil program must have no rule")
	}
}

// TestZeroAllocsPerLine is the gate: after warm-up, split + lookup + apply
// allocates nothing for any family, malformed lines included.
func TestZeroAllocsPerLine(t *testing.T) {
	s := mustSet(t)
	var f Fields
	check := func(name string, lines [][]byte) {
		t.Helper()
		for _, l := range lines { // warm the scratch buffer
			run(s, l, &f)
		}
		got := testing.AllocsPerRun(50, func() {
			for _, l := range lines {
				run(s, l, &f)
			}
		})
		if got != 0 {
			t.Errorf("%s: %v allocs per pass of %d lines, want 0", name, got, len(lines))
		}
	}
	for _, fam := range families {
		check(fam.prog, corpus(fam, 12))
	}
	var bad [][]byte
	for i, m := range malformedJSON {
		bad = append(bad, []byte(header(i, "mcp-agent", 1)+m))
	}
	check("malformed", bad)
	check("nonjson", [][]byte{[]byte(header(0, "mcp-agent", 1) + `level=info msg="x"`)})
	check("truncated-kv", [][]byte{[]byte(header(0, "kernel", 0) + `audit: type=1 name="/a`)})
	check("unescape", [][]byte{[]byte(header(0, "session-supervisor", 1) + jsonMedium(1))})
	check("noheader", [][]byte{[]byte(`{"msg":"headerless"}`), []byte("")})
}
