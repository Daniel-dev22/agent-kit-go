package logfields

import (
	"strings"
	"testing"
)

// Regression tests for the round-1 Opus review (REVIEW-KEY p1-logfields).

func fieldsOf(t *testing.T, prog, body string) (map[string]string, Result, *Fields) {
	t.Helper()
	var f Fields
	_, res := run(mustSet(t), []byte(header(0, prog, 1)+body), &f)
	return f.Map(), res, &f
}

// F1: the client-chosen user name must never forge ip or port.
func TestSSHDInjectionAnchorsOnServerTail(t *testing.T) {
	cases := []struct {
		name, body, user, ip, port string
	}{
		{"empty user after invalid user (scanner)",
			"Failed none for invalid user  from 1.2.3.4 port 22 ssh2",
			"", "1.2.3.4", "22"},
		// Round 3 H: a real link-local peer carries its zone name; the injected
		// tail must not become the only valid candidate. password ends at ssh2.
		{"ipv6 zone, injected tail in user",
			"Failed password for invalid user a from 203.0.113.5 port 1 ssh2: z from fe80::1%eth0 port 5555 ssh2",
			"a from 203.0.113.5 port 1 ssh2: z", "fe80::1%eth0", "5555"},
		// Round 4 review MED: gssapi (and hostbased) carry ": <info>" and must Hit.
		{"gssapi-with-mic carries the display name",
			"Accepted gssapi-with-mic for alice from 10.0.0.5 port 50000 ssh2: alice@EXAMPLE.COM",
			"alice", "10.0.0.5", "50000"},
		{"gssapi-keyex carries the display name",
			"Accepted gssapi-keyex for alice from 10.0.0.5 port 50001 ssh2: alice@EXAMPLE.COM",
			"alice", "10.0.0.5", "50001"},
		{"hostbased carries the key",
			"Accepted hostbased for bob from 10.0.0.6 port 40000 ssh2: RSA SHA256:abc",
			"bob", "10.0.0.6", "40000"},
		{"exotic interface name zone",
			"Accepted password for bob from fe80::1%lan+ port 22 ssh2",
			"bob", "fe80::1%lan+", "22"},
		{"ipv6 zone plain",
			"Accepted password for bob from fe80::1%enp3s0 port 22 ssh2",
			"bob", "fe80::1%enp3s0", "22"},
		// Round 3 MED: a user embedding a fake sig-bearing tail must not force a
		// Miss for a method that never writes ": <sig>".
		{"password user embeds a full tail",
			"Failed password for invalid user a from 10.9.9.9 port 1 ssh2: z from 203.0.113.5 port 5555 ssh2",
			"a from 10.9.9.9 port 1 ssh2: z", "203.0.113.5", "5555"},
		{"user embeds from and port only",
			"Failed password for invalid user evil from 6.6.6.6 port 22 from 10.0.0.1 port 5555 ssh2",
			"evil from 6.6.6.6 port 22", "10.0.0.1", "5555"},
		{"accepted with a signature",
			"Accepted publickey for bob from 10.1.2.3 port 52144 ssh2: ED25519 SHA256:abc",
			"bob", "10.1.2.3", "52144"},
		{"disconnected, user embeds a tail",
			"Disconnected from user a b 1.2.3.4 port 5 9.9.9.9 port 22",
			"a b 1.2.3.4 port 5", "9.9.9.9", "22"},
		{"ipv6",
			"Failed password for root from 2001:db8::1 port 40022 ssh2",
			"root", "2001:db8::1", "40022"},
	}
	for _, c := range cases {
		m, res, _ := fieldsOf(t, "sshd", c.body)
		if res != Hit || m["user"] != c.user || m["ip"] != c.ip || m["port"] != c.port {
			t.Errorf("%s: res=%v got user=%q ip=%q port=%q want %q %q %q", c.name, res, m["user"], m["ip"], m["port"], c.user, c.ip, c.port)
		}
	}
	for _, body := range []string{
		"Failed password for x from not-an-ip port 22 ssh2",
		"Failed password for x from 1.2.3.4 port 22x ssh2",
		"Failed password for x from 1.2.3.4 port 22 ssh2 trailing",
		"Disconnected from user x 1.2.3.4 port 22 [preauth]",
		"Failed password for x ssh2",
		// Round 2 H1: two validating tails are ambiguous, whichever side the
		// attacker text is on. The first is a user embedding a full tail; the
		// second is a certificate key id (client-chosen) after the real tail.
		"Failed publickey for invalid user a from 10.9.9.9 port 1 ssh2: z from 203.0.113.5 port 5555 ssh2",
		"Failed publickey for root from 1.2.3.4 port 22 ssh2: ",
		"Failed password for x from fe80::1%a%b port 22 ssh2",
		"Failed password for x from fe80::1% port 22 ssh2",
		"Failed password for x from %eth0 port 22 ssh2",
		// Round 4 review LOW: the zone-acceptance control on a sig-bearing method.
		// Without zone support the injected tail would be the only candidate.
		"Failed publickey for invalid user a from 203.0.113.5 port 1 ssh2: z from fe80::1%eth0 port 5555 ssh2: ED25519 SHA256:x",
		"Failed publickey for invalid user a from 6.6.6.6 port 1 ssh2: z from fe80::1%lan+ port 22 ssh2: ED25519 SHA256:x",
		"Failed password for x from 1.2.3.4 port 22 ssh2: sig",
		"Failed publickey for root from 203.0.113.5 port 5555 ssh2: ED25519-CERT SHA256:abc ID x from 6.6.6.6 port 22 ssh2: (serial 1) CA ED25519 SHA256:def",
	} {
		if _, res, f := fieldsOf(t, "sshd", body); res != Miss || f.N != 0 {
			t.Errorf("%q: res=%v n=%d, want Miss with nothing captured", body, res, f.N)
		}
	}
}

// F2: sudo refusals, optional segments, one-token target.
func TestSudoReasonSegmentsAndTarget(t *testing.T) {
	m, res, _ := fieldsOf(t, "sudo", "alice : 3 incorrect password attempts ; TTY=pts/0 ; PWD=/home/alice ; USER=root ; COMMAND=/bin/ls")
	if res != Hit || m["reason"] != "3 incorrect password attempts" || m["target"] != "root" || m["command"] != "/bin/ls" {
		t.Errorf("refusal: %v", m)
	}
	m, res, _ = fieldsOf(t, "sudo", "alice : user NOT in sudoers ; TTY=pts/1 ; PWD=/ ; USER=root ; COMMAND=/bin/id")
	if res != Hit || m["reason"] != "user NOT in sudoers" {
		t.Errorf("not in sudoers: %v", m)
	}
	m, res, _ = fieldsOf(t, "sudo", "alice : TTY=pts/0 ; PWD=/ ; USER=root ; GROUP=wheel ; TSID=000001 ; COMMAND=/bin/id")
	if res != Hit || m["target"] != "root" || m["command"] != "/bin/id" {
		t.Errorf("optional segments folded into target: %v", m)
	}
	m, res, _ = fieldsOf(t, "sudo", "alice : TTY=pts/0 ; PWD=/ ; USER=root ; COMMAND=/bin/true ; USER=nobody ; COMMAND=/usr/bin/id")
	if res != Hit || m["target"] != "root" || m["command"] != "/bin/true ; USER=nobody ; COMMAND=/usr/bin/id" {
		t.Errorf("a COMMAND must never forge an earlier field: %v", m)
	}
	if _, res, f := fieldsOf(t, "sudo", "alice : TTY=pts/0 ; PWD=/ ; USER=root x y ; COMMAND=/bin/id"); res != Miss || f.N != 0 {
		t.Errorf("multi-token target must Miss, got %v", res)
	}
}

// F3: the first value of a repeated key wins, and repeats cannot crowd out others.
func TestDuplicateKeysFirstWinsAndCannotCrowdOut(t *testing.T) {
	m, res, _ := fieldsOf(t, "mcp-agent", `{"msg":"a","msg":"b","level":"x"}`)
	if res != Hit || m["msg"] != "a" || m["level"] != "x" {
		t.Errorf("json dup: %v", m)
	}
	m, res, f := fieldsOf(t, "mcp-agent", `{`+strings.Repeat(`"time":"1",`, 40)+`"msg":"x"}`)
	if res != Hit || m["time"] != "1" || m["msg"] != "x" || f.Over || f.N != 2 {
		t.Errorf("40 repeats crowded out msg: %v over=%v n=%d", m, f.Over, f.N)
	}
	m, res, f = fieldsOf(t, "kernel", "audit: "+strings.Repeat("type=1 ", 40)+"apparmor=ALLOWED")
	if res != Hit || m["type"] != "1" || m["apparmor"] != "ALLOWED" || f.Over {
		t.Errorf("kv dup: %v over=%v", m, f.Over)
	}
}

// F4/F11: a Miss or Fail leaves the Fields exactly as on entry (N, Over, Trunc).
func TestRollbackRestoresEveryFlag(t *testing.T) {
	var f Fields
	f.Reset()
	f.add("keep", []byte("v"))
	f.Over = true
	before := f
	rule := mustSet(t).Lookup([]byte("mcp-agent"))
	if res := rule.Apply([]byte(`{"msg":"x","level":`), &f); res != Fail {
		t.Fatalf("res=%v", res)
	}
	if f.N != before.N || f.Over != before.Over || f.Trunc != before.Trunc {
		t.Errorf("Fail leaked state: N=%d Over=%v Trunc=%v", f.N, f.Over, f.Trunc)
	}
	k := mustSet(t).Lookup([]byte("kernel"))
	if res := k.Apply([]byte(`nothing wanted here "unterminated`), &f); res != Miss {
		t.Fatalf("res=%v", res)
	}
	if f.N != before.N || f.Over != before.Over || f.Trunc != before.Trunc {
		t.Errorf("Miss leaked state: N=%d Over=%v Trunc=%v", f.N, f.Over, f.Trunc)
	}
}

func TestResetBoundsRetainedScratch(t *testing.T) {
	var f Fields
	f.buf = make([]byte, 0, maxScratch+1)
	f.Reset()
	if cap(f.buf) > maxScratch {
		t.Fatalf("retained %d bytes of scratch", cap(f.buf))
	}
}

// F7 and the stray-quote case.
func TestKVApostropheAndStrayQuote(t *testing.T) {
	m, res, f := fieldsOf(t, "kernel", "audit: obj={Name:o'brien} type=7")
	if res != Hit || m["type"] != "7" || f.Trunc {
		t.Errorf("apostrophe swallowed the line: %v trunc=%v", m, f.Trunc)
	}
	m, res, f = fieldsOf(t, "kernel", `audit: "note type=7 comm=sh`)
	if res != Hit || m["type"] != "7" || m["comm"] != "sh" || f.Trunc {
		t.Errorf("stray quote dropped later pairs: %v trunc=%v", m, f.Trunc)
	}
}

// F5/F6 and review B 2,3,5,7,9,10: specs that compile must do what they say.
func TestCompileRejectsSilentlyIgnoredOrUnsafeSpecs(t *testing.T) {
	allSSHD := []Out{{"event", ""}, {"method", ""}, {"user", ""}, {"ip", "ip"}, {"port", "int"}, {"sig", ""}}
	bad := map[string]Spec{
		"hand omits a field":     {Program: "p", Kind: "hand", Hand: "sshd", Out: []Out{{"user", ""}, {"ip", "ip"}}},
		"hand duplicate out":     {Program: "p", Kind: "hand", Hand: "sshd", Out: append(append([]Out{}, allSSHD...), Out{"user", ""})},
		"dissect keys no then":   {Program: "p", Kind: "dissect", Patterns: []string{"%{a} %{b}"}, Out: []Out{{"a", ""}, {"b", ""}}, Keys: []Key{{From: "x"}}},
		"trim chars no trim":     {Program: "p", Kind: "dissect", Patterns: []string{"%{a} %{b}"}, Out: []Out{{"a", ""}, {"b", ""}}, TrimChars: "."},
		"max depth on raw":       {Program: "p", Kind: "raw", MaxDepth: 4},
		"max depth on hand":      {Program: "p", Kind: "hand", Hand: "sshd", Out: allSSHD, MaxDepth: 4},
		"duplicate source key":   {Program: "p", Kind: "kv", Keys: []Key{{From: "a", Name: "x"}, {From: "a", Name: "y"}}},
		"source key with space":  {Program: "p", Kind: "kv", Keys: []Key{{From: "a b"}}},
		"source key with equals": {Program: "p", Kind: "kv", Keys: []Key{{From: "a=b"}}},
		"dissect repeated key":   {Program: "p", Kind: "dissect", Patterns: []string{"%{a} %{a}"}, Out: []Out{{"a", ""}}},
		"arrow inside a name":    {Program: "p", Kind: "dissect", Patterns: []string{"%{a->#3} %{b}"}, Out: []Out{{"a", ""}, {"b", ""}}},
		"chain key undeclared":   {Program: "p", Kind: "dissect", Then: "kv", Patterns: []string{"%{msg} x %{rest}"}, Keys: []Key{{From: "k"}}},
		"fixed width last key":   {Program: "p", Kind: "dissect", Patterns: []string{"%{a} %{b#3}"}, Out: []Out{{"a", ""}, {"b", ""}}},
	}
	for name, sp := range bad {
		if _, err := Compile([]Spec{sp}, nil); err == nil {
			t.Errorf("%s: expected a compile error", name)
		}
	}
	noop := func([]byte, *Fields) Result { return Miss }
	if _, err := Compile(nil, &Options{Hand: map[string]HandFunc{"sshd": {Names: []string{"a"}, Fn: noop}}}); err == nil {
		t.Error("shadowing a built-in hand parser must fail")
	}
	if _, err := Compile(nil, &Options{Hand: map[string]HandFunc{"mine": {Names: []string{"a"}}}}); err == nil {
		t.Error("a hand parser with a nil Fn must fail at compile, not panic per line")
	}
	ok, err := Compile([]Spec{{Program: "p", Kind: "hand", Hand: "mine", Out: []Out{{"a", ""}}}},
		&Options{Hand: map[string]HandFunc{"mine": {Names: []string{"a"}, Fn: noop}}})
	if err != nil || ok.Len() != 1 {
		t.Errorf("a new hand parser must register: %v", err)
	}
}

func TestRuleAccessorsAreReadOnlyViews(t *testing.T) {
	r := mustSet(t).Lookup([]byte("sshd"))
	if r.Program() != "sshd" || r.Kind() != KindHand {
		t.Fatalf("program=%q kind=%v", r.Program(), r.Kind())
	}
	c := r.Catalog()
	c[0].Name = "tampered"
	if r.Catalog()[0].Name == "tampered" {
		t.Fatal("Catalog must return a copy")
	}
}
