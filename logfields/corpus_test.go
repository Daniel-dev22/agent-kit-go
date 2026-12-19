package logfields

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"
)

// Every corpus line carries its syslog header, in the ISO-µs form our hosts
// write and (every third line) the BSD form, because the real pipeline always
// splits a header first and a start-of-line '{' gate sees none of it.

func header(i int, prog string, pid int) string {
	if i%3 == 2 {
		return fmt.Sprintf("Dec 19 07:00:%02d ubuntu %s[%d]: ", i%60, prog, pid)
	}
	return fmt.Sprintf("2026-12-19T07:00:%02d.519821-05:00 ubuntu %s[%d]: ", i%60, prog, pid)
}

func jsonSmall(i int) string {
	pad := ""
	if i == 3 {
		pad = "  " // leading spaces must pass the gate
	}
	return fmt.Sprintf(`%s{"time":"2026-12-19T10:00:%02dZ","level":"INFO","msg":"request done","service":"router","status":%d,"duration":%d}`, pad, i%60, 200+i, 12+i)
}

// Nested "req" repeats allowlisted keys that must NOT be captured; msg holds
// escaped quotes and a surrogate pair; the line sits on the 8-key boundary.
func jsonMedium(i int) string {
	return fmt.Sprintf(`{"time":"2026-12-19T10:00:%02dZ","level":"WARN","msg":"upstream said \"slow down\" while handling \"GET /api/v1/things\" after retry 😀; the client was told to \"back off\" and the circuit breaker moved to half-open state until the next probe succeeds é","service":"gateway","request_id":"req-%08d","req":{"method":"GET","path":"/api/v1/things?x=1","status":404,"level":"deep","headers":{"accept":"application/json","user-agent":"curl/8.5"},"ids":[1,2,3,{"msg":"x"}]},"status":%d,"duration":%d,"caller":"proxy/handler.go:%d"}`,
		i%60, 4242+i, 429, 1500+i, 100+i)
}

func jsonLarge(i int) string {
	var sb strings.Builder
	for sb.Len() < 1500 {
		fmt.Fprintf(&sb, "goroutine %d [running]:\nmain.handle(0xc000123456, <nil>)\n\t/src/app/handler.go:%d +0x1d5\n", i+1, 42+sb.Len()%97)
	}
	b, err := json.Marshal(map[string]any{
		"time": fmt.Sprintf("2026-12-19T10:00:%02dZ", i%60), "level": "ERROR", "msg": "panic recovered",
		"error": "runtime error: invalid memory address <nil> & \"quoted\"", "service": "router",
		"stack": sb.String(), "status": 500, "duration": 77 + i,
	})
	if err != nil {
		panic(err)
	}
	return string(b)
}

var malformedJSON = []string{
	`{"a":`, `{"a"`, `{"a":1`, `{"a":1,`, `{"msg":"abc`, `{"time":"t","level":`,
	`{`, `{"a":[1,2`, `{"a":{"b":1}`, `{"a":tru}`, `{"msg":"bad \q escape"}`, `{"msg":"x"} trailing`,
}

func klogLine(i int) string {
	return fmt.Sprintf(`E1219 07:00:%02d.519681  561250 timeout.go:%d] "Post-timeout activity" logger="UnhandledError" method="GET" path="/api/v1/nodes/n%d" elapsed="%dms" stack="a \"b\" c"`, i%60, 140+i, i, 30+i)
}

func ansibleLine(i int) string {
	return fmt.Sprintf(`ansible-kubernetes.core.k8s_info Invoked with kubeconfig=/etc/rancher/k3s/k3s.yaml kind=Deployment namespace=ns%d name=app%d label_selectors=['app=x', "tier=y"] wait=False api_version=v1`, i, i)
}

func auditLine(i int) string {
	return fmt.Sprintf(`audit: type=1400 audit(1766145636.%03d:%d): apparmor="AUDIT" operation="change_onexec" class="file" profile="snap.x" name="/usr/bin/a=b" pid=%d comm="sh"`, i, 900+i, 3000+i)
}

func systemdLine(i int) string {
	switch i % 3 {
	case 0:
		return "Started docker.service - Docker Application Container Engine."
	case 1:
		return fmt.Sprintf("Stopping user@%d.service - User Manager for UID %d...", 1000+i, 1000+i)
	}
	return fmt.Sprintf("Stopped svc%d.service - Example Service Number %d.", i, i)
}

func sshdLine(i int) string {
	switch i % 3 {
	case 0:
		return fmt.Sprintf("Accepted publickey for daniel from 10.1.2.%d port %d ssh2: ED25519 SHA256:abc%d", i+3, 52144+i, i)
	case 1:
		return fmt.Sprintf("Failed password for invalid user admin from 203.0.113.%d port %d ssh2", i+9, 4022+i)
	}
	return fmt.Sprintf("Disconnected from user daniel 10.1.2.%d port %d", i+3, 52144+i)
}

func sudoLine(i int) string {
	cmds := []string{"/usr/bin/apt update", "/bin/systemctl restart docker", "/usr/bin/journalctl -u ssh -n 100"}
	return fmt.Sprintf("daniel%d : TTY=pts/%d ; PWD=/home/daniel ; USER=root ; COMMAND=%s", i, i%4, cmds[i%3])
}

func avahiLine(i int) string {
	return fmt.Sprintf("Registering new address record for 10.1.2.%d on eth%d.IPv4.", i+3, i%3)
}

func tailscaledLine(i int) string {
	return fmt.Sprintf("logtail: upload succeeded after %d failures and %ds", i, 9+i)
}

// family is one program's lines (header included) and its expected result.
type family struct {
	prog  string
	pid   int
	body  func(int) string
	want  Result // for the well-formed corpus
	nKeys int    // fields expected for line 0 (0 = not checked)
}

var families = []family{
	{"mcp-agent", 6657, jsonSmall, Hit, 6},
	{"session-supervisor", 811, jsonMedium, Hit, 8},
	{"etcd-mesh", 902, jsonLarge, Hit, 7}, // stack is not allowlisted
	{"k3s", 561250, klogLine, Hit, 0},
	{"python3", 4410, ansibleLine, Hit, 0},
	{"kernel", 0, auditLine, Hit, 0},
	{"systemd", 1, systemdLine, Hit, 3},
	{"sshd", 2210, sshdLine, Hit, 0},
	{"sudo", 3301, sudoLine, Hit, 5},
	{"avahi-daemon", 700, avahiLine, Miss, 0},
	{"tailscaled", 640, tailscaledLine, Miss, 0},
}

func corpus(f family, n int) [][]byte {
	out := make([][]byte, n)
	for i := range out {
		out[i] = []byte(header(i, f.prog, f.pid) + f.body(i))
	}
	return out
}

// testSpecs is the production-shaped rule table used by tests and benchmarks.
func testSpecs() []Spec {
	return []Spec{
		{Program: "mcp-agent", Kind: "json", Keys: jsonKeys()},
		{Program: "session-supervisor", Kind: "json", Keys: jsonKeys()},
		{Program: "etcd-mesh", Kind: "json", Keys: jsonKeys()},
		{Program: "k3s", Kind: "dissect", Then: "kv",
			Patterns: []string{`%{level#1}%{mmdd} %{clock->} %{pid} %{?src}] %{rest}`},
			Out:      []Out{{"level", "enum"}, {"mmdd", "text"}, {"clock", "text"}, {"pid", "int"}, {"rest", "text"}},
			Keys:     []Key{{From: "logger"}, {From: "method"}, {From: "path"}, {From: "elapsed"}, {From: "stack"}},
		},
		{Program: "python3", Kind: "dissect", Then: "kv",
			Patterns: []string{`%{module} Invoked with %{rest}`},
			Out:      []Out{{"module", "text"}, {"rest", "text"}},
			Keys:     []Key{{From: "kind"}, {From: "namespace"}, {From: "name"}, {From: "label_selectors"}, {From: "api_version"}},
		},
		{Program: "kernel", Kind: "kv", Keys: []Key{
			{From: "type"}, {From: "apparmor"}, {From: "operation"}, {From: "class"}, {From: "profile"}, {From: "name"}, {From: "pid", Type: "int"}, {From: "comm"},
		}},
		{Program: "systemd", Kind: "dissect", Trim: "right", TrimChars: ".",
			Patterns: []string{`%{verb} %{unit} - %{desc}`},
			Out:      []Out{{"verb", "enum"}, {"unit", "text"}, {"desc", "text"}},
		},
		{Program: "sshd", Kind: "hand", Hand: "sshd", Out: []Out{
			{"event", "enum"}, {"method", "enum"}, {"user", "text"}, {"ip", "ip"}, {"port", "int"}, {"sig", "text"},
		}},
		{Program: "sudo", Kind: "hand", Hand: "sudo", Out: []Out{
			{"user", "text"}, {"tty", "text"}, {"pwd", "text"}, {"target", "text"}, {"command", "text"},
		}},
		{Program: "avahi-daemon", Kind: "raw"},
	}
}

func jsonKeys() []Key {
	var ks []Key
	for _, k := range []string{"time", "ts", "level", "severity", "msg", "message", "error", "err", "caller", "service", "component", "request_id", "trace_id", "status", "duration"} {
		ks = append(ks, Key{From: k})
	}
	return ks
}

func mustSet(tb testing.TB) *Set {
	tb.Helper()
	s, err := Compile(testSpecs(), nil)
	if err != nil {
		tb.Fatal(err)
	}
	return s
}
