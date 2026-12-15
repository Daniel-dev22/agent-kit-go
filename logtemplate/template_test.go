package logtemplate

import (
	"strings"
	"testing"
	"unicode/utf8"
)

func TestAppendTemplate(t *testing.T) {
	cases := []struct {
		name string
		msg  string
		want string
	}{
		{
			name: "etcd-style JSON with hex ids and digits",
			msg:  `{"level":"info","ts":"2026-12-14T09:30:00Z","caller":"etcdserver/server.go:2024","msg":"applied entries","index":4821,"term":7}`,
			want: "info etcdserver/server.go:N applied entries",
		},
		{
			name: "JSON with missing caller keeps the double space",
			msg:  `{"level":"warn","msg":"slow read 15ms"}`,
			want: "warn  slow read Nms",
		},
		{
			name: "JSON nested object keys are ignored",
			msg:  `{"level":"debug","meta":{"msg":"nested"},"caller":"x.go:9","msg":"real"}`,
			want: "debug x.go:N real",
		},
		{
			name: "JSON truncated inside msg leaves msg empty",
			msg:  `{"level":"error","caller":"a.go:1","msg":"cut`,
			want: "error a.go:N ",
		},
		{
			name: "syslog prefix stripped, err= value kept and digit-normalised",
			msg:  `2026-12-14T09:30:00Z node-a login ok user="alice" err="x 12"`,
			want: `login ok user="S" err="x N"`,
		},
		{
			name: "syslog prefix stripped, other quoted value replaced",
			msg:  `2026-12-14T09:30:00Z node-a login ok user="alice" err="y 12"`,
			want: `login ok user="S" err="y N"`,
		},
		{
			name: "error= and msg= values kept, other quoted value replaced",
			msg:  `2026-12-14T09:30:00Z node-a error="disk full 500" msg="retry 3" code="E42"`,
			want: `error="disk full N" msg="retry N" code="S"`,
		},
		{
			name: "escaped quote inside a string does not end it",
			msg:  `2026-12-14T09:30:00Z node-a note="say \"hi\" now" err="a"`,
			want: `note="S" err="a"`,
		},
		{
			name: "unbalanced quote copies the rest of the line",
			msg:  `2026-12-14T09:30:00Z node-a value="unterminated 77`,
			want: `value="unterminated N`,
		},
		{
			name: "hex run of 7 collapses digits, run of 8 becomes X",
			msg:  `2026-12-14T09:30:00Z node-a id=abcdef1 req=abcdef12`,
			want: "id=abcdefN req=X",
		},
		{
			name: "hex-letter run of 12 becomes X",
			msg:  `hash deadbeefcafe`,
			want: "hash X",
		},
		{
			name: "prefix with digits and no quotes",
			msg:  `2026-12-14T09:30:00Z node-a login 42`,
			want: "login N",
		},
		{
			name: "two tokens without trailing space strip nothing",
			msg:  `a b`,
			want: "a b",
		},
		{
			name: "single token is kept",
			msg:  `single`,
			want: "single",
		},
		{
			name: "empty message",
			msg:  ``,
			want: ``,
		},
		{
			name: "slog JSON keeps level and msg in any key order",
			msg:  `{"time":"2026-12-14T09:30:00Z","level":"ERROR","msg":"db down 3"}`,
			want: "ERROR  db down N",
		},
		{
			name: "slog JSON behind a timestamp prefix",
			msg:  `2026-12-14T09:30:00Z node-a {"time":"t","level":"INFO","msg":"cache warmed"}`,
			want: "INFO  cache warmed",
		},
		{
			name: "JSON object behind a wrapper token keeps the wrapper and reads msg",
			msg:  `2026-12-14T09:30:00Z node-a app[812]: {"time":"t","level":"INFO","msg":"sync offline"}`,
			want: `app[N]: INFO  sync offline`,
		},
		{
			name: "JSON object with none of level, caller, msg falls back to plain",
			msg:  `{"a":"b","n":5}`,
			want: `{"S":"S","S":N}`,
		},
		{
			name: "logfmt level first with a spaced quoted msg is not cut through",
			msg:  `level=warn msg="retry scheduled" user="alice" err="EOF"`,
			want: `level=warn msg="retry scheduled" user="S" err="EOF"`,
		},
		{
			name: "no timestamp: leading words are kept",
			msg:  `ERROR err=timeout waiting for lock`,
			want: `ERROR err=timeout waiting for lock`,
		},
		{
			name: "ansible module name is kept",
			msg:  `ansible-ansible.legacy.file Invoked with path=/x`,
			want: `ansible-ansible.legacy.file Invoked with path=/x`,
		},
		{
			name: "BSD syslog prefix including the host is stripped",
			msg:  `Dec  4 09:30:00 node-a sshd[812]: session closed`,
			want: `sshd[N]: session closed`,
		},
		{
			name: "ISO date and time split across tokens: only the time is dropped",
			msg:  `2026-12-14 09:30:00,412 ERROR [app.pay] charge failed`,
			want: `ERROR [app.pay] charge failed`,
		},
		{
			name: "RFC3339 then a level word: no host to drop",
			msg:  `2026-12-14T09:30:00.001Z INFO  server: ready`,
			want: `INFO  server: ready`,
		},
		{
			name: "timestamp prefix with extra spaces",
			msg:  `2026-12-14T09:30:00Z  node-a  ready`,
			want: `ready`,
		},
		{
			name: "timestamp and host only has an empty template",
			msg:  `2026-12-14T09:30:00Z node-a`,
			want: ``,
		},
		{
			name: "stderr= and submsg= are not kept values",
			msg:  `stderr="boom 1" submsg="x" msg="kept 2"`,
			want: `stderr="S" submsg="S" msg="kept N"`,
		},
		{
			name: "a real line that normalises to the overflow text is disambiguated",
			msg:  `<overflow>`,
			want: `<overflow>.`,
		},
		{
			name: "syslog timestamp with a started line",
			msg:  `2026-12-14T09:30:00Z Started server on :8080`,
			want: `Started server on :N`,
		},
		{
			name: "CRI stdout partial-flag line keeps the message",
			msg:  `2026-12-14T09:30:00Z stdout F hello 5`,
			want: `hello N`,
		},
		{
			name: "CRI stderr partial-flag line keeps the message",
			msg:  `2026-12-14T09:30:00Z stderr P partial 7`,
			want: `partial N`,
		},
		{
			name: "RFC3339 timestamp and host are stripped before a wrapper",
			msg:  `2026-12-14T09:30:00Z node-a app: x`,
			want: `app: x`,
		},
		{
			name: "ISO space-separated timestamp and host are stripped",
			msg:  `2026-12-14 09:30:00 node-a app: x`,
			want: `app: x`,
		},
		{
			name: "BSD timestamp with fractional seconds and host is stripped",
			msg:  `Dec 14 09:30:00.123 node-a app: x`,
			want: `app: x`,
		},
		{
			name: "wrapper token with a JSON object: msg is read and the id is normalised",
			msg:  `api[1]: request {"msg":"login"} took 15ms status=ok`,
			want: `api[N]: request {"S":"S"} took Nms status=ok`,
		},
		{
			name: "RFC3339 timestamp alone leaves the ready word",
			msg:  `2026-12-14T09:30:00Z ready`,
			want: `ready`,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := string(AppendTemplate(nil, tc.msg))
			if got != tc.want {
				t.Fatalf("AppendTemplate(%q)\n got  %q\n want %q", tc.msg, got, tc.want)
			}
		})
	}
}

// TestErrValuesNeverShareTemplate is the negative control for value-sensitive
// normalisation: each seeded pair differs only in a value that must stay distinct
// (an err=, msg=, level=, status= or wrapper-token value), and must never share a
// template. The pair count is asserted non-zero so the check cannot pass vacuously.
func TestErrValuesNeverShareTemplate(t *testing.T) {
	pairs := []struct{ a, b string }{
		{`2026-12-14T09:30:00Z node-a login ok user="alice" err="x 12"`, `2026-12-14T09:30:00Z node-a login ok user="alice" err="y 12"`},
		{`ERROR err=timeout waiting for lock`, `ERROR err=refused waiting for lock`},
		{`ansible-ansible.legacy.file Invoked with X`, `ansible-ansible.legacy.copy Invoked with X`},
		{`{"time":"t","level":"INFO","msg":"cache warmed"}`, `{"time":"t","level":"INFO","msg":"cache cold"}`},
		{`app[1]: {"time":"t","level":"INFO","msg":"sync offline"}`, `app[1]: {"time":"t","level":"INFO","msg":"sync online"}`},
		{`2026-12-14T09:30:00Z ubuntu mcp-agent[1]: {"time":"t","a":"b","c":"d","msg":"sync offline"}`, `2026-12-14T09:30:00Z ubuntu mcp-agent[1]: {"time":"t","a":"b","c":"d","msg":"sync online"}`},
		{`level=warn msg="retry scheduled" err="EOF"`, `level=warn msg="retry scheduled" err="EPIPE"`},
		{`2026-12-14T09:30:00Z Started server on :8080`, `2026-12-14T09:30:00Z Stopped server on :8080`},
		{`2026-12-14T09:30:00Z level=info msg="x"`, `2026-12-14T09:30:00Z level=error msg="x"`},
		{`2026-12-14T09:30:00Z INFO: ready`, `2026-12-14T09:30:00Z ERROR: ready`},
		{`2026-12-14T09:30:00Z INF ready`, `2026-12-14T09:30:00Z WRN ready`},
		{`api[1]: request {"msg":"login"} took 15ms status=ok`, `api[1]: request {"msg":"login"} took 15ms status=fail`},
		{`msg="publish failed" payload={"msg":"x"} err="timeout"`, `msg="publish failed" payload={"msg":"x"} err="refused"`},
	}
	if len(pairs) == 0 {
		t.Fatal("negative control has no seeded pairs")
	}
	for _, p := range pairs {
		if p.a == p.b {
			t.Fatalf("seeded pair is identical: %q", p.a)
		}
		ta := AppendTemplate(nil, p.a)
		tb := AppendTemplate(nil, p.b)
		if string(ta) == string(tb) {
			t.Errorf("different err= values share template %q", ta)
		}
		if TemplateID(ta) == TemplateID(tb) {
			t.Errorf("different err= values share template id for %q", ta)
		}
	}
}

func TestTemplateIDVectors(t *testing.T) {
	cases := []struct {
		name     string
		template string
		want     int64
	}{
		{"empty template is the FNV offset basis", "", -3750763034362895579},
		{"etcd-style template", "info etcdserver/server.go:N applied entries", -7208596203237331283},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := TemplateID([]byte(tc.template)); got != tc.want {
				t.Fatalf("TemplateID(%q) = %d, want %d", tc.template, got, tc.want)
			}
		})
	}
}

func TestHashToIDRemapsReservedIDs(t *testing.T) {
	cases := []struct {
		name string
		h    uint64
		want int64
	}{
		{"zero is remapped to 2", 0, 2},
		{"one (overflow) is remapped to 3", 1, 3},
		{"two is unchanged", 2, 2},
		{"all-ones is cast to -1 and unchanged", ^uint64(0), -1},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := hashToID(tc.h); got != tc.want {
				t.Fatalf("hashToID(%d) = %d, want %d", tc.h, got, tc.want)
			}
		})
	}
}

func TestTemplateIDNeverReservedForPlainTemplates(t *testing.T) {
	for _, s := range []string{"", "a", `login ok user="S"`, OverflowTemplate} {
		if id := TemplateID([]byte(s)); id == 0 || id == OverflowTemplateID {
			t.Fatalf("TemplateID(%q) = %d, reserved id produced", s, id)
		}
	}
}

// TestAppendTemplateAllocs pins the zero-allocation contract for a reused dst on
// each normalisation path: wrapper JSON, both timestamp splits, the overflow
// '.' append, a line over the 1024-byte template cap and one over maxInputLen.
func TestAppendTemplateAllocs(t *testing.T) {
	cases := []struct {
		name string
		msg  string
	}{
		{"wrapper JSON line", `2026-12-14T09:30:00Z node-a app[812]: {"time":"t","level":"INFO","msg":"sync offline"}`},
		{"ISO date and time split", `2026-12-14 09:30:00,412 ERROR [app.pay] charge failed`},
		{"BSD fractional timestamp", `Dec 14 09:30:00.123 node-a app: x`},
		{"line equal to overflow text", OverflowTemplate},
		{"3000-byte plain line", strings.Repeat("x", 3000)},
		{"100000-byte plain line", strings.Repeat("y", 100000)},
		{"2000 bytes of 0x80 continuation", strings.Repeat("\x80", 2000)},
	}
	dst := make([]byte, 0, 64<<10)
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			msg := tc.msg
			allocs := testing.AllocsPerRun(100, func() {
				dst = AppendTemplate(dst[:0], msg)
			})
			if allocs != 0 {
				t.Fatalf("AppendTemplate allocated %.1f times per run, want 0", allocs)
			}
		})
	}
}

// TestOverflowDot documents the known benign collision: a real line equal to the
// overflow text and a line '<overflow>.' both normalise to '<overflow>.'.
func TestOverflowDot(t *testing.T) {
	for _, msg := range []string{OverflowTemplate, OverflowTemplate + "."} {
		if got := string(AppendTemplate(nil, msg)); got != OverflowTemplate+"." {
			t.Fatalf("AppendTemplate(%q) = %q, want %q", msg, got, OverflowTemplate+".")
		}
	}
}

// TestCutRuneBoundary checks the template cap never splits a UTF-8 sequence and
// never empties a template whose bytes are all continuation bytes.
func TestCutRuneBoundary(t *testing.T) {
	// 'z' is not a hex digit, so the 1023 ASCII bytes survive collapsing and the
	// 3-byte rune straddles the 1024-byte cap.
	multi := strings.Repeat("z", 1023) + "中"
	got := string(AppendTemplate(nil, multi))
	if !utf8.ValidString(got) {
		t.Fatalf("template is invalid UTF-8: %q", got)
	}
	if len(got) != 1023 {
		t.Fatalf("template length = %d, want 1023", len(got))
	}
	junk := strings.Repeat("\x80", 2000)
	got = string(AppendTemplate(nil, junk))
	if len(got) != maxTemplateLen {
		t.Fatalf("continuation-byte template length = %d, want %d", len(got), maxTemplateLen)
	}
}
