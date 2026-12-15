package logtail

import "testing"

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
			msg:  `nuc01 sshd[812]: login ok user="daniel" err="x 12"`,
			want: `login ok user="S" err="x N"`,
		},
		{
			name: "syslog prefix stripped, other quoted value replaced",
			msg:  `nuc01 sshd[812]: login ok user="daniel" err="y 12"`,
			want: `login ok user="S" err="y N"`,
		},
		{
			name: "error= and msg= values kept, other quoted value replaced",
			msg:  `nuc01 sshd[812]: error="disk full 500" msg="retry 3" code="E42"`,
			want: `error="disk full N" msg="retry N" code="S"`,
		},
		{
			name: "escaped quote inside a string does not end it",
			msg:  `nuc01 app: note="say \"hi\" now" err="a"`,
			want: `note="S" err="a"`,
		},
		{
			name: "unbalanced quote copies the rest of the line",
			msg:  `nuc01 app: value="unterminated 77`,
			want: `value="unterminated N`,
		},
		{
			name: "hex run of 7 collapses digits, run of 8 becomes X",
			msg:  `nuc01 app: id=abcdef1 req=abcdef12`,
			want: "id=abcdefN req=X",
		},
		{
			name: "hex-letter run of 12 becomes X",
			msg:  `hash deadbeefcafe`,
			want: "hash X",
		},
		{
			name: "prefix with digits and no quotes",
			msg:  `nuc01 app: login 42`,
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

// TestErrValuesNeverShareTemplate is the negative control for err= handling: a
// seeded pair whose only difference is the err= value must never share a
// template. The pair count is asserted non-zero so the check cannot pass vacuously.
func TestErrValuesNeverShareTemplate(t *testing.T) {
	pairs := []struct{ a, b string }{
		{`nuc01 sshd[812]: login ok user="daniel" err="x 12"`, `nuc01 sshd[812]: login ok user="daniel" err="y 12"`},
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
