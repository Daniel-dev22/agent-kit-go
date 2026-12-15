package logtail

import "testing"

// benchJSONLine is a realistic ~300-byte structured line (etcd-style).
const benchJSONLine = `{"level":"info","ts":"2026-12-14T09:30:01.123456Z","caller":"etcdserver/raft.go:372","msg":"sending snapshot to follower","from":"8e9e05c52164694d","to":"d2c1f4a0b9e83c71","index":1048576,"term":7,"bytes":24117248,"duration_ms":183.42,"peer":"10.0.0.12:2380","request_id":"req-0042","sha256":"c0ffee0123456789abcdef0123456789abcdef0123456789abcdef0123456789"}`

// benchPlainLine is a realistic ~300-byte syslog-prefixed line with quoted values.
const benchPlainLine = `nuc01 sshd[812]: Accepted publickey for daniel from 10.0.0.5 port 51234 ssh2: RSA SHA256:abc123def456 user="daniel" err="timeout after 30s on 10.0.0.7" msg="session 4471 opened for user root by (uid=0)" error="none" code="E42" pid=9918 ts=2026-12-14T09:30:01Z`

func BenchmarkTemplateJSON(b *testing.B) {
	b.ReportAllocs()
	dst := make([]byte, 0, 1024)
	b.SetBytes(int64(len(benchJSONLine)))
	for b.Loop() {
		dst = AppendTemplate(dst[:0], benchJSONLine)
	}
}

func BenchmarkTemplatePlain(b *testing.B) {
	b.ReportAllocs()
	dst := make([]byte, 0, 1024)
	b.SetBytes(int64(len(benchPlainLine)))
	for b.Loop() {
		dst = AppendTemplate(dst[:0], benchPlainLine)
	}
}

// TestAppendTemplateZeroAllocs asserts the hot path allocates nothing once dst
// has capacity, for both line shapes.
func TestAppendTemplateZeroAllocs(t *testing.T) {
	for _, tc := range []struct {
		name string
		line string
	}{
		{"json", benchJSONLine},
		{"plain", benchPlainLine},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dst := make([]byte, 0, 1024)
			allocs := testing.AllocsPerRun(200, func() {
				dst = AppendTemplate(dst[:0], tc.line)
			})
			if allocs != 0 {
				t.Fatalf("AppendTemplate allocated %v times per run, want 0", allocs)
			}
		})
	}
}
