package logfields

import (
	"fmt"
	"strings"
	"testing"
)

// Steady-state cost of discovery: the fixed per-line overhead (extra=0, only
// curated keys) and the per-discovered-field cost (extra=3, 10 over the same
// warm rule). The saturated cases are the other steady states: the budget is
// full and every line brings only names that are refused.
//
// Run pinned: taskset -c 0-3 go test -run '^$' -bench Discover -benchmem -count 10.

// discBenchLine builds one line of the given kind: three curated keys then n
// discovered ones named prefix0..prefix(n-1).
func discBenchLine(kind, prefix string, n int) []byte {
	var sb strings.Builder
	if kind == "json" {
		sb.WriteString(`{"level":"warn","msg":"m","status":200`)
		for j := 0; j < n; j++ {
			fmt.Fprintf(&sb, `,"%s%d":%d`, prefix, j, j)
		}
		sb.WriteByte('}')
	} else {
		sb.WriteString(`level=warn msg=m status=200`)
		for j := 0; j < n; j++ {
			fmt.Fprintf(&sb, ` %s%d=%d`, prefix, j, j)
		}
	}
	return []byte(sb.String())
}

var discBenchSink int

func BenchmarkDiscoverSteady(b *testing.B) {
	for _, kind := range []string{"json", "kv"} {
		for _, extra := range []int{0, 3, 10} {
			b.Run(fmt.Sprintf("%s/extra=%d", kind, extra), func(b *testing.B) {
				r := discRule(b, kind, 0)
				d := r.NewDiscovery()
				msg := discBenchLine(kind, "x", extra)
				var f Fields
				for i := 0; i < 3; i++ { // warm: intern every name
					f.Reset()
					r.ApplyDiscover(msg, &f, d)
				}
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					f.Reset()
					r.ApplyDiscover(msg, &f, d)
					discBenchSink += f.N
				}
			})
		}
	}
}

// BenchmarkDiscoverSaturated: budget 3 is full; each line carries 10 names that
// were never seen (over budget), cycling through 256 distinct lines.
func BenchmarkDiscoverSaturated(b *testing.B) {
	for _, kind := range []string{"json", "kv"} {
		b.Run(kind, func(b *testing.B) {
			const n = 256
			lines := make([][]byte, n)
			for i := range lines {
				lines[i] = discBenchLine(kind, fmt.Sprintf("h%d_", i), 10)
			}
			r := discRule(b, kind, 3)
			d := r.NewDiscovery()
			var f Fields
			for i := 0; i < 3; i++ { // saturate the budget on x0..x2
				f.Reset()
				r.ApplyDiscover(discBenchLine(kind, "x", 3), &f, d)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				f.Reset()
				r.ApplyDiscover(lines[i%n], &f, d)
				discBenchSink += f.N
			}
		})
	}
}

// BenchmarkDiscoverRejected: the negative cache is full, so refused names that
// fail the name policy (a secret-looking key) rerun the policy every time.
func BenchmarkDiscoverRejected(b *testing.B) {
	for _, kind := range []string{"json", "kv"} {
		b.Run(kind, func(b *testing.B) {
			const n = 256
			lines := make([][]byte, n)
			for i := range lines {
				lines[i] = discBenchLine(kind, fmt.Sprintf("tok%d_", i), 10) // "tok" + "en" is not a needle: use a real one
			}
			for i := range lines {
				lines[i] = []byte(strings.ReplaceAll(string(lines[i]), "tok", "token"))
			}
			r := discRule(b, kind, 4)
			d := r.NewDiscovery()
			var f Fields
			for i := 0; i < 8; i++ { // fill the negative cache (bounded by the budget)
				f.Reset()
				r.ApplyDiscover(lines[i], &f, d)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				f.Reset()
				r.ApplyDiscover(lines[8+i%(n-8)], &f, d)
				discBenchSink += f.N
			}
		})
	}
}
