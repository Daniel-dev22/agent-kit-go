package logfields

import "testing"

// Each benchmark reports ns/line (ns/op divided by the pass length) so numbers
// from different corpus sizes compare. Split, Lookup and body parsing are
// measured SEPARATELY, so a fast piece cannot hide a slow one, and then
// together on a mixed stream (the real per-line path).

const benchLines = 10

func perLine(b *testing.B, lines int) {
	b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N)/float64(lines), "ns/line")
}

func BenchmarkSplit(b *testing.B) {
	iso := []byte("2026-12-19T07:00:36.519821-05:00 ubuntu mcp-agent[6657]: {\"time\":\"x\"}")
	bsd := []byte("Dec 19 07:00:36 ubuntu sshd[2210]: Accepted publickey for daniel from 10.1.2.3 port 52144 ssh2")
	for _, c := range []struct {
		name string
		line []byte
	}{{"iso", iso}, {"bsd", bsd}} {
		b.Run("kit/"+c.name, func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				Split(c.line)
			}
		})
		b.Run("agent-original/"+c.name, func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				oracleSplitProgram(oracleAfterTimestampAndHost(c.line))
			}
		})
	}
}

func BenchmarkLookup(b *testing.B) {
	s := mustSet(b)
	hit, miss := []byte("sshd"), []byte("some-unruled-program")
	b.Run("hit", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			if s.Lookup(hit) == nil {
				b.Fatal("nil")
			}
		}
	})
	b.Run("miss", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			if s.Lookup(miss) != nil {
				b.Fatal("non-nil")
			}
		}
	})
}

// BenchmarkBody parses pre-split messages: the rule's own cost.
func BenchmarkBody(b *testing.B) {
	s := mustSet(b)
	for _, fam := range families {
		var msgs [][]byte
		var rule *Rule
		for _, l := range corpus(fam, benchLines) {
			_, p, m := Split(l)
			rule = s.Lookup(p)
			msgs = append(msgs, m)
		}
		if rule == nil {
			continue
		}
		b.Run(fam.prog, func(b *testing.B) {
			var f Fields
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				for _, m := range msgs {
					f.Reset()
					rule.Apply(m, &f)
				}
			}
			perLine(b, len(msgs))
		})
	}
}

// BenchmarkMissGate is the first-byte reject: a non-JSON body under a JSON
// rule. Budget: under 50 ns.
func BenchmarkMissGate(b *testing.B) {
	s := mustSet(b)
	rule := s.Lookup([]byte("mcp-agent"))
	for _, c := range []struct{ name, body string }{
		{"logfmt", `level=info ts=2026-12-19T10:00:00Z msg="plain logfmt line, not json" n=1`},
		{"plain", "Registering new address record for 10.1.2.3 on eth0.IPv4."},
	} {
		msg := []byte(c.body)
		b.Run(c.name, func(b *testing.B) {
			var f Fields
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				f.Reset()
				if rule.Apply(msg, &f) != Miss {
					b.Fatal("expected Miss")
				}
			}
		})
	}
}

// BenchmarkFull is the real per-line path (Split, Lookup, Apply) over one
// family, and BenchmarkMixed interleaves every family as a multi-program file
// does.
func BenchmarkFull(b *testing.B) {
	s := mustSet(b)
	for _, fam := range families {
		lines := corpus(fam, benchLines)
		b.Run(fam.prog, func(b *testing.B) {
			var f Fields
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				for _, l := range lines {
					run(s, l, &f)
				}
			}
			perLine(b, len(lines))
		})
	}
}

func BenchmarkMixed(b *testing.B) {
	s := mustSet(b)
	per := make([][][]byte, len(families))
	for i, fam := range families {
		per[i] = corpus(fam, benchLines)
	}
	var lines [][]byte
	for j := 0; j < benchLines; j++ {
		for i := range families {
			lines = append(lines, per[i][j])
		}
	}
	var f Fields
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		for _, l := range lines {
			run(s, l, &f)
		}
	}
	perLine(b, len(lines))
}
