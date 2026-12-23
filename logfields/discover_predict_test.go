package logfields

import (
	"fmt"
	"math/rand"
	"strings"
	"testing"
)

// discLine renders keys (name=value pairs) as one line of the kind, led by the
// curated status key so a kv line Hits.
func discLine(kind string, keys []string) string {
	var b strings.Builder
	if kind == "json" {
		b.WriteString(`{"status":200`)
		for i, k := range keys {
			fmt.Fprintf(&b, `,"%s":%d`, k, i)
		}
		b.WriteString("}")
		return b.String()
	}
	b.WriteString("status=200")
	for i, k := range keys {
		fmt.Fprintf(&b, " %s=%d", k, i)
	}
	return b.String()
}

// TestDiscoverPredictorOrderIndependent feeds the same key set in a different
// order (and with refused, duplicate and unseen names mixed in) every line and
// requires the captures to equal what the line says, whatever the predictor
// remembers from the lines before.
func TestDiscoverPredictorOrderIndependent(t *testing.T) {
	for _, kind := range []string{"json", "kv"} {
		t.Run(kind, func(t *testing.T) {
			r := discRule(t, kind, 12)
			d := r.NewDiscovery()
			rng := rand.New(rand.NewSource(7))
			pool := []string{"a0", "a1", "a2", "a3", "a4", "a5", "token1", "log.x", "b0", "b1", "b2", "a0", "a1"}
			var f Fields
			for line := 0; line < 3000; line++ {
				n := 1 + rng.Intn(len(pool))
				keys := make([]string, n)
				for i := range keys {
					keys[i] = pool[rng.Intn(len(pool))]
				}
				if line%7 == 0 { // a line that is not a Hit rolls back what it interned
					keys = append(keys, fmt.Sprintf("fresh%d", line))
				}
				msg := discLine(kind, keys)
				if line%11 == 0 && kind == "kv" {
					msg = strings.TrimPrefix(msg, "status=200 ") // no curated key: a Miss
				}
				f.Reset()
				res := r.ApplyDiscover([]byte(msg), &f, d)
				if res != Hit {
					if f.N != 0 {
						t.Fatalf("line %d: Miss left %d captures", line, f.N)
					}
					continue
				}
				want := map[string]string{}
				for i, k := range keys {
					if strings.HasPrefix(k, "token") || strings.HasPrefix(k, "log.") {
						continue
					}
					if _, dup := want[k]; !dup {
						want[k] = fmt.Sprint(i)
					}
				}
				got := map[string]string{}
				for i := 0; i < f.N; i++ {
					if f.Inferred(i) != InfNone {
						got[f.F[i].Name] = string(f.F[i].Val)
					}
				}
				for k, v := range want { // names beyond the budget of 12 may be absent; every other one must match
					if g, ok := got[k]; ok && g != v {
						t.Fatalf("line %d: %s=%q want %q (%s)", line, k, g, v, msg)
					}
				}
				for k := range got {
					if _, ok := want[k]; !ok {
						t.Fatalf("line %d: captured %q the line does not carry or policy refuses (%s)", line, k, msg)
					}
				}
			}
			if s := d.Stats(); s.Names > 12 {
				t.Errorf("names %d beyond budget 12", s.Names)
			}
		})
	}
}

// TestDiscoverGenerationWrap pins that a wrapped line generation clears the
// duplicate stamps instead of treating a stale one as a duplicate.
func TestDiscoverGenerationWrap(t *testing.T) {
	r := discRule(t, "json", 0)
	d := r.NewDiscovery()
	var f Fields
	msg := []byte(`{"status":200,"u":1,"v":2}`)
	for i := 0; i < 3; i++ {
		f.Reset()
		r.ApplyDiscover(msg, &f, d)
	}
	d.gen = ^uint32(0) - 1
	for i := 0; i < 5; i++ { // crosses the wrap
		f.Reset()
		r.ApplyDiscover(msg, &f, d)
		if f.N != 3 {
			t.Fatalf("iteration %d (gen %d): %d captures want 3", i, d.gen, f.N)
		}
	}
}
