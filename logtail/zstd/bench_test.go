package zstd

import (
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

type benchCase struct {
	name string
	file string
}

var benchCases = []benchCase{
	{"literal-heavy/random1m.l1", "random1m.l1.zst"},
	{"sequence-heavy/syslog200k.l3", "syslog200k.l3.zst"},
	{"small-object/syslog8k.l3", "syslog8k.l3.zst"},
	{"small-object/payload300B.l3", "syslog300.l3.zst"},
}

func loadBenchInput(tb testing.TB, c benchCase) ([]byte, int) {
	tb.Helper()
	src := readFixture(tb, c.file)
	out, err := Decode(nil, src, Limits{})
	if err != nil {
		tb.Fatal(err)
	}
	return src, len(out)
}

func BenchmarkDecode(b *testing.B) {
	for _, c := range benchCases {
		src, size := loadBenchInput(b, c)
		b.Run("pkg/"+c.name, func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(int64(size))
			dst := make([]byte, 0, size)
			for b.Loop() {
				if _, err := Decode(dst[:0], src, Limits{}); err != nil {
					b.Fatal(err)
				}
			}
		})
		b.Run("decoder/"+c.name, func(b *testing.B) {
			z := NewDecoder()
			b.ReportAllocs()
			b.SetBytes(int64(size))
			dst := make([]byte, 0, size)
			for b.Loop() {
				if _, err := z.Decode(dst[:0], src, Limits{}); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func TestDecodeAllocsSteadyState(t *testing.T) {
	src := readFixture(t, "syslog8k.l3.zst")
	z := NewDecoder()
	first, err := z.Decode(nil, src, Limits{})
	if err != nil {
		t.Fatal(err)
	}
	dst := make([]byte, 0, len(first))
	for range 3 { // warm-up
		if _, err := z.Decode(dst[:0], src, Limits{}); err != nil {
			t.Fatal(err)
		}
	}
	allocs := testing.AllocsPerRun(100, func() {
		if _, err := z.Decode(dst[:0], src, Limits{}); err != nil {
			t.Fatal(err)
		}
	})
	t.Logf("Decoder.Decode into reused buffer, syslog8k.l3: %v allocs/op", allocs)
	if allocs > 1 {
		t.Fatalf("steady-state allocs/op = %v, want <= 1", allocs)
	}
}

// TestRoundTripExtendedCLI covers CLI parameter space the default manifest
// omits: windowLog 27 (--long=27), negative levels (--fast), --ultra -22.
func TestRoundTripExtendedCLI(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("testdata", "manifest.ext.txt"))
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSpace(string(raw)), "\n")
	if len(lines) < 3 {
		t.Fatalf("ext manifest has %d fixtures, want >= 3", len(lines))
	}
	for _, line := range lines {
		f := strings.Fields(line)
		if len(f) != 4 {
			t.Fatalf("bad ext manifest line %q", line)
		}
		size, _ := strconv.Atoi(f[1])
		win, _ := strconv.ParseInt(f[3], 10, 64)
		t.Run(f[2], func(t *testing.T) {
			src := readFixture(t, f[2])
			got, err := Decode(nil, src, Limits{MaxWindow: win})
			if err != nil {
				t.Fatal(err)
			}
			if len(got) != size || sha(got) != f[0] {
				t.Fatalf("mismatch: len %d want %d", len(got), size)
			}
			if strings.Contains(f[2], "long27") {
				// The window must exceed the default, and the default must refuse it.
				if _, err := Decode(nil, src, Limits{}); err == nil {
					t.Fatal("default 8 MiB window accepted a windowLog-27 frame")
				}
			}
		})
	}
}
