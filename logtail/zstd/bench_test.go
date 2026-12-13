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
	{"raw-blocks/random1m.l1", "random1m.l1.zst"},          // incompressible: measures memcpy only
	{"literal-heavy/skewed256k.l3", "literals256k.l3.zst"}, // Huffman literals dominate
	{"sequence-heavy/syslog200k.l3", "syslog200k.l3.zst"},
	{"small-object/syslog8k.l3", "syslog8k.l3.zst"},
	{"small-object/payload300B.l3", "syslog300.l3.zst"}, // piped: window descriptor, no content size
	{"journald/obj300B.l3", "journald300.l3.zst"},       // single-segment frame with content size
	{"journald/obj4k.l3", "journald4k.l3.zst"},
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

// TestDecodeAllocsSteadyState is the zero-allocation gate for the journal
// reader's hot path: a reused destination and reused decoder state must not
// allocate, whether the state is a Decoder's or the package pool's.
func TestDecodeAllocsSteadyState(t *testing.T) {
	for _, file := range []string{"syslog8k.l3.zst", "journald300.l3.zst", "journald4k.l3.zst"} {
		src := readFixture(t, file)
		first, err := Decode(nil, src, Limits{})
		if err != nil {
			t.Fatal(err)
		}
		dst := make([]byte, 0, len(first))
		z := NewDecoder()
		paths := map[string]func() error{
			"Decoder": func() error { _, err := z.Decode(dst[:0], src, Limits{}); return err },
			"pool":    func() error { _, err := Decode(dst[:0], src, Limits{}); return err },
		}
		for name, run := range paths {
			for range 3 { // warm-up
				if err := run(); err != nil {
					t.Fatal(err)
				}
			}
			allocs := testing.AllocsPerRun(100, func() {
				if err := run(); err != nil {
					t.Fatal(err)
				}
			})
			t.Logf("%s %s: %v allocs/op", name, file, allocs)
			if allocs != 0 {
				t.Fatalf("%s %s: steady-state allocs/op = %v, want 0", name, file, allocs)
			}
		}
	}
}

// TestJournaldFixturesShape pins that the journald-shaped fixtures really are
// single-segment frames that carry a content size, so the benchmark measures
// what ZSTD_compress emits.
func TestJournaldFixturesShape(t *testing.T) {
	for _, file := range []string{"journald300.l3.zst", "journald4k.l3.zst"} {
		src := readFixture(t, file)
		h, _, err := parseFrameHeader(src[4:])
		if err != nil {
			t.Fatal(err)
		}
		if !h.single || h.fcs < 0 {
			t.Fatalf("%s: single=%v fcs=%d, want single-segment with content size", file, h.single, h.fcs)
		}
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
