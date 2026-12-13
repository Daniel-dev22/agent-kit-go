package zstd

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

type fixture struct {
	name string
	sha  string
	size int
}

func loadManifest(t testing.TB) []fixture {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join("testdata", "manifest.txt"))
	if err != nil {
		t.Fatal(err)
	}
	var fx []fixture
	for _, line := range strings.Split(strings.TrimSpace(string(raw)), "\n") {
		f := strings.Fields(line)
		if len(f) != 3 {
			t.Fatalf("bad manifest line %q", line)
		}
		n, err := strconv.Atoi(f[1])
		if err != nil {
			t.Fatal(err)
		}
		fx = append(fx, fixture{name: f[2], sha: f[0], size: n})
	}
	return fx
}

func readFixture(t testing.TB, name string) []byte {
	t.Helper()
	b, err := os.ReadFile(filepath.Join("testdata", name))
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func sha(b []byte) string {
	s := sha256.Sum256(b)
	return hex.EncodeToString(s[:])
}

func TestRoundTripCLI(t *testing.T) {
	fx := loadManifest(t)
	if len(fx) < 20 {
		t.Fatalf("manifest has only %d fixtures", len(fx))
	}
	for _, f := range fx {
		t.Run(f.name, func(t *testing.T) {
			got, err := Decode(nil, readFixture(t, f.name), Limits{})
			if err != nil {
				t.Fatal(err)
			}
			if len(got) != f.size || sha(got) != f.sha {
				t.Fatalf("mismatch: len %d want %d, sha %s want %s", len(got), f.size, sha(got), f.sha)
			}
		})
	}
}

func TestDecodeAppendsToDst(t *testing.T) {
	fx := loadManifest(t)
	var f fixture
	for _, c := range fx {
		if c.name == "syslog200k.l3.zst" {
			f = c
		}
	}
	prefix := []byte("keep-me")
	got, err := Decode(prefix, readFixture(t, f.name), Limits{MaxOutput: int64(f.size)})
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.HasPrefix(got, []byte("keep-me")) || sha(got[len(prefix):]) != f.sha {
		t.Fatal("dst prefix lost or output wrong")
	}
}

func TestConcatenatedAndSkippableFrames(t *testing.T) {
	a := readFixture(t, "repeat100k.l3.zst")
	b := readFixture(t, "onebyte.l3.zst")
	skip := make([]byte, 8+5)
	binary.LittleEndian.PutUint32(skip, 0x184D2A5B)
	binary.LittleEndian.PutUint32(skip[4:], 5)
	in := bytes.Join([][]byte{skip, a, skip, b, a}, nil)
	got, err := Decode(nil, in, Limits{})
	if err != nil {
		t.Fatal(err)
	}
	one, _ := Decode(nil, a, Limits{})
	want := append(append(append([]byte{}, one...), 'x'), one...)
	if !bytes.Equal(got, want) {
		t.Fatalf("concatenation mismatch: %d vs %d", len(got), len(want))
	}
}

func TestMalformedInputs(t *testing.T) {
	valid := readFixture(t, "onebyte.l3.zst")
	tests := []struct {
		name string
		in   []byte
		want error
	}{
		{"empty", nil, ErrCorrupt},
		{"short magic", []byte{0x28, 0xB5}, ErrCorrupt},
		{"bad magic", []byte{1, 2, 3, 4, 5, 6, 7, 8}, ErrCorrupt},
		{"trailing garbage", append(append([]byte{}, valid...), 1, 2, 3, 4), ErrCorrupt},
		{"truncated skippable", []byte{0x50, 0x2A, 0x4D, 0x18, 9, 0, 0, 0, 1}, ErrCorrupt},
		{"reserved header bit", []byte{0x28, 0xB5, 0x2F, 0xFD, 0x08, 0x00}, ErrCorrupt},
		{"dictionary id", []byte{0x28, 0xB5, 0x2F, 0xFD, 0x01, 0x00, 0x05}, ErrUnsupported},
		{"reserved block type", []byte{0x28, 0xB5, 0x2F, 0xFD, 0x00, 0x00, 0x07, 0x00, 0x00}, ErrCorrupt},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := Decode(nil, tc.in, Limits{})
			if !errors.Is(err, tc.want) || got != nil {
				t.Fatalf("got (%d bytes, %v), want %v", len(got), err, tc.want)
			}
		})
	}
}

func TestTruncationAtEveryOffset(t *testing.T) {
	for _, name := range []string{"syslog8k.l3.zst", "syslog8k.l19.zst", "repeat100k.l19.zst", "onebyte.l1.zst", "empty.l1.zst"} {
		t.Run(name, func(t *testing.T) {
			full := readFixture(t, name)
			if _, err := Decode(nil, full, Limits{}); err != nil {
				t.Fatal(err)
			}
			for n := 0; n < len(full); n++ {
				got, err := Decode(nil, full[:n], Limits{})
				if !errors.Is(err, ErrCorrupt) || got != nil {
					t.Fatalf("truncated to %d/%d: got (%d bytes, %v), want ErrCorrupt", n, len(full), len(got), err)
				}
			}
		})
	}
}

func TestBitFlips(t *testing.T) {
	sentinels := []error{ErrCorrupt, ErrChecksum, ErrWindowTooLarge, ErrOutputTooLarge, ErrUnsupported}
	t.Run("checksummed compressed", func(t *testing.T) {
		full := readFixture(t, "syslog200k.l3.zst")
		want, err := Decode(nil, full, Limits{})
		if err != nil {
			t.Fatal(err)
		}
		bad := make([]byte, len(full))
		for i := 0; i < len(full); i += 37 {
			copy(bad, full)
			bad[i] ^= 0x10
			got, err := Decode(nil, bad, Limits{})
			if err == nil {
				// Only a flip that does not change the decoded bytes may succeed.
				if !bytes.Equal(got, want) {
					t.Fatalf("flip at %d decoded to different bytes without an error", i)
				}
				continue
			}
			ok := false
			for _, s := range sentinels {
				ok = ok || errors.Is(err, s)
			}
			if !ok || got != nil {
				t.Fatalf("flip at %d: untyped error %v", i, err)
			}
		}
	})
	t.Run("raw block content flip is a checksum error", func(t *testing.T) {
		full := readFixture(t, "random1m.l1.zst")
		for _, i := range []int{len(full) / 2, len(full) / 3, len(full) - 9} {
			bad := append([]byte{}, full...)
			bad[i] ^= 0x01
			if _, err := Decode(nil, bad, Limits{}); !errors.Is(err, ErrChecksum) {
				t.Fatalf("flip at %d: got %v, want ErrChecksum", i, err)
			}
		}
	})
}

func TestWindowTooLargeBeforeAlloc(t *testing.T) {
	// FHD 0x00 (windowed, no checksum, no content size) + window descriptor
	// exponent 30 = 2^40 bytes = 1 TiB, then a (never reached) block header.
	huge := []byte{0x28, 0xB5, 0x2F, 0xFD, 0x00, 30 << 3, 0x01, 0x00, 0x00}
	var err error
	allocs := testing.AllocsPerRun(50, func() { _, err = Decode(nil, huge, Limits{}) })
	if !errors.Is(err, ErrWindowTooLarge) {
		t.Fatalf("got %v, want ErrWindowTooLarge", err)
	}
	if allocs != 0 {
		t.Fatalf("1 TiB window allocated %v times before being refused", allocs)
	}

	// A real frame refused by a small MaxWindow.
	if _, err := Decode(nil, readFixture(t, "syslog200k.l3.nofcs.zst"), Limits{MaxWindow: 1 << 10}); !errors.Is(err, ErrWindowTooLarge) {
		t.Fatalf("got %v, want ErrWindowTooLarge", err)
	}
}

func TestOutputTooLarge(t *testing.T) {
	t.Run("declared content size refused before decoding", func(t *testing.T) {
		// Single-segment frame declaring 2^40 bytes of content.
		in := []byte{0x28, 0xB5, 0x2F, 0xFD, 0xE0, 0, 0, 0, 0, 0, 1, 0, 0, 0x01, 0x00, 0x00}
		var err error
		allocs := testing.AllocsPerRun(50, func() { _, err = Decode(nil, in, Limits{}) })
		if !errors.Is(err, ErrOutputTooLarge) || allocs != 0 {
			t.Fatalf("got %v with %v allocs, want ErrOutputTooLarge with 0", err, allocs)
		}
	})
	t.Run("declared size on a real frame", func(t *testing.T) {
		if _, err := Decode(nil, readFixture(t, "syslog200k.l3.zst"), Limits{MaxOutput: 1000}); !errors.Is(err, ErrOutputTooLarge) {
			t.Fatalf("got %v", err)
		}
	})
	t.Run("enforced while decoding without a declared size", func(t *testing.T) {
		for _, name := range []string{"syslog200k.l3.nofcs.zst", "multiblock.l1.nofcs.zst"} {
			for _, max := range []int64{1, 1000, 128 << 10, 150 << 10} {
				got, err := Decode(nil, readFixture(t, name), Limits{MaxOutput: max})
				if !errors.Is(err, ErrOutputTooLarge) || got != nil {
					t.Fatalf("%s max %d: got (%d bytes, %v)", name, max, len(got), err)
				}
			}
		}
	})
	t.Run("exactly at the limit succeeds", func(t *testing.T) {
		got, err := Decode(nil, readFixture(t, "syslog200k.l3.nofcs.zst"), Limits{MaxOutput: 200 << 10})
		if err != nil || len(got) != 200<<10 {
			t.Fatalf("got (%d, %v)", len(got), err)
		}
	})
}

// rleBomb builds a windowed frame of n RLE blocks of 128 KiB zeros (no
// declared content size), so only the running output limit can stop it.
func rleBomb(blocks int) []byte {
	in := []byte{0x28, 0xB5, 0x2F, 0xFD, 0x00, 7 << 3}
	for i := 0; i < blocks; i++ {
		h := uint32(128<<10)<<3 | 1<<1
		if i == blocks-1 {
			h |= 1
		}
		in = append(in, byte(h), byte(h>>8), byte(h>>16), 0)
	}
	return in
}

func TestRLEBombStaysUnderMaxOutput(t *testing.T) {
	bomb := rleBomb(800) // 100 MiB of zeros from ~3 KiB
	if len(bomb) > 4<<10 {
		t.Fatalf("bomb input is %d bytes", len(bomb))
	}
	for _, max := range []int64{0, 1 << 20, 16<<20 + 1} {
		got, err := Decode(nil, bomb, Limits{MaxOutput: max})
		if !errors.Is(err, ErrOutputTooLarge) || got != nil {
			t.Fatalf("max %d: got (%d bytes, %v), want ErrOutputTooLarge", max, len(got), err)
		}
	}
	// The same shape within the limit decodes and is all zeros.
	got, err := Decode(nil, rleBomb(4), Limits{})
	if err != nil || len(got) != 4*128<<10 || bytes.Count(got, []byte{0}) != len(got) {
		t.Fatalf("small RLE frame: (%d, %v)", len(got), err)
	}
}

func TestLimitsDefaults(t *testing.T) {
	l := Limits{}.withDefaults()
	if l.MaxWindow != 8<<20 || l.MaxOutput != 16<<20 {
		t.Fatalf("defaults %+v", l)
	}
}

func TestXXH64Vectors(t *testing.T) {
	tests := []struct {
		in   string
		want uint64
	}{
		{"", 0xEF46DB3751D8E999},
		{"a", 0xD24EC4F1A98C6E5B},
		{"abc", 0x44BC2CF5AD770999},
	}
	for _, tc := range tests {
		if got := xxh64([]byte(tc.in)); got != tc.want {
			t.Errorf("xxh64(%q) = %#x, want %#x", tc.in, got, tc.want)
		}
	}
}

// The 32+ byte and tail paths of xxh64 are checked against the checksum the
// zstd CLI stored in each fixture frame.
func TestXXH64AgainstFixtureChecksums(t *testing.T) {
	for _, f := range loadManifest(t) {
		if strings.Contains(f.name, "nocheck") {
			continue
		}
		raw := readFixture(t, f.name)
		out, err := Decode(nil, raw, Limits{})
		if err != nil {
			t.Fatal(err)
		}
		if uint32(xxh64(out)) != binary.LittleEndian.Uint32(raw[len(raw)-4:]) {
			t.Fatalf("%s: xxh64 does not match the stored checksum", f.name)
		}
	}
}

func TestPredefinedTablesAreComplete(t *testing.T) {
	norms := [3][]int16{llDefaultNorm, ofDefaultNorm, mlDefaultNorm}
	for k, n := range norms {
		sum := 0
		for _, c := range n {
			if c == -1 {
				sum++
			} else {
				sum += int(c)
			}
		}
		if sum != 1<<seqDefAL[k] {
			t.Errorf("kind %d: counts sum to %d, want %d", k, sum, 1<<seqDefAL[k])
		}
		if len(n) > seqMaxSym[k]+1 {
			t.Errorf("kind %d: %d symbols exceeds max symbol %d", k, len(n), seqMaxSym[k])
		}
	}
	if len(llBase) != 36 || len(mlBase) != 53 {
		t.Fatal("base tables have the wrong size")
	}
}

func TestBuildFSE(t *testing.T) {
	tests := []struct {
		name    string
		norm    []int16
		al      uint
		wantErr bool
	}{
		{"ll predefined", llDefaultNorm, 6, false},
		{"ml predefined", mlDefaultNorm, 6, false},
		{"of predefined", ofDefaultNorm, 5, false},
		{"skewed with less-than-one", []int16{16, 8, 4, 2, 1, -1}, 5, false},
		{"uniform", []int16{8, 8, 8, 8}, 5, false},
		{"single symbol", []int16{32}, 5, false},
		{"underfull", []int16{16, 8, 4, 2}, 5, true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			out := make([]fseEntry, 1<<tc.al)
			err := buildFSE(tc.norm, tc.al, out)
			if tc.wantErr {
				if !errors.Is(err, ErrCorrupt) {
					t.Fatalf("got %v, want ErrCorrupt", err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			size := 1 << tc.al
			// Per symbol: it owns count states and the (baseline, 2^nb)
			// intervals of those states tile the whole state space exactly.
			for s, c := range tc.norm {
				want := int(c)
				if c == -1 {
					want = 1
				}
				covered := make([]bool, size)
				n := 0
				for _, e := range out {
					if int(e.sym) != s {
						continue
					}
					n++
					for i := 0; i < 1<<e.nb; i++ {
						st := int(e.newState) + i
						if st >= size {
							t.Fatalf("symbol %d: interval leaves the table", s)
						}
						if covered[st] {
							t.Fatalf("symbol %d: overlapping intervals", s)
						}
						covered[st] = true
					}
				}
				if n != want {
					t.Fatalf("symbol %d owns %d states, want %d", s, n, want)
				}
				if c > 0 {
					for st, ok := range covered {
						if !ok {
							t.Fatalf("symbol %d: state %d uncovered", s, st)
						}
					}
				}
			}
		})
	}

	// Less-than-one symbols sit at the top of the table and reset the state.
	out := make([]fseEntry, 32)
	if err := buildFSE([]int16{16, 8, 4, 2, 1, -1}, 5, out); err != nil {
		t.Fatal(err)
	}
	if e := out[31]; e.sym != 5 || e.nb != 5 || e.newState != 0 {
		t.Fatalf("top entry %+v, want sym 5 nb 5 newState 0", e)
	}
}

func TestHuffBuild(t *testing.T) {
	var h huffTable
	// weights 2,1,1 + implied 3: codes s1=000 s2=001 s0=01 s3=1 over 3 bits.
	if err := h.build([]uint8{2, 1, 1}); err != nil {
		t.Fatal(err)
	}
	want := []huffEntry{
		{1, 3}, {2, 3}, {0, 2}, {0, 2}, {3, 1}, {3, 1}, {3, 1}, {3, 1},
	}
	if h.maxBits != 3 {
		t.Fatalf("maxBits %d", h.maxBits)
	}
	for i, w := range want {
		if h.entries[i] != w {
			t.Errorf("entry %d = %+v, want %+v", i, h.entries[i], w)
		}
	}

	bad := []struct {
		name string
		w    []uint8
	}{
		{"empty", nil},
		{"all zero", []uint8{0, 0}},
		{"remainder not a power of two", []uint8{1, 3}},
		{"weight above 11", []uint8{12, 1}},
		{"too many bits", []uint8{11, 11, 11, 1}},
	}
	for _, tc := range bad {
		if err := h.build(tc.w); !errors.Is(err, ErrCorrupt) {
			t.Errorf("%s: got %v, want ErrCorrupt", tc.name, err)
		}
		if h.valid {
			t.Errorf("%s: table left valid after a failed build", tc.name)
		}
	}
}

func TestHuffDecodeStream(t *testing.T) {
	var h huffTable
	if err := h.build([]uint8{2, 1, 1}); err != nil {
		t.Fatal(err)
	}
	// Symbols s3 s0 s1 = codes 1, 01, 000 = 6 bits written first-bit-last
	// into a backward stream: the stream value reads 1 01 000 from the top,
	// below a sentinel bit.
	// bits (MSB first after sentinel): 101000 -> byte 0b01_101000 = 0x68.
	dst := make([]byte, 3)
	if err := h.decodeStream(dst, []byte{0x68}); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(dst, []byte{3, 0, 1}) {
		t.Fatalf("got %v", dst)
	}
	// Unconsumed bits, and an overrun, are both corruption.
	if err := h.decodeStream(make([]byte, 2), []byte{0x68}); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("leftover bits: %v", err)
	}
	if err := h.decodeStream(make([]byte, 4), []byte{0x68}); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("overrun: %v", err)
	}
	if err := h.decodeStream(dst, []byte{0x00}); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("no sentinel: %v", err)
	}
}

func TestParseFrameHeader(t *testing.T) {
	tests := []struct {
		name   string
		in     []byte
		window int64
		fcs    int64
		n      int
		err    error
	}{
		{"windowed unknown size", []byte{0x00, 0x00}, 1 << 10, -1, 2, nil},
		{"reserved bit", []byte{0x0B, 0x00}, 0, 0, 0, ErrCorrupt},
		{"window mantissa", []byte{0x00, 0x0B}, 2048 + 256*3, -1, 2, nil},
		{"single segment 1 byte size", []byte{0x20, 0x2A}, 42, 42, 2, nil},
		{"2 byte size has +256 bias", []byte{0x40, 0x00, 0x00, 0x00}, 0, 256, 4, nil},
		{"checksum flag", []byte{0x24, 0x05}, 5, 5, 2, nil},
		{"truncated window", []byte{0x00}, 0, 0, 0, ErrCorrupt},
		{"truncated size", []byte{0xC0, 0x00}, 0, 0, 0, ErrCorrupt},
		{"empty", nil, 0, 0, 0, ErrCorrupt},
	}
	for _, tc := range tests {
		h, n, err := parseFrameHeader(tc.in)
		if !errors.Is(err, tc.err) {
			t.Errorf("%s: err %v, want %v", tc.name, err, tc.err)
			continue
		}
		if err == nil && (h.fcs != tc.fcs || n != tc.n || (tc.name != "2 byte size has +256 bias" && h.windowSize != tc.window)) {
			t.Errorf("%s: got %+v n=%d", tc.name, h, n)
		}
	}
}
