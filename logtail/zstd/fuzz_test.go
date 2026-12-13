package zstd

import (
	"os"
	"path/filepath"
	"testing"
)

// FuzzDecode asserts the decoder never panics and never exceeds MaxOutput,
// whatever the input.
func FuzzDecode(f *testing.F) {
	entries, err := os.ReadDir("testdata")
	if err != nil {
		f.Fatal(err)
	}
	for _, e := range entries {
		if filepath.Ext(e.Name()) != ".zst" {
			continue
		}
		b, err := os.ReadFile(filepath.Join("testdata", e.Name()))
		if err != nil {
			f.Fatal(err)
		}
		if len(b) <= 64<<10 {
			f.Add(b)
		}
	}
	f.Add(rleBomb(3))
	f.Add([]byte{0x28, 0xB5, 0x2F, 0xFD, 0x00, 30 << 3, 0x01, 0x00, 0x00})

	lim := Limits{MaxWindow: 1 << 20, MaxOutput: 1 << 22}
	f.Fuzz(func(t *testing.T, in []byte) {
		out, err := Decode(nil, in, lim)
		if err != nil && out != nil {
			t.Fatalf("error %v returned %d bytes", err, len(out))
		}
		if int64(len(out)) > lim.MaxOutput {
			t.Fatalf("output %d exceeds MaxOutput %d", len(out), lim.MaxOutput)
		}
	})
}
