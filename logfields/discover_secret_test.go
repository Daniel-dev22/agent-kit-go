package logfields

import (
	"math/rand"
	"strings"
	"testing"
)

// secretOracle is the original per-needle scan (rescan the key once per needle).
// secretLooking must agree with it on every input.
func secretOracle(key []byte) bool {
	for _, n := range secretNeedles {
		if containsFoldOracle(key, n) {
			return true
		}
	}
	return false
}

func containsFoldOracle(key []byte, needle string) bool {
	for i := 0; i+len(needle) <= len(key); i++ {
		j := 0
		for ; j < len(needle); j++ {
			c := key[i+j]
			if c >= 'A' && c <= 'Z' {
				c += 'a' - 'A'
			}
			if c != needle[j] {
				break
			}
		}
		if j == len(needle) {
			return true
		}
	}
	return false
}

func TestSecretLookingMatchesOracle(t *testing.T) {
	// every needle, in every case form, at the start, middle and end of a key, and one byte short
	for _, n := range secretNeedles {
		for _, form := range []string{n, strings.ToUpper(n), strings.ToUpper(n[:1]) + n[1:]} {
			for _, k := range []string{form, "x" + form, form + "x", "a_" + form + "_z", form[:len(form)-1], form[1:]} {
				if got, want := secretLooking([]byte(k)), secretOracle([]byte(k)); got != want {
					t.Errorf("%q: got %v want %v", k, got, want)
				}
			}
		}
	}
	// random keys drawn from the needles' alphabet plus the bytes that fold onto or near letters
	const alpha = "pPsStTaAcCbBeErRkKyYiIoOdDuUwWnNgGhHvVlLmMzZ_-.0189@[`{ \x80\xe9"
	rng := rand.New(rand.NewSource(1))
	buf := make([]byte, 0, 40)
	for i := 0; i < 400000; i++ {
		buf = buf[:0]
		for j, n := 0, rng.Intn(40); j < n; j++ {
			buf = append(buf, alpha[rng.Intn(len(alpha))])
		}
		if got, want := secretLooking(buf), secretOracle(buf); got != want {
			t.Fatalf("%q: got %v want %v", buf, got, want)
		}
	}
	if secretLooking(nil) || secretLooking([]byte{}) {
		t.Error("empty key must not look secret")
	}
}
