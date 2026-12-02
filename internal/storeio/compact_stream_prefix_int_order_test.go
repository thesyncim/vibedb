package storeio

import (
	"bytes"
	"math"
	"math/rand"
	"strconv"
	"testing"
)

func TestCompactDecimalDigits(t *testing.T) {
	values := []uint64{0, 1, 9, 10, 11, 99, 100, math.MaxInt64, math.MaxUint64}
	for _, p := range compactPow10 {
		values = append(values, p-1, p, p+1)
	}
	rng := rand.New(rand.NewSource(1))
	for range 10000 {
		values = append(values, rng.Uint64()>>rng.Intn(64))
	}
	for _, value := range values {
		if got, want := compactDecimalDigits(value), len(strconv.FormatUint(value, 10)); got != want {
			t.Fatalf("compactDecimalDigits(%d) = %d, want %d", value, got, want)
		}
	}
}

// TestCompactPrefixIntOrderMatchesSpelling compares the formatting-free order
// with bytes.Compare of the spelled digit runs and suffixes, for suffixes
// that sort below, above and away from the digits.
func TestCompactPrefixIntOrderMatchesSpelling(t *testing.T) {
	values := []uint64{0, 1, 2, 9, 10, 12, 13, 19, 20, 99, 100, 101, 129, 13000, math.MaxInt64}
	for _, p := range compactPow10[:19] {
		values = append(values, p-1, p, p+1, p*2, p*2+1)
	}
	rng := rand.New(rand.NewSource(2))
	for range 300 {
		values = append(values, uint64(rng.Int63())>>rng.Intn(63))
	}
	for _, suffix := range []string{"", "\x00", "!", "/", ":", "z", "\xff"} {
		for _, want := range values {
			order := compactPrefixIntOrder{
				want: want, digits: compactDecimalDigits(want), spelled: true,
				suffixBelow: suffix == "" || suffix[0] < '0',
			}
			needle := strconv.FormatUint(want, 10) + suffix
			for _, value := range values {
				expect := bytes.Compare([]byte(strconv.FormatUint(value, 10)+suffix), []byte(needle))
				if got := order.compare(value); got != expect {
					t.Fatalf("suffix %q: compare(%d) against %d = %d, want %d",
						suffix, value, want, got, expect)
				}
			}
		}
	}
}
