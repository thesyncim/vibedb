package orderedkey

import (
	"math/rand/v2"
	"strconv"
	"testing"
)

func TestSmallInteger(t *testing.T) {
	check := func(raw string, want int64, supported bool) {
		t.Helper()
		key, ok := AppendNumberString(nil, raw, Ascending)
		if !ok {
			t.Fatalf("encoding %s", raw)
		}
		if v, ok := SmallInteger(string(key)); ok != supported || ok && v != want {
			t.Fatalf("%s produced %d,%t", raw, v, ok)
		}
		if _, ok := SmallInteger(string(key) + "x"); ok {
			t.Fatalf("accepted composite %q", raw)
		}
		for i := range key {
			if _, ok := SmallInteger(string(key[:i])); ok {
				t.Fatalf("accepted prefix %x", key[:i])
			}
		}
	}
	rng := rand.New(rand.NewPCG(50, 127))
	for power := int64(1); power <= 100000000000000000; power *= 10 {
		for _, sign := range []int64{-1, 1} {
			for _, n := range []int64{0, power, power + 1, power - 1, 10*power - 1, rng.Int64N(10 * power)} {
				check(strconv.FormatInt(n*sign, 10), n*sign, true)
			}
		}
	}
	check("-0.000", 0, true)
	check("-1.23e5", -123000, true)
	check("100.00", 100, true)
	for _, raw := range []string{"0.1", "1.01", "12.3", "-100.0001", "1e18", "1e-2", "9223372036854775807", "-9223372036854775808"} {
		check(raw, 0, false)
	}
}

func FuzzSmallInteger(f *testing.F) {
	for _, s := range []string{"-1001", "0", "999999999999999999", "100", "3.14"} {
		b, _ := AppendNumberString(nil, s, Ascending)
		f.Add(string(b))
	}
	f.Fuzz(func(t *testing.T, k string) {
		if v, ok := SmallInteger(k); ok {
			b, valid := AppendNumberString(nil, strconv.FormatInt(v, 10), Ascending)
			if !valid || string(b) != k {
				t.Fatalf("%x mapped to %d (%x)", k, v, b)
			}
		}
	})
}
