package storeio

import (
	"math"
	"math/big"
	"testing"
)

func TestIntPredicatesOnOtherNumbers(t *testing.T) {
	numbers := []string{
		"0", "-0", "0.0", "0.25", "-0.25", "4.75", "5", "5.0", "5.000000000000000000001", "-5.5", "5e0", "0.5e1", "1e30", "-1e30", "0e5", "0.0e-9", "500e-2", "0.0005E4", "50.1e-1", "5e-3", "-5e-3", "1e18", "1e19", "0.00001e24", "1234567890123456789e1", "9.223372036854775807e18",
		"9.2233720368547758071e18",
		"123456789012345678.5", "1234567890123456789.5", "9223372036854775807", "9223372036854775807.5", "-9223372036854775808.5",
	}
	bounds := []int64{math.MinInt64, -5, -1, 0, 1, 4, 5, 6, 123456789012345678, 1234567890123456789, math.MaxInt64}
	for _, number := range numbers {
		exact, ok := new(big.Rat).SetString(number)
		if !ok {
			t.Fatal(number)
		}
		for _, v := range bounds {
			order := exact.Cmp(new(big.Rat).SetInt64(v))
			for _, c := range []struct {
				p    LeafPredicate
				want bool
			}{
				{LeafPredicate{Op: LeafPredEqInt, IntLo: v}, order == 0},
				{LeafPredicate{Op: LeafPredEqInt, IntLo: v, Negate: true}, order != 0},
				{LeafPredicate{Op: LeafPredRangeInt, IntLo: math.MinInt64, LoIncl: true, IntHi: v}, order < 0},
				{LeafPredicate{Op: LeafPredRangeInt, IntLo: v, IntHi: math.MaxInt64, HiIncl: true}, order > 0},
				{LeafPredicate{Op: LeafPredRangeInt, IntLo: v, LoIncl: true, IntHi: v, HiIncl: true}, order == 0},
			} {
				if v == math.MinInt64 && c.p.LoIncl || v == math.MaxInt64 && c.p.HiIncl {
					continue // an open end
				}
				if got := evalPredicateOnValue(&c.p, []byte(number), true); got != c.want {
					t.Errorf("%s against %d with %+v: %v, want %v", number, v, c.p, got, c.want)
				}
			}
		}
	}
	p := LeafPredicate{Op: LeafPredRangeInt, IntLo: 1, IntHi: 9}
	raw, long := []byte("4.75"), []byte("4.75e0")
	if allocs := testing.AllocsPerRun(100, func() {
		evalPredicateOnValue(&p, raw, true)
		evalPredicateOnValue(&p, long, true)
	}); allocs != 0 {
		t.Fatalf("%v allocations", allocs)
	}
}
