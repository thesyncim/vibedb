package distributedagg

import (
	"math/big"
	"testing"

	queryengine "github.com/thesyncim/vibedb/query"
)

func TestAppendExactDecimalZeroAllocsAndParity(t *testing.T) {
	cases := []struct {
		name   string
		rat    string
		dscale int32
		want   string
	}{
		{"small_frac", "12345/100", 2, "123.45"},
		{"padded_scale", "3/2", 5, "1.50000"},
		{"neg_frac", "-7/8", 3, "-0.875"},
		{"zero_padded", "0/1", 4, "0.0000"},
		{"wide_128_pad", "9223372036854775807/10000", 12, "922337203685477.580700000000"},
		{"neg_min_int64", "-9223372036854775808/100", 2, "-92233720368547758.08"},
		{"huge_fallback", "12345678901234567890123456789012345678901/100000", 7, "123456789012345678901234567890123456.7890100"},
	}
	var buf [128]byte
	for _, tc := range cases {
		r, ok := new(big.Rat).SetString(tc.rat)
		if !ok {
			t.Fatalf("bad rat %q", tc.rat)
		}
		got, err := appendExactDecimal(buf[:0], r, tc.dscale, 0)
		if err != nil {
			t.Fatalf("%s: unexpected err: %v", tc.name, err)
		}
		if string(got) != tc.want {
			t.Fatalf("%s: got %q, want %q", tc.name, got, tc.want)
		}
	}

	nonFinite := new(big.Rat).SetFrac64(1, 3)
	if _, err := appendExactDecimal(buf[:0], nonFinite, 2, 0); err == nil {
		t.Fatal("expected error for non-finite decimal 1/3")
	}

	rSmall, _ := new(big.Rat).SetString("123456789/1000")
	rWide128, _ := new(big.Rat).SetString("9223372036854775807/10000")
	for _, tc := range []struct {
		name   string
		r      *big.Rat
		dscale int32
	}{
		{"small_frac", rSmall, 6},
		{"wide_128", rWide128, 12},
	} {
		t.Run(tc.name, func(t *testing.T) {
			allocs := testing.AllocsPerRun(500, func() {
				if _, err := appendExactDecimal(buf[:0], tc.r, tc.dscale, 0); err != nil {
					t.Fatal(err)
				}
			})
			if allocs != 0 {
				t.Fatalf("%s allocs = %.2f, want 0", tc.name, allocs)
			}
		})
	}
}

func BenchmarkAppendExactDecimal(b *testing.B) {
	rSmall, _ := new(big.Rat).SetString("123456789/1000")
	rWide128, _ := new(big.Rat).SetString("9223372036854775807/10000")
	rHuge, _ := new(big.Rat).SetString("12345678901234567890123456789012345678901/100000")
	var buf [128]byte

	b.Run("small_rat", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if _, err := appendExactDecimal(buf[:0], rSmall, 6, 0); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("wide_rat_128", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if _, err := appendExactDecimal(buf[:0], rWide128, 12, 0); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("huge_rat_big", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if _, err := appendExactDecimal(buf[:0], rHuge, 7, 0); err != nil {
				b.Fatal(err)
			}
		}
	})
}

func BenchmarkMergeCellsSum(b *testing.B) {
	intCells := []queryengine.Cell{
		queryengine.Int64Cell(10),
		queryengine.Int64Cell(20),
		queryengine.Int64Cell(30),
		queryengine.Int64Cell(40),
	}
	b.Run("int64", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if _, err := MergeCells(Sum, intCells, 0); err != nil {
				b.Fatal(err)
			}
		}
	})
}
