package pginput

import (
	"strconv"
	"testing"
)

func TestParseIntervalFractionZeroAllocsAndParity(t *testing.T) {
	inputs := []string{
		"0.5", "1.25", "12.123456", "3.141592653589793",
		"0.000001", "99.999999999999", "1.0", "1.000",
		"0.12345678901234567", // >15 digits fallback path
	}
	for _, in := range inputs {
		v, f, err := parseIntervalNumber(in)
		if err != nil {
			t.Fatalf("parseIntervalNumber(%q): %v", in, err)
		}
		// Compare against strconv.ParseFloat for bit-exact fractional parity.
		for i := range in {
			if in[i] == '.' {
				want, perr := strconv.ParseFloat("0."+in[i+1:], 64)
				if perr != nil || f != want {
					t.Fatalf("parseIntervalNumber(%q) frac=%v (bit-exact want=%v, err=%v)", in, f, want, perr)
				}
				break
			}
		}
		_ = v
	}
	allocs := testing.AllocsPerRun(100, func() {
		if _, _, err := parseIntervalNumber("12.123456"); err != nil {
			t.Fatal(err)
		}
	})
	if allocs != 0 {
		t.Fatalf("allocs = %v, want 0", allocs)
	}
}

func BenchmarkParseIntervalFraction(b *testing.B) {
	b.ReportAllocs()
	for b.Loop() {
		if _, _, err := parseIntervalNumber("12.123456"); err != nil {
			b.Fatal(err)
		}
	}
}
