package filterterm

import (
	"math/big"
	"strings"
	"testing"
)

func TestWideWeightAdjustmentMatchesBigInt(t *testing.T) {
	const (
		maxInt64 = int64(^uint64(0) >> 1)
		minInt64 = -maxInt64 - 1
	)
	tests := []struct {
		expNeg     bool
		exp        string
		adjustment int64
	}{
		{exp: "9223372036854775808", adjustment: minInt64},
		{expNeg: true, exp: "9223372036854775808", adjustment: maxInt64},
		{exp: "1", adjustment: minInt64},
		{expNeg: true, exp: "1", adjustment: maxInt64},
		{exp: strings.Repeat("9", 128), adjustment: maxInt64},
		{exp: "1" + strings.Repeat("0", 128), adjustment: minInt64},
		{expNeg: true, exp: strings.Repeat("9", 128), adjustment: minInt64},
		{expNeg: true, exp: "1" + strings.Repeat("0", 128), adjustment: maxInt64},
	}
	for _, tt := range tests {
		base, ok := new(big.Int).SetString(tt.exp, 10)
		if !ok {
			t.Fatalf("invalid test exponent %q", tt.exp)
		}
		if tt.expNeg {
			base.Neg(base)
		}
		want := new(big.Int).Add(base, big.NewInt(tt.adjustment))
		got := bigIntFromDecimalWeight(t, makeWideWeight(tt.expNeg, []byte(tt.exp), tt.adjustment))
		if got.Cmp(want) != 0 {
			t.Fatalf("weight(%v%s, %+d) = %s, want %s", map[bool]string{true: "-"}[tt.expNeg], tt.exp, tt.adjustment, got, want)
		}
	}
}

func bigIntFromDecimalWeight(t *testing.T, w DecimalWeight) *big.Int {
	t.Helper()
	if !w.Wide {
		return big.NewInt(w.Compact)
	}
	n := WeightLen(&w)
	if n == 0 {
		return new(big.Int)
	}
	digits := make([]byte, n)
	for i := range digits {
		digits[i] = WeightDigit(&w, i)
	}
	out, ok := new(big.Int).SetString(string(digits), 10)
	if !ok {
		t.Fatalf("invalid production weight digits %q", digits)
	}
	if w.Neg {
		out.Neg(out)
	}
	return out
}
