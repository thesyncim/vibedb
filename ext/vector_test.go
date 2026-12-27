package ext

import (
	"math"
	"testing"
)

func TestVectorMixedInputsKeepCallerStorage(t *testing.T) {
	inner := evalVectorBinary(vecOpInner)
	values := [2]float64{2, 3}
	direct := Vector64Arg(values[:])
	text := TextArg([]byte("[4, 5]"))
	packed := Arg{Kind: KindVector64, Bytes: AppendFloat64(AppendFloat64(nil, 6), 7)}
	var buf [8]byte
	for _, args := range [][]Arg{{direct, text}, {text, direct}} {
		out, _, _, err := inner(buf[:0], args)
		if err != nil || DecodeFloat64(out) != 23 {
			t.Fatalf("mixed inner product = %v, %v", DecodeFloat64(out), err)
		}
		// Decoding both arguments writes to each of the pooled buffers.
		out, _, _, err = inner(buf[:0], []Arg{packed, packed})
		if err != nil || DecodeFloat64(out) != 85 {
			t.Fatalf("packed inner product = %v, %v", DecodeFloat64(out), err)
		}
		if values != [2]float64{2, 3} {
			t.Fatalf("decoding packed vectors modified caller input to %v", values)
		}
	}
}

func TestRRFScore(t *testing.T) {
	var buf [8]byte
	for _, tc := range []struct {
		args []Arg
		want float64
	}{
		{[]Arg{Int64Arg(2)}, 1.0 / 62},
		{[]Arg{TextArg([]byte("2.5")), BytesArg([]byte("1.5"))}, 0.25},
		{[]Arg{Float64Arg(2), Int64Arg(0)}, 0.5},
		{[]Arg{Int64Arg(-1)}, 0},
		{[]Arg{Int64Arg(0), Int64Arg(0)}, 0},
	} {
		out, kind, null, err := evalRRFScore(buf[:0], tc.args)
		if err != nil || null || kind != KindFloat64 || len(out) != 8 || DecodeFloat64(out) != tc.want {
			t.Fatalf("rrf_score(%v) = %v, %v, %v, %v, want %v", tc.args, out, kind, null, err, tc.want)
		}
	}
	for _, args := range [][]Arg{
		nil, {NullArg()}, {Float64Arg(math.NaN())}, {TextArg([]byte("1e9999"))},
		{Int64Arg(1), Int64Arg(-1)}, {Int64Arg(1), Float64Arg(math.Inf(1))},
	} {
		if _, _, _, err := evalRRFScore(buf[:0], args); err == nil {
			t.Errorf("rrf_score(%v) should fail", args)
		}
	}
}
