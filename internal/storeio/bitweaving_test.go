package storeio

import (
	"math"
	"math/bits"
	"math/rand/v2"
	"slices"
	"testing"
)

func evalBWVUint64Ref(v uint64, op BitWeavingOp, lo, hi uint64) bool {
	switch op {
	case BitWeavingEq:
		return v == lo
	case BitWeavingNe:
		return v != lo
	case BitWeavingLt:
		return v < lo
	case BitWeavingLe:
		return v <= lo
	case BitWeavingGt:
		return v > lo
	case BitWeavingGe:
		return v >= lo
	case BitWeavingBetween:
		return v >= lo && v <= hi
	default:
		return false
	}
}

func evalBWVInt64Ref(v int64, op BitWeavingOp, lo, hi int64) bool {
	switch op {
	case BitWeavingEq:
		return v == lo
	case BitWeavingNe:
		return v != lo
	case BitWeavingLt:
		return v < lo
	case BitWeavingLe:
		return v <= lo
	case BitWeavingGt:
		return v > lo
	case BitWeavingGe:
		return v >= lo
	case BitWeavingBetween:
		return v >= lo && v <= hi
	default:
		return false
	}
}

func TestBitWeavingParityAndEdges(t *testing.T) {
	rng := rand.New(rand.NewPCG(0xBEEF0123, 0x456789AB))
	ops := []BitWeavingOp{
		BitWeavingEq, BitWeavingNe, BitWeavingLt, BitWeavingLe,
		BitWeavingGt, BitWeavingGe, BitWeavingBetween,
	}
	var sc BitWeavingScratch
	var view BitWeavingView

	t.Run("uint64_widths_and_nulls", func(t *testing.T) {
		for _, n := range []int{0, 1, 63, 64, 65, 1024, 1091, 4096} {
			for _, nullEvery := range []int{0, 7} {
				vals := make([]uint64, n)
				var bm []byte
				if nullEvery > 0 && n > 0 {
					bm = make([]byte, (n+7)>>3)
				}
				for i := range n {
					if i == 0 && n > 2 {
						vals[i] = 0
					} else if i == 1 && n > 2 {
						vals[i] = math.MaxUint64
					} else {
						vals[i] = rng.Uint64()
					}
					if bm != nil && i%nullEvery != 0 {
						bm[i>>3] |= 1 << (uint(i) & 7)
					}
				}
				enc := EncodeBitWeavingUint64Into(nil, vals, bm, &sc)
				if err := OpenBitWeavingInto(enc, &view); err != nil {
					t.Fatalf("Open n=%d nullEvery=%d: %v", n, nullEvery, err)
				}
				dec, err := view.DecodeUint64Into(nil)
				if err != nil {
					t.Fatalf("Decode: %v", err)
				}
				for i := range n {
					want := vals[i]
					if bm != nil && bm[i>>3]&(1<<(uint(i)&7)) == 0 {
						want = 0
					}
					if dec[i] != want {
						t.Fatalf("n=%d row %d: got %d want %d", n, i, dec[i], want)
					}
				}
				if n == 0 {
					continue
				}
				bounds := [][2]uint64{
					{0, 0},
					{math.MaxUint64, math.MaxUint64},
					{math.MaxUint64 / 100, math.MaxUint64 / 2},
					{math.MaxUint64 / 2, math.MaxUint64 / 4}, // inverted lo > hi
					{vals[0], vals[0]},
				}
				var gotBM []uint64
				var gotSel []uint32
				var st BitWeavingStats
				for _, b := range bounds {
					for _, op := range ops {
						gotBM, err = view.FilterUint64BitmapInto(gotBM[:0], op, b[0], b[1], &st)
						if err != nil {
							t.Fatal(err)
						}
						gotCnt, err := view.CountUint64(op, b[0], b[1], &st)
						if err != nil {
							t.Fatal(err)
						}
						gotSel, err = view.FilterUint64Into(gotSel[:0], op, b[0], b[1], &st)
						if err != nil {
							t.Fatal(err)
						}
						var wantSel []uint32
						for i := range n {
							if bm != nil && bm[i>>3]&(1<<(uint(i)&7)) == 0 {
								continue
							}
							if evalBWVUint64Ref(vals[i], op, b[0], b[1]) {
								wantSel = append(wantSel, uint32(i))
							}
						}
						if gotCnt != len(wantSel) {
							t.Fatalf("n=%d op=%d count got %d want %d", n, op, gotCnt, len(wantSel))
						}
						if !slices.Equal(gotSel, wantSel) {
							t.Fatalf("n=%d op=%d sel mismatch: got %d want %d", n, op, len(gotSel), len(wantSel))
						}
						bmCnt := 0
						for _, w := range gotBM {
							bmCnt += bits.OnesCount64(w)
						}
						if bmCnt != len(wantSel) {
							t.Fatalf("n=%d op=%d bitmap popcount %d want %d", n, op, bmCnt, len(wantSel))
						}
					}
				}
			}
		}
	})

	t.Run("int64_signed_extremes_and_nulls", func(t *testing.T) {
		const n = 2053
		vals := make([]int64, n)
		bm := make([]byte, (n+7)>>3)
		for i := range n {
			switch i {
			case 0:
				vals[i] = math.MinInt64
			case 1:
				vals[i] = -1
			case 2:
				vals[i] = 0
			case 3:
				vals[i] = 1
			case 4:
				vals[i] = math.MaxInt64
			default:
				vals[i] = int64(rng.Uint64())
			}
			if i%11 != 0 {
				bm[i>>3] |= 1 << (uint(i) & 7)
			}
		}
		enc := EncodeBitWeavingInt64Into(nil, vals, bm, &sc)
		if err := OpenBitWeavingInto(enc, &view); err != nil {
			t.Fatal(err)
		}
		dec, err := view.DecodeInt64Into(nil)
		if err != nil {
			t.Fatal(err)
		}
		for i := range n {
			want := vals[i]
			if bm[i>>3]&(1<<(uint(i)&7)) == 0 {
				want = 0
			}
			if dec[i] != want {
				t.Fatalf("row %d: got %d want %d", i, dec[i], want)
			}
		}
		bounds := [][2]int64{
			{math.MinInt64, -1},
			{-1000, 1000},
			{0, math.MaxInt64},
			{math.MinInt64, math.MaxInt64},
			{500, -500},
		}
		var gotSel []uint32
		for _, b := range bounds {
			for _, op := range ops {
				gotSel, err = view.FilterInt64Into(gotSel[:0], op, b[0], b[1], nil)
				if err != nil {
					t.Fatal(err)
				}
				var wantSel []uint32
				for i := range n {
					if bm[i>>3]&(1<<(uint(i)&7)) == 0 {
						continue
					}
					if evalBWVInt64Ref(vals[i], op, b[0], b[1]) {
						wantSel = append(wantSel, uint32(i))
					}
				}
				if !slices.Equal(gotSel, wantSel) {
					t.Fatalf("int64 op=%d [%d,%d]: got %d want %d", op, b[0], b[1], len(gotSel), len(wantSel))
				}
			}
		}
	})

	t.Run("constant_and_narrow_width", func(t *testing.T) {
		const n = 500
		same := make([]uint64, n)
		for i := range n {
			same[i] = 777
		}
		enc := EncodeBitWeavingUint64Into(nil, same, nil, &sc)
		if err := OpenBitWeavingInto(enc, &view); err != nil {
			t.Fatal(err)
		}
		if view.BitWidth() != 0 {
			t.Fatalf("constant bitWidth = %d, want 0", view.BitWidth())
		}
		cnt, err := view.CountUint64(BitWeavingEq, 777, 0, nil)
		if err != nil || cnt != n {
			t.Fatalf("constant eq got (%d,%v) want (%d,nil)", cnt, err, n)
		}
		cnt, err = view.CountUint64(BitWeavingEq, 778, 0, nil)
		if err != nil || cnt != 0 {
			t.Fatalf("constant miss got (%d,%v) want (0,nil)", cnt, err)
		}
	})

	t.Run("fail_closed_corruption", func(t *testing.T) {
		const n = 130
		vals := make([]int64, n)
		bm := make([]byte, (n+7)>>3)
		for i := range n {
			vals[i] = int64(i * 17)
			if i%5 != 0 {
				bm[i>>3] |= 1 << (uint(i) & 7)
			}
		}
		enc := EncodeBitWeavingInt64Into(nil, vals, bm, &sc)
		for cut := 0; cut < len(enc); cut += max(1, len(enc)/24) {
			if err := OpenBitWeavingInto(enc[:cut], &view); err == nil {
				t.Fatalf("accepted truncated frame len=%d/%d", cut, len(enc))
			}
		}
		withTrail := append(slices.Clone(enc), 0x99)
		if err := OpenBitWeavingInto(withTrail, &view); err == nil {
			t.Fatal("accepted frame with trailing byte")
		}
		corrupt := slices.Clone(enc)
		for pos := 0; pos < len(corrupt); pos += max(1, len(corrupt)/48) {
			corrupt[pos] ^= 0x01
			if err := OpenBitWeavingInto(corrupt, &view); err == nil {
				t.Fatalf("accepted bit flip at byte %d", pos)
			}
			corrupt[pos] ^= 0x01
		}
	})

	t.Run("zero_allocs_warm", func(t *testing.T) {
		const n = 4096
		vals := make([]uint64, n)
		for i := range n {
			vals[i] = rng.Uint64()
		}
		var scWarm BitWeavingScratch
		enc := make([]byte, 0, n*8+256)
		dec := make([]uint64, 0, n)
		outBM := make([]uint64, 0, n/64)
		outSel := make([]uint32, 0, n)
		var v BitWeavingView
		var st BitWeavingStats
		target := vals[123]
		enc = EncodeBitWeavingUint64Into(enc[:0], vals, nil, &scWarm)
		_ = OpenBitWeavingInto(enc, &v)
		dec, _ = v.DecodeUint64Into(dec[:0])
		outBM, _ = v.FilterUint64BitmapInto(outBM[:0], BitWeavingEq, target, 0, &st)
		outSel, _ = v.FilterUint64Into(outSel[:0], BitWeavingEq, target, 0, &st)

		if allocs := testing.AllocsPerRun(50, func() {
			enc = EncodeBitWeavingUint64Into(enc[:0], vals, nil, &scWarm)
			if err := OpenBitWeavingInto(enc, &v); err != nil {
				t.Fatal(err)
			}
			var err error
			outBM, err = v.FilterUint64BitmapInto(outBM[:0], BitWeavingEq, target, 0, &st)
			if err != nil {
				t.Fatal(err)
			}
			_, err = v.CountUint64(BitWeavingBetween, math.MaxUint64/10, math.MaxUint64/2, &st)
			if err != nil {
				t.Fatal(err)
			}
			outSel, err = v.FilterUint64Into(outSel[:0], BitWeavingEq, target, 0, &st)
			if err != nil {
				t.Fatal(err)
			}
			dec, err = v.DecodeUint64Into(dec[:0])
			if err != nil {
				t.Fatal(err)
			}
		}); allocs != 0 {
			t.Fatalf("warm BitWeaving ops allocs = %v, want 0", allocs)
		}
	})
}

func BenchmarkBitWeaving1M(b *testing.B) {
	const n = 1 << 20
	rng := rand.New(rand.NewPCG(0x12345678, 0x9ABCDEF0))
	vals := make([]uint64, n)
	for i := range n {
		vals[i] = rng.Uint64()
	}
	var sc BitWeavingScratch
	enc := EncodeBitWeavingUint64Into(nil, vals, nil, &sc)
	var v BitWeavingView
	if err := OpenBitWeavingInto(enc, &v); err != nil {
		b.Fatal(err)
	}
	outBM := make([]uint64, n/64)
	var st BitWeavingStats

	cases := []struct {
		name string
		op   BitWeavingOp
		lo   uint64
		hi   uint64
	}{
		{"eq_1_of_2pow64", BitWeavingEq, vals[777], 0},
		{"lt_0.01pct", BitWeavingLt, math.MaxUint64 / 10000, 0},
		{"lt_1pct", BitWeavingLt, math.MaxUint64 / 100, 0},
		{"lt_50pct", BitWeavingLt, math.MaxUint64 / 2, 0},
		{"between_1pct", BitWeavingBetween, math.MaxUint64 / 4, math.MaxUint64/4 + math.MaxUint64/100},
		{"lt_99pct", BitWeavingLt, math.MaxUint64 - math.MaxUint64/100, 0},
	}

	for _, tc := range cases {
		_, _ = v.FilterUint64BitmapInto(outBM[:0], tc.op, tc.lo, tc.hi, &st)
		avgBits := st.AvgBitsPerRow()
		b.Run("bwv_bitmap_"+tc.name, func(b *testing.B) {
			b.SetBytes(int64(n * 8))
			b.ReportAllocs()
			b.ReportMetric(avgBits, "bits/row")
			b.ResetTimer()
			for b.Loop() {
				var err error
				outBM, err = v.FilterUint64BitmapInto(outBM[:0], tc.op, tc.lo, tc.hi, nil)
				if err != nil {
					b.Fatal(err)
				}
			}
		})
		b.Run("bwv_count_"+tc.name, func(b *testing.B) {
			b.SetBytes(int64(n * 8))
			b.ReportAllocs()
			b.ReportMetric(avgBits, "bits/row")
			b.ResetTimer()
			var c int
			for b.Loop() {
				var err error
				c, err = v.CountUint64(tc.op, tc.lo, tc.hi, nil)
				if err != nil {
					b.Fatal(err)
				}
			}
			_ = c
		})
		b.Run("naive_count_"+tc.name, func(b *testing.B) {
			b.SetBytes(int64(n * 8))
			b.ReportAllocs()
			b.ResetTimer()
			var c int
			for b.Loop() {
				cnt := 0
				for _, x := range vals {
					if evalBWVUint64Ref(x, tc.op, tc.lo, tc.hi) {
						cnt++
					}
				}
				c = cnt
			}
			_ = c
		})
	}
}
