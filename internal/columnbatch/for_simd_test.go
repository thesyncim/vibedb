package columnbatch

import (
	"math"
	"math/rand/v2"
	"slices"
	"testing"
)

func FuzzColumnBatchSIMD(f *testing.F) {
	f.Add([]byte{4, 17, 0x12, 0x34, 0x56, 0x78, 0x9a, 0xbc, 0xde, 0xf0})
	f.Add([]byte{10, 33, 0xff, 0xaa, 0x55, 0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77})
	f.Add([]byte{12, 64, 0xfe, 0xdc, 0xba, 0x98, 0x76, 0x54, 0x32, 0x10, 0xab, 0xcd, 0xef, 0x01})
	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) < 4 {
			return
		}
		bw := int(data[0]) % 65
		n := int(data[1]) % 130
		var base int64
		switch data[2] & 3 {
		case 0:
			base = 0
		case 1:
			base = 1_000_000
		case 2:
			base = math.MinInt64
		default:
			base = math.MaxInt64 - 100
		}
		need := PackedByteLen(n, bw)
		packed := make([]byte, need)
		for i := range need {
			packed[i] = data[3+(i%(len(data)-3))]
		}
		got := make([]int64, n)
		want := make([]int64, n)
		unpackFORInt64(got, packed, base, bw)
		unpackFORInt64General(want, packed, base, bw)
		if !slices.Equal(got, want) {
			t.Fatalf("bw=%d n=%d base=%d mismatch", bw, n, base)
		}
	})
}

func TestColumnBatchZeroAllocs(t *testing.T) {
	rng := rand.New(rand.NewPCG(1, 2))
	intCol := &Column{}
	intCol.Init(ColSpec{Name: "i", Type: TypeInt64})
	fCol := &Column{}
	fCol.Init(ColSpec{Name: "f", Type: TypeFloat64})
	for i := range MaxBatchRows {
		intCol.AppendInt64(rng.Int64N(100_000))
		fCol.AppendFloat64(float64(i) * 0.25)
	}
	sel := make([]uint16, 0, MaxBatchRows)
	dst := make([]int64, MaxBatchRows)
	packedBuf := make([]byte, 0, MaxBatchRows*8)

	for _, bw := range []int{1, 2, 4, 8, 10, 12, 16, 32} {
		mask := int64((uint64(1) << uint(bw)) - 1)
		vals := make([]int64, MaxBatchRows)
		for i := range vals {
			vals[i] = 1000 + (int64(i*37) & mask)
		}
		var tmp Column
		tmp.Init(ColSpec{Name: "x", Type: TypeInt64})
		packedBuf = packFORInt64(packedBuf[:0], &tmp, vals, vals[0], 1000, bw)
		fn := func() { unpackFORInt64(dst, packedBuf, 1000, bw) }
		for range 4 {
			fn()
		}
		if allocs := testing.AllocsPerRun(50, fn); allocs != 0 {
			t.Fatalf("unpackFORInt64 bw=%d: %.1f allocs/run, want 0", bw, allocs)
		}
		// Verify exact parity against unpackFORInt64General across non-multiple tail lengths too.
		for _, tail := range []int{0, 1, 3, 7, 8, 9, 15, 31, 32, 33, 63, 64, 65, MaxBatchRows} {
			got := make([]int64, tail)
			want := make([]int64, tail)
			p := packFORInt64(nil, &tmp, vals[:tail], 1000, 1000, bw)
			unpackFORInt64(got, p, 1000, bw)
			unpackFORInt64General(want, p, 1000, bw)
			if !slices.Equal(got, want) {
				t.Fatalf("bw=%d tail=%d parity mismatch", bw, tail)
			}
		}
	}

	gates := []struct {
		name string
		fn   func()
	}{
		{"SumInt64", func() { _, _, _ = SumInt64(intCol, nil) }},
		{"MinMaxInt64", func() { _, _, _ = MinMaxInt64(intCol, nil) }},
		{"SumFloat64", func() { _, _ = SumFloat64(fCol, nil) }},
		{"FilterInt64", func() { sel = FilterInt64(OpGT, intCol, 50_000, nil, sel) }},
	}
	for _, g := range gates {
		for range 4 {
			g.fn()
		}
		if allocs := testing.AllocsPerRun(50, g.fn); allocs != 0 {
			t.Fatalf("%s: %.1f allocs/run, want 0", g.name, allocs)
		}
	}
}

func TestUnpackFOREveryWidth(t *testing.T) {
	rng := rand.New(rand.NewPCG(3, 5))
	for width := range 65 {
		for _, n := range []int{0, 1, 7, 8, 9, 31, 32, 33, 64, 130, 256} {
			want := make([]int64, n)
			for i := range want {
				want[i] = int64(rng.Uint64() >> 1 >> (63 - min(width, 63)))
			}
			got := make([]int64, n)
			UnpackFORInt64(got, PackFORInt64(nil, want, 0, width), 0, width)
			if !slices.Equal(got, want) {
				t.Fatalf("width %d, %d values: got %d, want %d", width, n, got, want)
			}
		}
	}
}
