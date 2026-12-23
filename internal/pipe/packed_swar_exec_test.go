package pipe

import (
	"fmt"
	"math/rand/v2"
	"slices"
	"testing"
)

func TestPackedSWARExhaustiveBitWidths(t *testing.T) {
	rng := rand.New(rand.NewPCG(0x57a7, 0x2026))
	var maskBuf []uint64
	for b := MinPackedBitWidth; b <= MaxPackedBitWidth; b++ {
		maxVal := uint32((1 << b) - 1)
		// Test odd tail length spanning multiple words.
		n := 257 + b*3
		vals := make([]uint32, n)
		for i := range vals {
			switch i % 7 {
			case 0:
				vals[i] = 0
			case 1:
				vals[i] = maxVal
			default:
				vals[i] = uint32(rng.IntN(int(maxVal) + 1))
			}
		}
		col, err := NewPackedSWARColumn(b, vals)
		if err != nil {
			t.Fatalf("b=%d pack: %v", b, err)
		}
		// Spot-check single-row unpack.
		for i, v := range vals {
			if got := col.ValueAt(i); got != v {
				t.Fatalf("b=%d row=%d ValueAt=%d, want %d", b, i, got, v)
			}
		}

		// Test Eq, Lt, and Between across boundaries and random probes.
		probes := []uint32{0, 1, maxVal / 2, maxVal, maxVal + 1}
		for _, p := range probes {
			wantEq, wantLt := 0, 0
			for _, v := range vals {
				if v == p {
					wantEq++
				}
				if v < p {
					wantLt++
				}
			}
			if got := col.CountEqPacked(p); got != wantEq {
				t.Fatalf("b=%d CountEq(%d)=%d, want %d", b, p, got, wantEq)
			}
			if got := col.CountLtPacked(p); got != wantLt {
				t.Fatalf("b=%d CountLt(%d)=%d, want %d", b, p, got, wantLt)
			}
		}

		ranges := [][2]uint32{
			{0, 0},
			{0, maxVal},
			{maxVal, maxVal},
			{maxVal, 0}, // empty inverted range
			{maxVal / 4, (maxVal * 3) / 4},
			{maxVal + 1, maxVal + 5},
		}
		for _, rg := range ranges {
			want := 0
			for _, v := range vals {
				if v >= rg[0] && v <= rg[1] {
					want++
				}
			}
			if got := col.CountBetweenPacked(rg[0], rg[1]); got != want {
				t.Fatalf("b=%d Between(%d,%d)=%d, want %d", b, rg[0], rg[1], got, want)
			}
			var maskCnt int
			maskBuf, maskCnt = col.FilterMaskBetweenPacked(rg[0], rg[1], maskBuf)
			if maskCnt != want {
				t.Fatalf("b=%d FilterMaskBetween(%d,%d)=%d, want %d", b, rg[0], rg[1], maskCnt, want)
			}
		}
	}
}

func TestOrderPreservingDictTopKParity(t *testing.T) {
	const dictSize = 128
	const rows = 5000
	dict := make([]string, dictSize)
	for i := range dict {
		dict[i] = fmt.Sprintf("key_%04d", i)
	}
	rng := rand.New(rand.NewPCG(0xd1c7, 0x709c))
	codes := make([]uint32, rows)
	strs := make([]string, rows)
	for i := range rows {
		c := uint32(rng.IntN(dictSize))
		codes[i] = c
		strs[i] = dict[c]
	}
	col, err := NewPackedSWARColumn(7, codes) // 8 lanes/word
	if err != nil {
		t.Fatal(err)
	}

	var counts []int
	var out []uint32
	for _, desc := range []bool{false, true} {
		for _, k := range []int{1, 10, 50, 500, rows} {
			counts, out = col.OrderPreservingDictTopKInto(dictSize, k, desc, counts, out)
			if len(out) != k {
				t.Fatalf("desc=%v k=%d len=%d, want %d", desc, k, len(out), k)
			}
			// Build expected sorted strings.
			want := append([]string(nil), strs...)
			if desc {
				slices.SortFunc(want, func(a, b string) int {
					if a > b {
						return -1
					}
					if a < b {
						return 1
					}
					return 0
				})
			} else {
				slices.Sort(want)
			}
			for i := range k {
				if strs[out[i]] != want[i] {
					t.Fatalf("desc=%v k=%d pos=%d got=%q want=%q", desc, k, i, strs[out[i]], want[i])
				}
			}
		}
	}
}

func TestPackedSWARZeroAllocsWarm(t *testing.T) {
	vals := make([]uint32, 4096)
	for i := range vals {
		vals[i] = uint32(i & 127)
	}
	col, err := NewPackedSWARColumn(7, vals)
	if err != nil {
		t.Fatal(err)
	}
	mask := make([]uint64, len(col.words))
	counts := make([]int, 128)
	out := make([]uint32, 0, 32)

	if a := testing.AllocsPerRun(500, func() {
		_ = col.CountEqPacked(42)
		_ = col.CountLtPacked(64)
		_ = col.CountBetweenPacked(10, 50)
		mask, _ = col.FilterMaskBetweenPacked(10, 50, mask)
		counts, out = col.OrderPreservingDictTopKInto(128, 32, false, counts, out)
	}); a != 0 {
		t.Fatalf("packed SWAR warm allocs=%.2f, want 0", a)
	}
}

func BenchmarkPackedSWAR_1M(b *testing.B) {
	const rows = 1 << 20 // 1,048,576
	const dictSize = 128
	rng := rand.New(rand.NewPCG(0x1048, 0x5760))
	vals := make([]uint32, rows)
	strs := make([]string, rows)
	dict := make([]string, dictSize)
	for i := range dict {
		dict[i] = fmt.Sprintf("tenant_region_segment_%04d", i)
	}
	for i := range rows {
		v := uint32(rng.IntN(dictSize))
		vals[i] = v
		strs[i] = dict[v]
	}
	col, err := NewPackedSWARColumn(7, vals) // 8 x 7-bit lanes per uint64
	if err != nil {
		b.Fatal(err)
	}

	col3, err := NewPackedSWARColumn(3, func() []uint32 {
		v := make([]uint32, rows)
		for i := range v {
			v[i] = uint32(i & 7)
		}
		return v
	}())
	if err != nil {
		b.Fatal(err)
	}
	b.Run("CountBetween_PackedSWAR_3b", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			if col3.CountBetweenPacked(3, 7) == 0 {
				b.Fatal("zero matches")
			}
		}
		b.ReportMetric(float64(rows)/(b.Elapsed().Seconds()/float64(b.N))/1e9, "Brows/s")
	})

	b.Run("CountBetween_PackedSWAR_7b", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			if col.CountBetweenPacked(20, 45) == 0 {
				b.Fatal("zero matches")
			}
		}
		b.ReportMetric(float64(rows)/(b.Elapsed().Seconds()/float64(b.N))/1e9, "Brows/s")
	})

	b.Run("CountBetween_UnpackedScalar", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			cnt := 0
			for _, v := range vals {
				if v >= 20 && v <= 45 {
					cnt++
				}
			}
			if cnt == 0 {
				b.Fatal("zero matches")
			}
		}
		b.ReportMetric(float64(rows)/(b.Elapsed().Seconds()/float64(b.N))/1e9, "Brows/s")
	})

	b.Run("CountEq_PackedSWAR_7b", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			if col.CountEqPacked(42) == 0 {
				b.Fatal("zero matches")
			}
		}
		b.ReportMetric(float64(rows)/(b.Elapsed().Seconds()/float64(b.N))/1e9, "Brows/s")
	})

	b.Run("TopK20_OrderPreservingDict", func(b *testing.B) {
		counts := make([]int, dictSize)
		out := make([]uint32, 0, 20)
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			counts, out = col.OrderPreservingDictTopKInto(dictSize, 20, false, counts, out)
		}
		b.ReportMetric(float64(rows)/(b.Elapsed().Seconds()/float64(b.N))/1e6, "Mrows/s")
	})

	b.Run("TopK20_SortStrings", func(b *testing.B) {
		work := make([]string, rows)
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			copy(work, strs)
			slices.Sort(work)
		}
		b.ReportMetric(float64(rows)/(b.Elapsed().Seconds()/float64(b.N))/1e6, "Mrows/s")
	})
}
