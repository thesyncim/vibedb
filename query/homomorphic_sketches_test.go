package query

import (
	"bytes"
	"encoding/binary"
	"hash/crc32"
	"math"
	"math/rand"
	"reflect"
	"slices"
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
)

func TestHCSStructsPointerFree(t *testing.T) {
	for _, tc := range []struct {
		name string
		typ  reflect.Type
	}{
		{"HCSInt128", reflect.TypeOf(HCSInt128{})},
		{"HCSMoments", reflect.TypeOf(HCSMoments{})},
		{"HCSSpaceSavingEntry", reflect.TypeOf(HCSSpaceSavingEntry{})},
	} {
		if typeHasPointer(tc.typ) {
			t.Fatalf("%s contains a Go pointer", tc.name)
		}
	}
}

func TestHCSMomentsExactChanM2And128BitSum(t *testing.T) {
	// Test exact 128-bit sum with math.MaxInt64 overflow values.
	var m1, m2 HCSMoments
	m1.AddInt64(math.MaxInt64)
	m1.AddInt64(math.MaxInt64)
	m2.AddInt64(10)
	m2.AddNull()
	m1.Merge(m2)
	if m1.Count != 4 || m1.NullCount != 1 || m1.NonNullCount() != 3 {
		t.Fatalf("bad counts: %+v", m1)
	}
	want128 := HCSInt128{}.AddInt64(math.MaxInt64).AddInt64(math.MaxInt64).AddInt64(10)
	if m1.Sum != want128 {
		t.Fatalf("128-bit sum mismatch: got %+v want %+v", m1.Sum, want128)
	}

	// Cross-check Chan parallel M2 merge across 100 leaves vs single-pass exact variance.
	rng := rand.New(rand.NewSource(77))
	const leaves = 100
	const perLeaf = 250
	all := make([]float64, 0, leaves*perLeaf)
	var merged HCSMoments
	for range leaves {
		var lm HCSMoments
		for range perLeaf {
			v := int64(rng.NormFloat64()*500 + 1000)
			lm.AddInt64(v)
			all = append(all, float64(v))
		}
		merged.Merge(lm)
	}
	var sum float64
	for _, x := range all {
		sum += x
	}
	exactMean := sum / float64(len(all))
	var exactM2 float64
	for _, x := range all {
		d := x - exactMean
		exactM2 += d * d
	}
	exactStdPop := math.Sqrt(exactM2 / float64(len(all)))
	if math.Abs(merged.Avg()-exactMean) > 1e-6 {
		t.Fatalf("avg mismatch: got %.9f want %.9f", merged.Avg(), exactMean)
	}
	if math.Abs(merged.StddevPop()-exactStdPop) > 1e-5 {
		t.Fatalf("stddev_pop mismatch: got %.9f want %.9f", merged.StddevPop(), exactStdPop)
	}

	// Exact disjoint-range COUNT(DISTINCT) short-circuit.
	var d1, d2 HCSMoments
	d1.Min, d1.Max, d1.Count, d1.ExactDistinct, d1.HasExactDist = 1, 100, 100, 50, true
	d2.Min, d2.Max, d2.Count, d2.ExactDistinct, d2.HasExactDist = 101, 200, 100, 40, true
	d1.Merge(d2)
	if !d1.HasExactDist || d1.ExactDistinct != 90 {
		t.Fatalf("expected disjoint exact distinct = 90, got (%v, %d)", d1.HasExactDist, d1.ExactDistinct)
	}
	var d3 HCSMoments
	d3.Min, d3.Max, d3.Count, d3.ExactDistinct, d3.HasExactDist = 150, 250, 100, 30, true
	d1.Merge(d3)
	if d1.HasExactDist {
		t.Fatal("overlapping ranges must clear HasExactDist")
	}
}

func TestHCSHLLPlusPlusAccuracy(t *testing.T) {
	// Test both sparse (small card) and dense (high card, p=14) merge accuracy.
	for _, card := range []int{50, 1_000, 25_000, 100_000} {
		h1 := NewHCSHLL(hcsDefaultHLLP)
		h2 := NewHCSHLL(hcsDefaultHLLP)
		for i := range card {
			if i%2 == 0 {
				h1.AddInt64(int64(i))
			} else {
				h2.AddInt64(int64(i))
			}
		}
		h1.Merge(h2)
		est := h1.Estimate()
		relErr := math.Abs(float64(est)-float64(card)) / float64(card)
		t.Logf("HLL++ card=%d est=%d relErr=%.4f%% dense=%v", card, est, relErr*100, h1.IsDense())
		// Standard error at p=14 is 0.81%; allow 2.5% worst-case across trials.
		if relErr > 0.025 {
			t.Fatalf("HLL++ relErr %.4f%% too high for card=%d (est=%d)", relErr*100, card, est)
		}
	}
}

func TestHCSKLLQuantileAccuracy(t *testing.T) {
	const n = 50_000
	rng := rand.New(rand.NewSource(123))
	vals := make([]int64, n)
	k1 := NewHCSKLL(hcsDefaultKLLK)
	k2 := NewHCSKLL(hcsDefaultKLLK)
	for i := range n {
		v := rng.Int63n(1_000_000)
		vals[i] = v
		if i < n/2 {
			k1.Add(v)
		} else {
			k2.Add(v)
		}
	}
	k1.Merge(k2)
	slices.Sort(vals)

	for _, q := range []float64{0.10, 0.25, 0.50, 0.75, 0.90, 0.95, 0.99} {
		est, ok := k1.Quantile(q)
		if !ok {
			t.Fatalf("Quantile(%.2f) failed", q)
		}
		// Compute exact normalized rank of est.
		rank, _ := slices.BinarySearch(vals, est)
		rankErr := math.Abs(float64(rank)/float64(n) - q)
		t.Logf("KLL q=%.2f est=%d trueRank=%.4f rankErr=%.4f%%", q, est, float64(rank)/float64(n), rankErr*100)
		if rankErr > 0.015 {
			t.Fatalf("KLL q=%.2f rankErr %.4f%% exceeds bound", q, rankErr*100)
		}
	}
}

func TestHCSSpaceSavingRecall(t *testing.T) {
	rng := rand.New(rand.NewSource(456))
	z := rand.NewZipf(rng, 1.4, 1.0, 999)
	s1 := NewHCSSpaceSaving(32)
	s2 := NewHCSSpaceSaving(32)
	exact := make(map[int64]uint64)
	for i := range 50_000 {
		k := int64(z.Uint64())
		exact[k]++
		if i < 25_000 {
			s1.Add(k, 1)
		} else {
			s2.Add(k, 1)
		}
	}
	s1.Merge(s2)
	got := s1.TopK(5)
	// True top-3 Zipf keys (0, 1, 2) must all appear in estimated Top-5 with valid error bounds.
	found := make(map[int64]bool)
	for _, e := range got {
		found[e.Key] = true
		trueC := exact[e.Key]
		if trueC > e.Count || e.Count-e.Err > trueC {
			t.Fatalf("SpaceSaving error bound violated for key=%d: true=%d count=%d err=%d", e.Key, trueC, e.Count, e.Err)
		}
	}
	for _, must := range []int64{0, 1, 2} {
		if !found[must] {
			t.Fatalf("SpaceSaving missed heavy hitter %d in top-5: %+v", must, got)
		}
	}
}

func TestHCS1CodecRoundTripAndCorruptionMatrix(t *testing.T) {
	var b HCSBundle
	b.Moments.AddInt64(10)
	b.Moments.AddInt64(20)
	b.Moments.AddNull()
	b.Moments.HasExactDist = true
	b.Moments.ExactDistinct = 2
	b.HLL = NewHCSHLL(12)
	for i := range 50 {
		b.HLL.AddInt64(int64(i))
	}
	b.KLL = NewHCSKLL(64)
	for i := range 200 {
		b.KLL.Add(int64(i * 3))
	}
	b.TopK = NewHCSSpaceSaving(8)
	b.TopK.Add(42, 100)
	b.TopK.Add(7, 50)

	raw := MarshalHCS1Append(nil, &b)
	decoded, err := OpenHCS1(raw)
	if err != nil {
		t.Fatal(err)
	}
	if decoded.Moments != b.Moments {
		t.Fatalf("moments round-trip mismatch: got %+v want %+v", decoded.Moments, b.Moments)
	}
	if decoded.HLL.Estimate() != b.HLL.Estimate() {
		t.Fatalf("HLL round-trip mismatch: got %d want %d", decoded.HLL.Estimate(), b.HLL.Estimate())
	}
	qGot, _ := decoded.KLL.Quantile(0.5)
	qWant, _ := b.KLL.Quantile(0.5)
	if qGot != qWant {
		t.Fatalf("KLL round-trip mismatch: got %d want %d", qGot, qWant)
	}
	if len(decoded.TopK.Entries) != 2 || decoded.TopK.Entries[0].Key != 42 {
		t.Fatalf("TopK round-trip mismatch: %+v", decoded.TopK.Entries)
	}

	// Test dense HLL++ 6-bit round-trip.
	var bd HCSBundle
	bd.Moments.AddInt64(1)
	bd.HLL = NewHCSHLL(10)
	for i := range 2000 {
		bd.HLL.AddInt64(int64(i))
	}
	if !bd.HLL.IsDense() {
		t.Fatal("expected dense promotion")
	}
	rawD := MarshalHCS1Append(nil, &bd)
	decD, err := OpenHCS1(rawD)
	if err != nil {
		t.Fatal(err)
	}
	if !decD.HLL.IsDense() || !bytes.Equal(decD.HLL.regs, bd.HLL.regs) {
		t.Fatal("dense HLL++ 6-bit round-trip mismatch")
	}

	// Fail-closed corruption matrix.
	resign := func(buf []byte) []byte {
		cp := slices.Clone(buf)
		crc := crc32.Checksum(cp[:len(cp)-4], hcsCastagnoliTable)
		binary.LittleEndian.PutUint32(cp[len(cp)-4:], crc)
		return cp
	}
	cases := []struct {
		name string
		buf  []byte
	}{
		{"empty", nil},
		{"truncated_hdr", raw[:20]},
		{"truncated_mid", raw[:len(raw)-5]},
		{"trailing_byte", resign(append(slices.Clone(raw), 0xff))},
		{"bad_magic", func() []byte { cp := slices.Clone(raw); cp[0] = 'X'; return resign(cp) }()},
		{"bad_version", func() []byte { cp := slices.Clone(raw); cp[4] = 99; return resign(cp) }()},
		{"bad_crc", func() []byte { cp := slices.Clone(raw); cp[10] ^= 1; return cp }()},
		{"bad_flags", func() []byte {
			cp := slices.Clone(raw)
			binary.LittleEndian.PutUint16(cp[6:8], 0x8000|hcsFlagMoments)
			return resign(cp)
		}()},
		{"null_gt_count", func() []byte {
			cp := slices.Clone(raw)
			binary.LittleEndian.PutUint64(cp[16:24], 999)
			return resign(cp)
		}()},
		{"min_gt_max", func() []byte {
			cp := slices.Clone(raw)
			binary.LittleEndian.PutUint64(cp[24:32], 500)
			binary.LittleEndian.PutUint64(cp[32:40], 100)
			return resign(cp)
		}()},
		{"neg_m2", func() []byte {
			cp := slices.Clone(raw)
			binary.LittleEndian.PutUint64(cp[64:72], math.Float64bits(-1.0))
			return resign(cp)
		}()},
		{"nan_mean", func() []byte {
			cp := slices.Clone(raw)
			binary.LittleEndian.PutUint64(cp[56:64], math.Float64bits(math.NaN()))
			return resign(cp)
		}()},
	}
	for _, tc := range cases {
		if _, err := OpenHCS1(tc.buf); err == nil {
			t.Fatalf("corruption case %q unexpectedly succeeded", tc.name)
		}
	}
}

func TestHCS1LeafBytesPerRowAndZeroAllocMerge(t *testing.T) {
	// 1. Verify <0.05 B/row per 10,000-row leaf for moments + disjoint exact distinct.
	var mb HCSBundle
	for i := range 10_000 {
		mb.Moments.AddInt64(int64(i))
	}
	mb.Moments.HasExactDist = true
	mb.Moments.ExactDistinct = 10_000
	rawM := MarshalHCS1Append(nil, &mb)
	bPerRow := float64(len(rawM)) / 10_000.0
	t.Logf("HCS1 moments-only leaf: %d bytes / 10,000 rows = %.5f B/row", len(rawM), bPerRow)
	if bPerRow >= 0.05 {
		t.Fatalf("expected <0.05 B/row, got %.5f", bPerRow)
	}

	// 2. Verify 0.00 allocs/run warm for 10,000-leaf merge.
	leaves := make([]HCSMoments, 10_000)
	for i := range leaves {
		base := int64(i * 10_000)
		leaves[i] = HCSMoments{
			Count:         10_000,
			Min:           base,
			Max:           base + 9_999,
			Sum:           HCSInt128{}.AddInt64(base*10_000 + 49_995_000),
			Mean:          float64(base) + 4999.5,
			M2:            83333325000.0,
			ExactDistinct: 10_000,
			HasExactDist:  true,
		}
	}
	var dst HCSMoments
	MergeMomentsSlice(&dst, leaves)
	if !dst.HasExactDist || dst.ExactDistinct != 100_000_000 || dst.Count != 100_000_000 {
		t.Fatalf("unexpected merged 100M-row moments: %+v", dst)
	}
	allocs := alloctest.PerRun(50, func() {
		MergeMomentsSlice(&dst, leaves)
	})
	if allocs != 0 {
		t.Fatalf("MergeMomentsSlice allocated %.2f times/run warm, want 0.00", allocs)
	}
}

func BenchmarkHCS1Merge10kLeaves(b *testing.B) {
	leaves := make([]HCSMoments, 10_000)
	for i := range leaves {
		base := int64(i * 10_000)
		leaves[i] = HCSMoments{
			Count:         10_000,
			Min:           base,
			Max:           base + 9_999,
			Sum:           HCSInt128{}.AddInt64(base*10_000 + 49_995_000),
			Mean:          float64(base) + 4999.5,
			M2:            83333325000.0,
			ExactDistinct: 10_000,
			HasExactDist:  true,
		}
	}
	var dst HCSMoments
	MergeMomentsSlice(&dst, leaves)

	b.Run("Moments10kLeaves_100MRows", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			MergeMomentsSlice(&dst, leaves)
		}
		b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N)/1000.0, "µs/merge")
	})

	// Also benchmark 10,000 HLL++ sparse merges (32 entries/leaf) warm.
	hLeaves := make([]*HCSHLL, 100)
	for i := range hLeaves {
		h := NewHCSHLL(hcsDefaultHLLP)
		for j := range 32 {
			h.AddInt64(int64(i*100 + j))
		}
		hLeaves[i] = h
	}
	b.Run("HLLPlusPlus_100SparseLeaves", func(b *testing.B) {
		acc := NewHCSHLL(hcsDefaultHLLP)
		acc.Reset()
		for _, l := range hLeaves {
			acc.Merge(l)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			acc.Reset()
			for _, l := range hLeaves {
				acc.Merge(l)
			}
		}
	})
}

func makeColdHCS1Leaves(tb testing.TB, numLeaves int, dense bool) [][]byte {
	tb.Helper()
	rng := rand.New(rand.NewSource(9001))
	leaves := make([][]byte, numLeaves)
	for i := range numLeaves {
		var b HCSBundle
		hllP := uint8(12)
		hllItems := 64
		if dense {
			hllItems = 3500
		}
		b.HLL = NewHCSHLL(hllP)
		b.KLL = NewHCSKLL(64)
		b.TopK = NewHCSSpaceSaving(16)
		for j := range hllItems {
			v := int64(i*500 + j)
			if j%17 == 0 {
				b.Moments.AddNull()
				continue
			}
			b.Moments.AddInt64(v)
			b.HLL.AddInt64(v)
			if j < 160 {
				b.KLL.Add(v + int64(rng.Intn(200)))
				b.TopK.Add(int64(rng.Intn(32)), 1)
			}
		}
		leaves[i] = MarshalHCS1Append(nil, &b)
	}
	return leaves
}

func TestHCSMergeScratchParityAndZeroAllocColdDecode(t *testing.T) {
	for _, dense := range []bool{false, true} {
		name := "sparse"
		if dense {
			name = "dense"
		}
		t.Run(name, func(t *testing.T) {
			leaves := makeColdHCS1Leaves(t, 16, dense)

			// Reference path via OpenHCS1 + Merge.
			var refMoments HCSMoments
			refHLL := NewHCSHLL(12)
			refKLL := NewHCSKLL(64)
			refTopK := NewHCSSpaceSaving(16)
			for _, raw := range leaves {
				b, err := OpenHCS1(raw)
				if err != nil {
					t.Fatalf("OpenHCS1: %v", err)
				}
				refMoments.Merge(b.Moments)
				refHLL.Merge(b.HLL)
				refKLL.Merge(b.KLL)
				refTopK.Merge(b.TopK)
			}

			// New zero-alloc path via HCSMergeScratch.
			sc := NewHCSMergeScratch(14, 64, 16) // intentionally reserve p=14 > leaf p=12
			if err := sc.MergeLeavesBytes(leaves); err != nil {
				t.Fatalf("MergeLeavesBytes: %v", err)
			}
			if sc.Moments != refMoments {
				t.Fatalf("moments mismatch: got %+v want %+v", sc.Moments, refMoments)
			}
			if sc.HLL.Estimate() != refHLL.Estimate() {
				t.Fatalf("HLL estimate mismatch: got %d want %d", sc.HLL.Estimate(), refHLL.Estimate())
			}
			if sc.HLL.IsDense() != refHLL.IsDense() {
				t.Fatalf("HLL dense mismatch: got %v want %v", sc.HLL.IsDense(), refHLL.IsDense())
			}
			for _, q := range []float64{0.1, 0.5, 0.9} {
				gotQ, okG := sc.Quantile(q)
				wantQ, okW := refKLL.Quantile(q)
				if okG != okW || gotQ != wantQ {
					t.Fatalf("KLL q=%.1f mismatch: got (%d,%v) want (%d,%v)", q, gotQ, okG, wantQ, okW)
				}
			}
			var topDst []HCSSpaceSavingEntry
			topDst = sc.TopKInto(topDst, 8)
			wantTop := refTopK.TopK(8)
			if !slices.Equal(topDst, wantTop) {
				t.Fatalf("TopK mismatch: got %+v want %+v", topDst, wantTop)
			}

			// DecodeInto parity against OpenHCS1.
			refLeaf, err := OpenHCS1(leaves[0])
			if err != nil {
				t.Fatal(err)
			}
			gotLeaf, err := sc.DecodeInto(leaves[0])
			if err != nil {
				t.Fatalf("DecodeInto: %v", err)
			}
			if gotLeaf.Moments != refLeaf.Moments || gotLeaf.HLL.Estimate() != refLeaf.HLL.Estimate() {
				t.Fatalf("DecodeInto mismatch")
			}
			gq, _ := gotLeaf.KLL.Quantile(0.5)
			wq, _ := refLeaf.KLL.Quantile(0.5)
			if gq != wq || !slices.Equal(gotLeaf.TopK.Entries, refLeaf.TopK.Entries) {
				t.Fatalf("DecodeInto KLL/TopK mismatch")
			}

			// Fail-closed atomicity: corrupt leaf must not mutate sc.
			if err := sc.MergeLeavesBytes(leaves); err != nil {
				t.Fatal(err)
			}
			before := sc.Moments
			bad := slices.Clone(leaves[0])
			bad[len(bad)-1] ^= 0xff
			if err := sc.MergeLeafBytes(bad); err == nil {
				t.Fatal("expected error on corrupt leaf")
			}
			if sc.Moments != before {
				t.Fatal("corrupt leaf mutated HCSMergeScratch state")
			}
			// Also test trailing byte rejection.
			trailing := append(slices.Clone(leaves[0]), 0x00)
			if err := sc.MergeLeafBytes(trailing); err == nil {
				t.Fatal("expected error on trailing byte")
			}

			// Assert strict 0.00 allocs/run for cold-bytes decode & merge + quantile + topK + marshal.
			var encBuf []byte
			encBuf = MarshalHCS1Append(encBuf[:0], refLeaf)
			for _, tc := range []struct {
				label string
				fn    func()
			}{
				{"MergeLeavesBytes", func() {
					if err := sc.MergeLeavesBytes(leaves); err != nil {
						panic(err)
					}
				}},
				{"DecodeInto", func() {
					if _, err := sc.DecodeInto(leaves[0]); err != nil {
						panic(err)
					}
				}},
				{"Quantile", func() { _, _ = sc.Quantile(0.5) }},
				{"TopKInto", func() { topDst = sc.TopKInto(topDst[:0], 8) }},
				{"MarshalHCS1Append", func() { encBuf = MarshalHCS1Append(encBuf[:0], refLeaf) }},
			} {
				tc.fn()
				allocs := alloctest.PerRun(50, tc.fn)
				if allocs != 0 {
					t.Fatalf("%s/%s allocated %.2f allocs/run, want 0.00", name, tc.label, allocs)
				}
			}
		})
	}
}

func BenchmarkHCS1ColdDecodeAndMerge(b *testing.B) {
	leaves := makeColdHCS1Leaves(b, 16, false)

	b.Run("OpenHCS1_HeapPerLeaf_16Leaves", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			var m HCSMoments
			h := NewHCSHLL(12)
			k := NewHCSKLL(64)
			ss := NewHCSSpaceSaving(16)
			for _, raw := range leaves {
				lb, err := OpenHCS1(raw)
				if err != nil {
					b.Fatal(err)
				}
				m.Merge(lb.Moments)
				h.Merge(lb.HLL)
				k.Merge(lb.KLL)
				ss.Merge(lb.TopK)
			}
			_ = m
		}
	})

	b.Run("HCSMergeScratch_16SparseLeaves", func(b *testing.B) {
		sc := NewHCSMergeScratch(12, 64, 16)
		if err := sc.MergeLeavesBytes(leaves); err != nil {
			b.Fatal(err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			if err := sc.MergeLeavesBytes(leaves); err != nil {
				b.Fatal(err)
			}
		}
	})

	denseLeaves := makeColdHCS1Leaves(b, 16, true)
	b.Run("HCSMergeScratch_16DenseLeaves", func(b *testing.B) {
		sc := NewHCSMergeScratch(12, 64, 16)
		if err := sc.MergeLeavesBytes(denseLeaves); err != nil {
			b.Fatal(err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			if err := sc.MergeLeavesBytes(denseLeaves); err != nil {
				b.Fatal(err)
			}
		}
	})
}
