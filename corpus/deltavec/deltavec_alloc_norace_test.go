//go:build !race

package deltavec

import (
	"math/rand/v2"
	"runtime"
	"runtime/debug"
	"testing"

	"github.com/thesyncim/vibedb/corpus/delta"
	"github.com/thesyncim/vibedb/internal/filterset"
)

func assertZeroAllocsExact(t *testing.T, name string, runs int, fn func()) {
	t.Helper()
	if allocs := testing.AllocsPerRun(runs, fn); allocs != 0 {
		t.Fatalf("%s allocated %v allocs/op, want 0", name, allocs)
	}
	prev := runtime.GOMAXPROCS(1)
	defer runtime.GOMAXPROCS(prev)
	prevGC := debug.SetGCPercent(-1)
	defer debug.SetGCPercent(prevGC)
	fn()
	var lastDelta uint64
	for range 3 {
		var before, after runtime.MemStats
		runtime.ReadMemStats(&before)
		for range runs {
			fn()
		}
		runtime.ReadMemStats(&after)
		lastDelta = after.Mallocs - before.Mallocs
		if lastDelta == 0 {
			return
		}
		runtime.Gosched()
	}
	t.Fatalf("%s caused %d total mallocs across %d runs, want 0", name, lastDelta, runs)
}

func buildAllocStack(t *testing.T, quant delta.QuantKind, numSegs, dim int) *delta.DeltaStack {
	t.Helper()
	rng := rand.New(rand.NewPCG(7001, uint64(quant)*100+uint64(numSegs)))
	blobs := make([][]byte, 0, numSegs)
	for s := 0; s < numSegs; s++ {
		b, err := delta.NewBuilder(10, uint64(s+1), delta.BuilderConfig{
			SourceTag:  "zero-alloc",
			MinOrdinal: uint32((s + 1) * 1000),
			VectorDim:  uint16(dim),
			QuantKind:  quant,
		})
		if err != nil {
			t.Fatalf("NewBuilder: %v", err)
		}
		for i := uint32(0); i < 16; i++ {
			_ = b.ShadowBaseOrdinal(uint32(s*100) + i*2)
		}
		if s > 0 {
			// Tombstone 4 docs from previous segment and overwrite 8 docs.
			for i := uint64(0); i < 4; i++ {
				_ = b.TombstoneExternalID(uint64(s*10000) + i)
			}
			for i := uint64(4); i < 12; i++ {
				_ = b.AddDoc(delta.DeltaDocInput{
					ExternalID: uint64(s*10000) + i,
					Vector:     makeRandVec(rng, dim),
				})
			}
		}
		for i := uint64(0); i < 48; i++ {
			_ = b.AddDoc(delta.DeltaDocInput{
				ExternalID: uint64((s+1)*10000) + i,
				Vector:     makeRandVec(rng, dim),
			})
		}
		raw, _, err := b.BuildBytes()
		if err != nil {
			t.Fatalf("BuildBytes: %v", err)
		}
		blobs = append(blobs, raw)
	}
	st, err := delta.OpenStackBytes(blobs, delta.WithExpectedBaseGen(10))
	if err != nil {
		t.Fatalf("OpenStackBytes: %v", err)
	}
	return st
}

func TestHotPathsZeroAlloc(t *testing.T) {
	const (
		dim  = 64
		topK = 10
	)
	rng := rand.New(rand.NewPCG(8080, 9090))
	qVec := makeRandVec(rng, dim)

	fp32Stack2 := buildAllocStack(t, delta.QuantFloat32, 2, dim)
	defer func() { _ = fp32Stack2.Close() }()
	fp32Stack3 := buildAllocStack(t, delta.QuantFloat32, 3, dim)
	defer func() { _ = fp32Stack3.Close() }()

	sq8Stack2 := buildAllocStack(t, delta.QuantSQ8, 2, dim)
	defer func() { _ = sq8Stack2.Close() }()
	sq8Stack3 := buildAllocStack(t, delta.QuantSQ8, 3, dim)
	defer func() { _ = sq8Stack3.Close() }()

	sc := NewSearchScratch(dim, topK)
	fs := filterset.New(5000)
	fs.SetRange(1000, 3100)
	emptyFS := filterset.New(5000)
	filterEven := FilterFunc(func(_ uint32, extID uint64) bool {
		return extID&1 == 0
	})

	var sinkF32 float32
	var sinkU64 uint64

	// 1. SearchInto: FP32 & SQ8 on 2-segment and 3-segment stacks across all metrics!
	for _, tc := range []struct {
		name  string
		stack *delta.DeltaStack
	}{
		{"FP32_2Seg", fp32Stack2},
		{"FP32_3Seg", fp32Stack3},
		{"SQ8_2Seg", sq8Stack2},
		{"SQ8_3Seg", sq8Stack3},
	} {
		for _, m := range allMetrics() {
			q := Query{
				Vector: qVec,
				TopK:   topK,
				Metric: m,
			}
			// Warmup scratch.
			out, err := SearchInto(tc.stack, &q, sc)
			if err != nil || len(out) != topK {
				t.Fatalf("warmup %s_%s: len=%d err=%v", tc.name, m, len(out), err)
			}
			assertZeroAllocsExact(t, "SearchInto_"+tc.name+"_"+m.String(), 200, func() {
				hits, err := SearchInto(tc.stack, &q, sc)
				if err != nil || len(hits) != topK {
					panic("SearchInto failed")
				}
				sinkF32 += hits[0].Score
				sinkU64 += hits[0].ExternalID
			})
		}
	}

	// 2. SearchInto with FilterSet, FilterFunc, and empty FilterSet short-circuit!
	qFiltered := Query{
		Vector:    qVec,
		TopK:      topK,
		Metric:    MetricCosine,
		FilterSet: fs,
		Filter:    filterEven,
	}
	if out, err := SearchInto(sq8Stack3, &qFiltered, sc); err != nil || len(out) == 0 {
		t.Fatalf("warmup filtered: len=%d err=%v", len(out), err)
	}
	assertZeroAllocsExact(t, "SearchInto_SQ8_3Seg_FilterSetAndFunc", 200, func() {
		hits, err := SearchInto(sq8Stack3, &qFiltered, sc)
		if err != nil || len(hits) == 0 {
			panic("filtered SearchInto failed")
		}
		sinkF32 += hits[0].Score
	})

	qEmptyFS := Query{
		Vector:    qVec,
		TopK:      topK,
		Metric:    MetricCosine,
		FilterSet: emptyFS,
	}
	assertZeroAllocsExact(t, "SearchInto_SQ8_3Seg_EmptyFilterSet", 500, func() {
		hits, err := SearchInto(sq8Stack3, &qEmptyFS, sc)
		if err != nil || len(hits) != 0 {
			panic("empty FilterSet SearchInto failed")
		}
	})

	// 3. LiveVectorCount on 2-segment and 3-segment stacks.
	assertZeroAllocsExact(t, "LiveVectorCount_3Seg", 200, func() {
		c, err := LiveVectorCount(sq8Stack3)
		if err != nil || c == 0 {
			panic("LiveVectorCount failed")
		}
		sinkU64 += c
	})

	// 4. MergeBaseAndDeltaTopKInto across both small (<= 24) and large (> 24) candidate lists and all metrics!
	deltaHitsRaw, err := Search(sq8Stack3, &Query{Vector: qVec, TopK: 40, Metric: MetricCosine})
	if err != nil || len(deltaHitsRaw) != 40 {
		t.Fatalf("Search for merge setup: len=%d err=%v", len(deltaHitsRaw), err)
	}
	baseHits := make([]BaseHit, 40)
	for i := range baseHits {
		baseHits[i] = BaseHit{
			BaseOrdinal: uint32(i * 2), // overlaps shadowed base ordinals!
			ExternalID:  uint64(500 + i),
			Score:       float32(i) * 0.02,
		}
	}
	// Inject base hits colliding with live delta ExternalIDs and tombstoned ExternalIDs.
	baseHits[1] = BaseHit{BaseOrdinal: 901, ExternalID: deltaHitsRaw[0].ExternalID, Score: 0.0001}
	baseHits[3] = BaseHit{BaseOrdinal: 903, ExternalID: 10000, Score: 0.0001} // tombstoned in seg 1

	mergeScratch := NewSearchScratch(dim, topK)
	for _, m := range allMetrics() {
		// Warmup (ensures dedupTable & mergeBuf are sized).
		if out, err := MergeBaseAndDeltaTopKInto(sq8Stack3, baseHits, deltaHitsRaw, m, topK, mergeScratch); err != nil || len(out) != topK {
			t.Fatalf("warmup merge %s: len=%d err=%v", m, len(out), err)
		}
		assertZeroAllocsExact(t, "MergeBaseAndDeltaTopKInto_Large_"+m.String(), 500, func() {
			out, err := MergeBaseAndDeltaTopKInto(sq8Stack3, baseHits, deltaHitsRaw, m, topK, mergeScratch)
			if err != nil || len(out) != topK {
				panic("MergeBaseAndDeltaTopKInto failed")
			}
			sinkF32 += out[0].Score
			sinkU64 += out[0].ExternalID
		})
	}

	// Small candidate list (<= 24, insertion sort path).
	smallBase := baseHits[:8]
	smallDelta := deltaHitsRaw[:8]
	assertZeroAllocsExact(t, "MergeBaseAndDeltaTopKInto_Small_Cosine", 500, func() {
		out, err := MergeBaseAndDeltaTopKInto(sq8Stack3, smallBase, smallDelta, MetricCosine, 5, mergeScratch)
		if err != nil || len(out) != 5 {
			panic("small MergeBaseAndDeltaTopKInto failed")
		}
		sinkF32 += out[0].Score
	})

	_ = sinkF32
	_ = sinkU64
}
