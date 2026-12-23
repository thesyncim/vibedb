package hnsw

import (
	"fmt"
	"math"
	"math/rand"
	"slices"
	"testing"
)

func buildSubsetFromRate(n int, pct float64, seed int64) ([]uint32, []uint64) {
	rng := rand.New(rand.NewSource(seed))
	stride := int(math.Round(100.0 / pct))
	if stride < 1 {
		stride = 1
	}
	bitset := make([]uint64, (n+63)/64)
	var ids []uint32
	if pct >= 50 {
		for i := range n {
			if rng.Float64()*100.0 < pct {
				ids = append(ids, uint32(i))
				bitset[i>>6] |= uint64(1) << (i & 63)
			}
		}
	} else {
		want := int(math.Round(float64(n) * pct / 100.0))
		if want < 1 {
			want = 1
		}
		perm := rng.Perm(n)[:want]
		slices.Sort(perm)
		ids = make([]uint32, want)
		for i, id := range perm {
			ids[i] = uint32(id)
			bitset[id>>6] |= uint64(1) << (id & 63)
		}
	}
	_ = stride
	return ids, bitset
}

func TestRaBitQExSubsetParityAndEdges(t *testing.T) {
	const n = 251 // non-multiple of 16 and 64
	for _, bitsPerDim := range []int{2, 4} {
		for _, dim := range []int{17, 128} {
			for _, metric := range []Metric{MetricL2, MetricCosine, MetricInnerProduct} {
				vecs, centroid, _ := makeClusteredGaussians(n, dim, int64(dim*17+bitsPerDim*3+int(metric)), 5, nil)
				store, err := NewRaBitQExStore(dim, bitsPerDim, metric, 0x12345678, centroid)
				if err != nil {
					t.Fatal(err)
				}
				store.Reserve(n)
				var sc RaBitQExScratch
				for i := range n {
					if _, err := store.Add(vecs[i*dim:(i+1)*dim], &sc); err != nil {
						t.Fatal(err)
					}
				}
				var q RaBitQExQuery
				if err := store.PrepareQueryInto(&q, vecs[:dim]); err != nil {
					t.Fatal(err)
				}
				fullDists := store.BatchDistancesInto(nil, &q)
				fullIDs, fullTopD := store.TopKInto(&q, 10, nil, nil)

				// 1. All-set parity with full BatchDistancesInto & TopKInto.
				allIDs := make([]uint32, n)
				allBits := make([]uint64, (n+63)/64)
				for i := range n {
					allIDs[i] = uint32(i)
					allBits[i>>6] |= uint64(1) << (i & 63)
				}
				gotSub := store.BatchDistancesSubsetInto(nil, &q, allIDs)
				for i := range n {
					if math.Float32bits(gotSub[i]) != math.Float32bits(fullDists[i]) {
						t.Fatalf("b=%d d=%d m=%v all-subset id=%d: %g != %g", bitsPerDim, dim, metric, i, gotSub[i], fullDists[i])
					}
				}
				gotBit := store.BatchDistancesBitsetInto(nil, &q, allBits)
				for i := range n {
					if math.Float32bits(gotBit[i]) != math.Float32bits(fullDists[i]) {
						t.Fatalf("b=%d d=%d m=%v all-bitset id=%d: %g != %g", bitsPerDim, dim, metric, i, gotBit[i], fullDists[i])
					}
				}
				subTopIDs, subTopD := store.TopKSubsetInto(&q, allIDs, 10, nil, nil)
				if !slices.Equal(subTopIDs, fullIDs) {
					t.Fatalf("b=%d d=%d m=%v all-subset TopK IDs %v != %v", bitsPerDim, dim, metric, subTopIDs, fullIDs)
				}
				bitTopIDs, bitTopD := store.TopKBitsetInto(&q, allBits, 10, nil, nil)
				if !slices.Equal(bitTopIDs, fullIDs) {
					t.Fatalf("b=%d d=%d m=%v all-bitset TopK IDs %v != %v", bitsPerDim, dim, metric, bitTopIDs, fullIDs)
				}
				for i := range fullTopD {
					if math.Float32bits(subTopD[i]) != math.Float32bits(fullTopD[i]) ||
						math.Float32bits(bitTopD[i]) != math.Float32bits(fullTopD[i]) {
						t.Fatalf("TopK dist mismatch at %d", i)
					}
				}

				// 2. Sparse subset + tail block + duplicate + out-of-range.
				sparseIDs := []uint32{0, 15, 15, 64, 65, 250, 250, 251, 999}
				sd := store.BatchDistancesSubsetInto(nil, &q, sparseIDs)
				for i, id := range sparseIDs {
					if id >= n {
						if !math.IsInf(float64(sd[i]), 1) {
							t.Fatalf("expected +Inf for out-of-range id=%d, got %g", id, sd[i])
						}
						continue
					}
					if math.Float32bits(sd[i]) != math.Float32bits(fullDists[id]) {
						t.Fatalf("sparse id=%d mismatch: %g != %g", id, sd[i], fullDists[id])
					}
				}
				// TopKSubsetInto deduplicates repeated ids in the same block.
				dedupIDs, _ := store.TopKSubsetInto(&q, sparseIDs, 10, nil, nil)
				if len(dedupIDs) != 5 {
					t.Fatalf("expected 5 unique in-range IDs, got %d (%v)", len(dedupIDs), dedupIDs)
				}

				// 3. Bitset with trailing out-of-range bits set.
				tailBits := make([]uint64, len(allBits)+2)
				tailBits[0] = (1 << 0) | (1 << 15)
				tailBits[len(allBits)-1] = ^uint64(0)
				tailBits[len(allBits)] = ^uint64(0)
				tIDs, tDists := store.TopKBitsetInto(&q, tailBits, 20, nil, nil)
				if len(tIDs) != 20 {
					t.Fatalf("expected 20 results, got %d", len(tIDs))
				}
				for i, id := range tIDs {
					if id < 0 || id >= n {
						t.Fatalf("out-of-range bitset id=%d", id)
					}
					if math.Float32bits(tDists[i]) != math.Float32bits(fullDists[id]) {
						t.Fatalf("bitset tail dist mismatch id=%d", id)
					}
				}
			}
		}
	}
}

func TestRaBitQExSubsetZeroAllocs(t *testing.T) {
	const n, dim = 4096, 128
	vecs, centroid, _ := makeClusteredGaussians(n, dim, 77, 8, nil)
	store, err := NewRaBitQExStore(dim, 4, MetricL2, 0x9988, centroid)
	if err != nil {
		t.Fatal(err)
	}
	store.Reserve(n)
	var sc RaBitQExScratch
	for i := range n {
		if _, err := store.Add(vecs[i*dim:(i+1)*dim], &sc); err != nil {
			t.Fatal(err)
		}
	}
	var q RaBitQExQuery
	if err := store.PrepareQueryInto(&q, vecs[:dim]); err != nil {
		t.Fatal(err)
	}
	ids, bitset := buildSubsetFromRate(n, 1.0, 42)
	dstSub := make([]float32, len(ids))
	dstBit := make([]float32, n)
	topIDs := make([]int, 0, 10)
	topDists := make([]float32, 0, 10)

	if a := testing.AllocsPerRun(200, func() {
		dstSub = store.BatchDistancesSubsetInto(dstSub, &q, ids)
	}); a != 0 {
		t.Fatalf("BatchDistancesSubsetInto allocs = %v, want 0", a)
	}
	if a := testing.AllocsPerRun(200, func() {
		topIDs, topDists = store.TopKSubsetInto(&q, ids, 10, topIDs, topDists)
	}); a != 0 {
		t.Fatalf("TopKSubsetInto allocs = %v, want 0", a)
	}
	if a := testing.AllocsPerRun(200, func() {
		dstBit = store.BatchDistancesBitsetInto(dstBit, &q, bitset)
	}); a != 0 {
		t.Fatalf("BatchDistancesBitsetInto allocs = %v, want 0", a)
	}
	if a := testing.AllocsPerRun(200, func() {
		topIDs, topDists = store.TopKBitsetInto(&q, bitset, 10, topIDs, topDists)
	}); a != 0 {
		t.Fatalf("TopKBitsetInto allocs = %v, want 0", a)
	}
}

func BenchmarkRaBitQExSubset(b *testing.B) {
	const n, dim = 65536, 128
	vecs, centroid, _ := makeClusteredGaussians(n, dim, 2026, 16, nil)
	store, err := NewRaBitQExStore(dim, 4, MetricL2, 0x4242, centroid)
	if err != nil {
		b.Fatal(err)
	}
	store.Reserve(n)
	var sc RaBitQExScratch
	for i := range n {
		if _, err := store.Add(vecs[i*dim:(i+1)*dim], &sc); err != nil {
			b.Fatal(err)
		}
	}
	var q RaBitQExQuery
	if err := store.PrepareQueryInto(&q, vecs[:dim]); err != nil {
		b.Fatal(err)
	}
	fullDst := make([]float32, n)
	topIDs := make([]int, 0, 10)
	topDists := make([]float32, 0, 10)

	b.Run("Full_BatchDistancesInto", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			fullDst = store.BatchDistancesInto(fullDst, &q)
		}
	})
	b.Run("Full_TopKInto", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			topIDs, topDists = store.TopKInto(&q, 10, topIDs, topDists)
		}
	})
	for _, pct := range []float64{0.1, 1, 5, 50, 95} {
		ids, bitset := buildSubsetFromRate(n, pct, int64(pct*100))
		subDst := make([]float32, len(ids))
		name := fmt.Sprintf("sel_%.1fpct", pct)
		b.Run("SubsetTopK/"+name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				topIDs, topDists = store.TopKSubsetInto(&q, ids, 10, topIDs, topDists)
			}
		})
		b.Run("BitsetTopK/"+name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				topIDs, topDists = store.TopKBitsetInto(&q, bitset, 10, topIDs, topDists)
			}
		})
		b.Run("SubsetDist/"+name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				subDst = store.BatchDistancesSubsetInto(subDst, &q, ids)
			}
		})
	}
}
