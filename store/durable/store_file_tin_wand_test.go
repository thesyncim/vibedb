package durable

import (
	"fmt"
	"math"
	"math/rand"
	"sort"
	"testing"
)

// exhaustiveMergeTopK computes the exact reference top-K by merging all term
// lists in ascending DocID order and summing matching term scores in canonical
// ascending term index order.
func exhaustiveMergeTopK(terms []WANDTermList, k int) ([]WANDPosting, uint64) {
	if k <= 0 || len(terms) == 0 {
		return nil, 0
	}
	pos := make([]int, len(terms))
	var results []WANDPosting
	var scored uint64
	for {
		var minDoc uint64
		found := false
		for t := range terms {
			p := pos[t]
			if p >= len(terms[t].Postings) {
				continue
			}
			d := terms[t].Postings[p].DocID
			if !found || d < minDoc {
				minDoc = d
				found = true
			}
		}
		if !found {
			break
		}
		var total float32
		for t := range terms {
			p := pos[t]
			if p < len(terms[t].Postings) && terms[t].Postings[p].DocID == minDoc {
				total += terms[t].Postings[p].Score
				pos[t]++
				scored++
			}
		}
		results = append(results, WANDPosting{DocID: minDoc, Score: total})
	}
	sort.Slice(results, func(i, j int) bool {
		if results[i].Score != results[j].Score {
			return results[i].Score > results[j].Score
		}
		return results[i].DocID < results[j].DocID
	})
	if len(results) > k {
		results = results[:k]
	}
	return results, scored
}

func assertWANDMatchesRef(t *testing.T, name string, terms []WANDTermList, k int) WANDStats {
	t.Helper()
	want, _ := exhaustiveMergeTopK(terms, k)
	got, stats := TopKBlockMaxWAND(terms, k)
	if len(got) != len(want) {
		t.Fatalf("%s (k=%d): len(got)=%d want=%d\ngot=%v\nwant=%v", name, k, len(got), len(want), got, want)
	}
	for i := range want {
		if got[i].DocID != want[i].DocID || math.Float32bits(got[i].Score) != math.Float32bits(want[i].Score) {
			t.Fatalf("%s (k=%d): mismatch at rank %d: got=(%d, %.8g [0x%08x]) want=(%d, %.8g [0x%08x])",
				name, k, i,
				got[i].DocID, got[i].Score, math.Float32bits(got[i].Score),
				want[i].DocID, want[i].Score, math.Float32bits(want[i].Score))
		}
	}
	var totalBlocks uint64
	for i := range terms {
		totalBlocks += uint64(len(terms[i].BlockMax))
	}
	if stats.BlocksScanned+stats.BlocksSkipped != totalBlocks {
		t.Fatalf("%s (k=%d): block accounting mismatch: scanned(%d) + skipped(%d) != total(%d)",
			name, k, stats.BlocksScanned, stats.BlocksSkipped, totalBlocks)
	}
	return stats
}

func makeSkewedWANDTerms(numTerms, docsPerTerm int, seed int64) []WANDTermList {
	rng := rand.New(rand.NewSource(seed))
	terms := make([]WANDTermList, numTerms)
	for t := range numTerms {
		postings := make([]WANDPosting, docsPerTerm)
		nBlocks := max(1, (docsPerTerm+wandBlockSize-1)/wandBlockSize)
		// Place ~1% hot blocks across the list (including an early one so the
		// top-K threshold stabilizes realistically as BM25 queries run).
		hotBlocks := make(map[int]bool, 4)
		hotBlocks[0] = true
		nHot := max(1, nBlocks/100)
		for len(hotBlocks) < nHot && len(hotBlocks) < nBlocks {
			hotBlocks[rng.Intn(nBlocks)] = true
		}
		doc := uint64(t) + 1
		for i := range docsPerTerm {
			doc += uint64(1 + rng.Intn(3))
			score := float32(0.05 + rng.Float64()*0.35)
			if hotBlocks[i/wandBlockSize] && i%32 == 0 {
				score = float32(8.0 + rng.Float64()*4.0)
			}
			postings[i] = WANDPosting{DocID: doc, Score: score}
		}
		terms[t] = BuildWANDTermList(postings)
	}
	return terms
}

func TestBlockMaxWANDParity(t *testing.T) {
	// Empty inputs and k=0.
	assertWANDMatchesRef(t, "nil_terms", nil, 10)
	assertWANDMatchesRef(t, "empty_term", []WANDTermList{BuildWANDTermList(nil)}, 10)
	assertWANDMatchesRef(t, "k_zero", makeSkewedWANDTerms(2, 200, 1), 0)

	// Block boundary sizes: 1, 127, 128, 129, 256, 257.
	for _, n := range []int{1, 127, 128, 129, 256, 257} {
		rng := rand.New(rand.NewSource(int64(n) * 31))
		p := make([]WANDPosting, n)
		for i := range n {
			p[i] = WANDPosting{DocID: uint64(i*2 + 1), Score: float32(rng.Float64() * 5.0)}
		}
		terms := []WANDTermList{BuildWANDTermList(p)}
		for _, k := range []int{1, 10, 100, n + 50} {
			assertWANDMatchesRef(t, fmt.Sprintf("single_%d", n), terms, k)
		}
	}

	// Mixed empty and non-empty lists, 2..5 skewed terms.
	for _, numTerms := range []int{2, 3, 4, 5} {
		terms := makeSkewedWANDTerms(numTerms, 600, int64(numTerms)*101)
		for _, k := range []int{1, 10, 100, 10000} {
			assertWANDMatchesRef(t, fmt.Sprintf("skewed_%d", numTerms), terms, k)
		}
		withEmpty := append([]WANDTermList{BuildWANDTermList(nil)}, terms...)
		assertWANDMatchesRef(t, fmt.Sprintf("mixed_empty_%d", numTerms), withEmpty, 10)
	}

	// Exact score ties broken by lowest DocID, plus equal pivotDoc across all terms.
	tieTerms := []WANDTermList{
		BuildWANDTermList([]WANDPosting{
			{DocID: 1, Score: 1.0}, {DocID: 2, Score: 2.0}, {DocID: 3, Score: 3.0},
			{DocID: 4, Score: 1.5}, {DocID: 5, Score: 1.5}, {DocID: 6, Score: 3.0},
		}),
		BuildWANDTermList([]WANDPosting{
			{DocID: 1, Score: 2.0}, {DocID: 2, Score: 1.0}, {DocID: 4, Score: 1.5},
			{DocID: 5, Score: 1.5}, {DocID: 7, Score: 3.0},
		}),
		BuildWANDTermList([]WANDPosting{
			{DocID: 1, Score: 0.0}, {DocID: 2, Score: 0.0}, {DocID: 8, Score: 3.0},
		}),
	}
	for _, k := range []int{1, 2, 3, 5, 10} {
		assertWANDMatchesRef(t, "exact_ties", tieTerms, k)
	}

	// Float32 non-associative rounding parity test: matching terms must sum in termIdx order.
	roundTerms := []WANDTermList{
		BuildWANDTermList([]WANDPosting{{DocID: 10, Score: 1.0}, {DocID: 20, Score: 1.0}}),
		BuildWANDTermList([]WANDPosting{{DocID: 10, Score: 1e-7}, {DocID: 20, Score: 1e-7}}),
		BuildWANDTermList([]WANDPosting{{DocID: 10, Score: 1e-7}, {DocID: 20, Score: 1e-7}}),
		BuildWANDTermList([]WANDPosting{{DocID: 10, Score: 1e-7}, {DocID: 20, Score: 1e-7}}),
	}
	assertWANDMatchesRef(t, "float32_rounding", roundTerms, 2)

	// DocID == math.MaxUint64 boundary (no uint64 wrap on upperEnd+1).
	maxDocTerms := []WANDTermList{
		BuildWANDTermList([]WANDPosting{{DocID: 1, Score: 5.0}, {DocID: math.MaxUint64 - 1, Score: 0.1}, {DocID: math.MaxUint64, Score: 0.1}}),
		BuildWANDTermList([]WANDPosting{{DocID: 2, Score: 5.0}, {DocID: math.MaxUint64, Score: 0.1}}),
	}
	assertWANDMatchesRef(t, "max_uint64", maxDocTerms, 1)
	assertWANDMatchesRef(t, "max_uint64", maxDocTerms, 2)
	assertWANDMatchesRef(t, "max_uint64", maxDocTerms, 5)

	// Randomized differential fuzz parity (100 queries).
	rng := rand.New(rand.NewSource(20261229))
	for q := range 100 {
		numTerms := 1 + rng.Intn(6)
		terms := make([]WANDTermList, numTerms)
		for i := range numTerms {
			length := rng.Intn(400)
			p := make([]WANDPosting, length)
			var doc uint64
			for j := range length {
				doc += uint64(1 + rng.Intn(5))
				var s float32
				switch rng.Intn(4) {
				case 0:
					s = float32(rng.Intn(4)) // frequent exact ties
				default:
					s = float32(rng.Float64() * 3.0)
				}
				p[j] = WANDPosting{DocID: doc, Score: s}
			}
			terms[i] = BuildWANDTermList(p)
		}
		k := []int{1, 3, 10, 50, 500}[rng.Intn(5)]
		assertWANDMatchesRef(t, fmt.Sprintf("fuzz_%d", q), terms, k)
	}
}

func TestBlockMaxWANDSkipRate(t *testing.T) {
	terms := makeSkewedWANDTerms(3, 50_000, 77)
	stats := assertWANDMatchesRef(t, "skewed_50k", terms, 10)
	total := stats.BlocksScanned + stats.BlocksSkipped
	skipPct := 100.0 * float64(stats.BlocksSkipped) / float64(total)
	t.Logf("3x50k k=10: scanned=%d skipped=%d total=%d skip=%.2f%% postingsScored=%d",
		stats.BlocksScanned, stats.BlocksSkipped, total, skipPct, stats.PostingsScored)
	if skipPct < 90.0 {
		t.Fatalf("expected >= 90%% blocks skipped on skewed workload, got %.2f%%", skipPct)
	}
}

func TestBlockMaxWANDIndexWrapper(t *testing.T) {
	var nilIdx *BlockMaxWANDIndex
	if got, _ := nilIdx.TopK(5); got != nil {
		t.Fatalf("nil index TopK = %v, want nil", got)
	}
	raw := [][]WANDPosting{
		{{DocID: 1, Score: 1.0}, {DocID: 2, Score: 4.0}, {DocID: 3, Score: 2.0}},
		{{DocID: 1, Score: 3.0}, {DocID: 3, Score: 2.0}},
	}
	idx := NewBlockMaxWANDIndex(raw)
	got, stats := idx.TopK(2)
	want, _ := exhaustiveMergeTopK(idx.Terms, 2)
	if len(got) != len(want) || got[0] != want[0] || got[1] != want[1] {
		t.Fatalf("wrapper mismatch: got=%v want=%v", got, want)
	}
	if stats.BlocksScanned+stats.BlocksSkipped != 2 {
		t.Fatalf("unexpected block stats: %+v", stats)
	}
}

func BenchmarkBlockMaxWANDVsExhaustive(b *testing.B) {
	for _, numTerms := range []int{3, 5} {
		terms := makeSkewedWANDTerms(numTerms, 50_000, 42+int64(numTerms))
		name := fmt.Sprintf("%dx50k_k10", numTerms)

		b.Run("BlockMaxWAND/"+name, func(b *testing.B) {
			b.ReportAllocs()
			var lastStats WANDStats
			for b.Loop() {
				_, lastStats = TopKBlockMaxWAND(terms, 10)
			}
			total := lastStats.BlocksScanned + lastStats.BlocksSkipped
			b.ReportMetric(100.0*float64(lastStats.BlocksSkipped)/float64(total), "skip%")
			b.ReportMetric(float64(lastStats.PostingsScored), "scored")
		})
		b.Run("Exhaustive/"+name, func(b *testing.B) {
			b.ReportAllocs()
			var lastScored uint64
			for b.Loop() {
				_, lastScored = exhaustiveMergeTopK(terms, 10)
			}
			b.ReportMetric(float64(lastScored), "scored")
		})
	}
}
