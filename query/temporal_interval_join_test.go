package query

import (
	"math"
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
)

func sortIntervalPairs(pairs []IntervalPair) {
	slices.SortFunc(pairs, func(a, b IntervalPair) int {
		if a.Left != b.Left {
			if a.Left < b.Left {
				return -1
			}
			return 1
		}
		if a.Right < b.Right {
			return -1
		}
		if a.Right > b.Right {
			return 1
		}
		return 0
	})
}

func bruteIntervalOverlap(l, r IntervalColumns, mode IntervalMode) []IntervalPair {
	closed := mode == IntervalClosed
	var out []IntervalPair
	for i := range l.len() {
		ls, le := l.Start[i], l.End[i]
		if !validInterval(ls, le, closed) {
			continue
		}
		var lp uint64
		if l.Part != nil {
			lp = l.Part[i]
		}
		for j := range r.len() {
			var rp uint64
			if r.Part != nil {
				rp = r.Part[j]
			}
			if rp != lp {
				continue
			}
			rs, re := r.Start[j], r.End[j]
			if !validInterval(rs, re, closed) {
				continue
			}
			var ov bool
			if closed {
				ov = ls <= re && rs <= le
			} else {
				ov = ls < re && rs < le
			}
			if ov {
				out = append(out, IntervalPair{Left: int32(i), Right: int32(j)})
			}
		}
	}
	sortIntervalPairs(out)
	return out
}

func brutePointInInterval(pp []uint64, pts []int64, iv IntervalColumns, mode IntervalMode) []IntervalPair {
	closed := mode == IntervalClosed
	var out []IntervalPair
	for i, pt := range pts {
		var p uint64
		if pp != nil {
			p = pp[i]
		}
		for j := range iv.len() {
			var rp uint64
			if iv.Part != nil {
				rp = iv.Part[j]
			}
			if rp != p {
				continue
			}
			rs, re := iv.Start[j], iv.End[j]
			if !validInterval(rs, re, closed) {
				continue
			}
			if closed {
				if rs <= pt && pt <= re {
					out = append(out, IntervalPair{Left: int32(i), Right: int32(j)})
				}
			} else if rs <= pt && pt < re {
				out = append(out, IntervalPair{Left: int32(i), Right: int32(j)})
			}
		}
	}
	sortIntervalPairs(out)
	return out
}

func makeSortedIntervals(n, maxPart int, maxTime int64, maxDur int64, seed uint64) IntervalColumns {
	rng := rand.New(rand.NewPCG(seed, seed^0x9e3779b97f4a7c15))
	type iv struct {
		p uint64
		s int64
		e int64
	}
	rows := make([]iv, n)
	for i := range n {
		p := uint64(rng.IntN(maxPart))
		if maxPart > 3 && p == 2 {
			p = 3 // intentional empty partition gap
		}
		s := rng.Int64N(maxTime)
		d := rng.Int64N(maxDur + 1) // includes zero-width intervals
		rows[i] = iv{p: p, s: s, e: s + d}
	}
	slices.SortFunc(rows, func(a, b iv) int {
		if a.p != b.p {
			if a.p < b.p {
				return -1
			}
			return 1
		}
		if a.s < b.s {
			return -1
		}
		if a.s > b.s {
			return 1
		}
		return 0
	})
	col := IntervalColumns{
		Part:  make([]uint64, n),
		Start: make([]int64, n),
		End:   make([]int64, n),
	}
	for i, r := range rows {
		col.Part[i], col.Start[i], col.End[i] = r.p, r.s, r.e
	}
	return col
}

func TestTemporalIntervalJoinParityAndEdges(t *testing.T) {
	var sc IntervalJoinScratch
	var dst []IntervalPair

	// 1. Explicit edge cases: touching endpoints, identical intervals, contained
	//    interval inside a wider interval, zero-width interval, MinInt64/MaxInt64.
	edgeL := IntervalColumns{
		Start: []int64{math.MinInt64, 0, 5, 10, 10, 20, 20},
		End:   []int64{math.MaxInt64, 100, 10, 20, 20, 20, 30},
	}
	edgeR := IntervalColumns{
		Start: []int64{math.MinInt64, 10, 20, 20, 30, 50},
		End:   []int64{math.MinInt64 + 1, 20, 20, 30, 40, math.MaxInt64},
	}
	for _, mode := range []IntervalMode{IntervalHalfOpen, IntervalClosed} {
		got, err := IntervalOverlapPairsInto(edgeL, edgeR, mode, dst, 0, &sc)
		if err != nil {
			t.Fatal(err)
		}
		sortIntervalPairs(got)
		want := bruteIntervalOverlap(edgeL, edgeR, mode)
		if !slices.Equal(got, want) {
			t.Fatalf("edge mode=%d mismatch:\ngot  (%d): %v\nwant (%d): %v", mode, len(got), got, len(want), want)
		}
		if cnt := IntervalOverlapCountInto(edgeL, edgeR, mode, &sc); cnt != uint64(len(want)) {
			t.Fatalf("edge count mode=%d got %d want %d", mode, cnt, len(want))
		}
	}

	// 2. Randomized multi-partition parity vs brute-force oracle.
	l := makeSortedIntervals(300, 6, 200, 40, 101)
	r := makeSortedIntervals(280, 6, 200, 40, 202)
	for _, mode := range []IntervalMode{IntervalHalfOpen, IntervalClosed} {
		got, err := IntervalOverlapPairsInto(l, r, mode, dst, 0, &sc)
		if err != nil {
			t.Fatal(err)
		}
		sortIntervalPairs(got)
		want := bruteIntervalOverlap(l, r, mode)
		if !slices.Equal(got, want) {
			t.Fatalf("multi-part mode=%d mismatch: got %d want %d", mode, len(got), len(want))
		}
		if cnt := IntervalOverlapCountInto(l, r, mode, &sc); cnt != uint64(len(want)) {
			t.Fatalf("multi-part count mode=%d got %d want %d", mode, cnt, len(want))
		}
	}

	// 3. Bounded buffer overflow fails closed.
	if _, err := IntervalOverlapPairsInto(l, r, IntervalHalfOpen, dst, 5, &sc); err != ErrIntervalOverflow {
		t.Fatalf("expected ErrIntervalOverflow, got %v", err)
	}

	// 4. Point-in-interval parity across both modes & multi-partitions.
	pCols := makeSortedIntervals(250, 6, 220, 0, 303)
	for _, mode := range []IntervalMode{IntervalHalfOpen, IntervalClosed} {
		got, err := PointInIntervalInto(pCols.Part, pCols.Start, r, mode, dst, 0, &sc)
		if err != nil {
			t.Fatal(err)
		}
		sortIntervalPairs(got)
		want := brutePointInInterval(pCols.Part, pCols.Start, r, mode)
		if !slices.Equal(got, want) {
			t.Fatalf("point-in-interval mode=%d mismatch: got %d want %d", mode, len(got), len(want))
		}
	}
}

func TestTemporalIntervalJoinZeroAllocsWarm(t *testing.T) {
	l := makeSortedIntervals(2048, 8, 50_000, 30, 11)
	r := makeSortedIntervals(2048, 8, 50_000, 30, 22)
	pts := makeSortedIntervals(2048, 8, 50_000, 0, 33)
	var sc IntervalJoinScratch
	dst := make([]IntervalPair, 0, 16_384)

	for _, tc := range []struct {
		name string
		fn   func()
	}{
		{"OverlapCount", func() { _ = IntervalOverlapCountInto(l, r, IntervalHalfOpen, &sc) }},
		{"OverlapPairs", func() {
			var err error
			dst, err = IntervalOverlapPairsInto(l, r, IntervalHalfOpen, dst, cap(dst), &sc)
			if err != nil {
				t.Fatal(err)
			}
		}},
		{"PointInInterval", func() {
			var err error
			dst, err = PointInIntervalInto(pts.Part, pts.Start, r, IntervalHalfOpen, dst, cap(dst), &sc)
			if err != nil {
				t.Fatal(err)
			}
		}},
	} {
		for range 5 {
			tc.fn()
		}
		if allocs := alloctest.PerRun(100, tc.fn); allocs != 0 {
			t.Fatalf("%s warm allocs = %.2f, want 0", tc.name, allocs)
		}
	}
}

func BenchmarkTemporalIntervalJoin100k(b *testing.B) {
	const n = 100_000
	var sc IntervalJoinScratch

	// Sparse realistic bookings/sessions (100k x 100k across 100 partitions).
	lSparse := makeSortedIntervals(n, 100, 10_000_000, 50, 42)
	rSparse := makeSortedIntervals(n, 100, 10_000_000, 50, 99)
	b.Run("sparse_100k/sweep_count", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			_ = IntervalOverlapCountInto(lSparse, rSparse, IntervalHalfOpen, &sc)
		}
		b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*n), "ns/row")
	})
	b.Run("sparse_100k/nested_loop_ref", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			var cnt uint64
			for i := range n {
				lp, ls, le := lSparse.Part[i], lSparse.Start[i], lSparse.End[i]
				if ls >= le {
					continue
				}
				// Scan only matching partition? True O(N*M) nested loop on 100k x 100k
				// takes tens of seconds; measure 1,000 left rows and scale exact cost.
				if i >= 1000 {
					break
				}
				for j := range n {
					if rSparse.Part[j] == lp && ls < rSparse.End[j] && rSparse.Start[j] < le {
						cnt++
					}
				}
			}
			_ = cnt
		}
		// Scale 1,000 -> 100,000 rows for exact ns/row comparison.
		b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*1000), "ns/row")
	})

	// Dense multi-partition workload (100k x 100k across 10 partitions).
	lDense := makeSortedIntervals(n, 10, 1_000_000, 200, 7)
	rDense := makeSortedIntervals(n, 10, 1_000_000, 200, 13)
	b.Run("dense_100k/sweep_count", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			_ = IntervalOverlapCountInto(lDense, rDense, IntervalHalfOpen, &sc)
		}
		b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*n), "ns/row")
	})
}
