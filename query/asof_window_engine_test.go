package query

import (
	"math"
	"math/rand/v2"
	"slices"
	"sort"
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
)

func bruteASOFJoin(leftPart []uint64, leftTS []int64, rightPart []uint64, rightTS []int64, dir ASOFDirection, tol int64) []int32 {
	out := make([]int32, len(leftTS))
	hasTol := tol >= 0
	tolU := uint64(tol)
	for i := range leftTS {
		lp := uint64(0)
		if leftPart != nil {
			lp = leftPart[i]
		}
		lts := leftTS[i]
		best := -1
		bestDist := uint64(math.MaxUint64)
		for j := range rightTS {
			rp := uint64(0)
			if rightPart != nil {
				rp = rightPart[j]
			}
			if rp != lp {
				continue
			}
			rts := rightTS[j]
			switch dir {
			case ASOFBackward:
				if rts <= lts {
					d := uint64(lts) - uint64(rts)
					if !hasTol || d <= tolU {
						best = j
					}
				}
			case ASOFForward:
				if rts >= lts {
					d := uint64(rts) - uint64(lts)
					if (!hasTol || d <= tolU) && best < 0 {
						best = j
					}
				}
			case ASOFNearest:
				var d uint64
				if rts <= lts {
					d = uint64(lts) - uint64(rts)
				} else {
					d = uint64(rts) - uint64(lts)
				}
				if hasTol && d > tolU {
					continue
				}
				// Prefer smaller distance; on equal distance prefer backward (<= lts) and last tie.
				if best < 0 || d < bestDist || (d == bestDist && rts <= lts) {
					best = j
					bestDist = d
				}
			}
		}
		out[i] = int32(best)
	}
	return out
}

func binSearchASOFBackward(rightTS []int64, leftTS []int64, dst []int32) []int32 {
	dst = dst[:len(leftTS)]
	for i, lts := range leftTS {
		pos := sort.Search(len(rightTS), func(j int) bool { return rightTS[j] > lts }) - 1
		if pos >= 0 {
			dst[i] = int32(pos)
		} else {
			dst[i] = -1
		}
	}
	return dst
}

func bruteSlidingMinMax(vals []int64, width int) ([]int64, []int64) {
	mn := make([]int64, len(vals))
	mx := make([]int64, len(vals))
	for i := range vals {
		s := max(0, i-width+1)
		lo, hi := vals[s], vals[s]
		for j := s + 1; j <= i; j++ {
			if vals[j] < lo {
				lo = vals[j]
			}
			if vals[j] > hi {
				hi = vals[j]
			}
		}
		mn[i], mx[i] = lo, hi
	}
	return mn, mx
}

func bruteRangeWindowAgg(parts []uint64, ts, vals []int64, prec, foll int64) []RangeWindowAggRow {
	n := len(ts)
	out := make([]RangeWindowAggRow, n)
	precU, follU := uint64(prec), uint64(foll)
	for i := range n {
		var p uint64
		if parts != nil {
			p = parts[i]
		}
		cur := ts[i]
		var cnt uint64
		var sum, mn, mx int64
		first := true
		for j := range n {
			var pj uint64
			if parts != nil {
				pj = parts[j]
			}
			if pj != p {
				continue
			}
			t := ts[j]
			in := false
			if t <= cur {
				in = uint64(cur)-uint64(t) <= precU
			} else {
				in = uint64(t)-uint64(cur) <= follU
			}
			if !in {
				continue
			}
			v := vals[j]
			cnt++
			sum += v
			if first {
				mn, mx = v, v
				first = false
			} else {
				if v < mn {
					mn = v
				}
				if v > mx {
					mx = v
				}
			}
		}
		out[i] = RangeWindowAggRow{Count: cnt, Sum: sum, Min: mn, Max: mx}
	}
	return out
}

func TestASOFWindowEngineParity(t *testing.T) {
	rng := rand.New(rand.NewPCG(42, 99))
	type pt struct {
		p  uint64
		ts int64
	}
	makeSorted := func(n int, maxPart uint64) ([]uint64, []int64) {
		pts := make([]pt, n)
		for i := range n {
			p := uint64(rng.IntN(int(maxPart)))
			if p == 2 {
				p = 3 // intentional empty partition gap (part 2 missing)
			}
			// Intentional duplicate timestamps via /3.
			pts[i] = pt{p: p, ts: int64((rng.IntN(300) / 3) * 3)}
		}
		slices.SortFunc(pts, func(a, b pt) int {
			if a.p != b.p {
				if a.p < b.p {
					return -1
				}
				return 1
			}
			if a.ts < b.ts {
				return -1
			}
			if a.ts > b.ts {
				return 1
			}
			return 0
		})
		parts := make([]uint64, n)
		ts := make([]int64, n)
		for i, x := range pts {
			parts[i], ts[i] = x.p, x.ts
		}
		return parts, ts
	}

	lp, lts := makeSorted(400, 6)
	rp, rts := makeSorted(350, 6)
	// Also test int64 extreme boundary values on single-partition ASOF.
	extL := []int64{math.MinInt64, -100, 0, 100, math.MaxInt64}
	extR := []int64{math.MinInt64 + 1, 0, 0, math.MaxInt64 - 1}

	var dst []int32
	for _, dir := range []ASOFDirection{ASOFBackward, ASOFForward, ASOFNearest} {
		for _, tol := range []int64{-1, 0, 5, 25} {
			got := ASOFJoinInto(lp, lts, rp, rts, dir, tol, dst)
			want := bruteASOFJoin(lp, lts, rp, rts, dir, tol)
			if !slices.Equal(got, want) {
				t.Fatalf("ASOF multi-part dir=%d tol=%d mismatch", dir, tol)
			}
			gotE := ASOFJoinInto(nil, extL, nil, extR, dir, tol, dst)
			wantE := bruteASOFJoin(nil, extL, nil, extR, dir, tol)
			if !slices.Equal(gotE, wantE) {
				t.Fatalf("ASOF extreme dir=%d tol=%d mismatch: got=%v want=%v", dir, tol, gotE, wantE)
			}
		}
	}
	// Empty right side -> all -1.
	if got := ASOFJoinInto(lp[:4], lts[:4], nil, nil, ASOFBackward, -1, dst); !slices.Equal(got, []int32{-1, -1, -1, -1}) {
		t.Fatalf("empty right got %v", got)
	}

	// SlidingMinMax parity across k=1, 2, 7, 64, 500 (> len).
	vals := make([]int64, 300)
	for i := range vals {
		vals[i] = int64(rng.IntN(1000) - 500)
	}
	var sc ASOFWindowScratch
	mnGot := make([]int64, 0, len(vals))
	mxGot := make([]int64, 0, len(vals))
	for _, w := range []int{1, 2, 7, 64, 500} {
		mnGot, mxGot = SlidingMinMaxInto(vals, w, mnGot[:0], mxGot[:0], &sc)
		mnWant, mxWant := bruteSlidingMinMax(vals, w)
		if !slices.Equal(mnGot, mnWant) || !slices.Equal(mxGot, mxWant) {
			t.Fatalf("SlidingMinMax mismatch at width=%d", w)
		}
	}
	// Verify optional nil output skips cleanly.
	onlyMin, onlyMax := SlidingMinMaxInto(vals, 7, mnGot[:0], nil, &sc)
	mnWant7, _ := bruteSlidingMinMax(vals, 7)
	if !slices.Equal(onlyMin, mnWant7) || onlyMax != nil {
		t.Fatalf("SlidingMinMax min-only mismatch")
	}

	// RangeWindowAgg parity (both trailing foll=0 with peer duplicates and symmetric).
	rVals := make([]int64, len(lts))
	for i := range rVals {
		rVals[i] = int64(rng.IntN(200) - 100)
	}
	var rGot []RangeWindowAggRow
	for _, pf := range [][2]int64{{0, 0}, {10, 0}, {25, 10}, {1000, 1000}} {
		rGot = RangeWindowAggInto(lp, lts, rVals, pf[0], pf[1], rGot[:0], &sc)
		rWant := bruteRangeWindowAgg(lp, lts, rVals, pf[0], pf[1])
		if !slices.Equal(rGot, rWant) {
			t.Fatalf("RangeWindowAgg mismatch at prec=%d foll=%d", pf[0], pf[1])
		}
	}
}

func TestASOFWindowEngineZeroAllocsWarm(t *testing.T) {
	const n = 4096
	lts := make([]int64, n)
	rts := make([]int64, n)
	vals := make([]int64, n)
	for i := range n {
		lts[i] = int64(i * 3)
		rts[i] = int64(i*3 + 1)
		vals[i] = int64((i * 17) % 1000)
	}
	matchDst := make([]int32, n)
	minDst := make([]int64, n)
	maxDst := make([]int64, n)
	rngDst := make([]RangeWindowAggRow, n)
	var sc ASOFWindowScratch

	for _, tc := range []struct {
		name string
		fn   func()
	}{
		{"ASOFJoinInto_back", func() { matchDst = ASOFJoinInto(nil, lts, nil, rts, ASOFBackward, 10, matchDst) }},
		{"ASOFJoinInto_nearest", func() { matchDst = ASOFJoinInto(nil, lts, nil, rts, ASOFNearest, 10, matchDst) }},
		{"SlidingMinMaxInto", func() { minDst, maxDst = SlidingMinMaxInto(vals, 128, minDst, maxDst, &sc) }},
		{"RangeWindowAggInto", func() { rngDst = RangeWindowAggInto(nil, lts, vals, 30, 0, rngDst, &sc) }},
	} {
		for range 5 {
			tc.fn()
		}
		if allocs := alloctest.PerRun(100, tc.fn); allocs != 0 {
			t.Fatalf("%s warm allocs = %.2f, want 0", tc.name, allocs)
		}
	}
}

func BenchmarkASOFAndWindow262k(b *testing.B) {
	const n = 262_144
	rng := rand.New(rand.NewPCG(2026, 7))
	lts := make([]int64, n)
	rts := make([]int64, n)
	vals := make([]int64, n)
	var accL, accR int64
	for i := range n {
		accL += int64(1 + rng.IntN(5))
		accR += int64(1 + rng.IntN(5))
		lts[i] = accL
		rts[i] = accR
		vals[i] = int64(rng.IntN(1_000_000) - 500_000)
	}
	matchDst := make([]int32, n)
	minDst := make([]int64, n)
	maxDst := make([]int64, n)
	rngDst := make([]RangeWindowAggRow, n)
	var sc ASOFWindowScratch

	b.Run("asof_two_pointer", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			matchDst = ASOFJoinInto(nil, lts, nil, rts, ASOFBackward, -1, matchDst)
		}
		b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*n), "ns/row")
	})
	b.Run("asof_binary_search_ref", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			matchDst = binSearchASOFBackward(rts, lts, matchDst)
		}
		b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*n), "ns/row")
	})

	const k = 1024
	b.Run("sliding_minmax_deque_k1024", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			minDst, maxDst = SlidingMinMaxInto(vals, k, minDst, maxDst, &sc)
		}
		b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*n), "ns/row")
	})
	b.Run("sliding_minmax_naive_k1024", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			for i := range n {
				s := max(0, i-k+1)
				lo, hi := vals[s], vals[s]
				for j := s + 1; j <= i; j++ {
					v := vals[j]
					if v < lo {
						lo = v
					}
					if v > hi {
						hi = v
					}
				}
				minDst[i], maxDst[i] = lo, hi
			}
		}
		b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*n), "ns/row")
	})

	b.Run("range_window_deque", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			rngDst = RangeWindowAggInto(nil, lts, vals, 3000, 0, rngDst, &sc)
		}
		b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*n), "ns/row")
	})
	b.Run("range_window_naive", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			for i := range n {
				cur := lts[i]
				lo := i
				for lo > 0 && uint64(cur)-uint64(lts[lo-1]) <= 3000 {
					lo--
				}
				var sum int64
				var cnt uint64
				mn, mx := vals[lo], vals[lo]
				for j := lo; j <= i; j++ {
					v := vals[j]
					cnt++
					sum += v
					if v < mn {
						mn = v
					}
					if v > mx {
						mx = v
					}
				}
				rngDst[i] = RangeWindowAggRow{Count: cnt, Sum: sum, Min: mn, Max: mx}
			}
		}
		b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*n), "ns/row")
	})
}
