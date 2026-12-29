package query

import "math/bits"

// ASOFDirection selects candidate matching direction for ASOFJoinInto.
type ASOFDirection uint8

const (
	// ASOFBackward matches the largest right timestamp <= left timestamp
	// (picking the last right row on exact timestamp ties).
	ASOFBackward ASOFDirection = iota
	// ASOFForward matches the smallest right timestamp >= left timestamp
	// (picking the first right row on exact timestamp ties).
	ASOFForward
	// ASOFNearest matches the right row minimizing |left.ts - right.ts|
	// (preferring the backward match on equal distance).
	ASOFNearest
)

// RangeWindowAggRow holds exact RANGE BETWEEN aggregates for one row.
type RangeWindowAggRow struct {
	Count uint64
	Sum   int64
	Min   int64
	Max   int64
}

// ASOFWindowScratch holds reusable power-of-two monotonic-deque ring buffers
// so SlidingMinMaxInto and RangeWindowAggInto allocate 0 B/op, 0 allocs/op warm.
// Not safe for concurrent use; give each goroutine its own instance.
type ASOFWindowScratch struct {
	minQ []int32
	maxQ []int32
}

func nextPow2Deque(need int) int {
	if need < 64 {
		return 64
	}
	return 1 << bits.Len(uint(need-1))
}

func (sc *ASOFWindowScratch) ensureDeques(need int) (minQ, maxQ []int32, mask uint32) {
	sz := nextPow2Deque(need)
	sc.minQ = ensureSliceLen(sc.minQ, sz)
	sc.maxQ = ensureSliceLen(sc.maxQ, sz)
	return sc.minQ, sc.maxQ, uint32(sz - 1)
}

func dequePush(q []int32, head, tail, mask uint32, vals []int64, idx int32, v int64, isMax bool) uint32 {
	if isMax {
		for head != tail && vals[q[(tail-1)&mask]] <= v {
			tail--
		}
	} else {
		for head != tail && vals[q[(tail-1)&mask]] >= v {
			tail--
		}
	}
	q[tail&mask] = idx
	return tail + 1
}

func asofMatchOrUnmatched(idx int, dist uint64, hasTol bool, tolU uint64) int32 {
	if !hasTol || dist <= tolU {
		return int32(idx)
	}
	return -1
}

// ASOFJoinInto executes an O(N + M) two-pointer ASOF LEFT JOIN over inputs
// sorted ascending by (partition, timestamp). For each left row i, writes the
// matched right row index (>= 0) or -1 (unmatched) into dst[i].
//
// Passing tolerance < 0 disables the distance cap; tolerance == 0 requires
// exact timestamp equality; tolerance > 0 enforces |l.ts - r.ts| <= tolerance
// using overflow-safe uint64 arithmetic. Passing nil leftPart/rightPart treats
// all rows as belonging to a single partition.
//
// Warm calls reusing dst allocate 0 B/op, 0 allocs/op. Zero unsafe is used.
func ASOFJoinInto(
	leftPart []uint64,
	leftTS []int64,
	rightPart []uint64,
	rightTS []int64,
	dir ASOFDirection,
	tolerance int64,
	dst []int32,
) []int32 {
	n := len(leftTS)
	if n == 0 {
		return dst[:0]
	}
	dst = ensureSliceLen(dst, n)
	m := len(rightTS)
	if m == 0 {
		for i := range n {
			dst[i] = -1
		}
		return dst
	}

	hasTol := tolerance >= 0
	tolU := uint64(tolerance)
	hasPart := leftPart != nil && rightPart != nil

	// Single-partition fast path.
	if !hasPart {
		asofMatchPartition(leftTS, 0, n, rightTS, 0, m, dir, hasTol, tolU, dst)
		return dst
	}

	// Multi-partition merge scan.
	li, ri := 0, 0
	for li < n {
		lp := leftPart[li]
		lEnd := li + 1
		for lEnd < n && leftPart[lEnd] == lp {
			lEnd++
		}
		// Advance right past partitions strictly smaller than lp.
		for ri < m && rightPart[ri] < lp {
			ri++
		}
		if ri >= m || rightPart[ri] > lp {
			for i := li; i < lEnd; i++ {
				dst[i] = -1
			}
			li = lEnd
			continue
		}
		rStart := ri
		rEnd := ri + 1
		for rEnd < m && rightPart[rEnd] == lp {
			rEnd++
		}
		asofMatchPartition(leftTS, li, lEnd, rightTS, rStart, rEnd, dir, hasTol, tolU, dst)
		li = lEnd
		ri = rEnd
	}
	return dst
}

func asofMatchPartition(
	leftTS []int64, lStart, lEnd int,
	rightTS []int64, rStart, rEnd int,
	dir ASOFDirection, hasTol bool, tolU uint64,
	dst []int32,
) {
	switch dir {
	case ASOFBackward:
		r := rStart - 1
		for i := lStart; i < lEnd; i++ {
			lts := leftTS[i]
			for r+1 < rEnd && rightTS[r+1] <= lts {
				r++
			}
			if r >= rStart {
				dst[i] = asofMatchOrUnmatched(r, uint64(lts)-uint64(rightTS[r]), hasTol, tolU)
			} else {
				dst[i] = -1
			}
		}

	case ASOFForward:
		r := rStart
		for i := lStart; i < lEnd; i++ {
			lts := leftTS[i]
			for r < rEnd && rightTS[r] < lts {
				r++
			}
			if r < rEnd {
				dst[i] = asofMatchOrUnmatched(r, uint64(rightTS[r])-uint64(lts), hasTol, tolU)
			} else {
				dst[i] = -1
			}
		}

	case ASOFNearest:
		r := rStart
		for i := lStart; i < lEnd; i++ {
			lts := leftTS[i]
			for r < rEnd && rightTS[r] <= lts {
				r++
			}
			hasBack, hasFwd := r > rStart, r < rEnd
			if !hasBack && !hasFwd {
				dst[i] = -1
				continue
			}
			if hasBack && (!hasFwd || uint64(lts)-uint64(rightTS[r-1]) <= uint64(rightTS[r])-uint64(lts)) {
				dst[i] = asofMatchOrUnmatched(r-1, uint64(lts)-uint64(rightTS[r-1]), hasTol, tolU)
			} else {
				dst[i] = asofMatchOrUnmatched(r, uint64(rightTS[r])-uint64(lts), hasTol, tolU)
			}
		}
	}
}

// SlidingMinMaxInto computes exact trailing sliding-window MIN and MAX over
// [max(0, i-width+1), i] in strictly O(N) total time (O(1) amortized per row)
// using Daniel Lemire's monotonic deque inside a preallocated ring buffer.
//
// Pass nil for minDst or maxDst to skip computing that output. Warm calls
// reusing minDst, maxDst, and sc allocate 0 B/op, 0 allocs/op.
func SlidingMinMaxInto(
	vals []int64,
	width int,
	minDst []int64,
	maxDst []int64,
	sc *ASOFWindowScratch,
) ([]int64, []int64) {
	n := len(vals)
	wantMin := minDst != nil
	wantMax := maxDst != nil
	if n == 0 || width <= 0 || (!wantMin && !wantMax) {
		if wantMin {
			minDst = minDst[:0]
		}
		if wantMax {
			maxDst = maxDst[:0]
		}
		return minDst, maxDst
	}
	if wantMin {
		minDst = ensureSliceLen(minDst, n)
	}
	if wantMax {
		maxDst = ensureSliceLen(maxDst, n)
	}
	if width == 1 {
		if wantMin {
			copy(minDst, vals)
		}
		if wantMax {
			copy(maxDst, vals)
		}
		return minDst, maxDst
	}
	if sc == nil {
		var local ASOFWindowScratch
		sc = &local
	}
	dequeNeed := min(width, n) + 1
	minQ, maxQ, mask := sc.ensureDeques(dequeNeed)

	var minHead, minTail uint32
	var maxHead, maxTail uint32
	_ = vals[n-1]

	for i := range n {
		v := vals[i]
		expire := int32(i - width)

		if wantMin {
			for minHead != minTail && minQ[minHead&mask] <= expire {
				minHead++
			}
			minTail = dequePush(minQ, minHead, minTail, mask, vals, int32(i), v, false)
			minDst[i] = vals[minQ[minHead&mask]]
		}
		if wantMax {
			for maxHead != maxTail && maxQ[maxHead&mask] <= expire {
				maxHead++
			}
			maxTail = dequePush(maxQ, maxHead, maxTail, mask, vals, int32(i), v, true)
			maxDst[i] = vals[maxQ[maxHead&mask]]
		}
	}
	return minDst, maxDst
}

// RangeWindowAggInto computes exact RANGE BETWEEN preceding PRECEDING AND
// following FOLLOWING aggregates (COUNT, SUM, MIN, MAX) in strictly O(N) total
// time using a two-pointer time window, running sum, and monotonic deques.
//
// Timestamps in ts must be sorted ascending within each partition. When
// following == 0, peer rows sharing the same timestamp are included (matching
// SQL RANGE BETWEEN ... PRECEDING AND CURRENT ROW semantics). Passing nil for
// parts treats all rows as belonging to a single partition.
//
// Warm calls reusing dst and sc allocate 0 B/op, 0 allocs/op.
func RangeWindowAggInto(
	parts []uint64,
	ts []int64,
	vals []int64,
	preceding int64,
	following int64,
	dst []RangeWindowAggRow,
	sc *ASOFWindowScratch,
) []RangeWindowAggRow {
	n := min(len(ts), len(vals))
	if n == 0 {
		return dst[:0]
	}
	if preceding < 0 {
		preceding = 0
	}
	if following < 0 {
		following = 0
	}
	dst = ensureSliceLen(dst, n)
	if sc == nil {
		var local ASOFWindowScratch
		sc = &local
	}
	minQ, maxQ, mask := sc.ensureDeques(n + 1)
	precU := uint64(preceding)
	follU := uint64(following)

	pStart := 0
	for pStart < n {
		pEnd := pStart + 1
		if parts != nil {
			pid := parts[pStart]
			for pEnd < n && parts[pEnd] == pid {
				pEnd++
			}
		} else {
			pEnd = n
		}

		lo := pStart
		hi := pStart
		var runSum int64
		var runCnt uint64
		var minHead, minTail uint32
		var maxHead, maxTail uint32

		for i := pStart; i < pEnd; i++ {
			curTS := ts[i]
			// Expand upper bound hi to include peers (ts[hi] <= curTS) and
			// rows within [curTS, curTS + following].
			for hi < pEnd && (ts[hi] <= curTS || uint64(ts[hi])-uint64(curTS) <= follU) {
				hv := vals[hi]
				runSum += hv
				runCnt++
				minTail = dequePush(minQ, minHead, minTail, mask, vals, int32(hi), hv, false)
				maxTail = dequePush(maxQ, maxHead, maxTail, mask, vals, int32(hi), hv, true)
				hi++
			}
			// Shrink lower bound lo to drop rows strictly older than curTS - preceding.
			for lo < hi && ts[lo] < curTS && uint64(curTS)-uint64(ts[lo]) > precU {
				runSum -= vals[lo]
				runCnt--
				if minHead != minTail && minQ[minHead&mask] == int32(lo) {
					minHead++
				}
				if maxHead != maxTail && maxQ[maxHead&mask] == int32(lo) {
					maxHead++
				}
				lo++
			}
			dst[i] = RangeWindowAggRow{
				Count: runCnt,
				Sum:   runSum,
				Min:   vals[minQ[minHead&mask]],
				Max:   vals[maxQ[maxHead&mask]],
			}
		}
		pStart = pEnd
	}
	return dst
}
