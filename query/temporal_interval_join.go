package query

import "errors"

// IntervalMode selects half-open [start, end) or closed [start, end] semantics
// for temporal interval overlap and point-in-interval joins.
type IntervalMode uint8

const (
	// IntervalHalfOpen treats intervals as [start, end): empty when start >= end;
	// touching intervals [a, b) and [b, c) do NOT overlap.
	IntervalHalfOpen IntervalMode = iota
	// IntervalClosed treats intervals as [start, end]: empty when start > end;
	// touching intervals [a, b] and [b, c] DO overlap.
	IntervalClosed
)

// IntervalPair identifies one overlapping (leftRow, rightRow) match.
type IntervalPair struct {
	Left  int32
	Right int32
}

// ErrIntervalOverflow reports that a bounded pairs output buffer filled before
// all overlapping matches could be emitted.
var ErrIntervalOverflow = errors.New("query: interval overlap output buffer overflow")

// IntervalColumns supplies sorted (partition, start, end) column slices.
// Rows must be sorted ascending by (Part, Start). Passing nil Part treats all
// rows as belonging to a single partition.
type IntervalColumns struct {
	Part  []uint64
	Start []int64
	End   []int64
}

func (c IntervalColumns) len() int {
	return min(len(c.Start), len(c.End))
}

type intervalActive struct {
	end int64
	row int32
}

// intervalMinHeap is a flat, pointer-free min-heap keyed by interval end time.
type intervalMinHeap struct {
	items []intervalActive
}

func (h *intervalMinHeap) reset() {
	h.items = h.items[:0]
}

func (h *intervalMinHeap) len() int {
	return len(h.items)
}

func (h *intervalMinHeap) push(end int64, row int32) {
	items := append(h.items, intervalActive{end: end, row: row})
	i := len(items) - 1
	item := items[i]
	for i > 0 {
		p := (i - 1) >> 1
		if items[p].end <= item.end {
			break
		}
		items[i] = items[p]
		i = p
	}
	items[i] = item
	h.items = items
}

func (h *intervalMinHeap) expire(curStart int64, closed bool) {
	items := h.items
	n := len(items)
	for n > 0 {
		topEnd := items[0].end
		if closed {
			if topEnd >= curStart {
				break
			}
		} else if topEnd > curStart {
			break
		}
		n--
		if n == 0 {
			break
		}
		last := items[n]
		i := 0
		for {
			l := (i << 1) + 1
			if l >= n {
				break
			}
			s := l
			if r := l + 1; r < n && items[r].end < items[l].end {
				s = r
			}
			if last.end <= items[s].end {
				break
			}
			items[i] = items[s]
			i = s
		}
		items[i] = last
	}
	h.items = items[:n]
}

// IntervalJoinScratch holds reusable pointer-free active-set min-heaps so
// warm sweep-line joins allocate 0 B/op, 0 allocs/op.
// Not safe for concurrent use; give each goroutine its own instance.
type IntervalJoinScratch struct {
	activeL intervalMinHeap
	activeR intervalMinHeap
}

func validInterval(start, end int64, closed bool) bool {
	if closed {
		return start <= end
	}
	return start < end
}

// IntervalOverlapCountInto executes an exact O((N + M) log |A|) partitioned
// dual-heap sweep-line join and returns the total count of overlapping
// (left, right) pairs without materializing them (even when OUT is huge).
//
// Warm calls reusing sc allocate 0 B/op, 0 allocs/op. Zero unsafe is used.
func IntervalOverlapCountInto(
	left, right IntervalColumns,
	mode IntervalMode,
	sc *IntervalJoinScratch,
) uint64 {
	if sc == nil {
		var local IntervalJoinScratch
		sc = &local
	}
	count, _, _ := sweepIntervalOverlap(left, right, mode, sc, false, nil, 0)
	return count
}

// IntervalOverlapPairsInto executes an exact O(N + M + OUT) partitioned
// dual-heap sweep-line join, writing matching (leftRow, rightRow) pairs into
// dst[:0]. When maxPairs > 0 and matches exceed maxPairs, returns
// ErrIntervalOverflow without truncating silently.
//
// Warm calls reusing dst and sc allocate 0 B/op, 0 allocs/op.
func IntervalOverlapPairsInto(
	left, right IntervalColumns,
	mode IntervalMode,
	dst []IntervalPair,
	maxPairs int,
	sc *IntervalJoinScratch,
) ([]IntervalPair, error) {
	if sc == nil {
		var local IntervalJoinScratch
		sc = &local
	}
	_, out, err := sweepIntervalOverlap(left, right, mode, sc, true, dst[:0], maxPairs)
	return out, err
}

func sweepIntervalOverlap(
	left, right IntervalColumns,
	mode IntervalMode,
	sc *IntervalJoinScratch,
	emit bool,
	dst []IntervalPair,
	maxPairs int,
) (uint64, []IntervalPair, error) {
	n := left.len()
	m := right.len()
	if n == 0 || m == 0 {
		return 0, dst, nil
	}
	closed := mode == IntervalClosed
	hasPart := left.Part != nil && right.Part != nil
	var total uint64

	if !hasPart {
		return sweepPartition(left, 0, n, right, 0, m, closed, sc, emit, dst, maxPairs, 0)
	}

	li, ri := 0, 0
	for li < n && ri < m {
		lp := left.Part[li]
		lEnd := li + 1
		for lEnd < n && left.Part[lEnd] == lp {
			lEnd++
		}
		for ri < m && right.Part[ri] < lp {
			ri++
		}
		if ri >= m || right.Part[ri] > lp {
			li = lEnd
			continue
		}
		rStart := ri
		rEnd := ri + 1
		for rEnd < m && right.Part[rEnd] == lp {
			rEnd++
		}
		var err error
		total, dst, err = sweepPartition(left, li, lEnd, right, rStart, rEnd, closed, sc, emit, dst, maxPairs, total)
		if err != nil {
			return total, dst, err
		}
		li = lEnd
		ri = rEnd
	}
	return total, dst, nil
}

func sweepPartition(
	left IntervalColumns, lStart, lEnd int,
	right IntervalColumns, rStart, rEnd int,
	closed bool,
	sc *IntervalJoinScratch,
	emit bool,
	dst []IntervalPair,
	maxPairs int,
	total uint64,
) (uint64, []IntervalPair, error) {
	sc.activeL.reset()
	sc.activeR.reset()
	li, ri := lStart, rStart

	for li < lEnd || ri < rEnd {
		// Skip empty/invalid intervals cleanly.
		for li < lEnd && !validInterval(left.Start[li], left.End[li], closed) {
			li++
		}
		for ri < rEnd && !validInterval(right.Start[ri], right.End[ri], closed) {
			ri++
		}
		if li >= lEnd && ri >= rEnd {
			break
		}
		takeLeft := false
		if li < lEnd && ri < rEnd {
			takeLeft = left.Start[li] <= right.Start[ri]
		} else {
			takeLeft = li < lEnd
		}

		if takeLeft {
			ls, le := left.Start[li], left.End[li]
			sc.activeR.expire(ls, closed)
			if cnt := sc.activeR.len(); cnt > 0 {
				total += uint64(cnt)
				if emit {
					if maxPairs > 0 && len(dst)+cnt > maxPairs {
						return total, dst, ErrIntervalOverflow
					}
					rowL := int32(li)
					for _, ar := range sc.activeR.items {
						dst = append(dst, IntervalPair{Left: rowL, Right: ar.row})
					}
				}
			}
			// Only retain in activeL if any future right interval can still start before le.
			if ri < rEnd {
				sc.activeL.push(le, int32(li))
			}
			li++
		} else {
			rs, re := right.Start[ri], right.End[ri]
			sc.activeL.expire(rs, closed)
			if cnt := sc.activeL.len(); cnt > 0 {
				total += uint64(cnt)
				if emit {
					if maxPairs > 0 && len(dst)+cnt > maxPairs {
						return total, dst, ErrIntervalOverflow
					}
					rowR := int32(ri)
					for _, al := range sc.activeL.items {
						dst = append(dst, IntervalPair{Left: al.row, Right: rowR})
					}
				}
			}
			// Only retain in activeR if any future left interval can still start before re.
			if li < lEnd {
				sc.activeR.push(re, int32(ri))
			}
			ri++
		}
	}
	return total, dst, nil
}

// PointInIntervalInto joins sorted (pointPart, pointTS) point events against
// sorted validity intervals in O(N + M + OUT) time, writing matching
// (pointRow, intervalRow) pairs into dst[:0].
//
// Passing maxPairs > 0 fails closed with ErrIntervalOverflow if exceeded.
// Warm calls reusing dst and sc allocate 0 B/op, 0 allocs/op.
func PointInIntervalInto(
	pointPart []uint64,
	pointTS []int64,
	intervals IntervalColumns,
	mode IntervalMode,
	dst []IntervalPair,
	maxPairs int,
	sc *IntervalJoinScratch,
) ([]IntervalPair, error) {
	dst = dst[:0]
	n := len(pointTS)
	m := intervals.len()
	if n == 0 || m == 0 {
		return dst, nil
	}
	if sc == nil {
		var local IntervalJoinScratch
		sc = &local
	}
	closed := mode == IntervalClosed
	hasPart := pointPart != nil && intervals.Part != nil

	if !hasPart {
		return pointInPartition(pointTS, 0, n, intervals, 0, m, closed, sc, dst, maxPairs)
	}

	pi, ri := 0, 0
	for pi < n && ri < m {
		pp := pointPart[pi]
		pEnd := pi + 1
		for pEnd < n && pointPart[pEnd] == pp {
			pEnd++
		}
		for ri < m && intervals.Part[ri] < pp {
			ri++
		}
		if ri >= m || intervals.Part[ri] > pp {
			pi = pEnd
			continue
		}
		rStart := ri
		rEnd := ri + 1
		for rEnd < m && intervals.Part[rEnd] == pp {
			rEnd++
		}
		var err error
		dst, err = pointInPartition(pointTS, pi, pEnd, intervals, rStart, rEnd, closed, sc, dst, maxPairs)
		if err != nil {
			return dst, err
		}
		pi = pEnd
		ri = rEnd
	}
	return dst, nil
}

func pointInPartition(
	pointTS []int64, pStart, pEnd int,
	intervals IntervalColumns, rStart, rEnd int,
	closed bool,
	sc *IntervalJoinScratch,
	dst []IntervalPair,
	maxPairs int,
) ([]IntervalPair, error) {
	sc.activeR.reset()
	ri := rStart
	for pi := pStart; pi < pEnd; pi++ {
		pt := pointTS[pi]
		for ri < rEnd && intervals.Start[ri] <= pt {
			re := intervals.End[ri]
			if validInterval(intervals.Start[ri], re, closed) {
				// Skip intervals already ended before pt without pushing to heap.
				if (closed && re >= pt) || (!closed && re > pt) {
					sc.activeR.push(re, int32(ri))
				}
			}
			ri++
		}
		sc.activeR.expire(pt, closed)
		cnt := sc.activeR.len()
		if cnt == 0 {
			continue
		}
		if maxPairs > 0 && len(dst)+cnt > maxPairs {
			return dst, ErrIntervalOverflow
		}
		rowP := int32(pi)
		for _, ar := range sc.activeR.items {
			dst = append(dst, IntervalPair{Left: rowP, Right: ar.row})
		}
	}
	return dst, nil
}
