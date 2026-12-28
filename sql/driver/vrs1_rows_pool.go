package driver

import "github.com/thesyncim/vibedb/internal/memlife"

// Keep small working sets warm. The direct group arrays are fixed at
// vrs1DirectGroupCap. Projection storage varies with both width and row count.
const (
	maxPooledVRS1Rows  = 1 << 16
	maxPooledVRS1Cols  = 256
	maxPooledVRS1Bytes = 8 << 20
)

func (r *vrs1Rows) resetForPool() bool {
	r.conn, r.stmt, r.idx = nil, nil, nil
	r.plan = vrs1QueryPlan{}
	r.aggErr = nil
	r.clearBorrowed()
	// Clear borrowed ALP, structural, and input views while retaining owned decoder scratch.
	r.scratch.ClearBorrowed()
	r.inStr = memlife.ResetSlice(r.inStr[:cap(r.inStr)], 1024)
	if max(cap(r.cols), cap(r.workCols), cap(r.workMap), cap(r.aggWorkIdx)) > maxPooledVRS1Cols ||
		max(cap(r.lateMask), cap(r.lateInts), cap(r.lateTxts), cap(r.lateBufs), cap(r.lateNuls)) > maxPooledVRS1Cols ||
		max(cap(r.pointTxt), cap(r.pointInt), cap(r.pointNul), cap(r.pointFlt), cap(r.pointBol)) > maxPooledVRS1Cols ||
		max(cap(r.rowList), cap(r.heapI64), cap(r.heapF64), cap(r.orderHeap), cap(r.groupKeys), cap(r.groupAggs), cap(r.groupOrder), cap(r.jitOutIdx), cap(r.inI64), cap(r.inF64), cap(r.inBol)) > maxPooledVRS1Rows ||
		cap(r.groupSlots) > maxPooledVRS1Rows*2 {
		return false
	}
	budget := maxPooledVRS1Bytes - cap(r.groupTextArena) - r.scratch.RetainedBytes()
	if budget < 0 {
		return false
	}
	for _, cols := range [][]vrs1ColBuf{r.cols, r.workCols} {
		for _, c := range cols[:cap(cols)] {
			budget -= cap(c.nulls) + cap(c.bools) + cap(c.tBytes) + 24*cap(c.tSpans) + 8*(cap(c.ints)+cap(c.floats))
			if budget < 0 {
				return false
			}
			// Dictionary spans in owned projection arrays can point into a stripe.
			clear(c.tSpans[:cap(c.tSpans)])
		}
	}
	for _, buf := range r.pointTxt[:cap(r.pointTxt)] {
		budget -= cap(buf)
	}
	for _, buf := range r.lateBufs[:cap(r.lateBufs)] {
		budget -= cap(buf)
	}
	for _, ints := range r.lateInts[:cap(r.lateInts)] {
		budget -= 8 * cap(ints)
	}
	for _, nulls := range r.lateNuls[:cap(r.lateNuls)] {
		budget -= cap(nulls)
	}
	for _, spans := range r.lateTxts[:cap(r.lateTxts)] {
		budget -= 24 * cap(spans)
		if budget < 0 {
			return false
		}
		clear(spans[:cap(spans)])
	}
	return budget >= 0
}

func (r *vrs1JoinRows) resetForPool() bool {
	r.conn, r.stmt = nil, nil
	r.plan = vrs1JoinPlan{}
	r.collapseRef, r.factCache, r.factDelta, r.factDead = nil, nil, nil, nil
	r.factCols = memlife.ResetSlice(r.factCols, maxPooledVRS1Cols)
	r.boundPreds = memlife.ResetSlice(r.boundPreds[:cap(r.boundPreds)], 1024)
	r.inStr = memlife.ResetSlice(r.inStr[:cap(r.inStr)], 1024)
	return cap(r.factMap) <= maxPooledVRS1Cols && cap(r.gtbl.slots) <= maxPooledVRS1Rows*2 &&
		max(cap(r.factDeadBuf), cap(r.inI64), cap(r.inF64), cap(r.inBol), cap(r.gtbl.keys), cap(r.groupAggs), cap(r.fastSums), cap(r.fastCounts), cap(r.groupHits), cap(r.groupOrder)) <= maxPooledVRS1Rows &&
		cap(r.gtbl.textArena)+cap(r.aggTextArena) <= maxPooledVRS1Bytes
}
