package query

import (
	"math/bits"

	"github.com/thesyncim/vibecodec/columnbatch"
	"github.com/thesyncim/vibedb/store/durable"
)

// 16-core 2-pass strPrints-partitioned COUNT(DISTINCT bytes).

type vcsdDistinctSlot struct {
	print    uint32
	rowPlus1 uint32
}

type colPlanVCSDDistinctState struct {
	col        *vcsdCachedCol
	workers    int
	numParts   int
	partShift  uint
	partMask   uint32
	partRows   []uint32
	partPrints []uint32
	hist       [colPlanMaxParts][vcsdMaxParts]uint32
	partStart  [vcsdMaxParts + 1]uint32
	partOff    [colPlanMaxParts][vcsdMaxParts]uint32
	slots      [vcsdMaxParts][]vcsdDistinctSlot
	distinct   [vcsdMaxParts]int64
}

func (st *colPlanVCSDDistinctState) clearRefs() {
	st.col = nil
	st.workers = 0
	st.numParts = 0
}

func vcsdDistinctHistFn(cp *colPlanScratch, wIdx int) {
	st := &cp.vcsdDistinct
	c := st.col
	start, end := vcsdChunkBounds(len(c.strPrints), st.workers, wIdx)
	vcsdHashHist(c.strPrints, c.hasNulls, c.nulls, start, end, st.numParts, st.partShift, st.partMask, &st.hist[wIdx])
}

func vcsdDistinctScatterFn(cp *colPlanScratch, wIdx int) {
	st := &cp.vcsdDistinct
	c := st.col
	start, end := vcsdChunkBounds(len(c.strPrints), st.workers, wIdx)
	localOff := st.partOff[wIdx]
	vcsdHashScatter(c.strPrints, c.hasNulls, c.nulls, start, end, st.partShift, st.partMask, &localOff, st.partRows, st.partPrints)
}

func vcsdDistinctDedupFn(cp *colPlanScratch, wIdx int) {
	st := &cp.vcsdDistinct
	c := st.col
	views := c.strViews
	arena := c.strArena
	partRows := st.partRows
	partPrints := st.partPrints
	for p := wIdx; p < st.numParts; p += st.workers {
		lo := st.partStart[p]
		hi := st.partStart[p+1]
		cnt := int(hi - lo)
		if cnt == 0 {
			st.distinct[p] = 0
			continue
		}
		tblCap := colNextPow2(max(cnt*2, 64))
		slots := vcsdEnsureSlice(st.slots[p], tblCap, true)
		st.slots[p] = slots
		mask := uint32(tblCap - 1)
		rows := partRows[lo:hi]
		prints := partPrints[lo:hi]
		var dist int64
		for i, h := range prints {
			r := rows[i]
			idx := h & mask
			for {
				sl := slots[idx]
				if sl.rowPlus1 == 0 {
					slots[idx] = vcsdDistinctSlot{print: h, rowPlus1: r + 1}
					dist++
					break
				}
				if sl.print == h && vcsdStrViewEqualViews(views[r], views[sl.rowPlus1-1], arena) {
					break
				}
				idx = (idx + 1) & mask
			}
		}
		st.distinct[p] = dist
	}
}

func vcsdDistinctSingleWorker(st *colPlanVCSDDistinctState, c *vcsdCachedCol, n int) int64 {
	tblCap := colNextPow2(max(n*2, 64))
	slots := vcsdEnsureSlice(st.slots[0], tblCap, true)
	st.slots[0] = slots
	mask := uint32(tblCap - 1)
	prints := c.strPrints
	views := c.strViews
	arena := c.strArena
	hasNulls := c.hasNulls
	nulls := c.nulls
	var dist int64
	for r := range n {
		if hasNulls && (nulls[r>>6]&(uint64(1)<<uint(r&63))) != 0 {
			continue
		}
		h := prints[r]
		idx := h & mask
		for {
			sl := slots[idx]
			if sl.rowPlus1 == 0 {
				slots[idx] = vcsdDistinctSlot{print: h, rowPlus1: uint32(r) + 1}
				dist++
				break
			}
			if sl.print == h && vcsdStrViewEqualViews(views[r], views[sl.rowPlus1-1], arena) {
				break
			}
			idx = (idx + 1) & mask
		}
	}
	return dist
}

func tryColumnarCountDistinctBytesVCSD(
	e *Exec,
	snaps []*durable.Snapshot,
	col int,
	preds []CompressedPredicate,
	wantWorkers int,
) (int64, bool, error) {
	if len(snaps) != 1 || len(preds) != 0 || snaps[0] == nil {
		return 0, false, nil
	}
	snap := snaps[0]
	rows := snap.Len()
	if rows < vcsdColPlanMinRow || rows > vcsdStrViewCacheMaxRows {
		return 0, false, nil
	}
	c, _, _, _, hit := lookupVCSDStrCols(snap, col, -1)
	if !hit {
		return 0, false, nil
	}
	defer c.release()
	n := int(rows)
	if c.colType != columnbatch.TypeBytes || len(c.strViews) != n || len(c.strPrints) != n {
		return 0, false, nil
	}
	workers := vcsdParWorkerCount(n, wantWorkers)
	sc := e.file.ensureColumnar()
	cp := &sc.colPlan
	st := &cp.vcsdDistinct
	st.col = c
	defer st.clearRefs()

	if workers == 1 {
		return vcsdDistinctSingleWorker(st, c, n), true, nil
	}

	numParts := vcsdPartCount(n, workers)
	st.workers = workers
	st.numParts = numParts
	st.partShift = uint(32 - bits.TrailingZeros(uint(numParts)))
	st.partMask = uint32(numParts - 1)

	cp.runParallel(workers, vcsdDistinctHistFn)
	totalNonNull := vcsdPrefixPartitions(&st.hist, &st.partStart, &st.partOff, numParts, workers)
	if totalNonNull == 0 {
		return 0, true, nil
	}
	need := int(totalNonNull)
	st.partRows = vcsdEnsureSlice(st.partRows, need, false)
	st.partPrints = vcsdEnsureSlice(st.partPrints, need, false)
	cp.runParallel(workers, vcsdDistinctScatterFn)
	cp.runParallel(workers, vcsdDistinctDedupFn)

	var total int64
	for p := range numParts {
		total += st.distinct[p]
	}
	return total, true, nil
}
