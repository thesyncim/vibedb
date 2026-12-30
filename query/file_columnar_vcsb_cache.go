package query

import (
	"sync"
	"sync/atomic"

	"github.com/thesyncim/vibecodec/columnbatch"
	"github.com/thesyncim/vibedb/pkg/storeio"
	"github.com/thesyncim/vibedb/store/durable"
	exprjit "github.com/thesyncim/vibeexpr"
)

const (
	vcsbCacheSlots    = 8
	vcsbCacheMaxRows  = 262144
	vcsbDenseGroupCap = 1024
)

type vcsbCachedCol struct {
	ref      atomic.Int64
	physCol  int
	valsOff  *exprjit.OffHeapInt64Slice
	nullsOff *exprjit.OffHeapUint64Slice
	vals     []int64
	nulls    []uint64
	hasNulls bool
	safeSum  bool
}

func newVCSBCachedCol(
	physCol int,
	valsOff *exprjit.OffHeapInt64Slice,
	nullsOff *exprjit.OffHeapUint64Slice,
	vals []int64,
	nulls []uint64,
	hasNulls bool,
) *vcsbCachedCol {
	c := &vcsbCachedCol{
		physCol:  physCol,
		valsOff:  valsOff,
		nullsOff: nullsOff,
		vals:     vals,
		nulls:    nulls,
		hasNulls: hasNulls,
		safeSum:  vcsbInt64SliceSafeSum(vals),
	}
	c.ref.Store(1) // caller ref
	return c
}

func (c *vcsbCachedCol) retain() {
	if c != nil {
		c.ref.Add(1)
	}
}

func (c *vcsbCachedCol) release() {
	if c != nil && c.ref.Add(-1) == 0 {
		releaseVCSBOwned(c.valsOff, c.nullsOff)
	}
}

func releaseVCSBCols(cols []*vcsbCachedCol) {
	for _, c := range cols {
		c.release()
	}
}

type vcsbSnapCacheEntry struct {
	router   *storeio.ResidentPrimaryRouter
	gen      uint64
	rows     uint64
	batches  uint64
	peakRows int
	cols     []*vcsbCachedCol
	badCols  uint64
}

var vcsbColCache struct {
	mu      sync.RWMutex
	nextIdx int
	entries [vcsbCacheSlots]*vcsbSnapCacheEntry
}

func (e *vcsbSnapCacheEntry) findCol(physCol int) (*vcsbCachedCol, bool, bool) {
	for _, c := range e.cols {
		if c.physCol == physCol {
			return c, true, false
		}
	}
	if physCol >= 0 && physCol < 64 && e.badCols&(uint64(1)<<uint(physCol)) != 0 {
		return nil, false, true
	}
	return nil, false, false
}

func findVCSBCacheEntryLocked(router *storeio.ResidentPrimaryRouter, gen, rows uint64) int {
	for i, e := range vcsbColCache.entries {
		if e != nil && e.router == router && e.gen == gen && e.rows == rows {
			return i
		}
	}
	return -1
}

func swapVCSBCacheEntryLocked(slot int, next *vcsbSnapCacheEntry) []*vcsbCachedCol {
	old := vcsbColCache.entries[slot]
	vcsbColCache.entries[slot] = next
	if old == nil {
		return nil
	}
	return old.cols
}

func insertVCSBCacheEntryLocked(next *vcsbSnapCacheEntry) []*vcsbCachedCol {
	evicted := swapVCSBCacheEntryLocked(vcsbColCache.nextIdx, next)
	vcsbColCache.nextIdx = (vcsbColCache.nextIdx + 1) % vcsbCacheSlots
	return evicted
}

func markVCSBBadCol(router *storeio.ResidentPrimaryRouter, gen, rows uint64, badCol int) {
	if badCol < 0 || badCol >= 64 {
		return
	}
	mask := uint64(1) << uint(badCol)
	vcsbColCache.mu.Lock()
	if i := findVCSBCacheEntryLocked(router, gen, rows); i >= 0 {
		next := *vcsbColCache.entries[i]
		next.badCols |= mask
		vcsbColCache.entries[i] = &next
		vcsbColCache.mu.Unlock()
		return
	}
	evicted := insertVCSBCacheEntryLocked(&vcsbSnapCacheEntry{router: router, gen: gen, rows: rows, badCols: mask})
	vcsbColCache.mu.Unlock()
	releaseVCSBCols(evicted)
}

func copyVCSBColChunk(dst []int64, nulls *[]uint64, nullsOff **exprjit.OffHeapUint64Slice, hasNulls *bool, col *columnbatch.Column, off, totalRows int) bool {
	if col.Type != columnbatch.TypeInt64 {
		return false
	}
	copy(dst[off:off+col.Rows], col.I64[:col.Rows])
	if col.HasNulls() {
		*hasNulls = true
		if *nulls == nil {
			words := (totalRows + 63) >> 6
			if oh, err := exprjit.NewOffHeapUint64Slice(nil, words); err == nil {
				_ = oh.SetLen(words)
				*nullsOff = oh
				*nulls = oh.Data()
			} else {
				*nulls = make([]uint64, words)
			}
		}
		nw := *nulls
		for r := 0; r < col.Rows; r++ {
			if col.IsNull(r) {
				pos := off + r
				nw[pos>>6] |= 1 << uint(pos&63)
			}
		}
	}
	return true
}

func vcsbInt64SliceSafeSum(vals []int64) bool {
	var posSat, negSat uint64
	for _, v := range vals {
		mask := uint64(v >> 63)
		uv := uint64(v)
		posSat += uv &^ mask
		negSat += (0 - uv) & mask
		if int64(posSat|negSat) < 0 {
			return false
		}
	}
	return true
}

func vcsbSnapshotCacheKey(snap *durable.Snapshot) (*storeio.ResidentPrimaryRouter, uint64, uint64, bool) {
	if snap == nil {
		return nil, 0, 0, false
	}
	rows := snap.Len()
	if rows == 0 || rows > vcsbCacheMaxRows {
		return nil, 0, 0, false
	}
	router := snap.PrimaryRouter()
	gen := snap.Generation()
	if router == nil || gen == 0 || router.Generation() != gen {
		return nil, 0, 0, false
	}
	return router, gen, rows, true
}

func lookupVCSBCachedCols(snap *durable.Snapshot, colA, colB int) (a, b *vcsbCachedCol, batches uint64, peakRows int, ok bool) {
	router, gen, rows, eligible := vcsbSnapshotCacheKey(snap)
	if !eligible {
		return nil, nil, 0, 0, false
	}
	vcsbColCache.mu.RLock()
	var ent *vcsbSnapCacheEntry
	if i := findVCSBCacheEntryLocked(router, gen, rows); i >= 0 {
		ent = vcsbColCache.entries[i]
	}
	if ent != nil {
		var hitA, badA, hitB, badB bool
		a, hitA, badA = ent.findCol(colA)
		if colB >= 0 && colB != colA {
			b, hitB, badB = ent.findCol(colB)
		} else {
			b, hitB = a, hitA
		}
		batches, peakRows = ent.batches, ent.peakRows
		if !badA && !badB && hitA && hitB {
			a.retain()
			if b != a {
				b.retain()
			}
			vcsbColCache.mu.RUnlock()
			return a, b, batches, peakRows, true
		}
		vcsbColCache.mu.RUnlock()
		if badA || badB {
			return nil, nil, 0, 0, false
		}
	} else {
		vcsbColCache.mu.RUnlock()
	}

	// Build missing column(s) in a single VCSB scan.
	return buildVCSBCachedCols(snap, router, gen, rows, colA, colB)
}

func lookupVCSBCachedColsN(snap *durable.Snapshot, physCols []int, out []*vcsbCachedCol) (batches uint64, peakRows int, ok bool) {
	if len(physCols) == 0 || len(physCols) > len(out) {
		return 0, 0, false
	}
	for i := 0; i < len(physCols); i += 2 {
		colB := -1
		if i+1 < len(physCols) {
			colB = physCols[i+1]
		}
		a, b, bt, pr, hit := lookupVCSBCachedCols(snap, physCols[i], colB)
		if !hit {
			releaseVCSBCols(out[:i])
			clear(out[:i])
			return 0, 0, false
		}
		out[i], batches, peakRows = a, bt, pr
		if i+1 < len(physCols) {
			out[i+1] = b
		}
	}
	return batches, peakRows, true
}

func allocVCSBInt64(n int) (*exprjit.OffHeapInt64Slice, []int64) {
	if oh, err := exprjit.NewOffHeapInt64Slice(nil, n); err == nil {
		_ = oh.SetLen(n)
		return oh, oh.Data()
	}
	return nil, make([]int64, n)
}

func releaseVCSBOwned(v *exprjit.OffHeapInt64Slice, n *exprjit.OffHeapUint64Slice) {
	if v != nil {
		v.Release()
	}
	if n != nil {
		n.Release()
	}
}

func buildVCSBCachedCols(
	snap *durable.Snapshot,
	router *storeio.ResidentPrimaryRouter,
	gen, rows uint64,
	colA, colB int,
) (a, b *vcsbCachedCol, batches uint64, peakRows int, ok bool) {
	n := int(rows)
	needB := colB >= 0 && colB != colA
	var proj [2]int
	projLen := 1
	proj[0] = colA
	if needB {
		proj[1] = colB
		projLen = 2
	}
	valsOffA, valsA := allocVCSBInt64(n)
	var valsOffB *exprjit.OffHeapInt64Slice
	var valsB []int64
	if needB {
		valsOffB, valsB = allocVCSBInt64(n)
	}
	var nullsA, nullsB []uint64
	var nullsOffA, nullsOffB *exprjit.OffHeapUint64Slice
	var hasNullsA, hasNullsB bool
	off := 0
	var batch columnbatch.Batch
	bad := false
	badCol := -1
	err := snap.ScanColumnarInto(proj[:projLen], &batch, func(bt *columnbatch.Batch) error {
		if bt.Rows == 0 {
			return nil
		}
		if off+bt.Rows > n || len(bt.Cols) < projLen {
			bad = true
			return errStopColumnarScan
		}
		batches++
		if bt.Rows > peakRows {
			peakRows = bt.Rows
		}
		if !copyVCSBColChunk(valsA, &nullsA, &nullsOffA, &hasNullsA, &bt.Cols[0], off, n) {
			bad, badCol = true, colA
			return errStopColumnarScan
		}
		if needB && !copyVCSBColChunk(valsB, &nullsB, &nullsOffB, &hasNullsB, &bt.Cols[1], off, n) {
			bad, badCol = true, colB
			return errStopColumnarScan
		}
		off += bt.Rows
		return nil
	})
	if err != nil || bad || off != n {
		releaseVCSBOwned(valsOffA, nullsOffA)
		releaseVCSBOwned(valsOffB, nullsOffB)
		if badCol >= 0 {
			markVCSBBadCol(router, gen, rows, badCol)
		}
		return nil, nil, 0, 0, false
	}
	a = newVCSBCachedCol(colA, valsOffA, nullsOffA, valsA, nullsA, hasNullsA)
	if needB {
		b = newVCSBCachedCol(colB, valsOffB, nullsOffB, valsB, nullsB, hasNullsB)
	} else {
		b = a
	}

	// Publish immutable entry (copy-on-write slice, deduplicated by physCol).
	var evicted []*vcsbCachedCol
	vcsbColCache.mu.Lock()
	targetIdx := findVCSBCacheEntryLocked(router, gen, rows)
	if targetIdx < 0 {
		a.retain()
		cols := []*vcsbCachedCol{a}
		if needB {
			b.retain()
			cols = append(cols, b)
		}
		evicted = insertVCSBCacheEntryLocked(&vcsbSnapCacheEntry{router: router, gen: gen, rows: rows, batches: batches, peakRows: peakRows, cols: cols})
		vcsbColCache.mu.Unlock()
		releaseVCSBCols(evicted)
		return a, b, batches, peakRows, true
	}
	cur := vcsbColCache.entries[targetIdx]
	next := *cur
	next.batches, next.peakRows = batches, peakRows
	nextCols := make([]*vcsbCachedCol, len(cur.cols), len(cur.cols)+2)
	for i, c := range cur.cols {
		c.retain()
		nextCols[i] = c
	}
	addCol := func(c *vcsbCachedCol) {
		for _, ec := range nextCols {
			if ec.physCol == c.physCol {
				return
			}
		}
		c.retain()
		nextCols = append(nextCols, c)
	}
	addCol(a)
	if needB {
		addCol(b)
	}
	next.cols = nextCols
	evicted = swapVCSBCacheEntryLocked(targetIdx, &next)
	vcsbColCache.mu.Unlock()
	releaseVCSBCols(evicted)
	return a, b, next.batches, next.peakRows, true
}
