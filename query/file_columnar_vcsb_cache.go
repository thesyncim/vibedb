package query

import (
	"math"
	"sync"
	"sync/atomic"

	"github.com/thesyncim/vibecodec/columnbatch"
	"github.com/thesyncim/vibedb/pkg/storeio"
	"github.com/thesyncim/vibedb/store/durable"
	exprjit "github.com/thesyncim/vibeexpr"
)

const (
	vcsbCacheSlots      = 8
	vcsbCacheMaxRows    = 262144
	vcsbDenseGroupCap   = 1024
	vcsbMaxStrArenaSize = 16 << 20
)

type vcsbCachedCol struct {
	ref      atomic.Int64
	physCol  int
	colType  columnbatch.ColType
	valsOff  *exprjit.OffHeapInt64Slice
	f64Off   *exprjit.OffHeapFloat64Slice
	nullsOff *exprjit.OffHeapUint64Slice
	vals     []int64
	f64      []float64
	strViews []exprjit.StringView16
	strArena []byte
	nulls    []uint64
	hasNulls bool
	safeSum  bool
	hasNaN   bool
	hasInf   bool
}

func (c *vcsbCachedCol) retain() {
	if c != nil {
		c.ref.Add(1)
	}
}

func (c *vcsbCachedCol) release() {
	if c != nil && c.ref.Add(-1) == 0 {
		if c.valsOff != nil {
			c.valsOff.Release()
		}
		if c.f64Off != nil {
			c.f64Off.Release()
		}
		if c.nullsOff != nil {
			c.nullsOff.Release()
		}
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

func markVCSBBadCol(router *storeio.ResidentPrimaryRouter, gen, rows uint64, badCol int) {
	if badCol < 0 || badCol >= 64 {
		return
	}
	mask := uint64(1) << uint(badCol)
	var evicted []*vcsbCachedCol
	vcsbColCache.mu.Lock()
	if i := findVCSBCacheEntryLocked(router, gen, rows); i >= 0 {
		next := *vcsbColCache.entries[i]
		next.badCols |= mask
		vcsbColCache.entries[i] = &next
		vcsbColCache.mu.Unlock()
		return
	}
	evicted = swapVCSBCacheEntryLocked(vcsbColCache.nextIdx, &vcsbSnapCacheEntry{router: router, gen: gen, rows: rows, badCols: mask})
	vcsbColCache.nextIdx = (vcsbColCache.nextIdx + 1) % vcsbCacheSlots
	vcsbColCache.mu.Unlock()
	releaseVCSBCols(evicted)
}

func copyVCSBNulls(nulls *[]uint64, nullsOff **exprjit.OffHeapUint64Slice, hasNulls *bool, col *columnbatch.Column, off, totalRows int) {
	if !col.HasNulls() {
		return
	}
	*hasNulls = true
	if *nulls == nil {
		words := (totalRows + 63) >> 6
		if oh, err := exprjit.NewOffHeapUint64Slice(nil, words); err == nil {
			_ = oh.SetLen(words)
			*nullsOff, *nulls = oh, oh.Data()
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

func (c *vcsbCachedCol) appendChunk(col *columnbatch.Column, arena *exprjit.StringArena, off, totalRows int) bool {
	if c.colType == 0 {
		switch col.Type {
		case columnbatch.TypeInt64:
			if oh, err := exprjit.NewOffHeapInt64Slice(nil, totalRows); err == nil {
				_ = oh.SetLen(totalRows)
				c.valsOff, c.vals = oh, oh.Data()
			} else {
				c.vals = make([]int64, totalRows)
			}
		case columnbatch.TypeFloat64:
			if oh, err := exprjit.NewOffHeapFloat64Slice(nil, totalRows); err == nil {
				_ = oh.SetLen(totalRows)
				c.f64Off, c.f64 = oh, oh.Data()
			} else {
				c.f64 = make([]float64, totalRows)
			}
		case columnbatch.TypeBytes:
			c.strViews = make([]exprjit.StringView16, totalRows)
		default:
			return false
		}
		c.colType = col.Type
	} else if col.Type != c.colType {
		return false
	}
	copyVCSBNulls(&c.nulls, &c.nullsOff, &c.hasNulls, col, off, totalRows)
	switch c.colType {
	case columnbatch.TypeInt64:
		copy(c.vals[off:off+col.Rows], col.I64[:col.Rows])
	case columnbatch.TypeFloat64:
		src := col.F64[:col.Rows]
		copy(c.f64[off:off+col.Rows], src)
		for r, v := range src {
			if col.IsNull(r) {
				continue
			}
			if math.IsNaN(v) {
				c.hasNaN = true
			} else if math.IsInf(v, 0) {
				c.hasInf = true
			}
		}
	case columnbatch.TypeBytes:
		for r := range col.Rows {
			if col.IsNull(r) {
				continue
			}
			raw := col.Bytes(r)
			if len(raw) > exprjit.StringView16MaxInline && len(arena.Bytes())+len(raw) > vcsbMaxStrArenaSize {
				return false
			}
			c.strViews[off+r] = arena.Append(raw)
		}
	}
	return true
}

func (c *vcsbCachedCol) finalize(arena *exprjit.StringArena) *vcsbCachedCol {
	c.strArena = arena.Bytes()
	if c.colType == columnbatch.TypeInt64 {
		c.safeSum = vcsbInt64SliceSafeSum(c.vals)
	}
	c.ref.Store(1)
	return c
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

func buildVCSBCachedCols(
	snap *durable.Snapshot,
	router *storeio.ResidentPrimaryRouter,
	gen, rows uint64,
	colA, colB int,
) (a, b *vcsbCachedCol, batches uint64, peakRows int, ok bool) {
	n := int(rows)
	needB := colB >= 0 && colB != colA
	projLen := 1
	var proj [2]int
	proj[0] = colA
	if needB {
		proj[1], projLen = colB, 2
	}
	a, b = &vcsbCachedCol{physCol: colA}, &vcsbCachedCol{physCol: colB}
	a.ref.Store(1)
	b.ref.Store(1)
	var arenaA, arenaB exprjit.StringArena
	off := 0
	var batch columnbatch.Batch
	bad, badCol := false, -1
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
		if !a.appendChunk(&bt.Cols[0], &arenaA, off, n) {
			bad, badCol = true, colA
			return errStopColumnarScan
		}
		if needB && !b.appendChunk(&bt.Cols[1], &arenaB, off, n) {
			bad, badCol = true, colB
			return errStopColumnarScan
		}
		off += bt.Rows
		return nil
	})
	if err != nil || bad || off != n {
		a.release()
		b.release()
		if badCol >= 0 {
			markVCSBBadCol(router, gen, rows, badCol)
		}
		return nil, nil, 0, 0, false
	}
	a.finalize(&arenaA)
	if needB {
		b.finalize(&arenaB)
	} else {
		b = a
	}

	var evicted []*vcsbCachedCol
	vcsbColCache.mu.Lock()
	targetIdx := findVCSBCacheEntryLocked(router, gen, rows)
	nextCols := make([]*vcsbCachedCol, 0, 2)
	if targetIdx >= 0 {
		cur := vcsbColCache.entries[targetIdx]
		nextCols = make([]*vcsbCachedCol, len(cur.cols), len(cur.cols)+2)
		for i, c := range cur.cols {
			c.retain()
			nextCols[i] = c
		}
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
	next := &vcsbSnapCacheEntry{router: router, gen: gen, rows: rows, batches: batches, peakRows: peakRows, cols: nextCols}
	if targetIdx >= 0 {
		next.badCols = vcsbColCache.entries[targetIdx].badCols
		evicted = swapVCSBCacheEntryLocked(targetIdx, next)
	} else {
		evicted = swapVCSBCacheEntryLocked(vcsbColCache.nextIdx, next)
		vcsbColCache.nextIdx = (vcsbColCache.nextIdx + 1) % vcsbCacheSlots
	}
	vcsbColCache.mu.Unlock()
	releaseVCSBCols(evicted)
	return a, b, batches, peakRows, true
}
