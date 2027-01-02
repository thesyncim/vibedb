package query

import (
	"cmp"
	"encoding/binary"
	"math"
	"slices"
	"sync"

	"github.com/thesyncim/vibecodec/columnbatch"
	"github.com/thesyncim/vibedb/store/durable"
	exprjit "github.com/thesyncim/vibeexpr"
	"github.com/thesyncim/vibejson/x/byteview"
	"github.com/thesyncim/vibemem/scratchlease"
)

const vcsdTopKMaxTieKeys = 15

type vcsdTopKKey struct {
	k          int
	minMode    bool
	nullsFirst bool
}

var vcsdTopKCache struct {
	mu sync.RWMutex
	m  map[vcsdTopKKey]*exprjit.DynamicTopKExecutor
}

func getVCSDTopKExecutor(k int, minMode, nullsFirst bool) *exprjit.DynamicTopKExecutor {
	key := vcsdTopKKey{k: k, minMode: minMode, nullsFirst: nullsFirst}
	vcsdTopKCache.mu.RLock()
	ex := vcsdTopKCache.m[key]
	vcsdTopKCache.mu.RUnlock()
	if ex != nil {
		return ex
	}
	vcsdTopKCache.mu.Lock()
	defer vcsdTopKCache.mu.Unlock()
	if ex = vcsdTopKCache.m[key]; ex != nil {
		return ex
	}
	var err error
	if ex, err = exprjit.NewDynamicTopKExecutor(exprjit.DynamicTopKConfig{
		K: k, MinMode: minMode, NullsFirst: nullsFirst, Cache: getVCSDInstantJIT().Cache(),
	}); err != nil {
		return nil
	}
	if vcsdTopKCache.m == nil {
		vcsdTopKCache.m = make(map[vcsdTopKKey]*exprjit.DynamicTopKExecutor, 8)
	}
	if len(vcsdTopKCache.m) >= 64 {
		for ok := range vcsdTopKCache.m {
			delete(vcsdTopKCache.m, ok)
			break
		}
	}
	vcsdTopKCache.m[key] = ex
	return ex
}

type vcsdTopKTieCtx struct {
	cols       [vcsdTopKMaxTieKeys]*vcsdCachedCol
	dirs       [vcsdTopKMaxTieKeys]Direction
	nKeys      int
	tieBreakFn func(int32, int32) int
	execs      map[vcsdTopKKey]*exprjit.DynamicTopKExecutor
	winNull    []bool
}

func (tc *vcsdTopKTieCtx) compareTie(rowA, rowB int32) int {
	ra, rb := int(rowA), int(rowB)
	for i := range tc.nKeys {
		c := tc.cols[i]
		dir := tc.dirs[i]
		var aNull, bNull bool
		if c.hasNulls {
			aNull = (c.nulls[ra>>6] & (uint64(1) << uint(ra&63))) != 0
			bNull = (c.nulls[rb>>6] & (uint64(1) << uint(rb&63))) != 0
		}
		if aNull || bNull {
			if aNull && bNull {
				continue
			}
			return compareOrderedNulls(aNull, bNull, dir)
		}
		var d int
		switch c.colType {
		case columnbatch.TypeInt64, columnbatch.TypeDecimal, columnbatch.TypeBool:
			d = cmp.Compare(c.vals[ra], c.vals[rb])
		case columnbatch.TypeFloat64:
			d = cmpFloat64PG(c.f64[ra], c.f64[rb])
		case columnbatch.TypeBytes:
			d = vcsdStrViewCompare(c.strViews[ra], c.strViews[rb], c.strArena)
		}
		if d != 0 {
			return applyOrderDir(d, dir)
		}
	}
	return 0
}

func (tc *vcsdTopKTieCtx) ensureExec(k int, minMode, nullsFirst bool) *exprjit.DynamicTopKExecutor {
	key := vcsdTopKKey{k: k, minMode: minMode, nullsFirst: nullsFirst}
	if ex := tc.execs[key]; ex != nil {
		return ex
	}
	ex, err := exprjit.NewDynamicTopKExecutor(exprjit.DynamicTopKConfig{
		K: k, MinMode: minMode, NullsFirst: nullsFirst, TieBreak: tc.tieBreakFn,
		Cache: getVCSDInstantJIT().Cache(),
	})
	if err != nil {
		return nil
	}
	if tc.execs == nil {
		tc.execs = make(map[vcsdTopKKey]*exprjit.DynamicTopKExecutor, 4)
	}
	if len(tc.execs) >= 16 {
		for old := range tc.execs {
			delete(tc.execs, old)
			break
		}
	}
	tc.execs[key] = ex
	return ex
}

var vcsdTopKTiePool scratchlease.Pool[vcsdTopKTieCtx]

func sortVCSDTopKWinnersFull[T cmp.Ordered](idxs []int32, scores []T, nulls []bool, desc, nullsFirst bool, tieBreak func(int32, int32) int) {
	better := func(ai int32, as T, an bool, bi int32, bs T, bn bool) bool {
		if an || bn {
			if an != bn {
				return an == nullsFirst
			}
		} else if as != bs {
			if desc {
				return as > bs
			}
			return as < bs
		}
		if tieBreak != nil {
			if c := tieBreak(ai, bi); c != 0 {
				return c < 0
			}
		}
		return ai < bi
	}
	for i := 1; i < len(idxs); i++ {
		iv, sv, nv, j := idxs[i], scores[i], nulls[i], i-1
		for j >= 0 && better(iv, sv, nv, idxs[j], scores[j], nulls[j]) {
			idxs[j+1], scores[j+1], nulls[j+1] = idxs[j], scores[j], nulls[j]
			j--
		}
		idxs[j+1], scores[j+1], nulls[j+1] = iv, sv, nv
	}
}

func sortTopKWinners[T cmp.Ordered](idxs []int32, scores []T, desc bool) {
	for i := 1; i < len(idxs); i++ {
		iv, sv, j := idxs[i], scores[i], i-1
		for j >= 0 && ((desc && sv > scores[j]) || (!desc && sv < scores[j]) || (sv == scores[j] && iv < idxs[j])) {
			idxs[j+1], scores[j+1] = idxs[j], scores[j]
			j--
		}
		idxs[j+1], scores[j+1] = iv, sv
	}
}

func appendStrView16Bytes(r *Result, v exprjit.StringView16, arena []byte) ([]byte, bool) {
	if v.Len <= exprjit.StringView16MaxInline {
		var buf [exprjit.StringView16MaxInline]byte
		binary.BigEndian.PutUint32(buf[0:4], v.Prefix)
		binary.BigEndian.PutUint64(buf[4:12], v.Tail)
		return r.fileData.appendBytes(buf[:v.Len]), true
	}
	arenaLen := uint64(len(arena))
	if v.Tail > arenaLen || uint64(v.Len) > arenaLen-v.Tail {
		return nil, false
	}
	return r.fileData.appendBytes(arena[v.Tail : v.Tail+uint64(v.Len)]), true
}

func validateVCSDProjectedCols(p *plan, sc *fileColumnarScratch, cols []*vcsdCachedCol) bool {
	for _, pc := range p.columns {
		if pc.value < 0 || pc.value >= len(sc.valToBatch) {
			return false
		}
		slot := sc.valToBatch[pc.value]
		if slot < 0 {
			continue
		}
		if slot >= len(cols) {
			return false
		}
		switch cols[slot].colType {
		case columnbatch.TypeInt64, columnbatch.TypeFloat64, columnbatch.TypeBytes, columnbatch.TypeDecimal, columnbatch.TypeBool:
		default:
			return false
		}
	}
	return true
}

func gatherVCSDProjectedCellsAt[I ~int32 | ~uint32](p *plan, r *Result, sc *fileColumnarScratch, cols []*vcsdCachedCol, idxs []I) bool {
	nOut := len(idxs)
	for ci, pc := range p.columns {
		slot := sc.valToBatch[pc.value]
		cells := r.Columns[ci].Cells
		if slot < 0 {
			for rowOut := range nOut {
				cells[rowOut] = nullCell()
			}
			continue
		}
		c := cols[slot]
		for rowOut, wi := range idxs {
			ri := int(wi)
			if c.hasNulls && (c.nulls[ri>>6]&(1<<uint(ri&63))) != 0 {
				cells[rowOut] = nullCell()
				continue
			}
			switch c.colType {
			case columnbatch.TypeInt64:
				cells[rowOut] = Cell{kind: TypeNumber, flag: cellInteger, word: uint64(c.vals[ri])}
			case columnbatch.TypeBool:
				cells[rowOut] = columnarBoolCell(c.vals[ri] != 0)
			case columnbatch.TypeDecimal:
				cells[rowOut] = columnarDecimalCell(c.vals[ri], c.scale, r)
			case columnbatch.TypeFloat64:
				cells[rowOut] = Cell{kind: TypeNumber, word: math.Float64bits(c.f64[ri])}
			case columnbatch.TypeBytes:
				copied, okB := appendStrView16Bytes(r, c.strViews[ri], c.strArena)
				if !okB {
					return false
				}
				cells[rowOut] = Cell{kind: TypeString, text: byteview.String(copied)}
			default:
				return false
			}
		}
	}
	return true
}

func gatherVCSDProjectedCells(p *plan, r *Result, sc *fileColumnarScratch, cols []*vcsdCachedCol, idxs []uint32) bool {
	return gatherVCSDProjectedCellsAt(p, r, sc, cols, idxs)
}

func (p *plan) tryRunFileColumnarProjectionJIT(
	e *Exec, snapshot *durable.Snapshot, projCols []int, sc *fileColumnarScratch, stats ExecStats, limit int,
) (bool, error) {
	if p.where == nil || len(projCols) == 0 || len(projCols) > 16 ||
		snapshot.Len() < 1024 || snapshot.Len() > vcsdCacheMaxRows {
		return false, nil
	}
	for _, pc := range p.columns {
		if pc.value < 0 || pc.value >= len(sc.valToBatch) {
			return false, nil
		}
	}
	rowCount := int(snapshot.Len())
	matched, ok := evalVCSDCachedWhereIndicesLimited(p, snapshot, projCols, sc, rowCount, limit)
	if !ok {
		return false, nil
	}
	outRows := matched
	if limit >= 0 && outRows > limit {
		outRows = limit
	}
	if outRows == 0 {
		if err := e.Result.prepare(p, 0); err != nil {
			return true, err
		}
		stats.ProjectedRows = 0
		e.finishFileColumnarStats(stats, 1, len(projCols), uint64(rowCount), 1, rowCount)
		return true, nil
	}
	var cols [16]*vcsdCachedCol
	batches, peakRows, hit := lookupVCSDCachedColsN(snapshot, projCols, cols[:len(projCols)])
	if !hit {
		return false, nil
	}
	defer releaseVCSDCols(cols[:len(projCols)])
	if !validateVCSDProjectedCols(p, sc, cols[:len(projCols)]) {
		return false, nil
	}
	r := &e.Result
	if err := r.prepare(p, outRows); err != nil {
		return true, err
	}
	if !gatherVCSDProjectedCells(p, r, sc, cols[:len(projCols)], sc.strSelIdx[:outRows]) {
		r.RowCount = 0
		for ci := range r.Columns {
			r.Columns[ci].Cells = r.Columns[ci].Cells[:0]
		}
		return false, nil
	}
	r.RowCount = outRows
	stats.ProjectedRows = uint64(outRows)
	e.finishFileColumnarStats(stats, 1, len(projCols), uint64(rowCount), batches, peakRows)
	return true, nil
}

func topKRowWorse[T cmp.Ordered](si T, ii int32, sj T, ij int32, minMode bool) bool {
	if minMode {
		return si > sj || (si == sj && ii > ij)
	}
	return si < sj || (si == sj && ii > ij)
}

func evalTopKOverIndices[T cmp.Ordered](vals []T, sel []uint32, k int, minMode bool, outIdx []int32, outScore []T) int {
	n := 0
	for _, r := range sel {
		ri := int32(r)
		v := vals[r]
		if n < k {
			outIdx[n], outScore[n] = ri, v
			pos := n
			n++
			for pos > 0 {
				parent := (pos - 1) >> 1
				if !topKRowWorse(outScore[pos], outIdx[pos], outScore[parent], outIdx[parent], minMode) {
					break
				}
				outIdx[pos], outIdx[parent] = outIdx[parent], outIdx[pos]
				outScore[pos], outScore[parent] = outScore[parent], outScore[pos]
				pos = parent
			}
			continue
		}
		if !topKRowWorse(outScore[0], outIdx[0], v, ri, minMode) {
			continue
		}
		outIdx[0], outScore[0] = ri, v
		pos := 0
		for {
			l := (pos << 1) + 1
			if l >= k {
				break
			}
			w := l
			if rIdx := l + 1; rIdx < k && topKRowWorse(outScore[rIdx], outIdx[rIdx], outScore[l], outIdx[l], minMode) {
				w = rIdx
			}
			if !topKRowWorse(outScore[w], outIdx[w], outScore[pos], outIdx[pos], minMode) {
				break
			}
			outIdx[pos], outIdx[w] = outIdx[w], outIdx[pos]
			outScore[pos], outScore[w] = outScore[w], outScore[pos]
			pos = w
		}
	}
	sortTopKWinners(outIdx[:n], outScore[:n], !minMode)
	return n
}

func populateVCSDTopKTieCols(p *plan, sc *fileColumnarScratch, cols []*vcsdCachedCol, tc *vcsdTopKTieCtx) bool {
	nTie := len(p.order) - 1
	for i := range nTie {
		ord := p.order[i+1]
		if ord.value < 0 || ord.value >= len(sc.valToBatch) {
			return false
		}
		ts := sc.valToBatch[ord.value]
		if ts < 0 || ts >= len(cols) {
			return false
		}
		c := cols[ts]
		switch c.colType {
		case columnbatch.TypeInt64, columnbatch.TypeDecimal, columnbatch.TypeBool, columnbatch.TypeBytes:
		case columnbatch.TypeFloat64:
			if c.hasNaN {
				return false
			}
		default:
			return false
		}
		tc.cols[i] = c
		tc.dirs[i] = ord.dir
	}
	tc.nKeys = nTie
	return true
}

func sortVCSDTopKResult[T cmp.Ordered](
	oCol *vcsdCachedCol, vals []T, outIdx []int32, scores []T, winNull []bool,
	nWin int, desc, nullsFirst, hasTie bool, tb func(int32, int32) int,
) {
	if !hasTie && !oCol.hasNulls {
		sortTopKWinners(outIdx[:nWin], scores[:nWin], desc)
		return
	}
	for i, wi := range outIdx[:nWin] {
		ri := int(wi)
		isN := oCol.hasNulls && (oCol.nulls[ri>>6]&(1<<uint(ri&63))) != 0
		winNull[i] = isN
		if !isN {
			scores[i] = vals[ri]
		}
	}
	sortVCSDTopKWinnersFull(outIdx[:nWin], scores[:nWin], winNull[:nWin], desc, nullsFirst, tb)
}

func evalVCSDTopKWinners(
	b *vcsdExprBuilder, s *vcsdJITScratch, sc *fileColumnarScratch,
	oCol *vcsdCachedCol, oNode int32, nExpr, k, filtNode int,
	isF64, desc, nullsFirst, hasTie bool, tc *vcsdTopKTieCtx,
	outIdx []int32, winNull []bool,
) (int, bool) {
	if !hasTie && !oCol.hasNulls && b.usesStrView && filtNode >= 0 {
		sc.strSelIdx = growKeepCap(sc.strSelIdx, s.in.RowCount)
		s.in.OutIndices = sc.strSelIdx[:s.in.RowCount]
		fProg := exprjit.Program{Nodes: b.nodes, NumCols: nExpr, FilterNode: filtNode, ValueNode: -1, GroupCol: -1, Sink: exprjit.SinkFilterIndices, FloatMode: exprjit.FloatStrict}
		s.res = exprjit.EvalResult{}
		if err := getVCSDInstantJIT().Eval(&fProg, &s.in, &s.res); err != nil {
			return 0, false
		}
		sel := sc.strSelIdx[:s.res.Count]
		if isF64 {
			sc.topKF64 = growKeepCap(sc.topKF64, k)
			return evalTopKOverIndices(oCol.f64, sel, k, !desc, outIdx, sc.topKF64[:k]), true
		}
		sc.topKI64 = growKeepCap(sc.topKI64, k)
		return evalTopKOverIndices(oCol.vals, sel, k, !desc, outIdx, sc.topKI64[:k]), true
	}
	execNullsFirst := oCol.hasNulls && nullsFirst
	var ex *exprjit.DynamicTopKExecutor
	var tb func(int32, int32) int
	if hasTie {
		ex = tc.ensureExec(k, !desc, execNullsFirst)
		tb = tc.tieBreakFn
	} else {
		ex = getVCSDTopKExecutor(k, !desc, execNullsFirst)
	}
	if ex == nil {
		return 0, false
	}
	sink := exprjit.SinkTopKI64
	if isF64 {
		sink = exprjit.SinkTopKF64
	}
	scoreProg := exprjit.Program{Nodes: b.nodes, NumCols: nExpr, FilterNode: filtNode, ValueNode: int(oNode), GroupCol: -1, Sink: sink, FloatMode: exprjit.FloatStrict}
	if isF64 {
		sc.topKF64 = growKeepCap(sc.topKF64, k)
		nWin, _, err := ex.EvalTopKF64(&scoreProg, &s.in, outIdx, sc.topKF64[:k])
		if err != nil {
			return 0, false
		}
		sortVCSDTopKResult(oCol, oCol.f64, outIdx, sc.topKF64, winNull, nWin, desc, nullsFirst, hasTie, tb)
		return nWin, true
	}
	sc.topKI64 = growKeepCap(sc.topKI64, k)
	nWin, _, err := ex.EvalTopKI64(&scoreProg, &s.in, outIdx, sc.topKI64[:k])
	if err != nil {
		return 0, false
	}
	sortVCSDTopKResult(oCol, oCol.vals, outIdx, sc.topKI64, winNull, nWin, desc, nullsFirst, hasTie, tb)
	return nWin, true
}

func bindVCSDTopKCols(
	p *plan, sc *fileColumnarScratch, cols []*vcsdCachedCol, oSlot int, s *vcsdJITScratch,
) (int, bool) {
	nExpr := 0
	if p.where != nil && !collectVCSDWhereSlots(p.where, sc.valToBatch, s.slots[:], &nExpr) {
		return 0, false
	}
	if slices.Index(s.slots[:nExpr], oSlot) < 0 {
		if nExpr >= len(s.slots) {
			return 0, false
		}
		s.slots[nExpr] = oSlot
		nExpr++
	}
	var exprCols [exprjit.MaxCols]*vcsdCachedCol
	for i := range nExpr {
		sl := s.slots[i]
		if sl < 0 || sl >= len(cols) {
			return 0, false
		}
		exprCols[i] = cols[sl]
	}
	if !bindVCSDCachedCols(s, exprCols[:nExpr]) {
		return 0, false
	}
	return nExpr, true
}

func (p *plan) tryRunFileColumnarTopNJIT(
	e *Exec, snapshot *durable.Snapshot, projCols []int, sc *fileColumnarScratch, stats ExecStats,
) (bool, error) {
	k := p.limit
	if len(p.order) == 0 || len(p.order) > 1+vcsdTopKMaxTieKeys || k < 1 || k > 1024 ||
		snapshot.Len() < 1024 || snapshot.Len() > vcsdCacheMaxRows || len(projCols) == 0 || len(projCols) > 16 {
		return false, nil
	}
	if p.order[0].value < 0 || p.order[0].value >= len(sc.valToBatch) {
		return false, nil
	}
	oSlot := sc.valToBatch[p.order[0].value]
	if oSlot < 0 || oSlot >= len(projCols) {
		return false, nil
	}
	var cols [16]*vcsdCachedCol
	batches, peakRows, hit := lookupVCSDCachedColsN(snapshot, projCols, cols[:len(projCols)])
	if !hit {
		return false, nil
	}
	defer releaseVCSDCols(cols[:len(projCols)])
	if !validateVCSDProjectedCols(p, sc, cols[:len(projCols)]) {
		return false, nil
	}
	oCol := cols[oSlot]
	if (oCol.colType != columnbatch.TypeInt64 && oCol.colType != columnbatch.TypeDecimal &&
		oCol.colType != columnbatch.TypeBool && oCol.colType != columnbatch.TypeFloat64) ||
		(oCol.colType == columnbatch.TypeFloat64 && oCol.hasNaN) {
		return false, nil
	}
	hasTie := len(p.order) > 1
	var tc *vcsdTopKTieCtx
	var stackNull [1024]bool
	winNull := stackNull[:k]
	if hasTie {
		tc = vcsdTopKTiePool.Get()
		if tc == nil {
			tc = &vcsdTopKTieCtx{}
			tc.tieBreakFn = tc.compareTie
		}
		defer func() {
			clear(tc.cols[:tc.nKeys])
			tc.nKeys = 0
			if cap(tc.winNull) > 4096 {
				tc.winNull = nil
			}
			vcsdTopKTiePool.Put(tc)
		}()
		if !populateVCSDTopKTieCols(p, sc, cols[:len(projCols)], tc) {
			return false, nil
		}
		if cap(tc.winNull) < k {
			tc.winNull = make([]bool, k)
		}
		winNull = tc.winNull[:k]
	}
	s := vcsdJITPool.Get()
	defer vcsdJITPool.Put(s)
	nExpr, ok := bindVCSDTopKCols(p, sc, cols[:len(projCols)], oSlot, s)
	if !ok {
		return false, nil
	}
	s.in.RowCount = vcsdColRowCount(oCol, oCol.colType)
	b := newVCSDExprBuilder(sc.valToBatch, s.slots[:nExpr], s.types[:nExpr], nExpr, s.nodesBuf[:], &s.in)
	b.setStrViewSlots(s.strColSlot[:nExpr])
	b.setScales(s.scales[:nExpr])
	filtNode := -1
	if p.where != nil {
		fn, ok := b.lower(p.where)
		if !ok {
			return false, nil
		}
		filtNode = int(fn)
	}
	oNode, _, ok := b.colRef(p.order[0].value)
	if !ok {
		return false, nil
	}
	sc.topKIdx = growKeepCap(sc.topKIdx, k)
	outIdx := sc.topKIdx[:k]
	nWin, ok := evalVCSDTopKWinners(&b, s, sc, oCol, oNode, nExpr, k, filtNode,
		oCol.colType == columnbatch.TypeFloat64, p.order[0].dir.descending(), p.order[0].dir.nullsFirst(),
		hasTie, tc, outIdx, winNull)
	if !ok {
		return false, nil
	}
	r := &e.Result
	if err := r.prepare(p, nWin); err != nil {
		return true, err
	}
	if !gatherVCSDProjectedCellsAt(p, r, sc, cols[:len(projCols)], outIdx[:nWin]) {
		r.RowCount = 0
		for cj := range r.Columns {
			r.Columns[cj].Cells = r.Columns[cj].Cells[:0]
		}
		return false, nil
	}
	r.RowCount = nWin
	stats.ProjectedRows = uint64(nWin)
	e.finishFileColumnarStats(stats, 1, len(projCols), uint64(s.in.RowCount), batches, peakRows)
	return true, nil
}
