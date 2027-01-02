package driver

import (
	"bytes"
	"context"
	"slices"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	exprjit "github.com/thesyncim/vibeexpr"
	"github.com/thesyncim/vibemem/memlife"
)

const memoryTopKMaxTieKeys = 15

type memoryTopKKeySpec struct {
	slot       int
	isTextPK   bool
	isDict     bool
	desc       bool
	nullsFirst bool
}

type memoryTopKExecKey struct {
	k          int
	minMode    bool
	nullsFirst bool
	hasTie     bool
}

type memoryTopKScratch struct {
	d          *memoryColumns
	first      int64
	keys       [memoryTopKMaxTieKeys]memoryTopKKeySpec
	nKeys      int
	tieBreakFn func(int32, int32) int
	execs      map[memoryTopKExecKey]*exprjit.DynamicTopKExecutor
	f64Buf     []float64
	nullBuf    []bool
}

func (ks *memoryTopKScratch) compareTie(rowA, rowB int32) int {
	d, first := ks.d, ks.first
	ra, rb := int(rowA), int(rowB)
	var bufA, bufB [maxPageKeyBytes]byte
	for i := range ks.nKeys {
		tk := &ks.keys[i]
		var c int
		if tk.isTextPK {
			ka := d.keys.appendKey(bufA[:0], ra)
			kb := d.keys.appendKey(bufB[:0], rb)
			c = bytes.Compare(ka, kb)
		} else if tk.isDict {
			f := &d.fields[tk.slot]
			ca, cb := f.code(ra), f.code(rb)
			if ca != cb {
				sa, _ := f.text.values[ca].Text()
				sb, _ := f.text.values[cb].Text()
				if sa < sb {
					c = -1
				} else if sa > sb {
					c = 1
				}
			}
		} else {
			va := d.integer(tk.slot, ra, first)
			vb := d.integer(tk.slot, rb, first)
			if va < vb {
				c = -1
			} else if va > vb {
				c = 1
			}
		}
		if c != 0 {
			if tk.desc {
				return -c
			}
			return c
		}
	}
	return 0
}

func (ks *memoryTopKScratch) ensureExec(k int, desc, nullsFirst, hasTie bool, cache *exprjit.CodeCache) (*exprjit.DynamicTopKExecutor, error) {
	key := memoryTopKExecKey{k: k, minMode: !desc, nullsFirst: nullsFirst, hasTie: hasTie}
	if ex := ks.execs[key]; ex != nil {
		return ex, nil
	}
	var tb func(int32, int32) int
	if hasTie {
		tb = ks.tieBreakFn
	}
	ex, err := exprjit.NewDynamicTopKExecutor(exprjit.DynamicTopKConfig{
		K:          k,
		MinMode:    !desc,
		NullsFirst: nullsFirst,
		TieBreak:   tb,
		Cache:      cache,
	})
	if err != nil {
		return nil, err
	}
	if ks.execs == nil {
		ks.execs = make(map[memoryTopKExecKey]*exprjit.DynamicTopKExecutor, 4)
	}
	if len(ks.execs) >= 16 {
		for old := range ks.execs {
			delete(ks.execs, old)
			break
		}
	}
	ks.execs[key] = ex
	return ex, nil
}

var memoryTopKScratchPool = memlife.NewPool(
	func() *memoryTopKScratch {
		ks := &memoryTopKScratch{}
		ks.tieBreakFn = ks.compareTie
		return ks
	},
	func(ks *memoryTopKScratch) bool {
		ks.d = nil
		ks.nKeys = 0
		return true
	},
)

func resolveMemoryTopKTerm(sel *sqlast.SelectStmt, ord *sqlast.OrderTerm) (path *sqlast.PathExpr, scalar *sqlast.ScalarExpr, ok bool) {
	if ord.Output > 0 {
		if ord.Output > len(sel.Columns) {
			return nil, nil, false
		}
		rc := &sel.Columns[ord.Output-1]
		if rc.Agg != sqlast.AggNone || rc.Window != nil {
			return nil, nil, false
		}
		return rc.Path, rc.Scalar, rc.Path != nil || rc.Scalar != nil
	}
	return ord.Path, ord.Scalar, ord.Path != nil || ord.Scalar != nil
}

func resolveMemoryNullProjMask(cols []sqlast.ResultColumn, slots, evalBuf []int) (nullMask uint32, evalSlots []int, hasEvalComputed bool, ok bool) {
	if len(slots) > 32 {
		return 0, slots, false, false
	}
	for i, s := range slots {
		if s >= 0 {
			continue
		}
		if cols[i].Scalar != nil && cols[i].Scalar.Kind == sqlast.ScalarNull {
			nullMask |= uint32(1) << uint(i)
		} else {
			hasEvalComputed = true
		}
	}
	if nullMask == 0 {
		return 0, slots, hasEvalComputed, true
	}
	if len(slots) <= len(evalBuf) {
		evalSlots = evalBuf[:len(slots)]
		copy(evalSlots, slots)
	} else {
		evalSlots = slices.Clone(slots)
	}
	for i := range evalSlots {
		if nullMask&(uint32(1)<<uint(i)) != 0 {
			evalSlots[i] = 0
		}
	}
	return nullMask, evalSlots, hasEvalComputed, true
}

func evalMemoryTopK(
	tbl *tempTable, d *memoryColumns, where *sqlast.Expr, args []any,
	orderSlot int, ordScalar *sqlast.ScalarExpr, desc, nullsFirst bool,
	nKeep int, exec *MemoryFastExecutor, ks *memoryTopKScratch,
) (matched []uint32, empty, ok bool) {
	hasTie := ks != nil && ks.nKeys > 0
	isScalarOrder := ordScalar != nil
	b := d.newExprBuilder(args, tbl.rows.first, tbl.rows.count, exec)
	filtNode := int32(-1)
	if where != nil {
		var okW bool
		filtNode, okW = b.lowerPred(where)
		if !okW {
			exec.optNodes = b.nodes[:0]
			return nil, false, false
		}
		exec.optNodes = b.nodes
		if matchAll, isConst := constBoolFilterResult(exec, b.numCols, int(filtNode)); isConst {
			if !matchAll {
				return nil, true, true
			}
			filtNode = -1
			if !hasTie && !isScalarOrder && !nullsFirst {
				var err error
				matched, ok, err = exec.EvalTopKIndicesInto(tbl, orderSlot, desc, nKeep, nil, false)
				return matched, len(matched) == 0, ok && err == nil
			}
		}
	}
	// Fast path for single-key unfiltered non-null bare integer column.
	if filtNode < 0 && !hasTie && !isScalarOrder {
		var err error
		matched, ok, err = exec.EvalTopKIndicesInto(tbl, orderSlot, desc, nKeep, nil, false)
		return matched, len(matched) == 0, ok && err == nil
	}
	// Keep compressed zero-decomp SinkFilterIndices + topKSelectI64Sel when eligible.
	orderInWhere := false
	for i := range b.numCols {
		if b.colMap[i] == orderSlot {
			orderInWhere = true
			break
		}
	}
	if filtNode >= 0 && !hasTie && !isScalarOrder && !b.usesStrKeys && !orderInWhere && !b.usesFloat {
		return evalMemoryTopKFilteredI64(tbl, d, &b, filtNode, orderSlot, desc, nKeep, exec)
	}
	return evalMemoryTopKDynamic(tbl, &b, filtNode, orderSlot, ordScalar, desc, nullsFirst, nKeep, hasTie, exec, ks)
}

func evalMemoryTopKFilteredI64(
	tbl *tempTable, d *memoryColumns, b *memoryExprBuilder, filtNode int32,
	orderSlot int, desc bool, nKeep int, exec *MemoryFastExecutor,
) (matched []uint32, empty, ok bool) {
	numCols := b.numCols
	if numCols == 0 {
		if numCols, ok = d.ensureAggDummyCol(exec, 0); !ok {
			return nil, false, false
		}
	}
	exec.wireProg = exprjit.Program{Nodes: exec.optNodes, NumCols: numCols, FilterNode: int(filtNode), ValueNode: -1, Sink: exprjit.SinkFilterIndices, FloatMode: exprjit.FloatStrict}
	var nulls [exprjit.MaxCols][]uint64
	filterIdxs, cnt, err := exec.evalFilterIndicesWithArgs(tbl, exec.wireCols[:numCols], nulls, &exec.wireProg, &exec.wireParams, &exec.wireBitsets, &exec.wireBitsetBits, b.nBitsets)
	if err != nil {
		return nil, false, false
	}
	if cnt == 0 {
		return nil, true, true
	}
	k := min(nKeep, int(cnt))
	exec.topKIdx = growSlice(exec.topKIdx, k)
	exec.topKScores = growSlice(exec.topKScores, k)
	exec.topKOut = growSlice(exec.topKOut, k)
	scores, okD := tbl.rows.decodeInt64ColumnInto(orderSlot, exec.topKKeys)
	if !okD {
		return nil, false, false
	}
	exec.topKKeys = scores
	matched = topKSelectI64Sel(filterIdxs[:cnt], scores[:tbl.rows.count], k, desc, exec.topKIdx[:k], exec.topKScores[:k], exec.topKOut[:k])
	return matched, len(matched) == 0, true
}

func evalMemoryTopKDynamic(
	tbl *tempTable, b *memoryExprBuilder, filtNode int32,
	orderSlot int, ordScalar *sqlast.ScalarExpr, desc, nullsFirst bool,
	nKeep int, hasTie bool, exec *MemoryFastExecutor, ks *memoryTopKScratch,
) (matched []uint32, empty, ok bool) {
	var ordNode int32
	isFloat := false
	if ordScalar != nil {
		if !memoryScalarGuaranteedNonNull(ordScalar) {
			exec.optNodes = b.nodes[:0]
			return nil, false, false
		}
		ev, okO := b.lowerScalarVal(ordScalar, false)
		if !okO || b.nParams >= exprjit.MaxParams || len(b.nodes) > exprjit.MaxOps-3 {
			exec.optNodes = b.nodes[:0]
			return nil, false, false
		}
		ordNode, isFloat = ev.node, ev.isFloat
	} else {
		var okO bool
		ordNode, okO = b.colNode(orderSlot, false)
		if !okO || b.nParams >= exprjit.MaxParams || len(b.nodes) > exprjit.MaxOps-3 {
			exec.optNodes = b.nodes[:0]
			return nil, false, false
		}
	}
	exec.optNodes = b.nodes
	sink := exprjit.SinkTopKI64
	if isFloat {
		sink = exprjit.SinkTopKF64
	}
	prog := exprjit.Program{
		Nodes: exec.optNodes, NumCols: b.numCols,
		FilterNode: int(filtNode), ValueNode: int(ordNode), GroupCol: -1,
		Sink: sink, FloatMode: exprjit.FloatStrict,
	}
	var tk *exprjit.DynamicTopKExecutor
	var err error
	if hasTie || nullsFirst {
		tk, err = ks.ensureExec(nKeep, desc, nullsFirst, hasTie, exec.ensureJIT().Cache())
	} else {
		tk, err = exec.ensureTopK(nKeep, desc)
	}
	if err != nil {
		return nil, false, false
	}
	in := durableWhereInputPool.Get()
	defer durableWhereInputPool.Put(in)
	if !b.fillEvalInput(tbl, exec, in) {
		return nil, false, false
	}
	if b.usesStrKeys {
		ms := memoryF64ScratchPool.Get()
		defer memoryF64ScratchPool.Put(ms)
		if !b.populateStrKeys(ms, in) {
			return nil, false, false
		}
	}
	var tb func(int32, int32) int
	if hasTie {
		tb = ks.tieBreakFn
	}
	exec.topKIdx = growSlice(exec.topKIdx, nKeep)
	var cnt int
	if isFloat {
		ks.f64Buf = growSlice(ks.f64Buf, nKeep)
		if cnt, _, err = tk.EvalTopKF64(&prog, in, exec.topKIdx[:nKeep], ks.f64Buf[:nKeep]); err != nil {
			return nil, false, false
		}
		if cnt == 0 {
			return nil, true, true
		}
		if hasTie {
			ks.nullBuf = growSlice(ks.nullBuf, cnt)
			clear(ks.nullBuf[:cnt])
			sortTopKF64Full(exec.topKIdx[:cnt], ks.f64Buf[:cnt], ks.nullBuf[:cnt], desc, nullsFirst, tb)
			exec.topKOut = copyTopKIndices(exec.topKIdx[:cnt], 0, exec.topKOut)
		} else {
			exec.topKOut = finishTopKF64(exec.topKIdx[:cnt], ks.f64Buf[:cnt], 0, desc, exec.topKOut)
		}
		return exec.topKOut, false, true
	}
	exec.topKScores = growSlice(exec.topKScores, nKeep)
	if cnt, _, err = tk.EvalTopKI64(&prog, in, exec.topKIdx[:nKeep], exec.topKScores[:nKeep]); err != nil {
		return nil, false, false
	}
	if cnt == 0 {
		return nil, true, true
	}
	if hasTie {
		ks.nullBuf = growSlice(ks.nullBuf, cnt)
		clear(ks.nullBuf[:cnt])
		sortTopKI64Full(exec.topKIdx[:cnt], exec.topKScores[:cnt], ks.nullBuf[:cnt], desc, nullsFirst, tb)
		exec.topKOut = copyTopKIndices(exec.topKIdx[:cnt], 0, exec.topKOut)
	} else {
		exec.topKOut = finishTopKI64(exec.topKIdx[:cnt], exec.topKScores[:cnt], 0, desc, exec.topKOut)
	}
	return exec.topKOut, false, true
}

func (p *Prepared) writeMemoryDirectTopK(ctx context.Context, dst []byte, baseLen int, tbl *tempTable, d *memoryColumns, sel *sqlast.SelectStmt, colOIDs []int32, formats []int16, args []any, anyFallible bool, limit, offset int, exec *MemoryFastExecutor, flush func([]byte) error) ([]byte, int64, bool, error) {
	if err := contextCheckpoint(ctx); err != nil {
		return dst[:baseLen], 0, true, p.fail(err)
	}
	ord0 := &sel.OrderBy[0]
	ordPath, ordScalar, okTerm := resolveMemoryTopKTerm(sel, ord0)
	if !okTerm {
		return dst[:baseLen], 0, false, nil
	}
	orderSlot := -1
	if ordScalar == nil {
		orderSlot = d.colSlot(ordPath)
		if !d.isIntCol(orderSlot) {
			return dst[:baseLen], 0, false, nil
		}
	}
	var slotsBuf, evalBuf [16]int
	slots, ok := d.resolveDirectProjSlots(sel.Columns, slotsBuf[:])
	if !ok {
		return dst[:baseLen], 0, false, nil
	}
	nullMask, evalSlots, hasEvalComputed, okM := resolveMemoryNullProjMask(sel.Columns, slots, evalBuf[:])
	if !okM {
		return dst[:baseLen], 0, false, nil
	}
	if tbl.rows.count == 0 || offset >= tbl.rows.count {
		return dst, 0, true, nil
	}
	var ks *memoryTopKScratch
	needKS := len(sel.OrderBy) > 1 || ordScalar != nil || ord0.Nulls != 0 || ord0.Desc
	if needKS {
		ks = memoryTopKScratchPool.Get()
		defer memoryTopKScratchPool.Put(ks)
		ks.d, ks.first = d, tbl.rows.first
		ks.nKeys = 0
		for i := 1; i < len(sel.OrderBy); i++ {
			ti := &sel.OrderBy[i]
			tPath, tScalar, okT := resolveMemoryTopKTerm(sel, ti)
			if !okT || tScalar != nil || tPath == nil {
				return dst[:baseLen], 0, false, nil
			}
			ts := d.colSlot(tPath)
			if ts < 0 || ts >= len(d.fields) {
				return dst[:baseLen], 0, false, nil
			}
			isTextPK := ts == d.primary && d.keys != nil
			isDict := !isTextPK && d.fields[ts].text != nil
			ks.keys[ks.nKeys] = memoryTopKKeySpec{
				slot:       ts,
				isTextPK:   isTextPK,
				isDict:     isDict,
				desc:       ti.Desc,
				nullsFirst: durableNullsFirst(ti.Desc, ti.Nulls),
			}
			ks.nKeys++
		}
	}
	nKeep := min(limit+offset, tbl.rows.count)
	// memoryColumns is strictly non-null and ordScalar is checked non-null, so
	// passing nullsFirst=false keeps DynamicTopKExecutor's native cutoff filter active.
	matched, empty, okE := evalMemoryTopK(tbl, d, sel.Where, args, orderSlot, ordScalar, ord0.Desc, false, nKeep, exec, ks)
	if !okE {
		return dst[:baseLen], 0, false, nil
	}
	if empty || offset >= len(matched) {
		return dst, 0, true, nil
	}
	matched = matched[offset:]
	var ms *memoryF64Scratch
	if hasEvalComputed && len(matched) > 0 {
		var okP bool
		if ms, okP = d.evalMemoryDirectProjections(tbl, sel.Columns, evalSlots, colOIDs, args, exec); !okP {
			return dst[:baseLen], 0, false, nil
		}
		if ms != nil {
			defer memoryF64ScratchPool.Put(ms)
		}
	}
	return p.writeMemoryDirectRows(dst, baseLen, tbl, d, slots, nullMask, colOIDs, formats, anyFallible, matched, len(matched), exec, ms, flush)
}
