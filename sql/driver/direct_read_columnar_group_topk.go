package driver

import (
	"context"
	"math"
	"slices"

	"github.com/thesyncim/vibecodec/columnbatch"
	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/query"
	exprjit "github.com/thesyncim/vibeexpr"
	"github.com/thesyncim/vibekit/pgv3enc"
	"github.com/thesyncim/vibemem/memlife"
)

const (
	durableTopKMaxKeep    = 1024
	durableDenseMaxGroups = 4096
	durableHashInitCap    = 1024
	durableHashMaxCap     = 1 << 18
)

type durableTopKPlan struct {
	s         *stmt
	orderPos  int
	desc      bool
	isFloat   bool
	hasFilter bool
	prog      exprjit.Program
	colRanges [exprjit.MaxCols]exprjit.ColRange
	cols      []int
	floatCols []int
	params    []durableParamBind
	decs      []durableDecimalBind
	strCols   []int
	strTgts   []durableStrTargetBind
	bounds    []durableBoundNode
	maxPrec   bool
	usesFloat bool
	tkExec    *exprjit.DynamicTopKExecutor
	tkCap     int
	idxBuf    []int32
	outI64    []int64
	outF64    []float64
	rowBuf    []uint32
}

type durableGroupOutCol struct {
	isKey     bool
	keyIdx    int
	aggIdx    int
	agg       sqlast.AggKind
	isFloat   bool
	isDecimal bool
	colPos    int // physical col index during build, remapped to cc.cols index after sort
}

type durableGroupOrderTerm struct {
	outCol int
	desc   bool
}

type durableGroupByPlan struct {
	s           *stmt
	is2Col      bool
	grpCols     [2]int
	grpTyps     [2]columnbatch.ColType
	cols        []int
	floatCols   []int
	params      []durableParamBind
	decs        []durableDecimalBind
	strCols     []int
	strTgts     []durableStrTargetBind
	bounds      []durableBoundNode
	aggBounds   []int
	aggSpecs    []durableMultiAggCol
	maxPrec     bool
	jitAggs     []exprjit.AggSpec
	nodes       []exprjit.Node
	numExprCols int
	filtNode    int
	grpExprCol0 int
	grpExprCol1 int
	presenceAgg int
	outCols     []durableGroupOutCol
	orderBy     []durableGroupOrderTerm
	hashProg    durableExprProg
	denseProg   durableExprProg
	denseMaxGrp int
}

type durableGroupScratch struct {
	keys      []int64
	keys2     []int64
	counts    []uint64
	touched   []uint32
	aggVals   [exprjit.MaxAggs][]int64
	aggCounts [exprjit.MaxAggs][]uint64
	order     []uint32
	dirtyCap  int
	dirtyAggs int
}

func (s *durableGroupScratch) ensureHash(capN int, aggs []exprjit.AggSpec, is2Col bool) {
	if len(s.keys) < capN {
		s.keys = make([]int64, capN)
	}
	if is2Col && len(s.keys2) < capN {
		s.keys2 = make([]int64, capN)
	}
	if len(s.counts) < capN {
		s.counts = make([]uint64, capN)
	}
	if len(s.touched) < capN {
		s.touched = make([]uint32, capN)
	}
	for ai, a := range aggs {
		if len(s.aggCounts[ai]) < capN {
			s.aggCounts[ai] = make([]uint64, capN)
		}
		if a.Op != exprjit.AggCount && len(s.aggVals[ai]) < capN {
			s.aggVals[ai] = make([]int64, capN)
		}
	}
}

func (s *durableGroupScratch) ensureDense(capN int, aggs []exprjit.AggSpec) {
	for ai, a := range aggs {
		if len(s.aggCounts[ai]) < capN {
			s.aggCounts[ai] = make([]uint64, capN)
		}
		if a.Op != exprjit.AggCount && len(s.aggVals[ai]) < capN {
			s.aggVals[ai] = make([]int64, capN)
		}
	}
}

func (s *durableGroupScratch) clearTouched(touched []uint32, nAggs int, is2Col bool) {
	for _, slot := range touched {
		s.keys[slot] = 0
		if is2Col {
			s.keys2[slot] = 0
		}
		s.counts[slot] = 0
	}
	for ai := range nAggs {
		cnt := s.aggCounts[ai]
		val := s.aggVals[ai]
		hasVal := len(val) > 0
		for _, slot := range touched {
			cnt[slot] = 0
			if hasVal {
				val[slot] = 0
			}
		}
	}
	s.dirtyCap = 0
	s.dirtyAggs = 0
}

func (s *durableGroupScratch) clearFull(capN, nAggs int, isHash, is2Col bool) {
	if isHash {
		clear(s.keys[:min(capN, len(s.keys))])
		if is2Col {
			clear(s.keys2[:min(capN, len(s.keys2))])
		}
		clear(s.counts[:min(capN, len(s.counts))])
	}
	for ai := range nAggs {
		if len(s.aggCounts[ai]) > 0 {
			clear(s.aggCounts[ai][:min(capN, len(s.aggCounts[ai]))])
		}
		if len(s.aggVals[ai]) > 0 {
			clear(s.aggVals[ai][:min(capN, len(s.aggVals[ai]))])
		}
	}
	s.dirtyCap = 0
	s.dirtyAggs = 0
}

var durableGroupScratchPool = memlife.NewPool(
	func() *durableGroupScratch { return &durableGroupScratch{} },
	func(s *durableGroupScratch) bool {
		if s.dirtyCap > 0 {
			s.clearFull(s.dirtyCap, s.dirtyAggs, true, len(s.keys2) > 0)
		}
		s.order = s.order[:0]
		return true
	},
)

func (sc *directColumnarScan) planTopK(s *stmt, cSchema *query.ColumnarSchema, sel *sqlast.SelectStmt, headers []string) bool {
	if len(sel.OrderBy) != 1 || sel.Limit == nil || sel.FetchWithTies() {
		return false
	}
	ord := &sel.OrderBy[0]
	if ord.Nulls != 0 || ord.Scalar != nil {
		return false
	}
	ordPath := ord.Path
	if ord.Output > 0 {
		if ord.Output > len(sel.Columns) {
			return false
		}
		rc := &sel.Columns[ord.Output-1]
		if rc.Agg != sqlast.AggNone || rc.Scalar != nil || rc.Window != nil || rc.Path == nil {
			return false
		}
		ordPath = rc.Path
	}
	ordName, ok := directColumn(ordPath)
	if !ok {
		return false
	}
	ordPhys := cSchema.IndexOf(ordName)
	if ordPhys < 0 || ordPhys >= len(cSchema.Types) {
		return false
	}
	ordTyp := cSchema.Types[ordPhys]
	if ordTyp != columnbatch.TypeInt64 && ordTyp != columnbatch.TypeFloat64 && ordTyp != columnbatch.TypeDecimal {
		return false
	}

	projPhys, scanCols, hasComputed, ok := collectScanProjCols(cSchema, sel, headers)
	if !ok {
		return false
	}
	wb := durableWhereBuilder{s: s, cSchema: cSchema, scanCols: scanCols}
	filtNode := -1
	whereUsesFloat := false
	nWhereFloats := 0
	var whereExprPhys, whereFloatPhys, whereStrPhys []int
	var whereBounds []durableBoundNode
	useDynamicFilter := true
	if sel.Where != nil {
		root, okW := wb.lower(sel.Where)
		if !okW {
			return false
		}
		filtNode = int(root)
		whereExprPhys, whereFloatPhys, whereStrPhys = wb.exprPhys, wb.floatPhys, wb.strPhys
		whereUsesFloat, nWhereFloats = wb.usesFloat, len(wb.floatPhys)
		if wb.hasArith || wb.maxI64Prec {
			whereBounds = wb.bounds
		}
		// Keep native SinkFilterIndices + topKSelect*Sel for StrView16 filters
		// (and programs near MaxOps/MaxParams): vibeexpr v0.6.2 evaluates
		// OpStrView16Cmp on the scalar spill path before score >= $cutoff,
		// measuring 1.21x-1.66x slower under DynamicTopKExecutor on orders9b.
		if len(whereStrPhys) > 0 || len(wb.nodes) > exprjit.MaxOps-3 || wb.nParam >= exprjit.MaxParams {
			useDynamicFilter = false
			var wp durableExprProg
			if !wp.init(exprjit.Program{
				Nodes: wb.nodes, NumCols: len(wb.exprPhys),
				FilterNode: filtNode, ValueNode: -1, GroupCol: -1,
				Sink: exprjit.SinkFilterIndices, FloatMode: exprjit.FloatStrict,
			}) {
				return false
			}
			sc.whereProg, sc.whereParams, sc.usesFloatWhere = wp, wb.params, whereUsesFloat
			sc.whereDecs = wb.decs
			sc.whereStrTgts = wb.strTgts
			sc.whereMaxPrec = wb.maxI64Prec
			if !slices.Contains(wb.scanCols, ordPhys) {
				wb.scanCols = append(wb.scanCols, ordPhys)
			}
		}
	}
	var prog exprjit.Program
	if !sc.whereProg.active() {
		ordNode, _, _, okO := wb.colNodeWithBound(ordPath)
		if !okO {
			return false
		}
		sink := exprjit.SinkTopKI64
		if ordTyp == columnbatch.TypeFloat64 {
			sink = exprjit.SinkTopKF64
		}
		prog = exprjit.Program{
			Nodes: wb.nodes, NumCols: len(wb.exprPhys),
			FilterNode: filtNode, ValueNode: int(ordNode), GroupCol: -1,
			Sink: sink, FloatMode: exprjit.FloatStrict,
		}
		if _, err := exprjit.VerifyIR(&prog); err != nil {
			return false
		}
	}
	scanCols = wb.scanCols
	if hasComputed {
		if scanCols, ok = sc.planProjections(s, cSchema, sel, scanCols); !ok {
			sc.whereProg.clear()
			return false
		}
	}
	slices.Sort(scanCols)
	if sc.whereProg.active() {
		sc.whereCols = remapIndices(whereExprPhys, scanCols)
		sc.whereFloatCols = remapIndices(whereFloatPhys[:nWhereFloats], scanCols)
		sc.whereStrCols = remapIndices(whereStrPhys, scanCols)
		if len(sc.whereDecs) > 0 {
			sc.whereDecs = remapDecBinds(sc.whereDecs, scanCols)
		}
		if len(whereBounds) > 0 {
			sc.whereBounds = remapBounds(whereBounds, scanCols)
		}
	}
	projPos := make([]int, len(projPhys))
	for i, phys := range projPhys {
		if phys >= 0 {
			projPos[i] = slices.Index(scanCols, phys)
		}
	}
	sc.cache.initPlan(s.conn.db, sc.tableID, cSchema, scanCols, projPos, 0, 0, false)
	if len(sc.projs) > 0 {
		sc.projOverride = make([]*directColumnarCol, len(projPhys))
		for j := range sc.projs {
			pp := &sc.projs[j]
			pp.cols = remapIndices(pp.cols, scanCols)
			pp.floatCols = remapIndices(pp.floatCols, scanCols)
			pp.bounds = remapBounds(pp.bounds, scanCols)
			sc.projOverride[pp.outColIdx] = &pp.out
		}
		sc.cache.projOverride = sc.projOverride
	}
	tp := &durableTopKPlan{
		s:         s,
		orderPos:  slices.Index(scanCols, ordPhys),
		desc:      ord.Desc,
		isFloat:   ordTyp == columnbatch.TypeFloat64,
		hasFilter: filtNode >= 0 && useDynamicFilter,
		prog:      prog,
		cols:      remapIndices(wb.exprPhys, scanCols),
		usesFloat: whereUsesFloat,
	}
	if tp.hasFilter {
		tp.floatCols = remapIndices(wb.floatPhys[:nWhereFloats], scanCols)
		tp.params = wb.params
		tp.decs = remapDecBinds(wb.decs, scanCols)
		tp.strCols = remapIndices(wb.strPhys, scanCols)
		tp.strTgts = wb.strTgts
		tp.bounds = remapBounds(whereBounds, scanCols)
		tp.maxPrec = wb.maxI64Prec
	}
	sc.topK = tp
	return true
}

func collectScanProjCols(cSchema *query.ColumnarSchema, sel *sqlast.SelectStmt, headers []string) (projPhys, scanCols []int, hasComputed, ok bool) {
	for _, c := range sel.Columns {
		if c.Window != nil || c.Agg != sqlast.AggNone {
			return nil, nil, false, false
		}
		if c.Scalar != nil {
			hasComputed = true
			projPhys = append(projPhys, -1)
			continue
		}
		if c.Path == nil {
			return nil, nil, false, false
		}
		if len(c.Path.Segments) == 0 {
			if len(sel.Columns) != 1 || len(headers) != len(cSchema.Columns) {
				return nil, nil, false, false
			}
			for i, name := range cSchema.Columns {
				if headers[i] != name || i >= len(cSchema.Types) || !isDirectColumnarTypeSupported(cSchema.Types[i]) {
					return nil, nil, false, false
				}
				projPhys, scanCols = append(projPhys, i), append(scanCols, i)
			}
			break
		}
		name, okC := directColumn(c.Path)
		idx := cSchema.IndexOf(name)
		if !okC || idx < 0 || idx >= len(cSchema.Types) || !isDirectColumnarTypeSupported(cSchema.Types[idx]) {
			return nil, nil, false, false
		}
		projPhys = append(projPhys, idx)
		if !slices.Contains(scanCols, idx) {
			scanCols = append(scanCols, idx)
		}
	}
	if len(projPhys) == 0 || len(projPhys) > dirtyJSONMaxProjCols || len(projPhys) != len(headers) {
		return nil, nil, false, false
	}
	return projPhys, scanCols, hasComputed, true
}

func (tp *durableTopKPlan) ensureExec(k int) (*exprjit.DynamicTopKExecutor, error) {
	if tp.tkExec != nil && tp.tkCap == k {
		return tp.tkExec, nil
	}
	tk, err := exprjit.NewDynamicTopKExecutor(exprjit.DynamicTopKConfig{
		K:       k,
		MinMode: !tp.desc,
		Cache:   query.SharedExprJIT().Cache(),
	})
	if err != nil {
		return nil, err
	}
	tp.tkExec, tp.tkCap = tk, k
	return tk, nil
}

func sortTopKI64InPlace(idxs []int32, scores []int64, desc bool) {
	for i := 1; i < len(idxs); i++ {
		iv, sv, j := idxs[i], scores[i], i-1
		for j >= 0 && ((desc && sv > scores[j]) || (!desc && sv < scores[j]) || (sv == scores[j] && iv < idxs[j])) {
			idxs[j+1], scores[j+1] = idxs[j], scores[j]
			j--
		}
		idxs[j+1], scores[j+1] = iv, sv
	}
}

func sortTopKF64InPlace(idxs []int32, scores []float64, desc bool) {
	for i := 1; i < len(idxs); i++ {
		iv, sv, j := idxs[i], scores[i], i-1
		for j >= 0 && ((desc && sv > scores[j]) || (!desc && sv < scores[j]) || (sv == scores[j] && iv < idxs[j])) {
			idxs[j+1], scores[j+1] = idxs[j], scores[j]
			j--
		}
		idxs[j+1], scores[j+1] = iv, sv
	}
}

func copyTopKIndices(idxs []int32, off int, out []uint32) []uint32 {
	if off >= len(idxs) {
		return out[:0]
	}
	win := idxs[off:]
	out = growSlice(out, len(win))
	for i, idx := range win {
		out[i] = uint32(idx)
	}
	return out[:len(win)]
}

func finishTopKI64(idxs []int32, scores []int64, off int, desc bool, out []uint32) []uint32 {
	sortTopKI64InPlace(idxs, scores, desc)
	return copyTopKIndices(idxs, off, out)
}

func finishTopKF64(idxs []int32, scores []float64, off int, desc bool, out []uint32) []uint32 {
	sortTopKF64InPlace(idxs, scores, desc)
	return copyTopKIndices(idxs, off, out)
}

// topKSelectI64Sel maintains a bounded binary heap of the best k row indices
// from sel ranked by scores[r] with lowest-row-index tie-breaking (matching
// vibeexpr's DynamicTopKExecutor semantics), returning the kept row indices in
// sorted best-first order in outRows.
//
// Retained for filtered shapes where vibeexpr v0.6.2's DynamicTopKExecutor is
// slower than native SinkFilterIndices + zero-copy heap selection:
//   - StrView16 durable filters (1.21x-1.66x slower under DynamicTopKExecutor
//     because OpStrView16Cmp uses scalar spill code evaluated before $cutoff).
//   - In-memory filters on compressed non-order columns (1.44x slower under
//     DynamicTopKExecutor because CompressedCols are not sliced per morsel).
func topKSelectI64Sel(sel []uint32, scores []int64, k int, desc bool, heapIdx []int32, heapScore []int64, outRows []uint32) []uint32 {
	if k <= 0 || len(sel) == 0 {
		return outRows[:0]
	}
	n := 0
	if desc {
		for _, r := range sel {
			s := scores[r]
			idx := int32(r)
			if n < k {
				heapIdx[n], heapScore[n] = idx, s
				i := n
				n++
				for i > 0 {
					p := (i - 1) >> 1
					ps, pi := heapScore[p], heapIdx[p]
					if s > ps || (s == ps && idx < pi) {
						break
					}
					heapIdx[i], heapScore[i] = pi, ps
					heapIdx[p], heapScore[p] = idx, s
					i = p
				}
				continue
			}
			if s < heapScore[0] || (s == heapScore[0] && idx >= heapIdx[0]) {
				continue
			}
			heapIdx[0], heapScore[0] = idx, s
			i := 0
			for {
				l := (i << 1) + 1
				if l >= k {
					break
				}
				w, ws, wi := l, heapScore[l], heapIdx[l]
				if rc := l + 1; rc < k {
					if cs, ci := heapScore[rc], heapIdx[rc]; cs < ws || (cs == ws && ci > wi) {
						w, ws, wi = rc, cs, ci
					}
				}
				if ws < s || (ws == s && wi > idx) {
					heapIdx[i], heapScore[i] = wi, ws
					heapIdx[w], heapScore[w] = idx, s
					i = w
				} else {
					break
				}
			}
		}
	} else {
		for _, r := range sel {
			s := scores[r]
			idx := int32(r)
			if n < k {
				heapIdx[n], heapScore[n] = idx, s
				i := n
				n++
				for i > 0 {
					p := (i - 1) >> 1
					ps, pi := heapScore[p], heapIdx[p]
					if s < ps || (s == ps && idx < pi) {
						break
					}
					heapIdx[i], heapScore[i] = pi, ps
					heapIdx[p], heapScore[p] = idx, s
					i = p
				}
				continue
			}
			if s > heapScore[0] || (s == heapScore[0] && idx >= heapIdx[0]) {
				continue
			}
			heapIdx[0], heapScore[0] = idx, s
			i := 0
			for {
				l := (i << 1) + 1
				if l >= k {
					break
				}
				w, ws, wi := l, heapScore[l], heapIdx[l]
				if rc := l + 1; rc < k {
					if cs, ci := heapScore[rc], heapIdx[rc]; cs > ws || (cs == ws && ci > wi) {
						w, ws, wi = rc, cs, ci
					}
				}
				if ws > s || (ws == s && wi > idx) {
					heapIdx[i], heapScore[i] = wi, ws
					heapIdx[w], heapScore[w] = idx, s
					i = w
				} else {
					break
				}
			}
		}
	}
	return finishTopKI64(heapIdx[:n], heapScore[:n], 0, desc, outRows)
}

// topKSelectF64Sel is the float64 counterpart to topKSelectI64Sel (ignoring NaN).
func topKSelectF64Sel(sel []uint32, scores []float64, k int, desc bool, heapIdx []int32, heapScore []float64, outRows []uint32) []uint32 {
	if k <= 0 || len(sel) == 0 {
		return outRows[:0]
	}
	n := 0
	for _, r := range sel {
		s := scores[r]
		if math.IsNaN(s) {
			continue
		}
		idx := int32(r)
		if n < k {
			heapIdx[n], heapScore[n] = idx, s
			i := n
			n++
			for i > 0 {
				p := (i - 1) >> 1
				ps, pi := heapScore[p], heapIdx[p]
				if !((desc && (s < ps || (s == ps && idx > pi))) || (!desc && (s > ps || (s == ps && idx > pi)))) {
					break
				}
				heapIdx[i], heapScore[i] = pi, ps
				heapIdx[p], heapScore[p] = idx, s
				i = p
			}
			continue
		}
		rs, ri := heapScore[0], heapIdx[0]
		if desc {
			if s < rs || (s == rs && idx >= ri) {
				continue
			}
		} else if s > rs || (s == rs && idx >= ri) {
			continue
		}
		heapIdx[0], heapScore[0] = idx, s
		i := 0
		for {
			l := (i << 1) + 1
			if l >= k {
				break
			}
			w := l
			ws, wi := heapScore[l], heapIdx[l]
			if rc := l + 1; rc < k {
				cs, ci := heapScore[rc], heapIdx[rc]
				if (desc && (cs < ws || (cs == ws && ci > wi))) || (!desc && (cs > ws || (cs == ws && ci > wi))) {
					w, ws, wi = rc, cs, ci
				}
			}
			if (desc && (ws < s || (ws == s && wi > idx))) || (!desc && (ws > s || (ws == s && wi > idx))) {
				heapIdx[i], heapScore[i] = wi, ws
				heapIdx[w], heapScore[w] = idx, s
				i = w
			} else {
				break
			}
		}
	}
	return finishTopKF64(heapIdx[:n], heapScore[:n], 0, desc, outRows)
}

func (sc *directColumnarScan) execTopK(
	ctx context.Context, dst []byte, colOIDs []int32, formats []int16, args []any,
	anyFallible bool, flush func([]byte) error,
) ([]byte, int64, bool, error) {
	tp := sc.topK
	if len(colOIDs) != len(sc.cache.projPos) {
		return dst, 0, false, nil
	}
	lim, ok := resolveDurableIntArg(tp.s, sc.limit, args)
	if !ok || lim < 0 || lim > durableTopKMaxKeep {
		return dst, 0, false, nil
	}
	off := int64(0)
	if sc.offset != nil {
		if off, ok = resolveDurableIntArg(tp.s, sc.offset, args); !ok || off < 0 || off > durableTopKMaxKeep {
			return dst, 0, false, nil
		}
	}
	if lim+off > durableTopKMaxKeep {
		return dst, 0, false, nil
	}
	if lim == 0 {
		return dst, 0, true, nil
	}
	cc := &sc.cache
	if !cc.ensureCols(sc.table, false) {
		return dst, 0, false, nil
	}
	if cc.rows == 0 || off >= int64(cc.rows) {
		return dst, 0, true, nil
	}
	ordCol := cc.cols[tp.orderPos]
	if ordCol.hasNulls || (tp.isFloat && ordCol.hasNaN) {
		return dst, 0, false, nil
	}
	var outRows []uint32
	if sc.whereProg.active() {
		sel, okW := sc.evalWhere(args)
		if !okW {
			return dst, 0, false, nil
		}
		if len(sel) == 0 || off >= int64(len(sel)) {
			return dst, 0, true, nil
		}
		nKeep := int(min(lim+off, int64(len(sel))))
		tp.idxBuf = growSlice(tp.idxBuf, nKeep)
		tp.rowBuf = growSlice(tp.rowBuf, nKeep)
		if tp.isFloat {
			tp.outF64 = growSlice(tp.outF64, nKeep)
			outRows = topKSelectF64Sel(sel, ordCol.floats, nKeep, tp.desc, tp.idxBuf[:nKeep], tp.outF64[:nKeep], tp.rowBuf[:nKeep])
		} else {
			tp.outI64 = growSlice(tp.outI64, nKeep)
			outRows = topKSelectI64Sel(sel, ordCol.ints, nKeep, tp.desc, tp.idxBuf[:nKeep], tp.outI64[:nKeep], tp.rowBuf[:nKeep])
		}
		if int(off) >= len(outRows) {
			return dst, 0, true, nil
		}
		outRows = outRows[int(off):]
	} else {
		nKeep := int(min(lim+off, int64(cc.rows)))
		tk, err := tp.ensureExec(nKeep)
		if err != nil {
			return dst, 0, false, nil
		}
		in := durableWhereInputPool.Get()
		if tp.hasFilter {
			if !prepareDurableEvalInput(
				cc, tp.cols, tp.floatCols, tp.usesFloat, tp.maxPrec,
				tp.params, tp.decs, tp.strCols, tp.strTgts, tp.bounds,
				&sc.boundBuf, &sc.strTargetBuf, args, in,
			) {
				durableWhereInputPool.Put(in)
				return dst, 0, false, nil
			}
			applyDurableColRangesToProg(&tp.prog, &tp.colRanges, cc, tp.cols)
		} else {
			in.RowCount = cc.rows
			if tp.isFloat {
				in.F64Cols[0] = ordCol.floats[:cc.rows]
			} else {
				in.Cols[0] = ordCol.ints[:cc.rows]
			}
		}
		tp.idxBuf = growSlice(tp.idxBuf, nKeep)
		if tp.isFloat {
			tp.outF64 = growSlice(tp.outF64, nKeep)
			var cnt int
			cnt, _, err = tk.EvalTopKF64(&tp.prog, in, tp.idxBuf[:nKeep], tp.outF64[:nKeep])
			durableWhereInputPool.Put(in)
			if err != nil {
				return dst, 0, false, nil
			}
			tp.rowBuf = finishTopKF64(tp.idxBuf[:cnt], tp.outF64[:cnt], int(off), tp.desc, tp.rowBuf)
		} else {
			tp.outI64 = growSlice(tp.outI64, nKeep)
			var cnt int
			cnt, _, err = tk.EvalTopKI64(&tp.prog, in, tp.idxBuf[:nKeep], tp.outI64[:nKeep])
			durableWhereInputPool.Put(in)
			if err != nil {
				return dst, 0, false, nil
			}
			tp.rowBuf = finishTopKI64(tp.idxBuf[:cnt], tp.outI64[:cnt], int(off), tp.desc, tp.rowBuf)
		}
		outRows = tp.rowBuf
		if len(outRows) == 0 {
			return dst, 0, true, nil
		}
	}
	if len(sc.projs) > 0 && !sc.evalProjections(args, colOIDs, cc.rows) {
		return dst, 0, false, nil
	}
	baseLen := len(dst)
	if out, n, handled, werr := cc.streamWireBinary(ctx, dst, baseLen, len(outRows), outRows, colOIDs, formats, flush); handled || werr != nil {
		return out, n, handled, werr
	}
	out := dst[:baseLen]
	flushedAny := false
	for k, r := range outRows {
		rowStart := len(out)
		var okR bool
		if out, okR = cc.appendRow(out, int(r), colOIDs, formats); !okR {
			return rollbackPGDirect(out, baseLen, rowStart, k, flushedAny)
		}
		var stop bool
		var fErr error
		if out, _, _, stop, fErr = maybeFlushPGDirect(out, baseLen, k+1, anyFallible, &flushedAny, flush); stop {
			if fErr != nil {
				return out[:0], int64(k + 1), true, fErr
			}
			return out, 0, false, nil
		}
	}
	return out, int64(len(outRows)), true, nil
}

func (sc *directColumnarScan) planGroupBy(s *stmt, cSchema *query.ColumnarSchema, sel *sqlast.SelectStmt, headers []string) ([]int, bool) {
	nGrp := len(sel.GroupBy)
	if nGrp < 1 || nGrp > 2 || len(sel.Columns) == 0 || len(sel.Columns) != len(headers) {
		return nil, false
	}
	var grpPhys [2]int
	var grpTyps [2]columnbatch.ColType
	wb := durableWhereBuilder{s: s, cSchema: cSchema}
	var grpExprCols [2]int
	for g := range nGrp {
		name, ok := directColumn(sel.GroupBy[g])
		if !ok {
			return nil, false
		}
		phys := cSchema.IndexOf(name)
		if phys < 0 || phys >= len(cSchema.Types) {
			return nil, false
		}
		typ := cSchema.Types[phys]
		switch typ {
		case columnbatch.TypeInt64, columnbatch.TypeDecimal, columnbatch.TypeBool, columnbatch.TypeBytes:
		default:
			return nil, false
		}
		grpPhys[g] = phys
		grpTyps[g] = typ
		ni, _, _, okC := wb.groupColNode(sel.GroupBy[g])
		if !okC {
			return nil, false
		}
		grpExprCols[g] = int(wb.nodes[ni].Col)
	}
	filtNode := -1
	if sel.Where != nil {
		fn, ok := wb.lower(sel.Where)
		if !ok {
			return nil, false
		}
		filtNode = int(fn)
	}
	outCols, aggSpecs, jitAggs, aggBounds, ok := buildDurableGroupCols(&wb, sel, grpPhys[:nGrp], grpTyps[:nGrp])
	if !ok {
		return nil, false
	}
	presenceAgg := -1
	for i, sp := range aggSpecs {
		if sp.agg == sqlast.AggCount && sp.isStar {
			presenceAgg = i
			break
		}
	}
	if presenceAgg < 0 && len(jitAggs) < exprjit.MaxAggs {
		presenceAgg = len(jitAggs)
		jitAggs = append(jitAggs, exprjit.AggSpec{Op: exprjit.AggCount, ValueNode: -1})
	}
	if len(jitAggs) == 0 {
		return nil, false
	}
	orderBy, ok := resolveDurableGroupOrderBy(sel, cSchema, grpPhys[:nGrp])
	if !ok {
		return nil, false
	}
	grpCol2 := -1
	if nGrp == 2 {
		grpCol2 = grpExprCols[1]
	}
	var hashProg durableExprProg
	if !hashProg.init(exprjit.Program{
		Nodes: wb.nodes, NumCols: len(wb.exprPhys),
		FilterNode: filtNode, ValueNode: -1,
		GroupCol: grpExprCols[0], GroupCol2: grpCol2, HasGroupCol2: nGrp == 2,
		Sink: exprjit.SinkHashGroupMultiAgg, FloatMode: exprjit.FloatStrict,
		Aggs: jitAggs,
	}) {
		return nil, false
	}
	scanCols := wb.scanCols
	slices.Sort(scanCols)
	grpPos := [2]int{slices.Index(scanCols, grpPhys[0]), -1}
	if nGrp == 2 {
		grpPos[1] = slices.Index(scanCols, grpPhys[1])
	}
	for i := range outCols {
		if outCols[i].isDecimal {
			outCols[i].colPos = slices.Index(scanCols, outCols[i].colPos)
		}
	}
	for i := range aggSpecs {
		if aggSpecs[i].isDecimal {
			aggSpecs[i].colPos = slices.Index(scanCols, aggSpecs[i].colPos)
		}
	}
	sc.groupBy = &durableGroupByPlan{
		s:           s,
		is2Col:      nGrp == 2,
		grpCols:     grpPos,
		grpTyps:     grpTyps,
		cols:        remapIndices(wb.exprPhys, scanCols),
		floatCols:   remapIndices(wb.floatPhys, scanCols),
		params:      wb.params,
		decs:        remapDecBinds(wb.decs, scanCols),
		strCols:     remapIndices(wb.strPhys, scanCols),
		strTgts:     wb.strTgts,
		bounds:      remapBounds(wb.bounds, scanCols),
		aggBounds:   aggBounds,
		aggSpecs:    aggSpecs,
		maxPrec:     wb.maxI64Prec,
		jitAggs:     jitAggs,
		nodes:       wb.nodes,
		numExprCols: len(wb.exprPhys),
		filtNode:    filtNode,
		grpExprCol0: grpExprCols[0],
		grpExprCol1: grpCol2,
		presenceAgg: presenceAgg,
		outCols:     outCols,
		orderBy:     orderBy,
		hashProg:    hashProg,
	}
	return scanCols, true
}

func buildDurableGroupCols(
	wb *durableWhereBuilder, sel *sqlast.SelectStmt, grpPhys []int, grpTyps []columnbatch.ColType,
) (outCols []durableGroupOutCol, aggSpecs []durableMultiAggCol, jitAggs []exprjit.AggSpec, aggBounds []int, ok bool) {
	outCols = make([]durableGroupOutCol, len(sel.Columns))
	for i := range sel.Columns {
		c := &sel.Columns[i]
		if c.AggDistinct || c.AggFilter != nil || c.Window != nil {
			return nil, nil, nil, nil, false
		}
		agg, path, scalar, isAgg := colAggSpec(c)
		if !isAgg {
			if c.Scalar != nil || c.Path == nil {
				return nil, nil, nil, nil, false
			}
			name, okC := directColumn(c.Path)
			if !okC {
				return nil, nil, nil, nil, false
			}
			phys := wb.cSchema.IndexOf(name)
			kIdx := slices.Index(grpPhys, phys)
			if kIdx < 0 {
				return nil, nil, nil, nil, false
			}
			isDec := grpTyps[kIdx] == columnbatch.TypeDecimal
			outCols[i] = durableGroupOutCol{isKey: true, keyIdx: kIdx, isDecimal: isDec, colPos: phys}
			continue
		}
		if len(jitAggs) >= exprjit.MaxAggs {
			return nil, nil, nil, nil, false
		}
		ai := len(jitAggs)
		if agg == sqlast.AggCount && path == nil && scalar == nil {
			jitAggs = append(jitAggs, exprjit.AggSpec{Op: exprjit.AggCount, ValueNode: -1})
			aggSpecs = append(aggSpecs, durableMultiAggCol{agg: agg, isStar: true})
			aggBounds = append(aggBounds, -1)
			outCols[i] = durableGroupOutCol{aggIdx: ai, agg: agg}
			continue
		}
		var ev durableExprVal
		var okE bool
		var isDec bool
		var colPhys int
		if scalar != nil {
			ev, okE = wb.lowerScalar(scalar, false)
		} else {
			var typ columnbatch.ColType
			ev.node, ev.bound, colPhys, typ, okE = wb.colNodeWithPhys(path)
			if okE {
				switch typ {
				case columnbatch.TypeFloat64:
					ev.isFloat = true
				case columnbatch.TypeDecimal:
					if agg == sqlast.AggAvg {
						return nil, nil, nil, nil, false
					}
					isDec = true
				case columnbatch.TypeInt64:
				case columnbatch.TypeBool:
					if agg != sqlast.AggCount {
						return nil, nil, nil, nil, false
					}
				default:
					return nil, nil, nil, nil, false
				}
			}
		}
		if !okE {
			return nil, nil, nil, nil, false
		}
		op, okOp := aggOpForKind(agg, ev.isFloat)
		if !okOp {
			return nil, nil, nil, nil, false
		}
		jitAggs = append(jitAggs, exprjit.AggSpec{Op: op, ValueNode: ev.node})
		aggSpecs = append(aggSpecs, durableMultiAggCol{agg: agg, isFloat: ev.isFloat, isDecimal: isDec, colPos: colPhys})
		aggBounds = append(aggBounds, ev.bound)
		outCols[i] = durableGroupOutCol{aggIdx: ai, agg: agg, isFloat: ev.isFloat, isDecimal: isDec, colPos: colPhys}
	}
	return outCols, aggSpecs, jitAggs, aggBounds, true
}

func resolveDurableGroupOrderBy(sel *sqlast.SelectStmt, cSchema *query.ColumnarSchema, grpPhys []int) ([]durableGroupOrderTerm, bool) {
	if len(sel.OrderBy) == 0 {
		return nil, true
	}
	terms := make([]durableGroupOrderTerm, len(sel.OrderBy))
	for i := range sel.OrderBy {
		ord := &sel.OrderBy[i]
		if ord.Nulls != 0 || ord.Scalar != nil {
			return nil, false
		}
		if ord.Output > 0 {
			if ord.Output > len(sel.Columns) {
				return nil, false
			}
			terms[i] = durableGroupOrderTerm{outCol: ord.Output - 1, desc: ord.Desc}
			continue
		}
		name, ok := directColumn(ord.Path)
		if !ok {
			return nil, false
		}
		phys := cSchema.IndexOf(name)
		if slices.Index(grpPhys, phys) < 0 {
			return nil, false
		}
		found := -1
		for ci := range sel.Columns {
			rc := &sel.Columns[ci]
			if rc.Agg == sqlast.AggNone && rc.Scalar == nil && rc.Path != nil {
				if cn, okC := directColumn(rc.Path); okC && cSchema.IndexOf(cn) == phys {
					found = ci
					break
				}
			}
		}
		if found < 0 {
			return nil, false
		}
		terms[i] = durableGroupOrderTerm{outCol: found, desc: ord.Desc}
	}
	return terms, true
}

func (gp *durableGroupByPlan) ensureDenseProg(hi int64) bool {
	need := 64
	for need <= int(hi) && need < durableDenseMaxGroups {
		need <<= 1
	}
	if int(hi) >= need || need > durableDenseMaxGroups {
		return false
	}
	if gp.denseProg.active() && gp.denseMaxGrp >= need {
		return true
	}
	var dp durableExprProg
	if !dp.init(exprjit.Program{
		Nodes: gp.nodes, NumCols: gp.numExprCols,
		FilterNode: gp.filtNode, ValueNode: -1,
		GroupCol: gp.grpExprCol0, GroupCol2: -1, MaxGroups: need,
		Sink: exprjit.SinkGroupMultiAgg, FloatMode: exprjit.FloatStrict,
		Aggs: gp.jitAggs,
	}) {
		return false
	}
	gp.denseProg, gp.denseMaxGrp = dp, need
	return true
}

func (sc *directColumnarScan) execGroupBy(
	ctx context.Context, dst []byte, colOIDs []int32, formats []int16, args []any,
	anyFallible bool, flush func([]byte) error,
) ([]byte, int64, bool, error) {
	gp := sc.groupBy
	if len(colOIDs) != len(gp.outCols) {
		return dst, 0, false, nil
	}
	lim := int64(-1)
	if sc.limit != nil {
		var ok bool
		if lim, ok = resolveDurableIntArg(gp.s, sc.limit, args); !ok || lim < 0 {
			return dst, 0, false, nil
		}
	}
	off := int64(0)
	if sc.offset != nil {
		var ok bool
		if off, ok = resolveDurableIntArg(gp.s, sc.offset, args); !ok || off < 0 {
			return dst, 0, false, nil
		}
	}
	if lim == 0 {
		return dst, 0, true, nil
	}
	cc := &sc.cache
	if sc.table != nil {
		if !cc.ensureCols(sc.table, false) {
			return dst, 0, false, nil
		}
	} else {
		cc.rows = 0
	}
	if cc.rows == 0 {
		return dst, 0, true, nil
	}
	g0 := cc.cols[gp.grpCols[0]]
	if g0.hasNulls || (gp.is2Col && cc.cols[gp.grpCols[1]].hasNulls) {
		return dst, 0, false, nil
	}
	in := durableWhereInputPool.Get()
	defer durableWhereInputPool.Put(in)
	if !prepareDurableEvalInput(
		cc, gp.cols, gp.floatCols, true, gp.maxPrec,
		gp.params, gp.decs, gp.strCols, gp.strTgts, gp.bounds,
		&sc.boundBuf, &sc.strTargetBuf, args, in,
	) {
		return dst, 0, false, nil
	}
	for ai, sp := range gp.aggSpecs {
		if (sp.agg == sqlast.AggSum || sp.agg == sqlast.AggAvg) && !sp.isFloat {
			iv := &sc.boundBuf[gp.aggBounds[ai]]
			if !sumFitsInt64(iv.loI, iv.hiI, cc.rows) {
				return dst, 0, false, nil
			}
		}
	}

	gs := durableGroupScratchPool.Get()
	defer durableGroupScratchPool.Put(gs)

	useDense := false
	if !gp.is2Col && gp.presenceAgg >= 0 {
		switch gp.grpTyps[0] {
		case columnbatch.TypeBool:
			useDense = gp.ensureDenseProg(1)
		case columnbatch.TypeBytes:
			nDict := len(g0.dictViews)
			useDense = nDict > 0 && nDict <= durableDenseMaxGroups && gp.ensureDenseProg(int64(nDict-1))
		default:
			useDense = g0.hasMinMax && g0.loI64 >= 0 && g0.hiI64 < durableDenseMaxGroups && gp.ensureDenseProg(g0.hiI64)
		}
	}
	var capN int
	var res exprjit.EvalResult
	if useDense {
		capN = gp.denseMaxGrp
		gs.ensureDense(capN, gp.jitAggs)
		gs.dirtyCap, gs.dirtyAggs = capN, len(gp.jitAggs)
		for ai, a := range gp.jitAggs {
			in.HashAggCounts[ai] = gs.aggCounts[ai][:capN]
			if a.Op != exprjit.AggCount {
				in.HashAggVals[ai] = gs.aggVals[ai][:capN]
			}
		}
		gp.denseProg.applyColRanges(cc, gp.cols)
		if err := gp.denseProg.eval(in, &res); err != nil {
			gs.clearFull(capN, len(gp.jitAggs), false, false)
			return dst, 0, false, nil
		}
		gs.order = gs.order[:0]
		pCnt := gs.aggCounts[gp.presenceAgg][:capN]
		for g := range capN {
			if pCnt[g] > 0 {
				gs.order = append(gs.order, uint32(g))
			}
		}
	} else {
		okH := false
		for capN = durableHashInitCap; capN <= durableHashMaxCap; capN <<= 1 {
			gs.ensureHash(capN, gp.jitAggs, gp.is2Col)
			gs.dirtyCap, gs.dirtyAggs = capN, len(gp.jitAggs)
			in.HashKeys = gs.keys[:capN]
			if gp.is2Col {
				in.HashKeys2 = gs.keys2[:capN]
			}
			in.HashCounts = gs.counts[:capN]
			in.HashTouched = gs.touched[:capN]
			for ai, a := range gp.jitAggs {
				in.HashAggCounts[ai] = gs.aggCounts[ai][:capN]
				if a.Op != exprjit.AggCount {
					in.HashAggVals[ai] = gs.aggVals[ai][:capN]
				}
			}
			res = exprjit.EvalResult{}
			gp.hashProg.applyColRanges(cc, gp.cols)
			if err := gp.hashProg.eval(in, &res); err != nil {
				gs.clearFull(capN, len(gp.jitAggs), true, gp.is2Col)
				return dst, 0, false, nil
			}
			if !res.HashOverflow {
				okH = true
				break
			}
			gs.clearFull(capN, len(gp.jitAggs), true, gp.is2Col)
		}
		if !okH {
			return dst, 0, false, nil
		}
		gs.order = gs.order[:0]
		if res.HashTouchedLen <= uint64(len(gs.touched)) {
			gs.order = append(gs.order, gs.touched[:res.HashTouchedLen]...)
		} else {
			for slot := range capN {
				if gs.counts[slot] > 0 {
					gs.order = append(gs.order, uint32(slot))
				}
			}
		}
	}
	defer func() {
		if !useDense && res.HashTouchedLen <= uint64(len(gs.touched)) {
			gs.clearTouched(gs.touched[:res.HashTouchedLen], len(gp.jitAggs), gp.is2Col)
		} else {
			gs.clearFull(capN, len(gp.jitAggs), !useDense, gp.is2Col)
		}
	}()

	if !validateGroupFloatResults(gp.aggSpecs, gs, gs.order) {
		return dst, 0, false, nil
	}
	if len(gp.orderBy) > 0 && len(gs.order) > 1 {
		sortGroupOrder(gs.order, cc, gp, gs, useDense)
	}
	if off >= int64(len(gs.order)) {
		return dst, 0, true, nil
	}
	order := gs.order[int(off):]
	if lim >= 0 && int64(len(order)) > lim {
		order = order[:int(lim)]
	}
	return emitGroupRowsPGv3(ctx, dst, cc, gp, order, gs, useDense, colOIDs, formats, anyFallible, flush)
}

func validateGroupFloatResults(specs []durableMultiAggCol, gs *durableGroupScratch, slots []uint32) bool {
	for ai, sp := range specs {
		if !sp.isFloat || (sp.agg != sqlast.AggSum && sp.agg != sqlast.AggAvg) {
			continue
		}
		cnts := gs.aggCounts[ai]
		vals := gs.aggVals[ai]
		for _, slot := range slots {
			c := cnts[slot]
			if c == 0 {
				continue
			}
			sum := math.Float64frombits(uint64(vals[slot]))
			if math.IsInf(sum, 0) || math.IsNaN(sum) {
				return false
			}
			if sp.agg == sqlast.AggAvg {
				avg := sum / float64(c)
				if math.IsInf(avg, 0) || math.IsNaN(avg) {
					return false
				}
			}
		}
	}
	return true
}

func cmpGroupSlot(a, b uint32, cc *directColumnarCache, gp *durableGroupByPlan, gs *durableGroupScratch, useDense bool) int {
	outCols, terms := gp.outCols, gp.orderBy
	for _, t := range terms {
		oc := outCols[t.outCol]
		var cmp int
		if oc.isKey {
			var va, vb int64
			if useDense {
				va, vb = int64(a), int64(b)
			} else if oc.keyIdx == 0 {
				va, vb = gs.keys[a], gs.keys[b]
			} else {
				va, vb = gs.keys2[a], gs.keys2[b]
			}
			if gp.grpTyps[oc.keyIdx] == columnbatch.TypeBytes {
				gc := cc.cols[gp.grpCols[oc.keyIdx]]
				cmp = compareStrView16(gc.dictViews[va], gc.dictViews[vb], gc.strArena.Bytes())
			} else if va < vb {
				cmp = -1
			} else if va > vb {
				cmp = 1
			}
		} else {
			ca, cb := gs.aggCounts[oc.aggIdx][a], gs.aggCounts[oc.aggIdx][b]
			aNull := oc.agg != sqlast.AggCount && ca == 0
			bNull := oc.agg != sqlast.AggCount && cb == 0
			if aNull && bNull {
				cmp = 0
			} else if aNull {
				// PostgreSQL default: NULLS LAST for ASC, NULLS FIRST for DESC.
				if t.desc {
					return -1
				}
				return 1
			} else if bNull {
				if t.desc {
					return 1
				}
				return -1
			} else if oc.agg == sqlast.AggCount {
				if ca < cb {
					cmp = -1
				} else if ca > cb {
					cmp = 1
				}
			} else if oc.agg == sqlast.AggAvg {
				var fa, fb float64
				if oc.isFloat {
					fa = math.Float64frombits(uint64(gs.aggVals[oc.aggIdx][a])) / float64(ca)
					fb = math.Float64frombits(uint64(gs.aggVals[oc.aggIdx][b])) / float64(cb)
				} else {
					fa = float64(gs.aggVals[oc.aggIdx][a]) / float64(ca)
					fb = float64(gs.aggVals[oc.aggIdx][b]) / float64(cb)
				}
				if fa < fb {
					cmp = -1
				} else if fa > fb {
					cmp = 1
				}
			} else if oc.isFloat {
				fa := math.Float64frombits(uint64(gs.aggVals[oc.aggIdx][a]))
				fb := math.Float64frombits(uint64(gs.aggVals[oc.aggIdx][b]))
				if fa < fb {
					cmp = -1
				} else if fa > fb {
					cmp = 1
				}
			} else {
				va, vb := gs.aggVals[oc.aggIdx][a], gs.aggVals[oc.aggIdx][b]
				if va < vb {
					cmp = -1
				} else if va > vb {
					cmp = 1
				}
			}
		}
		if cmp != 0 {
			if t.desc {
				return -cmp
			}
			return cmp
		}
	}
	return 0
}

func sortGroupOrder(order []uint32, cc *directColumnarCache, gp *durableGroupByPlan, gs *durableGroupScratch, useDense bool) {
	// In-place iterative heapsort: guaranteed O(n log n) worst case and 0 allocs/op.
	n := len(order)
	siftDown := func(lo, hi int) {
		root := lo
		for {
			child := root*2 + 1
			if child >= hi {
				return
			}
			if child+1 < hi && cmpGroupSlot(order[child], order[child+1], cc, gp, gs, useDense) < 0 {
				child++
			}
			if cmpGroupSlot(order[root], order[child], cc, gp, gs, useDense) >= 0 {
				return
			}
			order[root], order[child] = order[child], order[root]
			root = child
		}
	}
	for i := (n - 2) / 2; i >= 0; i-- {
		siftDown(i, n)
	}
	for end := n - 1; end > 0; end-- {
		order[0], order[end] = order[end], order[0]
		siftDown(0, end)
	}
}

func emitGroupRowsPGv3(
	ctx context.Context, dst []byte, cc *directColumnarCache, gp *durableGroupByPlan, order []uint32,
	gs *durableGroupScratch, useDense bool, colOIDs []int32, formats []int16,
	anyFallible bool, flush func([]byte) error,
) ([]byte, int64, bool, error) {
	outCols := gp.outCols
	baseLen := len(dst)
	out := dst[:baseLen]
	width := len(outCols)
	flushedAny := false
	var inlineBuf [exprjit.StringView16MaxInline]byte
	for k, slot := range order {
		if k&1023 == 0 {
			if err := contextCheckpoint(ctx); err != nil {
				return out[:0], int64(k), true, err
			}
		}
		var rowStart int
		out, rowStart = pgv3enc.BeginDataRow(out, uint16(width))
		for i, oc := range outCols {
			oid, fmtCode := colOIDs[i], pgDirectFormatFor(formats, i)
			var ok bool
			if oc.isKey {
				var key int64
				if useDense {
					key = int64(slot)
				} else if oc.keyIdx == 0 {
					key = gs.keys[slot]
				} else {
					key = gs.keys2[slot]
				}
				switch gp.grpTyps[oc.keyIdx] {
				case columnbatch.TypeBytes:
					gc := cc.cols[gp.grpCols[oc.keyIdx]]
					raw := strView16Bytes(gc.dictViews[key], gc.strArena.Bytes(), &inlineBuf)
					out, ok = appendPGDirectText(out, raw, oid, fmtCode)
				case columnbatch.TypeBool:
					out, ok = appendPGDirectBool(out, key != 0, oid, fmtCode)
				case columnbatch.TypeDecimal:
					out, ok = appendPGDirectDecimal(out, key, cc.cols[gp.grpCols[oc.keyIdx]].scale, oid, fmtCode)
				default:
					out, ok = appendPGDirectInt64(out, key, oid, fmtCode)
				}
			} else {
				cnt := gs.aggCounts[oc.aggIdx][slot]
				var raw int64
				if oc.agg != sqlast.AggCount {
					raw = gs.aggVals[oc.aggIdx][slot]
				}
				if oc.isDecimal && oc.agg != sqlast.AggCount {
					if cnt == 0 {
						out, ok = pgv3enc.AppendNull(out), true
					} else {
						out, ok = appendPGDirectDecimal(out, raw, cc.cols[oc.colPos].scale, oid, fmtCode)
					}
				} else {
					out, ok = appendDurableGroupAggCell(out, oc.agg, oc.isFloat, cnt, raw, oid, fmtCode)
				}
			}
			if !ok {
				return rollbackPGDirect(out, baseLen, rowStart, k, flushedAny)
			}
		}
		out = pgv3enc.FinishDataRow(out, rowStart)
		var stop bool
		var fErr error
		if out, _, _, stop, fErr = maybeFlushPGDirect(out, baseLen, k+1, anyFallible, &flushedAny, flush); stop {
			if fErr != nil {
				return out[:0], int64(k + 1), true, fErr
			}
			return out, 0, false, nil
		}
	}
	return out, int64(len(order)), true, nil
}

func appendDurableGroupAggCell(dst []byte, agg sqlast.AggKind, isFloat bool, cnt uint64, raw int64, oid int32, fmtCode int16) ([]byte, bool) {
	if agg == sqlast.AggCount {
		return appendPGDirectInt64(dst, int64(cnt), oid, fmtCode)
	}
	if cnt == 0 {
		return pgv3enc.AppendNull(dst), true
	}
	if agg == sqlast.AggAvg {
		if isFloat {
			return appendPGDirectFloat64(dst, math.Float64frombits(uint64(raw))/float64(cnt), oid, fmtCode)
		}
		return appendPGDirectFloat64(dst, float64(raw)/float64(cnt), oid, fmtCode)
	}
	if isFloat {
		return appendPGDirectFloat64(dst, math.Float64frombits(uint64(raw)), oid, fmtCode)
	}
	return appendPGDirectInt64(dst, raw, oid, fmtCode)
}
