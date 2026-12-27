//go:build !noext

package driver

import (
	"bytes"
	"context"
	"math"
	"slices"
	"strconv"
	"strings"

	"github.com/thesyncim/vibedb/ext"
	"github.com/thesyncim/vibedb/internal/hnsw"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson"
	jsondoc "github.com/thesyncim/vibejson/document"
	"github.com/thesyncim/vibejson/x/byteview"
)

type rbqEntryScratch struct {
	ivf       hnsw.IVFRaBitQExScratch
	candIDs   []uint64
	candDists []float32
	candFound []bool
	hnsw      hnsw.SearchScratch
}

type vvr1EntryScratch struct {
	vvr       hnsw.VamanaRaBitQScratch
	vvrIDs    []uint32
	vvrDists  []float32
	candIDs   []uint64
	candDists []float32
	candFound []bool
	hnsw      hnsw.SearchScratch
}

func hnswRBQNProbe(kLists, ef, searchK int) int {
	if kLists <= 1 {
		return kLists
	}
	var nprobe int
	if ef > 0 {
		nprobe = ef / 2
		if nprobe < 4 {
			nprobe = 4
		}
	} else {
		nprobe = max(32, (kLists+3)/4)
	}
	if minForK := max(1, (searchK+7)/8); nprobe < minForK {
		nprobe = minForK
	}
	if nprobe > kLists {
		return kLists
	}
	return nprobe
}

func cmpHNSWSearchResult(a, b hnsw.SearchResult) int {
	if a.Distance < b.Distance {
		return -1
	}
	if a.Distance > b.Distance {
		return 1
	}
	if a.ID < b.ID {
		return -1
	}
	if a.ID > b.ID {
		return 1
	}
	return 0
}

func (e *hnswIndexEntry) acquireRBQScratch() *rbqEntryScratch {
	if v := e.rbqScratchPool.Get(); v != nil {
		return v.(*rbqEntryScratch)
	}
	return &rbqEntryScratch{}
}

func (e *hnswIndexEntry) releaseRBQScratch(s *rbqEntryScratch) {
	e.rbqScratchPool.Put(s)
}

func (e *hnswIndexEntry) acquireVVR1Scratch() *vvr1EntryScratch {
	if v := e.vvr1Pool.Get(); v != nil {
		return v.(*vvr1EntryScratch)
	}
	return &vvr1EntryScratch{}
}

func (e *hnswIndexEntry) releaseVVR1Scratch(s *vvr1EntryScratch) {
	e.vvr1Pool.Put(s)
}

func (e *hnswIndexEntry) searchVVR1Into(query []float32, searchK, ef int, dst []hnsw.SearchResult) ([]hnsw.SearchResult, error) {
	s := e.acquireVVR1Scratch()
	defer e.releaseVVR1Scratch(s)
	return e.searchVVR1WithScratch(query, searchK, ef, s, dst)
}

func (e *hnswIndexEntry) searchVVR1WithScratch(query []float32, searchK, ef int, s *vvr1EntryScratch, dst []hnsw.SearchResult) ([]hnsw.SearchResult, error) {
	vvr := e.vvr1
	docIDs := e.vvr1DocIDs
	if vvr == nil || len(docIDs) != vvr.Len() {
		return dst[:0], nil
	}
	if ef <= 0 {
		ef = e.meta.EfSearch
	}
	if !e.meta.KeepFloat32 || e.idx == nil {
		if ef < searchK {
			ef = searchK
		}
		var err error
		s.vvrIDs, s.vvrDists, err = vvr.SearchInto(query, searchK, ef, &s.vvr, s.vvrIDs[:0], s.vvrDists[:0])
		if err != nil {
			return dst[:0], err
		}
		n := len(s.vvrIDs)
		if cap(dst) < n {
			dst = make([]hnsw.SearchResult, n)
		} else {
			dst = dst[:n]
		}
		for i := range n {
			dst[i] = hnsw.SearchResult{ID: docIDs[s.vvrIDs[i]], Distance: s.vvrDists[i]}
		}
		return dst, nil
	}

	rerankK := max(searchK*4, 64)
	if vvr.Bits() == 2 {
		rerankK = max(searchK*8, 96)
	}
	if rerankK > vvr.Len() {
		rerankK = vvr.Len()
	}
	searchEf := max(ef, rerankK)
	var err error
	s.vvrIDs, s.vvrDists, err = vvr.SearchInto(query, rerankK, searchEf, &s.vvr, s.vvrIDs[:0], s.vvrDists[:0])
	if err != nil {
		return dst[:0], err
	}
	nc := len(s.vvrIDs)
	if nc == 0 {
		return dst[:0], nil
	}
	if cap(s.candIDs) < nc {
		s.candIDs = make([]uint64, nc)
	} else {
		s.candIDs = s.candIDs[:nc]
	}
	if cap(s.candDists) < nc {
		s.candDists = make([]float32, nc)
	} else {
		s.candDists = s.candDists[:nc]
	}
	if cap(s.candFound) < nc {
		s.candFound = make([]bool, nc)
	} else {
		s.candFound = s.candFound[:nc]
	}
	for i := range nc {
		s.candIDs[i] = docIDs[s.vvrIDs[i]]
	}
	if err := e.idx.ScoreExactBatchWithScratch(query, s.candIDs, &s.hnsw, s.candDists, s.candFound); err != nil {
		return dst[:0], err
	}
	if cap(dst) < nc {
		dst = make([]hnsw.SearchResult, nc)
	} else {
		dst = dst[:nc]
	}
	out := 0
	for i := range nc {
		if !s.candFound[i] {
			continue
		}
		dst[out] = hnsw.SearchResult{ID: s.candIDs[i], Distance: s.candDists[i]}
		out++
	}
	dst = dst[:out]
	slices.SortFunc(dst, cmpHNSWSearchResult)
	if len(dst) > searchK {
		dst = dst[:searchK]
	}
	return dst, nil
}

func (e *hnswIndexEntry) searchRBQExInto(query []float32, searchK, ef int, dst []hnsw.SearchResult) ([]hnsw.SearchResult, error) {
	s := e.acquireRBQScratch()
	defer e.releaseRBQScratch(s)
	return e.searchRBQExWithScratch(query, searchK, ef, s, dst)
}

func (e *hnswIndexEntry) searchRBQExWithScratch(query []float32, searchK, ef int, s *rbqEntryScratch, dst []hnsw.SearchResult) ([]hnsw.SearchResult, error) {
	rbq := e.rbqEx
	if rbq == nil {
		return dst[:0], nil
	}

	nprobe := hnswRBQNProbe(rbq.Lists(), ef, searchK)
	if !e.meta.KeepFloat32 || e.idx == nil {
		return rbq.SearchInto(query, nprobe, searchK, nil, &s.ivf, dst)
	}

	rerankK := max(searchK*4, 64)
	if rbq.Bits() == 2 {
		rerankK = max(searchK*8, 96)
	}
	if rerankK > rbq.Len() {
		rerankK = rbq.Len()
	}
	cands, err := rbq.SearchInto(query, nprobe, rerankK, nil, &s.ivf, dst)
	if err != nil {
		return cands[:0], err
	}
	nc := len(cands)
	if nc == 0 {
		return cands, nil
	}
	if cap(s.candIDs) < nc {
		s.candIDs = make([]uint64, nc)
	} else {
		s.candIDs = s.candIDs[:nc]
	}
	if cap(s.candDists) < nc {
		s.candDists = make([]float32, nc)
	} else {
		s.candDists = s.candDists[:nc]
	}
	if cap(s.candFound) < nc {
		s.candFound = make([]bool, nc)
	} else {
		s.candFound = s.candFound[:nc]
	}
	for i := range nc {
		s.candIDs[i] = cands[i].ID
	}
	if err := e.idx.ScoreExactBatchWithScratch(query, s.candIDs, &s.hnsw, s.candDists, s.candFound); err != nil {
		return cands[:0], err
	}
	out := 0
	for i := range nc {
		if !s.candFound[i] {
			continue
		}
		cands[out] = hnsw.SearchResult{ID: s.candIDs[i], Distance: s.candDists[i]}
		out++
	}
	cands = cands[:out]
	slices.SortFunc(cands, cmpHNSWSearchResult)
	if len(cands) > searchK {
		cands = cands[:searchK]
	}
	return cands, nil
}

type hnswQueryPlan struct {
	tableName       string
	colPath         string
	metric          hnsw.Metric
	nullsFirst      bool // NULL distances sort first, and the index has no NULL vectors
	constVec        []float32
	vecParamOrdinal int // -1 when constVec is used
	constLimit      int
	limitOrdinal    int // -1 when constLimit is used
	constOffset     int
	offsetOrdinal   int // -1 when constOffset is used
	fastPred        []hnswFastPredTerm
	filterStmt      *query.Statement
}

// hnswFastPredTerm is a pre-compiled direct JSON-pointer predicate evaluated
// inside SearchFilteredInto without indexing full documents (0 allocs/op).
type hnswFastPredTerm struct {
	ptr     vibejson.CompiledPointer
	kind    sqlast.ExprKind // ExprCompare or ExprIsNull
	op      sqlast.CmpOp
	negated bool
	val     sqlast.Operand
}

func compileHNSWFastPred(expr *sqlast.Expr) ([]hnswFastPredTerm, bool) {
	if expr == nil {
		return nil, false
	}
	var terms []hnswFastPredTerm
	var walk func(e *sqlast.Expr) bool
	walk = func(e *sqlast.Expr) bool {
		if e == nil {
			return false
		}
		switch e.Kind {
		case sqlast.ExprAnd:
			if len(e.Kids) == 0 {
				return false
			}
			for _, k := range e.Kids {
				if !walk(k) {
					return false
				}
			}
			return true
		case sqlast.ExprCompare:
			if e.Path == nil || e.Path.Source != 0 || len(e.Path.Segments) == 0 ||
				e.RightPath != nil || e.Subquery != nil {
				return false
			}
			switch e.Value.Kind {
			case sqlast.OperandString, sqlast.OperandNumber, sqlast.OperandBool, sqlast.OperandParam:
			default:
				return false
			}
			ptr, err := vibejson.CompilePointer(string(e.Path.AppendPointer(nil)))
			if err != nil {
				return false
			}
			terms = append(terms, hnswFastPredTerm{
				ptr:  ptr,
				kind: sqlast.ExprCompare,
				op:   e.Op,
				val:  e.Value,
			})
			return true
		case sqlast.ExprIsNull:
			if e.Path == nil || e.Path.Source != 0 || len(e.Path.Segments) == 0 {
				return false
			}
			ptr, err := vibejson.CompilePointer(string(e.Path.AppendPointer(nil)))
			if err != nil {
				return false
			}
			terms = append(terms, hnswFastPredTerm{
				ptr:     ptr,
				kind:    sqlast.ExprIsNull,
				negated: e.Negated,
			})
			return true
		default:
			return false
		}
	}
	if !walk(expr) || len(terms) == 0 {
		return nil, false
	}
	return terms, true
}

func evalHNSWFastPred(terms []hnswFastPredTerm, doc []byte, args []any) (matched bool, ok bool) {
	for i := range terms {
		t := &terms[i]
		v, found, err := t.ptr.GetRaw(doc)
		if err != nil {
			return false, false
		}
		if t.kind == sqlast.ExprIsNull {
			isNull := !found || v.IsNull()
			if t.negated {
				if isNull {
					return false, true
				}
			} else if !isNull {
				return false, true
			}
			continue
		}
		if !found || v.IsNull() {
			return false, true
		}
		var cmp int
		switch t.val.Kind {
		case sqlast.OperandString:
			if v.Kind() != jsondoc.String {
				return false, true
			}
			raw := v.Bytes()
			if len(raw) < 2 || raw[0] != '"' || raw[len(raw)-1] != '"' || bytes.IndexByte(raw[1:len(raw)-1], '\\') >= 0 {
				return false, false
			}
			cmp = strings.Compare(byteview.String(raw[1:len(raw)-1]), t.val.Text)
		case sqlast.OperandBool:
			if v.Kind() != jsondoc.Bool {
				return false, true
			}
			bv, _ := v.Bool()
			switch {
			case bv == t.val.Bool:
				cmp = 0
			case !bv && t.val.Bool:
				cmp = -1
			default:
				cmp = 1
			}
		case sqlast.OperandNumber:
			if v.Kind() != jsondoc.Number {
				return false, true
			}
			numBytes, _ := v.NumberBytes()
			lv, err1 := strconv.ParseFloat(byteview.String(numBytes), 64)
			rv, err2 := strconv.ParseFloat(t.val.Text, 64)
			if err1 != nil || err2 != nil {
				return false, false
			}
			switch {
			case lv < rv:
				cmp = -1
			case lv > rv:
				cmp = 1
			default:
				cmp = 0
			}
		case sqlast.OperandParam:
			if t.val.Ordinal >= len(args) {
				return false, false
			}
			arg := args[t.val.Ordinal]
			if arg == nil {
				return false, true
			}
			switch av := arg.(type) {
			case string:
				if v.Kind() != jsondoc.String {
					return false, true
				}
				raw := v.Bytes()
				if len(raw) < 2 || raw[0] != '"' || raw[len(raw)-1] != '"' || bytes.IndexByte(raw[1:len(raw)-1], '\\') >= 0 {
					return false, false
				}
				cmp = strings.Compare(byteview.String(raw[1:len(raw)-1]), av)
			case int64:
				if v.Kind() != jsondoc.Number {
					return false, true
				}
				numBytes, _ := v.NumberBytes()
				lv, err := strconv.ParseInt(byteview.String(numBytes), 10, 64)
				if err != nil {
					lf, err2 := strconv.ParseFloat(byteview.String(numBytes), 64)
					if err2 != nil {
						return false, false
					}
					rf := float64(av)
					if lf < rf {
						cmp = -1
					} else if lf > rf {
						cmp = 1
					}
				} else if lv < av {
					cmp = -1
				} else if lv > av {
					cmp = 1
				}
			case float64:
				if v.Kind() != jsondoc.Number {
					return false, true
				}
				numBytes, _ := v.NumberBytes()
				lf, err := strconv.ParseFloat(byteview.String(numBytes), 64)
				if err != nil {
					return false, false
				}
				if lf < av {
					cmp = -1
				} else if lf > av {
					cmp = 1
				}
			case bool:
				if v.Kind() != jsondoc.Bool {
					return false, true
				}
				bv, _ := v.Bool()
				switch {
				case bv == av:
					cmp = 0
				case !bv && av:
					cmp = -1
				default:
					cmp = 1
				}
			default:
				return false, false
			}
		default:
			return false, false
		}
		var pass bool
		switch t.op {
		case sqlast.OpEq:
			pass = cmp == 0
		case sqlast.OpNe:
			pass = cmp != 0
		case sqlast.OpLt:
			pass = cmp < 0
		case sqlast.OpLe:
			pass = cmp <= 0
		case sqlast.OpGt:
			pass = cmp > 0
		case sqlast.OpGe:
			pass = cmp >= 0
		}
		if !pass {
			return false, true
		}
	}
	return true, true
}

func (p *hnswQueryPlan) release() {
	if p != nil && p.filterStmt != nil {
		p.filterStmt.Release()
		p.filterStmt = nil
	}
}

func extractHNSWDistanceOrder(sel *sqlast.SelectStmt) (colPath string, metric hnsw.Metric, qExpr *sqlast.ScalarExpr, ok bool) {
	if sel == nil || len(sel.OrderBy) == 0 {
		return "", 0, nil, false
	}
	term := sel.OrderBy[0]
	if term.Nulls == sqlast.WindowNullsFirst {
		return "", 0, nil, false
	}
	expr := term.Scalar
	if term.Output > 0 && term.Output <= len(sel.Columns) {
		expr = sel.Columns[term.Output-1].Scalar
	}
	expr = unwrapScalarCast(expr)
	if expr == nil {
		return "", 0, nil, false
	}

	var arg0, arg1 *sqlast.ScalarExpr

	// Handle pgvector binary operators (<=>, <->, <#>) and (const - (col <=> q)) DESC.
	if expr.Kind == sqlast.ScalarBinary {
		switch expr.Op {
		case sqlast.ScalarVecCosineDist:
			if term.Desc {
				return "", 0, nil, false
			}
			metric = hnsw.MetricCosine
			arg0, arg1 = unwrapScalarCast(expr.Left), unwrapScalarCast(expr.Right)
		case sqlast.ScalarVecL2Dist:
			if term.Desc {
				return "", 0, nil, false
			}
			metric = hnsw.MetricL2
			arg0, arg1 = unwrapScalarCast(expr.Left), unwrapScalarCast(expr.Right)
		case sqlast.ScalarVecInnerProduct:
			if term.Desc {
				return "", 0, nil, false
			}
			metric = hnsw.MetricInnerProduct
			arg0, arg1 = unwrapScalarCast(expr.Left), unwrapScalarCast(expr.Right)
		case sqlast.ScalarSubtract:
			// Support ORDER BY (1.0 - (embedding <=> q)) DESC (cosine similarity).
			right := unwrapScalarCast(expr.Right)
			if term.Desc && expr.Left != nil && expr.Left.Kind == sqlast.ScalarLiteral &&
				right != nil && right.Kind == sqlast.ScalarBinary && right.Op == sqlast.ScalarVecCosineDist {
				metric = hnsw.MetricCosine
				arg0, arg1 = unwrapScalarCast(right.Left), unwrapScalarCast(right.Right)
			} else {
				return "", 0, nil, false
			}
		default:
			return "", 0, nil, false
		}
	} else {
		// Recognize function calls: cosine_distance(col, q) ASC, l2_distance(col, q) ASC,
		// -inner_product(col, q) ASC, or inner_product(col, q) DESC.
		negated := false
		if expr.Kind == sqlast.ScalarUnary && expr.Op == sqlast.ScalarNegative {
			negated = true
			expr = unwrapScalarCast(expr.Left)
		}
		if expr == nil || expr.Kind != sqlast.ScalarFunc || len(expr.Whens) != 2 {
			return "", 0, nil, false
		}

		funcName := expr.Value.Text
		switch funcName {
		case "cosine_distance":
			if negated || term.Desc {
				return "", 0, nil, false
			}
			metric = hnsw.MetricCosine
		case "l2_distance":
			if negated || term.Desc {
				return "", 0, nil, false
			}
			metric = hnsw.MetricL2
		case "inner_product":
			if (negated && !term.Desc) || (!negated && term.Desc) {
				metric = hnsw.MetricInnerProduct
			} else {
				return "", 0, nil, false
			}
		default:
			return "", 0, nil, false
		}
		arg0 = unwrapScalarCast(expr.Whens[0].Result)
		arg1 = unwrapScalarCast(expr.Whens[1].Result)
	}

	if arg0 == nil || arg1 == nil {
		return "", 0, nil, false
	}

	var pathExpr *sqlast.PathExpr
	switch {
	case arg0.Kind == sqlast.ScalarPath && arg0.Path != nil && arg0.Path.Source == 0 && len(arg0.Path.Segments) > 0:
		pathExpr = arg0.Path
		qExpr = arg1
	case arg1.Kind == sqlast.ScalarPath && arg1.Path != nil && arg1.Path.Source == 0 && len(arg1.Path.Segments) > 0:
		pathExpr = arg1.Path
		qExpr = arg0
	default:
		return "", 0, nil, false
	}
	if qExpr.Kind != sqlast.ScalarLiteral {
		return "", 0, nil, false
	}
	return string(pathExpr.AppendPointer(nil)), metric, qExpr, true
}

func compileHNSWQueryPlan(src string, sel *sqlast.SelectStmt) *hnswQueryPlan {
	if sel == nil || len(sel.From) != 1 || sel.From[0].Kind != sqlast.RelationTable {
		return nil
	}
	if sel.Set != nil || sel.With != nil || len(sel.GroupBy) != 0 ||
		sel.Having != nil || sel.Distinct || len(sel.Windows) != 0 ||
		(sel.Extensions != nil && len(sel.Extensions.DistinctOn) != 0) {
		return nil
	}
	if sel.Limit == nil {
		return nil
	}

	colPath, metric, qExpr, ok := extractHNSWDistanceOrder(sel)
	if !ok {
		return nil
	}

	plan := &hnswQueryPlan{
		tableName:       sel.From[0].Name,
		colPath:         colPath,
		metric:          metric,
		nullsFirst:      sel.OrderBy[0].Desc && sel.OrderBy[0].Nulls == sqlast.WindowNullsDefault,
		vecParamOrdinal: -1,
		limitOrdinal:    -1,
		offsetOrdinal:   -1,
	}

	switch qExpr.Value.Kind {
	case sqlast.OperandString:
		vec, err := ext.ParseVectorTextF32(nil, byteview.Bytes(qExpr.Value.Text))
		if err != nil || len(vec) == 0 {
			return nil
		}
		plan.constVec = vec
	case sqlast.OperandParam:
		plan.vecParamOrdinal = qExpr.Value.Ordinal
	default:
		return nil
	}

	switch sel.Limit.Kind {
	case sqlast.OperandNumber:
		n, err := strconv.Atoi(sel.Limit.Text)
		if err != nil || n < 0 {
			return nil
		}
		plan.constLimit = n
	case sqlast.OperandParam:
		plan.limitOrdinal = sel.Limit.Ordinal
	default:
		return nil
	}

	if sel.Offset != nil {
		switch sel.Offset.Kind {
		case sqlast.OperandNumber:
			n, err := strconv.Atoi(sel.Offset.Text)
			if err != nil || n < 0 {
				return nil
			}
			plan.constOffset = n
		case sqlast.OperandParam:
			plan.offsetOrdinal = sel.Offset.Ordinal
		default:
			return nil
		}
	}

	if sel.Where != nil {
		if fastPred, ok := compileHNSWFastPred(sel.Where); ok {
			plan.fastPred = fastPred
		}
		// Prepare a minimal filter-only query reusing the exact placeholder ordinals.
		// Projecting one lightweight path avoids activating statementScalar unless
		// the WHERE predicate itself uses scalar expressions.
		filterSel := &sqlast.SelectStmt{
			Columns: []sqlast.ResultColumn{{
				Path: &sqlast.PathExpr{
					Source:   0,
					Segments: []sqlast.Segment{{Key: "__hnsw_f"}},
				},
			}},
			From:   sel.From,
			Where:  sel.Where,
			Params: sel.Params,
		}
		filterStmt, err := query.PrepareParsedStatement(src, filterSel)
		if err != nil || filterStmt.RequiresCatalog() {
			if filterStmt != nil {
				filterStmt.Release()
			}
			return nil
		}
		plan.filterStmt = filterStmt
	}
	return plan
}

func bindHNSWIntOperand(constVal, ordinal int, args []any) (int, bool) {
	if ordinal < 0 {
		return constVal, true
	}
	if ordinal >= len(args) {
		return 0, false
	}
	n, ok := query.RowCountArgument(args[ordinal])
	return n, ok && n <= math.MaxInt32
}

func parseHNSWQueryVectorParam(dst []float32, arg any) ([]float32, bool) {
	switch v := arg.(type) {
	case string:
		vec, err := ext.ParseVectorTextF32(dst[:0], byteview.Bytes(v))
		if err != nil || len(vec) == 0 {
			return dst[:0], false
		}
		return vec, true
	case []byte:
		vec, err := ext.ParseVectorTextF32(dst[:0], v)
		if err != nil || len(vec) == 0 {
			return dst[:0], false
		}
		return vec, true
	case vibejson.RawValue:
		vec, err := ext.ParseVectorTextF32(dst[:0], v.Bytes())
		if err != nil || len(vec) == 0 {
			return dst[:0], false
		}
		return vec, true
	case []float32:
		if len(v) == 0 {
			return dst[:0], false
		}
		dst = append(dst[:0], v...)
		return dst, true
	default:
		return dst[:0], false
	}
}

// hnswFilterEval holds reusable per-connection state for zero-closure-alloc
// hybrid filtered HNSW search via SearchFilteredInto.
type hnswFilterEval struct {
	entry      *hnswIndexEntry
	table      *table
	snap       *durable.Snapshot
	fastPred   []hnswFastPredTerm
	filterStmt *query.Statement
	exec       query.Exec
	args       []any
	rawBuf     []byte
	rawSrc     query.ValidatedRawSource
	err        error
}

func (f *hnswFilterEval) match(docID uint64) bool {
	if f.err != nil {
		return false
	}
	if docID == 0 || docID >= uint64(len(f.entry.docIDToKey)) {
		return false
	}
	key := f.entry.docIDToKey[docID]
	if key == "" {
		return false
	}
	raw, found, err := snapshotAppendRawForTable(f.table, f.snap, f.rawBuf[:0], byteview.Bytes(key))
	f.rawBuf = raw
	if err != nil {
		f.err = err
		return false
	}
	if !found {
		return false
	}
	if len(f.fastPred) > 0 {
		if matched, ok := evalHNSWFastPred(f.fastPred, raw, f.args); ok {
			return matched
		}
	}
	f.rawSrc.Bind(raw)
	cursor, err := f.filterStmt.RunInto(&f.exec, query.FromValidatedRaw(&f.rawSrc), f.args)
	if err != nil {
		f.err = err
		return false
	}
	return cursor.Next()
}

// hnswQuerySource attempts to push an ORDER BY <distance> LIMIT K query straight
// into an HNSW index (SearchInto or SearchFilteredInto).
//
// Caller holds db.mu.RLock() (or owns a clean tx snapshot).
// Returns (source, used, needVectorExt, err). When used is false, the caller falls
// back transparently to the regular full-scan path.
func (c *conn) hnswQuerySource(
	ctx context.Context,
	plan *hnswQueryPlan,
	t *table,
	snap *durable.Snapshot,
	args []any,
) (query.Source, bool, bool, error) {
	if plan == nil || c.db == nil || c.db.hnsw == nil || t == nil {
		return query.Source{}, false, false, nil
	}
	entry := c.db.hnsw.lookupForQuery(plan.tableName, plan.colPath, plan.metric)
	if entry == nil {
		return query.Source{}, false, false, nil
	}

	limit, ok := bindHNSWIntOperand(plan.constLimit, plan.limitOrdinal, args)
	if !ok {
		return query.Source{}, false, false, nil
	}
	offset, ok := bindHNSWIntOperand(plan.constOffset, plan.offsetOrdinal, args)
	if !ok {
		return query.Source{}, false, false, nil
	}
	if limit == 0 {
		return query.FromSnapshot(store.Snapshot{}), true, false, nil
	}
	searchK := limit + offset
	if searchK <= 0 || searchK > hnswMaxEfSearch {
		return query.Source{}, false, false, nil
	}

	var qvec []float32
	if plan.vecParamOrdinal >= 0 {
		if plan.vecParamOrdinal >= len(args) {
			return query.Source{}, false, false, nil
		}
		var parsed bool
		c.hnswQueryVec, parsed = parseHNSWQueryVectorParam(c.hnswQueryVec, args[plan.vecParamOrdinal])
		if !parsed {
			return query.Source{}, false, false, nil
		}
		qvec = c.hnswQueryVec
	} else {
		qvec = plan.constVec
	}

	entry.mu.RLock()
	idx := entry.idx
	if idx == nil || len(qvec) != entry.meta.Dim {
		entry.mu.RUnlock()
		return query.Source{}, false, false, nil
	}
	if t.collection == nil && snap == nil {
		entry.mu.RUnlock()
		return query.FromSnapshot(store.Snapshot{}), true, false, nil
	}

	var ownSnap bool
	if snap == nil {
		if err := t.collection.SnapshotInto(&c.hnswSnap); err != nil {
			entry.mu.RUnlock()
			return query.Source{}, false, false, err
		}
		snap = &c.hnswSnap
		ownSnap = true
	}
	if ownSnap {
		defer c.hnswSnap.Close()
	}

	indexedCount := idx.Len()
	totalRows := int(snap.Len())
	if plan.nullsFirst && indexedCount < totalRows {
		entry.mu.RUnlock()
		return query.Source{}, false, false, nil
	}
	ef := c.effectiveHNSWEfSearch()

	var results []hnsw.SearchResult
	var searchErr error
	if plan.filterStmt == nil && entry.vvr1 != nil && !entry.vvr1Dirty {
		results, searchErr = entry.searchVVR1Into(qvec, searchK, ef, c.hnswResults[:0])
	} else if plan.filterStmt == nil && entry.rbqEx != nil && !entry.rbqDirty {
		results, searchErr = entry.searchRBQExInto(qvec, searchK, ef, c.hnswResults[:0])
	} else if plan.filterStmt == nil {
		results, searchErr = idx.SearchInto(qvec, searchK, ef, c.hnswResults[:0])
	} else {
		// For filtered hybrid queries, expand ef slightly when caller left it default
		// so selective filters retain high recall while keeping sub-ms latency.
		if ef <= 0 {
			ef = entry.meta.EfSearch
			if minFiltered := max(searchK*4, 128); ef < minFiltered {
				ef = minFiltered
			}
			if indexedCount > 0 && ef > indexedCount {
				ef = indexedCount
			}
		}
		c.hnswFilter.entry = entry
		c.hnswFilter.table = t
		c.hnswFilter.snap = snap
		c.hnswFilter.fastPred = plan.fastPred
		c.hnswFilter.filterStmt = plan.filterStmt
		c.hnswFilter.exec.Options = c.exec.Options
		c.hnswFilter.exec.Options.Workers = 1
		if c.db.extensions == nil || !c.db.extensions.IsEnabled("vector") {
			c.hnswFilter.exec.Options.Extensions = c.db.hnsw.vectorFallbackExt(c.db.extensions)
		}
		c.hnswFilter.args = args
		c.hnswFilter.err = nil
		if c.hnswFilterFn == nil {
			c.hnswFilterFn = c.hnswFilter.match
		}
		results, searchErr = idx.SearchFilteredInto(qvec, searchK, ef, c.hnswFilterFn, c.hnswResults[:0])
		filterErr := c.hnswFilter.err
		// Clear borrowed pointers so idle connections never pin snapshots/args.
		c.hnswFilter.entry = nil
		c.hnswFilter.table = nil
		c.hnswFilter.snap = nil
		c.hnswFilter.fastPred = nil
		c.hnswFilter.filterStmt = nil
		c.hnswFilter.args = nil
		c.hnswFilter.rawSrc.Bind(nil)
		if filterErr != nil {
			entry.mu.RUnlock()
			return query.Source{}, false, false, filterErr
		}
	}
	c.hnswResults = results
	if searchErr != nil {
		entry.mu.RUnlock()
		return query.Source{}, false, false, nil
	}
	// If the table contains unindexed NULL-vector rows and HNSW returned fewer
	// than searchK results, fall back so NULL-vector tail rows remain SQL-exact.
	if len(results) < searchK && indexedCount < totalRows {
		entry.mu.RUnlock()
		return query.Source{}, false, false, nil
	}

	c.pointDocs.Reset()
	document := c.pointRaw[:0]
	for i := range results {
		if i&31 == 0 {
			if err := contextCheckpoint(ctx); err != nil {
				c.pointRaw = document
				c.pointDocs.Reset()
				entry.mu.RUnlock()
				return query.Source{}, false, false, err
			}
		}
		docID := results[i].ID
		if docID == 0 || docID >= uint64(len(entry.docIDToKey)) {
			continue
		}
		key := entry.docIDToKey[docID]
		if key == "" {
			continue
		}
		var found bool
		var err error
		document, found, err = snapshotAppendRawForTable(t, snap, document[:0], byteview.Bytes(key))
		if err != nil {
			c.pointRaw = document
			c.pointDocs.Reset()
			entry.mu.RUnlock()
			return query.Source{}, false, false, err
		}
		if !found {
			continue
		}
		if _, err := c.pointDocs.Append(document); err != nil {
			c.pointRaw = document
			c.pointDocs.Reset()
			entry.mu.RUnlock()
			return query.Source{}, false, false, err
		}
	}
	c.pointRaw = document
	entry.mu.RUnlock()

	needVectorExt := c.db.extensions == nil || !c.db.extensions.IsEnabled("vector")
	return query.FromSegment(&c.pointDocs), true, needVectorExt, nil
}
