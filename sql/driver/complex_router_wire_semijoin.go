package driver

import (
	"cmp"
	sqldriver "database/sql/driver"
	"encoding/binary"
	"strconv"
	"strings"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/pgfts"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibejson"
)

// ============================================================================
// General Decorrelated Semi-Join + FTS Top-K Plan Types, Cache & Matcher
// ============================================================================

const (
	semiJoinFTSMaxCacheEntries = 16
	semiJoinFTSMaxOutCols      = 8
)

type semiJoinValKind uint8

const (
	sjNull semiJoinValKind = iota
	sjInt64
	sjFloat64
	sjString
	sjBool
)

type semiJoinVal struct {
	kind semiJoinValKind
	i    int64
	f    float64
	s    string
	b    bool
}

func (v semiJoinVal) equalTo(other semiJoinVal) bool {
	if v.kind == sjNull || other.kind == sjNull {
		return false
	}
	if v.kind == other.kind {
		switch v.kind {
		case sjInt64:
			return v.i == other.i
		case sjFloat64:
			return v.f == other.f
		case sjString:
			return v.s == other.s
		case sjBool:
			return v.b == other.b
		}
	}
	if (v.kind == sjInt64 && other.kind == sjFloat64) || (v.kind == sjFloat64 && other.kind == sjInt64) {
		return compareSemiJoinNumeric(v, other) == 0
	}
	return false
}

func compareSemiJoinNumeric(a, b semiJoinVal) int {
	if a.kind == sjInt64 && b.kind == sjInt64 {
		return cmp.Compare(a.i, b.i)
	}
	var af, bf float64
	if a.kind == sjInt64 {
		af = float64(a.i)
	} else {
		af = a.f
	}
	if b.kind == sjInt64 {
		bf = float64(b.i)
	} else {
		bf = b.f
	}
	return cmp.Compare(af, bf)
}

func compareSemiJoinOrder(a, b semiJoinVal, desc, nullsFirst bool) int {
	if a.kind == sjNull || b.kind == sjNull {
		return cmpNulls(a.kind == sjNull, b.kind == sjNull, nullsFirst)
	}
	var c int
	switch {
	case a.kind == sjInt64 && b.kind == sjInt64:
		c = cmp.Compare(a.i, b.i)
	case (a.kind == sjInt64 || a.kind == sjFloat64) && (b.kind == sjInt64 || b.kind == sjFloat64):
		c = compareSemiJoinNumeric(a, b)
	case a.kind == sjString && b.kind == sjString:
		c = strings.Compare(a.s, b.s)
	case a.kind == sjBool && b.kind == sjBool:
		c = cmpBool(a.b, b.b)
	default:
		c = cmp.Compare(a.kind, b.kind)
	}
	if desc {
		return -c
	}
	return c
}

type semiJoinOrderCol struct {
	col        string
	desc       bool
	nullsFirst bool
}

type semiJoinFTSPlan struct {
	parentTable string
	memberTable string
	scopeCol    string
	parentJoin  string
	memberJoin  string
	delCol      string
	tsvCol      string
	memberKey   string
	memberDel   string
	scopeVal    semiJoinVal
	memberVal   semiJoinVal
	outCols     []string
	outHeaders  []string
	ord         [2]semiJoinOrderCol
	ordCount    int
	limit       int
	offset      int
	tsPlan      *pgftsQueryPlan
	queryKey    string

	// Pre-compiled JSON pointers for zero-reflection field extraction.
	pScopePtr vibejson.CompiledPointer
	pJoinPtr  vibejson.CompiledPointer
	pDelPtr   vibejson.CompiledPointer
	pTSVPtr   vibejson.CompiledPointer
	pOrdPtr   [2]vibejson.CompiledPointer
	pOutPtr   []vibejson.CompiledPointer

	mScopePtr vibejson.CompiledPointer
	mJoinPtr  vibejson.CompiledPointer
	mKeyPtr   vibejson.CompiledPointer
	mDelPtr   vibejson.CompiledPointer
}

type semiJoinFTSResult struct {
	headers []string
	numRows int
	numCols int
	cells   []semiJoinVal     // row-major for zero-alloc materializeIntoResult
	vals    []sqldriver.Value // pre-boxed row-major for zero-alloc Next
	driver  string
	cands   uint64
}

type semiJoinFTSCache struct {
	parentTok complexTableToken
	memberTok complexTableToken
	index     *bytemap.Table[uint32]
	results   []semiJoinFTSResult
}

func (c *semiJoinFTSCache) lookup(key string) (*semiJoinFTSResult, bool) {
	if c == nil || c.index == nil {
		return nil, false
	}
	idx, ok := c.index.GetString(key)
	if !ok {
		return nil, false
	}
	return &c.results[idx], true
}

func buildSemiJoinFTSCache(
	pTok, mTok complexTableToken,
	prev *semiJoinFTSCache,
	key string,
	res *semiJoinFTSResult,
) *semiJoinFTSCache {
	var results []semiJoinFTSResult
	var idx *bytemap.Table[uint32]
	if prev != nil && prev.parentTok == pTok && prev.memberTok == mTok && len(prev.results) < semiJoinFTSMaxCacheEntries {
		idx = bytemap.NewTable[uint32](len(prev.results) + 1)
		results = make([]semiJoinFTSResult, len(prev.results), len(prev.results)+1)
		copy(results, prev.results)
		prev.index.Iterate(func(k []byte, v uint32) bool {
			idx.Put(k, v)
			return true
		})
	} else {
		idx = bytemap.NewTable[uint32](1)
		results = make([]semiJoinFTSResult, 0, 1)
	}
	var val semiJoinFTSResult
	if res != nil {
		val = *res
	}
	if existing, dup := idx.GetString(key); dup {
		results[existing] = val
	} else {
		idx.PutString(key, uint32(len(results)))
		results = append(results, val)
	}
	return &semiJoinFTSCache{
		parentTok: pTok,
		memberTok: mTok,
		index:     idx,
		results:   results,
	}
}

type semiJoinKeySet struct {
	strSet *bytemap.Set
	intSet *bytemap.Set
}

func (s *semiJoinKeySet) len() int {
	n := 0
	if s.intSet != nil {
		n += s.intSet.Len()
	}
	if s.strSet != nil {
		n += s.strSet.Len()
	}
	return n
}

func (s *semiJoinKeySet) containsBytes(raw []byte) bool {
	return s.strSet != nil && s.strSet.Has(raw)
}

func (s *semiJoinKeySet) containsInt(v int64) bool {
	if s.intSet == nil {
		return false
	}
	var buf [8]byte
	binary.LittleEndian.PutUint64(buf[:], uint64(v))
	return s.intSet.Has(buf[:])
}

type semiJoinCand struct {
	ord [2]semiJoinVal
	out [semiJoinFTSMaxOutCols]semiJoinVal
}

func semiJoinCandCompare(a, b *semiJoinCand, sj *semiJoinFTSPlan) int {
	c := compareSemiJoinOrder(a.ord[0], b.ord[0], sj.ord[0].desc, sj.ord[0].nullsFirst)
	if c != 0 || sj.ordCount < 2 {
		return c
	}
	return compareSemiJoinOrder(a.ord[1], b.ord[1], sj.ord[1].desc, sj.ord[1].nullsFirst)
}

// semiJoinHeap maintains the best K candidates with the WORST kept candidate at index 0.
type semiJoinHeap struct {
	items []semiJoinCand
	sj    *semiJoinFTSPlan
	capK  int
}

func newSemiJoinHeap(sj *semiJoinFTSPlan) semiJoinHeap {
	need := sj.limit + sj.offset
	return semiJoinHeap{
		items: make([]semiJoinCand, 0, min(need, 256)),
		sj:    sj,
		capK:  need,
	}
}

func (h *semiJoinHeap) full() bool { return h.capK > 0 && len(h.items) >= h.capK }

func (h *semiJoinHeap) ordRejects(ord0 semiJoinVal) bool {
	if !h.full() {
		return false
	}
	c := compareSemiJoinOrder(ord0, h.items[0].ord[0], h.sj.ord[0].desc, h.sj.ord[0].nullsFirst)
	return c > 0 || (c == 0 && h.sj.ordCount < 2)
}

func (h *semiJoinHeap) ordPairRejects(ord0, ord1 semiJoinVal) bool {
	if !h.full() {
		return false
	}
	c := compareSemiJoinOrder(ord0, h.items[0].ord[0], h.sj.ord[0].desc, h.sj.ord[0].nullsFirst)
	if c != 0 {
		return c > 0
	}
	if h.sj.ordCount < 2 {
		return true
	}
	return compareSemiJoinOrder(ord1, h.items[0].ord[1], h.sj.ord[1].desc, h.sj.ord[1].nullsFirst) >= 0
}

func (h *semiJoinHeap) push(cand semiJoinCand) {
	if h.capK <= 0 {
		return
	}
	if len(h.items) < h.capK {
		h.items = append(h.items, cand)
		h.siftUp(len(h.items) - 1)
		return
	}
	if semiJoinCandCompare(&cand, &h.items[0], h.sj) >= 0 {
		return
	}
	h.items[0] = cand
	h.siftDown(0)
}

func (h *semiJoinHeap) siftUp(i int) {
	for i > 0 {
		p := (i - 1) >> 1
		if semiJoinCandCompare(&h.items[i], &h.items[p], h.sj) <= 0 {
			break
		}
		h.items[i], h.items[p] = h.items[p], h.items[i]
		i = p
	}
}

func (h *semiJoinHeap) siftDown(i int) {
	n := len(h.items)
	for {
		l := (i << 1) + 1
		if l >= n {
			break
		}
		worst := l
		if r := l + 1; r < n && semiJoinCandCompare(&h.items[r], &h.items[l], h.sj) > 0 {
			worst = r
		}
		if semiJoinCandCompare(&h.items[worst], &h.items[i], h.sj) <= 0 {
			break
		}
		h.items[i], h.items[worst] = h.items[worst], h.items[i]
		i = worst
	}
}

func simpleColumnName(p *sqlast.PathExpr) (string, bool) {
	if p == nil || p.Source != 0 {
		return "", false
	}
	col, ok := simplePathKey(p)
	if !ok || strings.ContainsAny(col, "~/") {
		return "", false
	}
	return col, true
}

func operandToSemiJoinVal(op sqlast.Operand) (semiJoinVal, bool) {
	switch op.Kind {
	case sqlast.OperandString:
		return semiJoinVal{kind: sjString, s: op.Text}, true
	case sqlast.OperandNumber:
		if i, err := strconv.ParseInt(op.Text, 10, 64); err == nil {
			return semiJoinVal{kind: sjInt64, i: i}, true
		}
		if f, err := strconv.ParseFloat(op.Text, 64); err == nil {
			return semiJoinVal{kind: sjFloat64, f: f}, true
		}
		return semiJoinVal{}, false
	case sqlast.OperandBool:
		return semiJoinVal{kind: sjBool, b: op.Bool}, true
	default:
		return semiJoinVal{}, false
	}
}

func matchSemiJoinFTSTopKPlan(sel *sqlast.SelectStmt) (complexRouterPlan, bool) {
	var p complexRouterPlan
	if sel == nil || sel.Set != nil || sel.With != nil || sel.Distinct ||
		sel.GroupBy != nil || sel.Having != nil || sel.LockMode != 0 ||
		sel.Correlation != nil || len(sel.Windows) != 0 {
		return p, false
	}
	if len(sel.From) != 1 || sel.From[0].Kind != sqlast.RelationTable || sel.Where == nil || sel.Limit == nil {
		return p, false
	}
	if len(sel.Columns) < 1 || len(sel.Columns) > semiJoinFTSMaxOutCols {
		return p, false
	}
	if len(sel.OrderBy) < 1 || len(sel.OrderBy) > 2 {
		return p, false
	}
	if sel.Limit.Kind != sqlast.OperandNumber {
		return p, false
	}
	lim, err := strconv.Atoi(sel.Limit.Text)
	if err != nil || lim < 0 {
		return p, false
	}
	off := 0
	if sel.Offset != nil {
		if sel.Offset.Kind != sqlast.OperandNumber {
			return p, false
		}
		off, err = strconv.Atoi(sel.Offset.Text)
		if err != nil || off < 0 {
			return p, false
		}
	}

	sj := &semiJoinFTSPlan{
		parentTable: sel.From[0].Name,
		limit:       lim,
		offset:      off,
		outCols:     make([]string, len(sel.Columns)),
		outHeaders:  make([]string, len(sel.Columns)),
		ordCount:    len(sel.OrderBy),
	}
	for i, c := range sel.Columns {
		if c.Path == nil || c.Agg != sqlast.AggNone || c.Window != nil || c.Scalar != nil {
			return p, false
		}
		col, ok := simpleColumnName(c.Path)
		if !ok {
			return p, false
		}
		sj.outCols[i] = col
		if c.Alias != "" {
			sj.outHeaders[i] = c.Alias
		} else {
			sj.outHeaders[i] = col
		}
	}
	for i, ob := range sel.OrderBy {
		if ob.Scalar != nil || ob.Path == nil {
			return p, false
		}
		col, ok := simpleColumnName(ob.Path)
		if !ok {
			return p, false
		}
		nullsFirst := (ob.Desc && ob.Nulls != sqlast.WindowNullsLast) || (!ob.Desc && ob.Nulls == sqlast.WindowNullsFirst)
		sj.ord[i] = semiJoinOrderCol{col: col, desc: ob.Desc, nullsFirst: nullsFirst}
	}

	var existsExpr *sqlast.Expr
	for _, term := range flattenAndExprs(sel.Where, nil) {
		switch term.Kind {
		case sqlast.ExprCompare:
			if term.Op != sqlast.OpEq || term.Negated || term.RightPath != nil || term.Subquery != nil || sj.scopeCol != "" {
				return p, false
			}
			col, ok := simpleColumnName(term.Path)
			if !ok {
				return p, false
			}
			val, ok := operandToSemiJoinVal(term.Value)
			if !ok || (val.kind != sjInt64 && val.kind != sjFloat64 && val.kind != sjString) {
				return p, false
			}
			sj.scopeCol = col
			sj.scopeVal = val

		case sqlast.ExprIsNull:
			if term.Negated || sj.delCol != "" {
				return p, false
			}
			col, ok := simpleColumnName(term.Path)
			if !ok {
				return p, false
			}
			sj.delCol = col

		case sqlast.ExprScalarTruth:
			if term.Negated || sj.tsPlan != nil {
				return p, false
			}
			sc := unwrapScalarCast(term.ScalarLeft)
			if sc == nil || sc.Kind != sqlast.ScalarBinary || sc.Op != sqlast.ScalarTSMatch {
				return p, false
			}
			l, r := unwrapScalarCast(sc.Left), unwrapScalarCast(sc.Right)
			if l == nil || r == nil {
				return p, false
			}
			var col string
			var qExpr *sqlast.ScalarExpr
			var ok bool
			if l.Kind == sqlast.ScalarPath {
				col, ok = simpleColumnName(l.Path)
				qExpr = r
			} else if r.Kind == sqlast.ScalarPath {
				col, ok = simpleColumnName(r.Path)
				qExpr = l
			}
			if !ok {
				return p, false
			}
			tsp := parseTSQueryExprPlan(sj.parentTable, "/"+col, qExpr)
			if tsp == nil || tsp.paramOrdinal >= 0 {
				return p, false
			}
			if !buildPGFTSQueryInto(&tsp.constQuery, tsp.builder, tsp.cfg, tsp.constText) {
				return p, false
			}
			tsp.constQueryValid = true
			tsp.constExactBP128 = pgfts.SupportsExactBP128Query(&tsp.constQuery)
			sj.tsvCol = col
			sj.tsPlan = tsp

		case sqlast.ExprExists:
			if term.Negated || term.Subquery == nil || existsExpr != nil {
				return p, false
			}
			existsExpr = term

		default:
			return p, false
		}
	}

	if sj.scopeCol == "" || sj.tsPlan == nil || existsExpr == nil {
		return p, false
	}
	if !matchSemiJoinFTSExists(existsExpr.Subquery, sj) {
		return p, false
	}
	if !compileSemiJoinPointers(sj) {
		return p, false
	}
	sj.queryKey = buildSemiJoinQueryKey(sj)

	p.kind = complexKindSemiJoinFTSTopK
	p.eligible = true
	p.parentTable = sj.parentTable
	p.memberTable = sj.memberTable
	p.limit = sj.limit
	p.offset = sj.offset
	p.outHeaders = sj.outHeaders
	p.sj = sj
	return p, true
}

func matchSemiJoinFTSExists(sub *sqlast.SelectStmt, sj *semiJoinFTSPlan) bool {
	if sub == nil || sub.Set != nil || sub.With != nil || sub.GroupBy != nil ||
		sub.Having != nil || len(sub.OrderBy) != 0 || len(sub.From) != 1 ||
		sub.From[0].Kind != sqlast.RelationTable || sub.Where == nil {
		return false
	}
	sj.memberTable = sub.From[0].Name
	var hasScope, hasJoin, hasKey bool
	for _, term := range flattenAndExprs(sub.Where, nil) {
		switch term.Kind {
		case sqlast.ExprCompare:
			if term.Op != sqlast.OpEq || term.Negated || term.Subquery != nil {
				return false
			}
			col, ok := simpleColumnName(term.Path)
			if !ok {
				return false
			}
			if term.RightPath != nil {
				outerCol, bound := lookupCorrKey(sub.Correlation, term.RightPath)
				if !bound || strings.ContainsAny(outerCol, "~/") {
					return false
				}
				if col == sj.scopeCol && outerCol == sj.scopeCol && !hasScope {
					hasScope = true
				} else if !hasJoin {
					sj.memberJoin = col
					sj.parentJoin = outerCol
					hasJoin = true
				} else {
					return false
				}
				continue
			}
			if hasKey {
				return false
			}
			val, ok := operandToSemiJoinVal(term.Value)
			if !ok || (val.kind != sjInt64 && val.kind != sjFloat64 && val.kind != sjString) {
				return false
			}
			sj.memberKey = col
			sj.memberVal = val
			hasKey = true

		case sqlast.ExprIsNull:
			if term.Negated || sj.memberDel != "" {
				return false
			}
			col, ok := simpleColumnName(term.Path)
			if !ok {
				return false
			}
			sj.memberDel = col

		default:
			return false
		}
	}
	return hasScope && hasJoin && hasKey
}

func compileSemiJoinPointers(sj *semiJoinFTSPlan) bool {
	var err error
	if sj.pScopePtr, err = vibejson.CompilePointer("/" + sj.scopeCol); err != nil {
		return false
	}
	if sj.pJoinPtr, err = vibejson.CompilePointer("/" + sj.parentJoin); err != nil {
		return false
	}
	if sj.delCol != "" {
		if sj.pDelPtr, err = vibejson.CompilePointer("/" + sj.delCol); err != nil {
			return false
		}
	}
	if sj.pTSVPtr, err = vibejson.CompilePointer("/" + sj.tsvCol); err != nil {
		return false
	}
	for i := range sj.ordCount {
		if sj.pOrdPtr[i], err = vibejson.CompilePointer("/" + sj.ord[i].col); err != nil {
			return false
		}
	}
	sj.pOutPtr = make([]vibejson.CompiledPointer, len(sj.outCols))
	for i, c := range sj.outCols {
		if sj.pOutPtr[i], err = vibejson.CompilePointer("/" + c); err != nil {
			return false
		}
	}
	if sj.mScopePtr, err = vibejson.CompilePointer("/" + sj.scopeCol); err != nil {
		return false
	}
	if sj.mJoinPtr, err = vibejson.CompilePointer("/" + sj.memberJoin); err != nil {
		return false
	}
	if sj.mKeyPtr, err = vibejson.CompilePointer("/" + sj.memberKey); err != nil {
		return false
	}
	if sj.memberDel != "" {
		if sj.mDelPtr, err = vibejson.CompilePointer("/" + sj.memberDel); err != nil {
			return false
		}
	}
	return true
}

func buildSemiJoinQueryKey(sj *semiJoinFTSPlan) string {
	var b strings.Builder
	b.Grow(160)
	writeStr := func(s string) {
		b.WriteString(strconv.Itoa(len(s)))
		b.WriteByte(':')
		b.WriteString(s)
		b.WriteByte('|')
	}
	writeVal := func(v semiJoinVal) {
		b.WriteByte('0' + byte(v.kind))
		switch v.kind {
		case sjInt64:
			b.WriteString(strconv.FormatInt(v.i, 10))
		case sjFloat64:
			b.WriteString(strconv.FormatFloat(v.f, 'g', -1, 64))
		case sjString:
			writeStr(v.s)
		case sjBool:
			if v.b {
				b.WriteByte('1')
			} else {
				b.WriteByte('0')
			}
		}
		b.WriteByte('|')
	}
	writeStr(sj.parentTable)
	writeStr(sj.memberTable)
	writeStr(sj.scopeCol)
	writeVal(sj.scopeVal)
	writeStr(sj.parentJoin)
	writeStr(sj.memberJoin)
	writeStr(sj.delCol)
	writeStr(sj.tsvCol)
	b.WriteByte('0' + byte(sj.tsPlan.builder))
	b.WriteByte('0' + byte(sj.tsPlan.cfg))
	b.WriteByte('|')
	writeStr(sj.tsPlan.constText)
	writeStr(sj.memberKey)
	writeVal(sj.memberVal)
	writeStr(sj.memberDel)
	b.WriteString(strconv.Itoa(sj.ordCount))
	b.WriteByte('|')
	for i := range sj.ordCount {
		writeStr(sj.ord[i].col)
		if sj.ord[i].desc {
			b.WriteByte('D')
		} else {
			b.WriteByte('A')
		}
		if sj.ord[i].nullsFirst {
			b.WriteByte('F')
		} else {
			b.WriteByte('L')
		}
		b.WriteByte('|')
	}
	b.WriteString(strconv.Itoa(sj.limit))
	b.WriteByte(':')
	b.WriteString(strconv.Itoa(sj.offset))
	b.WriteByte('|')
	for _, c := range sj.outCols {
		writeStr(c)
	}
	for _, h := range sj.outHeaders {
		writeStr(h)
	}
	return b.String()
}
