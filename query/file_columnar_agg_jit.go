package query

import (
	"bytes"
	"math"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/thesyncim/vibecodec/columnbatch"
	exprjit "github.com/thesyncim/vibeexpr"
	"github.com/thesyncim/vibejson/x/byteview"
	"github.com/thesyncim/vibemem/memlife"
)

func getVCSDInstantJIT() *TieredExprExecutor {
	return SharedExprJIT()
}

var (
	exprjitI64CmpOps = [6]exprjit.Op{Eq: exprjit.OpEq, Ne: exprjit.OpNe, Lt: exprjit.OpLt, Le: exprjit.OpLe, Gt: exprjit.OpGt, Ge: exprjit.OpGe}
	exprjitF64CmpOps = [6]exprjit.Op{Eq: exprjit.OpF64Eq, Ne: exprjit.OpF64Ne, Lt: exprjit.OpF64Lt, Le: exprjit.OpF64Le, Gt: exprjit.OpF64Gt, Ge: exprjit.OpF64Ge}
)

func exprjitCmpOp(op Op, isF64 bool) (exprjit.Op, bool) {
	if int(op) >= len(exprjitI64CmpOps) {
		return exprjit.OpInvalid, false
	}
	jOp := exprjitI64CmpOps[op]
	if isF64 {
		jOp = exprjitF64CmpOps[op]
	}
	return jOp, jOp != exprjit.OpInvalid
}

var strView16CmpOps = [6]exprjit.StrView16Op{Eq: exprjit.StrOpEq, Ne: exprjit.StrOpNe, Lt: exprjit.StrOpLt, Le: exprjit.StrOpLe, Gt: exprjit.StrOpGt, Ge: exprjit.StrOpGe}

func isStrViewCaseInsensitive(op exprjit.StrView16Op) bool {
	return op == exprjit.StrOpIEq || op == exprjit.StrOpIPrefix || op == exprjit.StrOpIContains
}

// parseSimpleStrViewLike classifies a SQL LIKE/ILIKE pattern into an exact,
// prefix, or substring StringView16 opcode. Patterns containing '_', '\',
// leading-only '%suf', or interior '%' return ok=false.
func parseSimpleStrViewLike(pattern string, insensitive bool) (exprjit.StrView16Op, string, bool) {
	if len(pattern) == 0 {
		return exprjit.StrOpEq, "", true
	}
	leadPct := pattern[0] == '%'
	trailPct := pattern[len(pattern)-1] == '%'
	if leadPct && len(pattern) == 1 {
		return exprjit.StrOpPrefix, "", true
	}
	if leadPct && !trailPct {
		return exprjit.StrOpNone, "", false
	}
	start, end := 0, len(pattern)
	if leadPct {
		start = 1
	}
	if trailPct {
		end = len(pattern) - 1
	}
	inner := pattern[start:end]
	for i := 0; i < len(inner); i++ {
		switch inner[i] {
		case '%', '_', '\\':
			return exprjit.StrOpNone, "", false
		}
	}
	if len(inner) == 0 {
		// Pattern "%%" matches every non-null string regardless of case.
		return exprjit.StrOpPrefix, "", true
	}
	switch {
	case leadPct && trailPct:
		if insensitive {
			return exprjit.StrOpIContains, inner, true
		}
		return exprjit.StrOpContains, inner, true
	case trailPct:
		if insensitive {
			return exprjit.StrOpIPrefix, inner, true
		}
		return exprjit.StrOpPrefix, inner, true
	default:
		if insensitive {
			return exprjit.StrOpIEq, inner, true
		}
		return exprjit.StrOpEq, inner, true
	}
}

func strView16OpOf(w *compiledPredicate) (exprjit.StrView16Op, []byte, bool) {
	if w == nil || w.sem != semanticDefault {
		return exprjit.StrOpNone, nil, false
	}
	if len(w.kids) == 0 {
		if w.kind == predCmp && w.lit.kind == kindString && int(w.op) < len(strView16CmpOps) {
			if w.insensitive {
				if w.op == Eq {
					return exprjit.StrOpIEq, byteview.Bytes(w.lit.sval), true
				}
				return exprjit.StrOpNone, nil, false
			}
			if op := strView16CmpOps[w.op]; op != exprjit.StrOpNone {
				return op, byteview.Bytes(w.lit.sval), true
			}
		} else if w.kind == predLike {
			if op, tgt, ok := parseSimpleStrViewLike(w.pattern, w.insensitive); ok {
				return op, byteview.Bytes(tgt), true
			}
		} else if w.kind == predIsNull {
			return exprjit.StrOpIsNull, nil, true
		}
	} else if w.kind == predNot && len(w.kids) == 1 && w.kids[0].kind == predIsNull && w.kids[0].sem == semanticDefault {
		return exprjit.StrOpIsNotNull, nil, true
	}
	return exprjit.StrOpNone, nil, false
}

var (
	vcsdStrView16Mu    sync.Mutex
	vcsdStrView16Cache [exprjit.StrOpIContains + 1][2]atomic.Pointer[exprjit.CompiledStrView16]
)

func getVCSDStrView16(op exprjit.StrView16Op, filterIndices bool) *exprjit.CompiledStrView16 {
	if op <= exprjit.StrOpNone || int(op) >= len(vcsdStrView16Cache) {
		return nil
	}
	si, sink := 0, exprjit.SinkCount
	if filterIndices {
		si, sink = 1, exprjit.SinkFilterIndices
	}
	if cp := vcsdStrView16Cache[op][si].Load(); cp != nil {
		return cp
	}
	vcsdStrView16Mu.Lock()
	defer vcsdStrView16Mu.Unlock()
	if cp := vcsdStrView16Cache[op][si].Load(); cp != nil {
		return cp
	}
	cp, err := exprjit.CompileStrView16(exprjit.StrView16Query{Op: op, Sink: sink})
	if err != nil {
		return nil
	}
	vcsdStrView16Cache[op][si].Store(cp)
	return cp
}

func (p *plan) matchColumnarAggSinks() (hasVal, hasMinMax, hasSumOrAvg, hasCountStar bool, valNumPath int, ok bool) {
	valNumPath = -1
	if p == nil || len(p.columns) == 0 {
		return false, false, false, false, -1, false
	}
	for _, pc := range p.columns {
		switch pc.agg {
		case aggCount:
			if pc.value >= 0 {
				return false, false, false, false, -1, false
			}
			hasCountStar = true
		case aggSum, aggAvg, aggMin, aggMax:
			if pc.num < 0 || pc.num >= len(p.numPaths) {
				return false, false, false, false, -1, false
			}
			if !hasVal {
				hasVal, valNumPath = true, pc.num
			} else if valNumPath != pc.num {
				return false, false, false, false, -1, false
			}
			if pc.agg == aggMin || pc.agg == aggMax {
				hasMinMax = true
			}
			if pc.agg == aggSum || pc.agg == aggAvg {
				hasSumOrAvg = true
			}
		default:
			return false, false, false, false, -1, false
		}
	}
	return hasVal, hasMinMax, hasSumOrAvg, hasCountStar, valNumPath, true
}

func (p *plan) matchVCSDAggSinks() (hasVal, hasMinMax, hasCountStar bool, valNumPath int, ok bool) {
	if p == nil || p.where == nil {
		return false, false, false, -1, false
	}
	hasVal, hasMinMax, _, hasCountStar, valNumPath, ok = p.matchColumnarAggSinks()
	return hasVal, hasMinMax, hasCountStar, valNumPath, ok
}

func columnarAggJITSink(valType columnbatch.ColType, hasMinMax bool) exprjit.SinkKind {
	switch {
	case valType == columnbatch.TypeFloat64 && hasMinMax:
		return exprjit.SinkMinMaxSumCountF64
	case valType == columnbatch.TypeFloat64:
		return exprjit.SinkSumF64
	case hasMinMax:
		return exprjit.SinkMinMaxSumCount
	default:
		return exprjit.SinkSumI64
	}
}

func collectVCSDWhereSlots(w *compiledPredicate, valToBatch []int, slots []int, n *int) bool {
	if w == nil || w.sem != semanticDefault {
		return false
	}
	add := func(vp int) bool {
		if vp < 0 || vp >= len(valToBatch) {
			return false
		}
		s := valToBatch[vp]
		if s < 0 {
			return false
		}
		if slices.Index(slots[:*n], s) < 0 {
			if *n >= len(slots) {
				return false
			}
			slots[*n] = s
			*n++
		}
		return true
	}
	switch w.kind {
	case predCmp, predIn, predIsNull:
		return add(w.col)
	case predLike:
		if _, _, ok := parseSimpleStrViewLike(w.pattern, w.insensitive); ok {
			return add(w.col)
		}
		return false
	case predCmpPath:
		return add(w.col) && add(w.slot)
	case predNot:
		return len(w.kids) == 1 && collectVCSDWhereSlots(w.kids[0], valToBatch, slots, n)
	case predAnd, predOr:
		if len(w.kids) == 0 {
			return false
		}
		for _, k := range w.kids {
			if !collectVCSDWhereSlots(k, valToBatch, slots, n) {
				return false
			}
		}
		return true
	}
	return false
}

type compressedColMeta struct {
	forBase [4]int64
	forBW   [4]uint8
	isALP   [4]bool
	alpFac  [4]uint8
}

var vcsdColNodeIdxInit = [exprjit.MaxCols]int32{
	-1, -1, -1, -1, -1, -1, -1, -1,
	-1, -1, -1, -1, -1, -1, -1, -1,
	-1, -1, -1, -1, -1, -1, -1, -1,
	-1, -1, -1, -1, -1, -1, -1, -1,
}

var vcsdInt8Neg1Init = [exprjit.MaxCols]int8{
	-1, -1, -1, -1, -1, -1, -1, -1,
	-1, -1, -1, -1, -1, -1, -1, -1,
	-1, -1, -1, -1, -1, -1, -1, -1,
	-1, -1, -1, -1, -1, -1, -1, -1,
}

func isVCSDInt64Like(t columnbatch.ColType) bool {
	return t == columnbatch.TypeInt64 || t == columnbatch.TypeDecimal || t == columnbatch.TypeBool
}

// decimalLitToScaledI64 converts a SQL numeric literal into an unscaled int64
// comparison against a TypeDecimal column of the given fixed scale.
// Fractional digits beyond scale use exact floor/ceil rewriting for <, <=, >, >=
// (including negative values) and return ok=false for inexact =, !=, scientific
// notation, negative/huge scale, or int64 overflow.
func decimalLitToScaledI64(lit scalar, scale int8, op Op) (int64, exprjit.Op, bool) {
	if scale < 0 || scale > 18 || lit.kind != kindNumber {
		return 0, exprjit.OpInvalid, false
	}
	jOp, okOp := exprjitCmpOp(op, false)
	if !okOp {
		return 0, exprjit.OpInvalid, false
	}
	if lit.isInt {
		v := lit.ival
		for range int(scale) {
			if v > math.MaxInt64/10 || v < math.MinInt64/10 {
				return 0, exprjit.OpInvalid, false
			}
			v *= 10
		}
		return v, jOp, true
	}
	num := lit.num
	if len(num) == 0 {
		return 0, exprjit.OpInvalid, false
	}
	neg, i := false, 0
	switch num[0] {
	case '-':
		neg, i = true, 1
	case '+':
		i = 1
	}
	if i >= len(num) {
		return 0, exprjit.OpInvalid, false
	}
	maxMag := uint64(math.MaxInt64)
	if neg {
		maxMag = uint64(1) << 63
	}
	var acc uint64
	seenDot, seenDigit, hasExtraNonZero := false, false, false
	fracUsed := 0
	for ; i < len(num); i++ {
		c := num[i]
		if c == '.' {
			if seenDot {
				return 0, exprjit.OpInvalid, false
			}
			seenDot = true
			continue
		}
		if c < '0' || c > '9' {
			return 0, exprjit.OpInvalid, false
		}
		seenDigit = true
		d := uint64(c - '0')
		if seenDot {
			if fracUsed >= int(scale) {
				if d != 0 {
					hasExtraNonZero = true
				}
				continue
			}
			fracUsed++
		}
		if acc > (maxMag-d)/10 {
			return 0, exprjit.OpInvalid, false
		}
		acc = acc*10 + d
	}
	if !seenDigit {
		return 0, exprjit.OpInvalid, false
	}
	for fracUsed < int(scale) {
		if acc > maxMag/10 {
			return 0, exprjit.OpInvalid, false
		}
		acc *= 10
		fracUsed++
	}
	if !hasExtraNonZero {
		if neg {
			if acc == uint64(1)<<63 {
				return math.MinInt64, jOp, true
			}
			return -int64(acc), jOp, true
		}
		return int64(acc), jOp, true
	}
	switch op {
	case Lt, Le:
		if !neg {
			return int64(acc), exprjit.OpLe, true
		}
		if acc > math.MaxInt64 {
			return 0, exprjit.OpInvalid, false
		}
		if acc == math.MaxInt64 {
			return math.MinInt64, exprjit.OpLe, true
		}
		return -int64(acc + 1), exprjit.OpLe, true
	case Gt, Ge:
		if !neg {
			if acc >= math.MaxInt64 {
				return 0, exprjit.OpInvalid, false
			}
			return int64(acc + 1), exprjit.OpGe, true
		}
		if acc == uint64(1)<<63 {
			return math.MinInt64, exprjit.OpGe, true
		}
		return -int64(acc), exprjit.OpGe, true
	default:
		return 0, exprjit.OpInvalid, false
	}
}

const vcsdMaxStrProbeLits = 16384

type vcsdStrProbeCache struct {
	tbl     exprjit.StrProbeTable
	arena   []byte
	offs    []uint32
	litsBuf [][]byte
}

func (c *vcsdStrProbeCache) matches(lits []scalar, nonNullCount int) bool {
	if len(c.offs)-1 != nonNullCount {
		return false
	}
	j := 0
	for _, l := range lits {
		if l.kind == kindNull {
			continue
		}
		lo, hi := c.offs[j], c.offs[j+1]
		if !bytes.Equal(byteview.Bytes(l.sval), c.arena[lo:hi]) {
			return false
		}
		j++
	}
	return true
}

func (c *vcsdStrProbeCache) rebuild(lits []scalar, nonNullCount int) {
	total := 0
	for _, l := range lits {
		if l.kind != kindNull {
			total += len(l.sval)
		}
	}
	if cap(c.arena) < total {
		c.arena = make([]byte, 0, total)
	}
	arena := c.arena[:0]
	if cap(c.offs) < nonNullCount+1 {
		c.offs = make([]uint32, 0, nonNullCount+1)
	}
	offs := c.offs[:0]
	offs = append(offs, 0)
	for _, l := range lits {
		if l.kind != kindNull {
			arena = append(arena, byteview.Bytes(l.sval)...)
			offs = append(offs, uint32(len(arena)))
		}
	}
	c.arena = arena
	c.offs = offs
	if cap(c.litsBuf) < nonNullCount {
		c.litsBuf = make([][]byte, nonNullCount)
	}
	buf := c.litsBuf[:nonNullCount]
	for i := range nonNullCount {
		buf[i] = arena[offs[i]:offs[i+1]]
	}
	exprjit.BuildStrProbeTableInto(&c.tbl, buf)
}

type vcsdJITScratch struct {
	slots       [exprjit.MaxCols]int
	types       [exprjit.MaxCols]columnbatch.ColType
	scales      [exprjit.MaxCols]int8
	strColSlot  [exprjit.MaxCols]int8
	strAllASCII uint8
	bytesMode   [exprjit.MaxCols]uint8
	sidecar     [exprjit.MaxCols]ColumnarSidecarKind
	uuidLoIdx   [exprjit.MaxCols]int8
	nColsUsed   int
	cols        [exprjit.MaxCols]*vcsdCachedCol
	probeKeys   [exprjit.MaxProbeTables][]int64
	probeOcc    [exprjit.MaxProbeTables][]uint64
	bitsets     [exprjit.MaxBitsets][]uint64
	strProbes   [exprjit.MaxStrProbeTables]vcsdStrProbeCache
	nodesBuf    [exprjit.MaxOps]exprjit.Node
	in          exprjit.EvalInput
	res         exprjit.EvalResult
}

var vcsdJITPool = memlife.NewPool(
	func() *vcsdJITScratch {
		s := &vcsdJITScratch{}
		s.uuidLoIdx = vcsdInt8Neg1Init
		return s
	},
	func(s *vcsdJITScratch) bool {
		clear(s.scales[:])
		clear(s.strColSlot[:])
		clear(s.bytesMode[:])
		clear(s.sidecar[:])
		s.uuidLoIdx = vcsdInt8Neg1Init
		s.nColsUsed = 0
		clear(s.cols[:])
		s.strAllASCII = 0
		s.in = exprjit.EvalInput{}
		s.res = exprjit.EvalResult{}
		return true
	},
)

func bindVCSDCachedCols(s *vcsdJITScratch, cols []*vcsdCachedCol) bool {
	nStr := 0
	s.strAllASCII = 0
	for i, c := range cols {
		s.strColSlot[i] = -1
		s.scales[i] = 0
		switch c.colType {
		case columnbatch.TypeInt64, columnbatch.TypeDecimal, columnbatch.TypeBool:
			s.types[i] = c.colType
			s.scales[i] = c.scale
			s.in.Cols[i] = c.vals
			if c.hasNulls {
				s.in.ColNulls[i] = c.nulls
			} else {
				s.in.ColNoNullMask |= uint32(1) << uint(i)
			}
		case columnbatch.TypeFloat64:
			if c.hasNaN {
				return false
			}
			s.types[i] = c.colType
			s.in.F64Cols[i] = c.f64
			if c.hasNulls {
				s.in.ColNulls[i] = c.nulls
			} else {
				s.in.ColNoNullMask |= uint32(1) << uint(i)
			}
		case columnbatch.TypeBytes:
			if nStr >= exprjit.MaxStrViewCols {
				return false
			}
			s.types[i] = c.colType
			s.strColSlot[i] = int8(nStr)
			s.in.StrViewCols[nStr] = c.strViews
			s.in.StrViewArenas[nStr] = c.strArena
			if c.hasNulls {
				s.in.StrViewNulls[nStr] = c.nulls
			}
			if c.allASCII {
				s.strAllASCII |= uint8(1) << uint(nStr)
			}
			nStr++
		default:
			return false
		}
	}
	return true
}

func vcsdColRowCount(c *vcsdCachedCol, t columnbatch.ColType) int {
	switch t {
	case columnbatch.TypeFloat64:
		return len(c.f64)
	case columnbatch.TypeBytes:
		return len(c.strViews)
	default:
		return len(c.vals)
	}
}

func populateVCSDSidecars(s *vcsdJITScratch, sc *fileColumnarScratch, phys []int) {
	for i, p := range phys {
		s.sidecar[i] = sc.sidecarAt(p)
	}
}

func resolveVCSDPhysCols(slots []int, projCols []int, phys []int) bool {
	for i, sl := range slots {
		if sl >= len(projCols) {
			return false
		}
		phys[i] = projCols[sl]
	}
	return true
}

func internVCSDValSlot(s *vcsdJITScratch, nCols *int, vSlot int) (int, bool) {
	if idx := slices.Index(s.slots[:*nCols], vSlot); idx >= 0 {
		return idx, true
	}
	if *nCols >= len(s.slots) {
		return -1, false
	}
	idx := *nCols
	s.slots[idx] = vSlot
	*nCols++
	return idx, true
}
